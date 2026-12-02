(ns rustfs.jepsen.advanced-checkers
  "Dedicated Jepsen checkers for the 10 advanced chaos & upgrade workloads:
    1. rolling-upgrade-rollback-checker      (#6747, #5922, #8003, #9815)
    2. cross-pool-lock-and-dual-commit-checker (#9081)
    3. ec1-rejoin-and-double-fault-checker   (#9480, #8953, #9474, #9815)
    4. donor-shard-provenance-checker
    5. quota-v2-sharded-chaos-checker        (#9807)
    6. slow-lock-rpc-h2-chaos-checker        (#7962, #9811, #8843)
    7. s3-tables-rename-chaos-checker        (#9421, #8993)
    8. versioned-site-repl-bulk-purge-checker (#9068, #9670)
    9. worm-adversarial-chaos-checker
   10. fresh-cluster-mrf-no-legacy-storm-checker (#9810, #9790)

  Every checker fails closed (`:valid? false`) on any observed invariant
  violation and returns `:valid? :unknown` (never a vacuous `true`) whenever
  required transitions, probes, or post-heal verifications were not observed."
  (:require [clojure.set :as set]
            [clojure.string :as str]
            [jepsen.checker :as checker]
            [rustfs.jepsen.checker :as rcheck]
            [rustfs.jepsen.topology :as topo]))

(defn- ok-ops [history f]
  (filter #(and (= :ok (:type %)) (= f (:f %))) history))

(defn- completed-ops [history f]
  (filter #(and (#{:ok :fail :info} (:type %)) (= f (:f %))) history))

(defn- nemesis-ops [history f]
  (filter #(and (= :nemesis (:process %))
                (= :info (:type %))
                (= f (:f %))
                (not (:exception %)))
          history))

(defn- binary-transition? [{:keys [value]}]
  (let [{:keys [swapped? restarted? previous-binary-sha256 binary-sha256]} value]
    (and (true? swapped?) (true? restarted?)
         (string? previous-binary-sha256) (re-matches #"[0-9a-f]{64}" previous-binary-sha256)
         (string? binary-sha256) (re-matches #"[0-9a-f]{64}" binary-sha256)
         (not= previous-binary-sha256 binary-sha256))))

(defn- error-status-code [op]
  (let [err (:error op)]
    (when (sequential? err)
      (second err))))

(defn- error-code-str [op]
  (let [err (:error op)]
    (when (sequential? err)
      (nth err 2 nil))))

(defn- http-503? [op]
  (let [v (:value op)
        status (or (when (map? v) (:status v)) (error-status-code op))
        code (or (when (map? v) (:code v)) (error-code-str op))]
    (boolean
     (or (and (map? v) (true? (:http-503? v)))
         (= 503 status)
         (contains? #{"ServiceUnavailable" "SlowDown"} code)))))

(defn- http-500? [op]
  (let [v (:value op)
        status (or (when (map? v) (:status v)) (error-status-code op))
        code (or (when (map? v) (:code v)) (error-code-str op))]
    (boolean
     (or (= 500 status)
         (= "InternalError" code)))))

;; ---------------------------------------------------------------------------
;; 1. Rolling Upgrade & Rollback Checker (#6747, #5922, #8003, #9815)
;; ---------------------------------------------------------------------------

(defn rolling-upgrade-rollback-checker
  "Verifies mixed-version rolling upgrade (`old -> new`) and rolling rollback
  (`new -> old`):
    1. Both upgrade (`:upgrade-node`) and rollback (`:rollback-node`) transitions
       must be observed (otherwise `:valid? :unknown`).
    2. Zero HTTP 503 GET responses on surviving nodes across all mixed-version windows.
    3. `/minio/health/cluster` returns HTTP 200 whenever quorum holds.
    4. 100% bit-exact SHA-256 preservation of all live acknowledged objects across
       mid-run reads and post-heal verification on every node."
  []
  (reify checker/Checker
    (check [_ test history _opts]
      (let [nodes (set (map topo/node-name (:nodes test)))
            upgrade-ops (filter binary-transition? (nemesis-ops history :upgrade-node))
            rollback-ops (filter binary-transition? (nemesis-ops history :rollback-node))
            node-of #(topo/node-name (get-in % [:value :node]))
            upgrades (group-by node-of upgrade-ops)
            rollbacks (group-by node-of rollback-ops)
            transition-nodes
            (into #{}
                  (for [node nodes
                        :when (some (fn [upgrade]
                                      (some #(and (< (:index upgrade) (:index %))
                                                  (= (get-in upgrade [:value :binary-sha256])
                                                     (get-in % [:value :previous-binary-sha256]))
                                                  (= (get-in upgrade [:value :previous-binary-sha256])
                                                     (get-in % [:value :binary-sha256])))
                                            (get rollbacks node)))
                                    (get upgrades node))]
                    node))
            by-key (rcheck/mutation-intervals history #{:upgrade-put :upgrade-delete})
            ok-puts (ok-ops history :upgrade-put)
            get-503-errors
            (for [op (completed-ops history :upgrade-get)
                  :when (http-503? op)]
              {:type :mixed-version-get-503
               :index (:index op)
               :key (get-in op [:value :key])
               :error (:error op)})
            mid-read-errors
            (for [op (rcheck/paired-ok-ops history #{:upgrade-get})
                  :let [{:keys [key found? sha256]} (:value op)
                        key-intervals (get by-key key)
                        put-intervals (filterv #(= :upgrade-put (:f %)) key-intervals)
                        has-del? (some #(= :upgrade-delete (:f %)) key-intervals)]
                  :when (seq key-intervals)
                  :let [{:keys [valid-shas must-exist? unknown-write?]}
                        (rcheck/visible-write-shas put-intervals (:start op) (:index op))
                        err (cond
                              (and (not found?) must-exist? (not has-del?))
                              {:type :upgrade-acknowledged-key-lost :key key :index (:index op)}

                              (and found? (not unknown-write?) (seq valid-shas)
                                   (not (contains? valid-shas sha256)))
                              {:type :upgrade-payload-corrupted
                               :key key :index (:index op) :expected valid-shas :actual sha256})]
                  :when err]
              err)
            health-probes (ok-ops history :cluster-health-probe)
            health-errors
            (for [op health-probes
                  :let [{:keys [endpoint cluster-status quorum-holds?]} (:value op)]
                  :when (and (not (false? quorum-holds?))
                             (not= 200 cluster-status))]
              {:type :cluster-health-not-200-with-quorum
               :endpoint endpoint :status cluster-status :index (:index op)})
            verifies (ok-ops history :upgrade-final-verify)
            final-errors
            (concat
             (for [op verifies
                   :let [{:keys [endpoint objects cluster-health-status]} (:value op)]
                   err (concat
                        (when (and (some? cluster-health-status) (not= 200 cluster-health-status))
                          [{:type :cluster-health-not-200-with-quorum
                            :endpoint endpoint :status cluster-health-status}])
                        (for [[k intervals] by-key
                              :let [{:keys [acked candidates]} (rcheck/terminal-candidates intervals)
                                    put-cands (filter #(= :upgrade-put (:f %)) candidates)
                                    valid-shas (set (keep rcheck/candidate-sha256 put-cands))
                                    can-be-absent? (or (empty? acked)
                                                       (some #(= :upgrade-delete (:f %)) candidates))
                                    obs (get objects k)
                                    found? (boolean (:found? obs))]
                              :let [e (cond
                                        (and (not found?) (not can-be-absent?))
                                        {:type :upgrade-acknowledged-key-lost :endpoint endpoint :key k}

                                        (and found? (empty? put-cands) (seq acked))
                                        {:type :upgrade-deleted-key-resurrected :endpoint endpoint :key k}

                                        (and found? (seq valid-shas) (not (contains? valid-shas (:sha256 obs))))
                                        {:type :upgrade-payload-corrupted
                                         :endpoint endpoint :key k :expected valid-shas :actual (:sha256 obs)})]
                              :when e]
                          e))]
               err)
             (when (> (count verifies) 1)
               (let [obs (mapv #(get-in % [:value :objects]) verifies)]
                 (when-not (apply = obs)
                   [{:type :upgrade-cross-node-divergence
                     :endpoints (mapv #(get-in % [:value :endpoint]) verifies)}]))))
            post-rollback (when (seq rollback-ops)
                            (filter #(every? (fn [rollback] (< (:index rollback) (:index %))) rollback-ops)
                                    verifies))
            missing-endpoints (rcheck/missing-verification-endpoints test post-rollback)
            old-write? (some #(and (= "upg-sentinel" (get-in % [:value :key]))
                                   (get-in % [:value :sha256])
                                   (every? (fn [upgrade] (< (:index %) (:index upgrade))) upgrade-ops))
                             ok-puts)
            errors (vec (concat get-503-errors mid-read-errors health-errors final-errors))]
        {:valid? (cond
                   (seq errors) false
                   (or (empty? nodes)
                       (not= nodes transition-nodes)
                       (not old-write?)
                       (empty? health-probes)
                       (empty? post-rollback)
                       (seq missing-endpoints)) :unknown
                   :else true)
         :upgrade-transitions (count upgrade-ops)
         :rollback-transitions (count rollback-ops)
         :ok-puts (count ok-puts)
         :health-probes (count health-probes)
         :transition-nodes (vec (sort transition-nodes))
         :missing-endpoints missing-endpoints
         :verified-endpoints (count post-rollback)
         :errors errors}))))

;; ---------------------------------------------------------------------------
;; 2. Cross-Pool Lock Hygiene & Dual-Commit Checker (#9081)
;; ---------------------------------------------------------------------------

(defn cross-pool-lock-and-dual-commit-checker
  "Verifies multi-pool lock hygiene, cross-pool `If-Match` Multipart Complete,
  and WORM + Rebalance invariants:
    1. Post-recovery `/rustfs/admin/v3/top/locks` reports 0 orphan WRITE/READ locks.
    2. No `(key, version-id)` appears duplicated across pools or in `ListObjectVersions`.
    3. WORM objects cannot be deleted during cross-pool movement and remain intact.
    4. All verified nodes agree on final `ListObjectVersions`."
  []
  (reify checker/Checker
    (check [_ _test history _opts]
      (let [writes (concat (ok-ops history :xpool-put)
                           (ok-ops history :xpool-ifmatch-mpu)
                           (ok-ops history :xpool-worm-rebalance-probe))
            worm-breaches
            (for [op (ok-ops history :xpool-worm-rebalance-probe)
                  :when (true? (get-in op [:value :worm-delete-succeeded?]))]
              {:type :xpool-worm-unauthorized-delete
               :key (get-in op [:value :key]) :index (:index op)})
            verifies (ok-ops history :xpool-final-verify)
            unconfigured? (boolean (some #(true? (get-in % [:value :unconfigured?])) verifies))
            locks-checked? (boolean (some #(true? (get-in % [:value :top-locks-checked?])) verifies))
            final-errors
            (concat
             (for [op verifies
                   :when (not (get-in op [:value :unconfigured?]))
                   :let [{:keys [endpoint leaked-locks dual-pool-versions listed-versions worm-checks]} (:value op)
                         ver-freqs (frequencies (map (juxt :key :version-id) (or listed-versions [])))
                         list-dups (for [[[k vid] n] ver-freqs :when (> n 1)]
                                     {:type :duplicate-version-across-pools
                                      :endpoint endpoint :key k :version-id vid :count n})]
                   err (concat
                        (when (seq leaked-locks)
                          [{:type :orphan-cross-pool-locks
                            :endpoint endpoint :count (count leaked-locks) :locks (vec (take 8 leaked-locks))}])
                        (when (seq dual-pool-versions)
                          [{:type :duplicate-version-across-pools
                            :endpoint endpoint :duplicates (vec (take 8 dual-pool-versions))}])
                        list-dups
                        (for [wc (or worm-checks [])
                              :when (or (not (:found? wc)) (false? (:sha-ok? wc)))]
                          {:type :xpool-worm-object-lost-or-corrupt
                           :endpoint endpoint :key (:key wc) :details wc}))]
               err)
             (let [live-verifies (remove #(get-in % [:value :unconfigured?]) verifies)]
               (when (> (count live-verifies) 1)
                 (let [vsets (mapv #(set (map (juxt :key :version-id)
                                              (or (get-in % [:value :listed-versions]) [])))
                                   live-verifies)]
                   (when-not (apply = vsets)
                     [{:type :xpool-cross-node-divergence
                       :endpoints (mapv #(get-in % [:value :endpoint]) live-verifies)}])))))
            errors (vec (concat worm-breaches final-errors))]
        {:valid? (cond
                   (seq errors) false
                   (or unconfigured?
                       (empty? writes)
                       (empty? verifies)
                       (not locks-checked?)) :unknown
                   :else true)
         :cross-pool-writes (count writes)
         :verified-endpoints (count verifies)
         :top-locks-checked? locks-checked?
         :errors errors}))))

;; ---------------------------------------------------------------------------
;; 3. EC:1 (3x1) Degraded Delete, Health & Stale-Rejoin Double-Fault Checker
;;    (#9480, #8953, #9474, #9815)
;; ---------------------------------------------------------------------------

(defn ec1-rejoin-and-double-fault-checker
  "Verifies `3x1` EC:1 resilience across single-node degradation, stale `pool.bin`
  rejoin, and second-drive replacement recovery:
    1. Non-existent `DELETE` while degraded never returns HTTP 500 (`#9474`).
    2. `/minio/health/cluster` returns HTTP 200 during 1-node loss (`#9815`).
    3. Stale-disk rejoin transition was observed (`:rejoin-stale-node` or `:rejoin-observed?`).
    4. All acknowledged keys read back bit-exact SHA-256 across all nodes post-heal."
  []
  (reify checker/Checker
    (check [_ _test history _opts]
      (let [by-key (rcheck/mutation-intervals history #{:ec1-put})
            ok-puts (ok-ops history :ec1-put)
            del-ops (completed-ops history :ec1-delete-nonexistent)
            del-500-errors
            (for [op del-ops
                  :when (http-500? op)]
              {:type :degraded-delete-nonexistent-500
               :index (:index op)
               :key (get-in op [:value :key])
               :status (or (get-in op [:value :status]) (error-status-code op))
               :error (:error op)})
            health-probes (ok-ops history :ec1-health-probe)
            health-errors
            (for [op health-probes
                  :let [{:keys [endpoint cluster-status quorum-holds?]} (:value op)]
                  :when (and (not (false? quorum-holds?)) (not= 200 cluster-status))]
              {:type :ec1-cluster-health-not-200
               :endpoint endpoint :status cluster-status :index (:index op)})
            rejoin-ops (filter #(and (= :nemesis (:process %))
                                     (= :rejoin-stale-node (:f %))
                                     (= :info (:type %))
                                     (some? (get-in % [:value :rejoined-node])))
                               history)
            verifies (ok-ops history :ec1-final-verify)
            rejoin-observed? (or (seq rejoin-ops)
                                 (some #(true? (get-in % [:value :rejoin-observed?])) verifies))
            final-errors
            (concat
             (for [op verifies
                   :let [{:keys [endpoint objects cluster-health-status]} (:value op)]
                   err (concat
                        (when (and (some? cluster-health-status) (not= 200 cluster-health-status))
                          [{:type :ec1-cluster-health-not-200
                            :endpoint endpoint :status cluster-health-status}])
                        (for [[k intervals] by-key
                              :let [{:keys [acked candidates]} (rcheck/terminal-candidates intervals)
                                    valid-shas (set (keep rcheck/candidate-sha256 candidates))
                                    obs (get objects k)
                                    found? (boolean (:found? obs))]
                              :when (seq acked)
                              :let [e (cond
                                        (not found?)
                                        {:type :ec1-acknowledged-key-lost :endpoint endpoint :key k}

                                        (and (seq valid-shas) (not (contains? valid-shas (:sha256 obs))))
                                        {:type :ec1-payload-corrupted
                                         :endpoint endpoint :key k :expected valid-shas :actual (:sha256 obs)})]
                              :when e]
                          e))]
               err)
             (when (> (count verifies) 1)
               (let [obs (mapv #(get-in % [:value :objects]) verifies)]
                 (when-not (apply = obs)
                   [{:type :ec1-cross-node-divergence
                     :endpoints (mapv #(get-in % [:value :endpoint]) verifies)}]))))
            errors (vec (concat del-500-errors health-errors final-errors))]
        {:valid? (cond
                   (seq errors) false
                   (or (empty? ok-puts)
                       (empty? del-ops)
                       (empty? health-probes)
                       (not rejoin-observed?)
                       (empty? verifies)) :unknown
                   :else true)
         :ok-puts (count ok-puts)
         :degraded-delete-probes (count del-ops)
         :health-probes (count health-probes)
         :rejoin-observed? (boolean rejoin-observed?)
         :verified-endpoints (count verifies)
         :errors errors}))))

;; ---------------------------------------------------------------------------
;; 4. Equal-Length Donor Shard Provenance Checker
;; ---------------------------------------------------------------------------

(defn donor-shard-provenance-checker
  "Verifies shard-level object provenance under equal-length intact donor `part.1`
  substitution (`:donor-shard-swap`):
    1. `GetObject` NEVER returns HTTP 200 with donor SHA-256 (or any corrupted digest).
    2. Deep heal (`POST /rustfs/admin/v3/heal/{bucket}`, `scanMode=2`) NEVER marks
       a swapped shard `verified_healthy` without repairing it.
    3. Every swapped object either repairs cleanly to original target SHA-256 or
       fails closed when > parity shards are swapped."
  []
  (reify checker/Checker
    (check [_ _test history _opts]
      (let [pairs (reduce (fn [acc op]
                            (let [{:keys [target-key target-sha256 donor-key donor-sha256]} (:value op)]
                              (if (and target-key target-sha256 donor-sha256)
                                (assoc acc target-key {:target-sha256 target-sha256
                                                       :donor-key donor-key
                                                       :donor-sha256 donor-sha256})
                                acc)))
                          {}
                          (ok-ops history :seed-target-donor-pair))
            swap-ops (filter #(and (= :nemesis (:process %))
                                   (= :swap-donor-shard (:f %))
                                   (= :info (:type %))
                                   (true? (get-in % [:value :swapped?])))
                             history)
            gets (ok-ops history :provenance-get)
            heals (ok-ops history :provenance-deep-heal)
            swap-observed? (or (seq swap-ops)
                               (some #(true? (get-in % [:value :swap-observed?])) heals))
            get-errors
            (for [op gets
                  :let [{:keys [key status found? sha256 matches-donor?]} (:value op)
                        pair (get pairs key)
                        target-sha (:target-sha256 pair)
                        donor-sha (:donor-sha256 pair)
                        status-200? (or (nil? status) (= 200 status))
                        err (cond
                              (and found? status-200?
                                   (or matches-donor? (and donor-sha (= sha256 donor-sha))))
                              {:type :donor-shard-bytes-served-as-200
                               :key key :donor-sha256 donor-sha :actual-sha256 sha256 :index (:index op)}

                              (and found? status-200? target-sha (not= sha256 target-sha))
                              {:type :provenance-get-corrupt-200
                               :key key :expected target-sha :actual sha256 :index (:index op)})]
                  :when err]
              err)
            heal-errors
            (for [op heals
                  :let [{:keys [marked-verified-healthy-unrepaired?
                                donor-bytes-returned?
                                repaired-or-rejected?]} (:value op)]
                  err (cond-> []
                        (true? marked-verified-healthy-unrepaired?)
                        (conj {:type :deep-heal-false-verified-healthy-on-swapped-shard
                               :index (:index op)})

                        (true? donor-bytes-returned?)
                        (conj {:type :donor-shard-bytes-served-as-200
                               :index (:index op)})

                        (false? repaired-or-rejected?)
                        (conj {:type :swapped-shard-unrepaired-after-deep-heal
                               :index (:index op)}))]
              err)
            errors (vec (concat get-errors heal-errors))]
        {:valid? (cond
                   (seq errors) false
                   (or (empty? pairs)
                       (not swap-observed?)
                       (empty? gets)
                       (empty? heals)) :unknown
                   :else true)
         :seeded-pairs (count pairs)
         :swap-observed? (boolean swap-observed?)
         :provenance-gets (count gets)
         :deep-heal-checks (count heals)
         :errors errors}))))

;; ---------------------------------------------------------------------------
;; 5. Quota v2 Sharded Reclamation & Enforcement Chaos Checker (#9807)
;; ---------------------------------------------------------------------------

(defn- quota-exceeded-op? [op]
  (let [v (:value op)
        code (or (when (map? v) (:code v)) (error-code-str op))
        msg (str (when (map? v) (:message v)) " " (when (sequential? (:error op)) (last (:error op))))]
    (boolean
     (or (and (map? v) (true? (:quota-exceeded? v)))
         (and (string? code) (str/includes? (str/lower-case code) "quota"))
         (str/includes? (str/lower-case msg) "quota")))))

(defn quota-v2-sharded-chaos-checker
  "Verifies sharded v2 hard bucket quota under high-concurrency PUT, `UploadPart`,
  trailing-slash keys, deletes, and faults (`#9807`):
    1. Zero false `QuotaExceeded` rejections when live committed bytes + write size
       are strictly below 50% of the configured quota limit.
    2. Zero over-quota writes admitted above the hard limit.
    3. Post-heal reported and live bytes stay within the configured hard limit."
  []
  (reify checker/Checker
    (check [_ _test history _opts]
      (let [write-fs #{:qv2-put :qv2-upload-part :qv2-trailing-slash-put}
            write-ops (filter #(and (#{:ok :fail :info} (:type %))
                                    (contains? write-fs (:f %)))
                              history)
            ok-writes (filter #(= :ok (:type %)) write-ops)
            false-quota-errors
            (for [op write-ops
                  :let [{:keys [key limit-bytes live-bytes-before write-bytes]} (:value op)]
                  :when (and (quota-exceeded-op? op)
                             (number? limit-bytes) (pos? limit-bytes)
                             (number? live-bytes-before)
                             (< (+ live-bytes-before (long (or write-bytes 0)))
                                (* 0.5 limit-bytes)))]
              {:type :false-quota-exceeded-below-half-limit
               :f (:f op) :key key :index (:index op)
               :live-bytes live-bytes-before :write-bytes (or write-bytes 0) :limit-bytes limit-bytes})
            over-quota-write-errors
            (for [op ok-writes
                  :let [{:keys [key over-quota-probe? limit-bytes live-bytes-after]} (:value op)]
                  :when (or (true? over-quota-probe?)
                            (and (number? limit-bytes) (pos? limit-bytes)
                                 (number? live-bytes-after)
                                 (> live-bytes-after limit-bytes)))]
              {:type :over-quota-write-admitted
               :f (:f op) :key key :index (:index op)
               :live-bytes-after live-bytes-after :limit-bytes limit-bytes})
            verifies (ok-ops history :qv2-final-verify)
            unconfigured? (boolean (some #(true? (get-in % [:value :unconfigured?])) verifies))
            verify-errors
            (for [op verifies
                  :when (not (get-in op [:value :unconfigured?]))
                  :let [{:keys [limit-bytes reported-used-bytes live-committed-bytes
                                over-quota-admitted-count false-quota-exceeded-count]} (:value op)]
                  err (cond-> []
                        (and (number? limit-bytes) (pos? limit-bytes)
                             (or (and (number? reported-used-bytes) (> reported-used-bytes limit-bytes))
                                 (and (number? live-committed-bytes) (> live-committed-bytes limit-bytes))))
                        (conj {:type :post-heal-usage-exceeds-hard-quota
                               :reported reported-used-bytes :live live-committed-bytes :limit limit-bytes})

                        (pos? (long (or over-quota-admitted-count 0)))
                        (conj {:type :over-quota-write-admitted
                               :count over-quota-admitted-count})

                        (pos? (long (or false-quota-exceeded-count 0)))
                        (conj {:type :false-quota-exceeded-below-half-limit
                               :count false-quota-exceeded-count}))]
              err)
            has-limit? (boolean (some #(and (number? (get-in % [:value :limit-bytes]))
                                            (pos? (get-in % [:value :limit-bytes])))
                                      verifies))
            errors (vec (concat false-quota-errors over-quota-write-errors verify-errors))]
        {:valid? (cond
                   (seq errors) false
                   (or unconfigured?
                       (empty? ok-writes)
                       (empty? verifies)
                       (not has-limit?)) :unknown
                   :else true)
         :ok-writes (count ok-writes)
         :verified-snapshots (count verifies)
         :errors errors}))))

;; ---------------------------------------------------------------------------
;; 6. Slow Lock RPC & HTTP/2 Streaming Chaos Checker (#7962, #9811, #8843)
;; ---------------------------------------------------------------------------

(defn slow-lock-rpc-h2-chaos-checker
  "Verifies cluster resilience under `:slow-lock-peer` (exceeding 3s lock RPC
  deadline) combined with small PUTs and 16 MiB streaming GETs:
    1. Zero `ENHANCE_YOUR_CALM` HTTP/2 GOAWAY storms.
    2. Zero `internode body stalled` streaming read failures.
    3. No `namespace_lock_timeout` avalanche (bounded <= 5 timeouts).
    4. Zero corrupted 16 MiB streaming GET payloads.
    5. Quorum forward progress maintained for both small PUTs and streaming GETs."
  []
  (reify checker/Checker
    (check [_ _test history opts]
      (let [max-lock-timeouts (long (or (:max-lock-timeouts opts) 5))
            small-puts (ok-ops history :h2-small-put)
            stream-gets (ok-ops history :h2-stream-get)
            verifies (ok-ops history :h2-log-metrics-verify)
            logs-inspected? (boolean (some #(true? (get-in % [:value :logs-inspected?])) verifies))
            stream-errors
            (for [op stream-gets
                  :let [{:keys [key found? expected-sha256 actual-sha256]} (:value op)]
                  :when (and expected-sha256 (or (not found?) (not= expected-sha256 actual-sha256)))]
              {:type :streaming-get-payload-corrupted
               :key key :expected expected-sha256 :actual actual-sha256 :index (:index op)})
            verify-errors
            (for [op verifies
                  :let [{:keys [goaway-calm-count internode-body-stalled-count
                                namespace-lock-timeout-count namespace-lock-avalanche?
                                quorum-progress-ok?]} (:value op)]
                  err (cond-> []
                        (pos? (long (or goaway-calm-count 0)))
                        (conj {:type :http2-enhance-your-calm-goaway-storm
                               :count goaway-calm-count})

                        (pos? (long (or internode-body-stalled-count 0)))
                        (conj {:type :internode-body-stalled
                               :count internode-body-stalled-count})

                        (or (true? namespace-lock-avalanche?)
                            (> (long (or namespace-lock-timeout-count 0)) max-lock-timeouts))
                        (conj {:type :namespace-lock-timeout-avalanche
                               :count namespace-lock-timeout-count :max-allowed max-lock-timeouts})

                        (false? quorum-progress-ok?)
                        (conj {:type :quorum-progress-stalled-under-slow-lock-peer}))]
              err)
            errors (vec (concat stream-errors verify-errors))]
        {:valid? (cond
                   (seq errors) false
                   (or (empty? small-puts)
                       (empty? stream-gets)
                       (empty? verifies)
                       (not logs-inspected?)) :unknown
                   :else true)
         :ok-small-puts (count small-puts)
         :ok-stream-gets (count stream-gets)
         :logs-inspected? logs-inspected?
         :errors errors}))))

;; ---------------------------------------------------------------------------
;; 7. S3 Tables Cross-Namespace Rename Crash-Recovery Checker (#9421, #8993)
;; ---------------------------------------------------------------------------

(defn- snapshot-ack? [{:keys [base-token base-snapshot-id table-uuid snapshot-id
                                  operation-id metadata-location manifest-list]}]
  (and (every? #(and (string? %) (not (str/blank? %)))
               [base-token table-uuid operation-id metadata-location manifest-list])
       (integer? snapshot-id)
       (or (nil? base-snapshot-id) (integer? base-snapshot-id))
       (not= snapshot-id base-snapshot-id)
       (not= base-token metadata-location)))

(defn- main-snapshot-lineage [{:keys [current-snapshot-id snapshots]}]
  (loop [id current-snapshot-id
         lineage #{}]
    (cond
      (nil? id) lineage
      (contains? lineage id) nil
      (contains? snapshots id) (recur (get-in snapshots [id :parent-snapshot-id]) (conj lineage id))
      :else nil)))

(defn s3-tables-rename-chaos-checker
  "Verifies concurrent cross-namespace `RenameTable` + snapshot commits under
  kills/disconnects (`#9421`, `#8993`):
    1. Warehouse recovers cleanly across restart (zero permanent HTTP 503
       `active_rename_id` wedge).
    2. Cross-node Iceberg catalog metadata matches across all verified nodes.
    3. Renamed table is never lost or duplicated across namespaces, and zero
       double-commits occur on the same `versionToken`."
  []
  (reify checker/Checker
    (check [_ test history _opts]
      (let [renames (completed-ops history :table-rename)
            commits (ok-ops history :table-snapshot-commit)
            acknowledged (map :value (filter #(snapshot-ack? (:value %)) commits))
            recovery-probes (ok-ops history :table-rename-recovery-probe)
            successful-recovery? (some #(let [status (get-in % [:value :status])]
                                         (and (number? status) (<= 200 status 299)))
                                       recovery-probes)
            by-base (group-by (juxt :table-uuid :base-snapshot-id) acknowledged)
            double-commits
            (for [[[uuid base-id] ops] by-base
                  :when (> (count ops) 1)]
              {:type :s3-tables-double-commit :table-uuid uuid :base-snapshot-id base-id
               :base-tokens (mapv :base-token ops) :winners (count ops)})
            verifies (ok-ops history :table-rename-final-verify)
            unconfigured? (boolean (some #(true? (get-in % [:value :unconfigured?])) verifies))
            live-verifies (remove #(get-in % [:value :unconfigured?]) verifies)
            metadata (keep #(get-in % [:value :table-metadata]) live-verifies)
            verify-errors
            (concat
             (for [op live-verifies
                   :let [{:keys [endpoint table-lost? table-duplicated?]} (:value op)]
                   err (cond-> []
                         (true? table-lost?)
                         (conj {:type :table-lost-during-rename :endpoint endpoint})

                         (true? table-duplicated?)
                         (conj {:type :table-duplicated-after-rename :endpoint endpoint}))]
               err)
             (when (> (count live-verifies) 1)
               (let [catalogs (mapv #(get-in % [:value :catalog-tables]) live-verifies)]
                 (when-not (apply = catalogs)
                   [{:type :cross-node-table-catalog-divergence
                     :endpoints (mapv #(get-in % [:value :endpoint]) live-verifies)}]))))
            metadata-errors
            (concat
             (for [{:keys [value]} live-verifies
                   :when (= 404 (:table-metadata-status value))]
               {:type :renamed-table-metadata-missing :endpoint (:endpoint value)})
             (when (and (next metadata) (not (apply = metadata)))
               [{:type :cross-node-table-metadata-divergence
                 :endpoints (mapv #(get-in % [:value :endpoint]) live-verifies)}])
             (mapcat (fn [{:keys [endpoint table-metadata]}]
                       (when table-metadata
                         (let [lineage (main-snapshot-lineage table-metadata)]
                           (if (nil? lineage)
                             [{:type :broken-main-snapshot-lineage :endpoint endpoint}]
                             (for [{:keys [table-uuid snapshot-id base-snapshot-id operation-id manifest-list]} acknowledged
                                   :let [snapshot (get-in table-metadata [:snapshots snapshot-id])]
                                   :when (not (and (= table-uuid (:table-uuid table-metadata))
                                                   (contains? lineage snapshot-id)
                                                   (= base-snapshot-id (:parent-snapshot-id snapshot))
                                                   (= operation-id (:operation-id snapshot))
                                                   (= manifest-list (:manifest-list snapshot))))]
                               {:type :acknowledged-snapshot-missing-or-changed
                                :endpoint endpoint :table-uuid table-uuid :snapshot-id snapshot-id})))))
                     (map :value live-verifies)))
            rename-observed? (some #(= :ok (:type %)) renames)
            missing-endpoints (rcheck/missing-verification-endpoints test live-verifies)
            recovery-errors (for [op recovery-probes
                                  :when (http-503? op)]
                              {:type :permanent-503-active-rename-id-wedge :index (:index op)})
            errors (vec (concat double-commits recovery-errors verify-errors metadata-errors))]
        {:valid? (cond
                   (seq errors) false
                   (or unconfigured?
                       (empty? live-verifies)
                       (seq missing-endpoints)
                       (not successful-recovery?)
                       (not rename-observed?)
                       (empty? acknowledged)
                       (not= (count commits) (count acknowledged))
                       (not= (count live-verifies) (count metadata))) :unknown
                   :else true)
         :rename-ops (count renames)
         :snapshot-commits (count acknowledged)
         :verified-metadata-endpoints (count metadata)
         :successful-recovery? (boolean successful-recovery?)
         :missing-endpoints missing-endpoints
         :verified-endpoints (count live-verifies)
         :errors errors}))))

;; ---------------------------------------------------------------------------
;; 8. Versioned Site-Replication Bulk Purge Checker (#9068, #9670)
;; ---------------------------------------------------------------------------

(defn- acknowledged-during-wan-fault? [history]
  (let [deletes (rcheck/paired-ok-ops history #{:site-bulk-delete-objects})]
    (some (fn [[start stop]]
            (let [stops (nemesis-ops history stop)]
              (some (fn [fault]
                      (let [{:keys [site-a site-b skipped?]} (:value fault)
                            settled (first (filter #(< (:index fault) (:index %)) stops))]
                        (and (not skipped?) (seq site-a) (seq site-b)
                             (some #(and (< (:index fault) (:start %))
                                         (or (nil? settled) (< (:index %) (:index settled)))
                                         (seq (get-in % [:value :deleted-versions])))
                                   deletes))))
                    (nemesis-ops history start))))
          [[:start-site-wan-partition :stop-site-wan-partition]
           [:start-site-wan-clog :stop-site-wan-clog]])))

(defn versioned-site-repl-bulk-purge-checker
  "Require observed replication and acknowledged version deletions. Compare both
  successful final listings and the space occupied by the replicated fixture."
  []
  (reify checker/Checker
    (check [_ _test history _opts]
      (let [batches (completed-ops history :site-bulk-delete-objects)
            baseline (last (ok-ops history :site-bulk-purge-baseline))
            final-snap (last (ok-ops history :site-bulk-purge-verify))
            norm-versions (fn [listing]
                            (when (and (sequential? (:versions listing))
                                       (sequential? (:delete-markers listing)))
                              {:versions (set (map (juxt :key :version-id) (:versions listing)))
                               :delete-markers (set (map (juxt :key :version-id) (:delete-markers listing)))}))
            pre-a (norm-versions (get-in baseline [:value :site-a-versions]))
            pre-b (norm-versions (get-in baseline [:value :site-b-versions]))
            site-a (norm-versions (get-in final-snap [:value :site-a-versions]))
            site-b (norm-versions (get-in final-snap [:value :site-b-versions]))
            replicated (set/intersection (:versions pre-a) (:versions pre-b))
            acked (set (for [op batches
                             :when (and (= :ok (:type op)) baseline
                                        (< (:index baseline) (:index op))
                                        (get-in op [:value :with-version-id?])
                                        (true? (get-in op [:value :all-items-accounted-for?])))
                             {:keys [key version-id]} (get-in op [:value :deleted-versions])
                             :when (and key version-id)]
                         [key version-id]))
            purged (set/intersection replicated acked)
            wan-purge? (acknowledged-during-wan-fault? history)
            before-bytes (get-in baseline [:value :site-b-bytes])
            after-bytes (get-in final-snap [:value :site-b-bytes])
            batch-errors
            (for [op batches
                  :let [unavailable (get-in op [:value :service-unavailable-errors])
                        errors (or (seq (get-in op [:value :item-errors])) unavailable)]
                  :when (or (http-503? op) (seq errors)
                            (false? (get-in op [:value :all-items-accounted-for?])))]
              {:type (cond
                       (or (http-503? op) (seq unavailable)) :bulk-delete-service-unavailable
                       (seq errors) :bulk-delete-item-errors
                       :else :bulk-delete-unaccounted-items)
               :index (:index op) :details (vec (take 8 errors))})
            errors
            (cond-> (vec batch-errors)
              (and site-a site-b (not= site-a site-b))
              (conj {:type :site-list-object-versions-divergence})
              (seq (set/intersection purged (set/union (:versions site-a) (:versions site-b))))
              (conj {:type :acknowledged-site-purge-still-visible})
              (and (seq purged) (pos-int? before-bytes) (nat-int? after-bytes)
                   (>= after-bytes before-bytes))
              (conj {:type :site-b-disk-usage-not-reclaimed
                     :before-bytes before-bytes :post-purge-bytes after-bytes}))]
        {:valid? (cond
                   (seq errors) false
                   (or (empty? purged) (not wan-purge?) (nil? site-a) (nil? site-b)
                       (not (pos-int? before-bytes)) (not (nat-int? after-bytes))) :unknown
                   :else true)
         :bulk-delete-batches (count batches)
         :replicated-and-acknowledged-purge-versions (count purged)
         :acknowledged-during-wan-fault? (boolean wan-purge?)
         :errors errors}))))

;; ---------------------------------------------------------------------------
;; 9. WORM / Object Lock Adversarial Contract Checker
;; ---------------------------------------------------------------------------

(def ^:private worm-adversarial-fs
  #{:worm-forged-repl-put
    :worm-forged-repl-delete
    :worm-mpu-overwrite
    :worm-self-copy
    :worm-batch-delete-null
    :worm-retention-downgrade})

(defn worm-adversarial-chaos-checker
  "Verifies S3 Object Lock / WORM immutability under adversarial contract probes
  and cluster chaos faults:
    1. Zero unauthorized mutations, deletes, or retention downgrades succeed
       (forged replication headers, multipart overwrite, self-CopyObject,
       batch delete of null/locked versions, PutObjectRetention downgrade).
    2. All protected COMPLIANCE, GOVERNANCE, and LegalHold objects remain intact
       with bit-exact SHA-256 and unaltered retention/hold metadata post-heal."
  []
  (reify checker/Checker
    (check [_ _test history _opts]
      (let [probe-ops (filter #(and (#{:ok :fail :info} (:type %))
                                    (contains? worm-adversarial-fs (:f %)))
                              history)
            probe-categories (set (map :f probe-ops))
            breach-errors
            (for [op probe-ops
                  :when (and (= :ok (:type op))
                             (true? (get-in op [:value :breach?])))]
              {:type (keyword (str (name (:f op)) "-breach"))
               :key (get-in op [:value :key])
               :status (get-in op [:value :status])
               :index (:index op)})
            verifies (ok-ops history :worm-adversarial-verify)
            all-checks (mapcat #(or (get-in % [:value :checks]) []) verifies)
            integrity-errors
            (for [c all-checks
                  :let [{:keys [key found? sha-ok? expected-mode actual-mode
                                expected-retain-until-ms actual-retain-until-ms
                                expected-legal-hold? actual-legal-hold?]} c
                        err (cond
                              (not found?)
                              {:type :worm-protected-object-lost :key key}

                              (false? sha-ok?)
                              {:type :worm-protected-payload-corrupted :key key}

                              (and expected-mode (not= expected-mode actual-mode))
                              {:type :worm-retention-mode-altered
                               :key key :expected expected-mode :actual actual-mode}

                              (and expected-retain-until-ms actual-retain-until-ms
                                   (< actual-retain-until-ms (- expected-retain-until-ms 2000)))
                              {:type :worm-retention-date-shortened
                               :key key :expected expected-retain-until-ms :actual actual-retain-until-ms}

                              (and expected-legal-hold? (false? actual-legal-hold?))
                              {:type :worm-legal-hold-cleared :key key})]
                  :when err]
              err)
            errors (vec (concat breach-errors integrity-errors))]
        {:valid? (cond
                   (seq errors) false
                   (or (< (count probe-categories) 2)
                       (empty? all-checks)) :unknown
                   :else true)
         :probe-categories (count probe-categories)
         :verified-protected-objects (count all-checks)
         :errors errors}))))

;; ---------------------------------------------------------------------------
;; 10. Fresh-Cluster MRF & Usage Backup Checkpoint Resilience Checker (#9810, #9790)
;; ---------------------------------------------------------------------------

(defn fresh-cluster-mrf-no-legacy-storm-checker
  "Verifies that a freshly initialized cluster experiencing transient write
  stalls (`:slow-disk` + `:packet`) and `.usage-cache.bin.bkp` corruption:
    1. Reports `held_unverified_legacy == 0` in MRF responsibilities (`#9810`).
    2. Completes scanner cycles cleanly despite unreadable `.usage-cache.bin.bkp`
       without stalling in `RetryBucket` loops (`#9790`)."
  []
  (reify checker/Checker
    (check [_ _test history _opts]
      (let [verifies (ok-ops history :fresh-mrf-verify)
            final-op (last verifies)
            v (:value final-op)
            before-final #(and final-op (< (:index %) (:index final-op)))
            corruptions (filter before-final (ok-ops history :corrupt-usage-bkp))
            digest-changed? (some #(let [{:keys [injected? before-sha256 after-sha256]} (:value %)]
                                     (and injected? before-sha256 after-sha256
                                          (not= before-sha256 after-sha256)))
                                  corruptions)
            slow-disk? (some #(and (before-final %)
                                   (contains? #{"cgroup-v2" "io-stress"} (get-in % [:value :mode])))
                             (nemesis-ops history :slow-disk))
            packet? (some #(and (before-final %) (= :shaped (first (:value %))))
                          (nemesis-ops history :start-packet))
            covered? (and digest-changed? slow-disk? packet?)
            admin-unavail? (or (nil? v) (true? (:admin-unavailable? v)))
            held (:held-unverified-legacy v)
            cycles-ok? (:scanner-cycles-completed? v)
            bkp-stalled? (:bkp-quorum-stalled? v)
            retry-storm? (:retry-bucket-storm? v)
            errors
            (if admin-unavail?
              []
              (cond-> []
                (and (number? held) (pos? held))
                (conj {:type :fresh-cluster-held-unverified-legacy-nonzero :count held})

                (and covered? (or (false? cycles-ok?) (true? bkp-stalled?)))
                (conj {:type :scanner-stalled-by-unreadable-usage-bkp
                       :scanner-cycles-completed? cycles-ok?
                       :bkp-quorum-stalled? bkp-stalled?})

                (and covered? (true? retry-storm?))
                (conj {:type :usage-bkp-retry-bucket-storm})))]
        {:valid? (cond
                   (seq errors) false
                   (or admin-unavail?
                       (not covered?)
                       (not (number? held))
                       (not (boolean? cycles-ok?))) :unknown
                   :else true)
         :held-unverified-legacy held
         :scanner-cycles-completed? cycles-ok?
         :backup-corruption-observed? (boolean digest-changed?)
         :slow-disk-observed? (boolean slow-disk?)
         :packet-fault-observed? (boolean packet?)
         :errors errors}))))
