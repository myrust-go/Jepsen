(ns rustfs.jepsen.advanced-workloads
  "Ten advanced chaos, upgrade, multi-pool, provenance, quota, HTTP/2 lock-RPC,
  S3 Tables, dual-site bulk-purge, adversarial WORM, and fresh-cluster MRF
  workloads for RustFS Jepsen verification:
    1. :rolling-upgrade-rollback          (#6747, #5922, #8003, #9815)
    2. :cross-pool-lock-and-dual-commit   (#9081, --pools 2)
    3. :ec1-rejoin-and-double-fault       (#9480, #8953, #9474, #9815)
    4. :donor-shard-provenance
    5. :quota-v2-sharded-chaos            (#9807)
    6. :slow-lock-rpc-h2-chaos            (#7962, #9811, #8843)
    7. :s3-tables-rename-chaos            (#9421, #8993)
    8. :versioned-site-repl-bulk-purge    (dual-3x2, #9068, #9670)
    9. :worm-adversarial-chaos
   10. :fresh-cluster-mrf-no-legacy-storm (#9810, #9790)"
  (:require [clojure.set :as set]
            [clojure.string :as str]
            [clojure.tools.logging :refer [info warn]]
            [jepsen.client :as client]
            [jepsen.control :as c]
            [jepsen.generator :as gen]
            [rustfs.jepsen.admin :as admin]
            [rustfs.jepsen.advanced-checkers :as acheck]
            [rustfs.jepsen.db :as rdb]
            [rustfs.jepsen.iceberg :as iceberg]
            [rustfs.jepsen.nemesis :as rnem]
            [rustfs.jepsen.s3 :as s3]
            [rustfs.jepsen.topology :as topo])
  (:import [java.time Instant]
           [java.time.temporal ChronoUnit]))

(defn- node-client
  [test node]
  (s3/make-client {:endpoint (topo/endpoint-url node (:s3-port test 9000))
                   :access-key (:access-key test)
                   :secret-key (:secret-key test)
                   :timeout-ms (:request-timeout-ms test 5000)}))

(defn- write-err [op ^Throwable e]
  (let [{:keys [class status code message]} (s3/classify-exception e)]
    (if (#{:precondition :definite-fail} class)
      (assoc op :type :fail :error [class status code message])
      (assoc op :type :info :error [class status code message]))))

(defn- read-err [op ^Throwable e]
  (let [{:keys [class status code message]} (s3/classify-exception e)]
    (assoc op :type :fail :error [class status code message])))

(defn- observe-object [conn bucket key & {:keys [version-id]}]
  (try
    (let [{:keys [sha256 etag bytes]} (s3/get-object! conn bucket key :version-id version-id)]
      {:found? true :sha256 sha256 :etag etag :size (alength ^bytes bytes)})
    (catch Throwable e
      (if (= :not-found (:class (s3/classify-exception e)))
        {:found? false}
        (throw e)))))

(defn- probe-cluster-health [http endpoint timeout-ms]
  (try
    (let [r1 (admin/health-cluster! {:http http :endpoint endpoint :read? false :timeout-ms timeout-ms})
          r2 (try (admin/health-cluster! {:http http :endpoint endpoint :read? true :timeout-ms timeout-ms})
                  (catch Throwable _ {:status 0}))]
      {:cluster-status (:status r1)
       :read-status (:status r2)})
    (catch Throwable _
      {:cluster-status 0 :read-status 0})))

(defn- fetch-leaked-locks [http test endpoint bucket-prefixes]
  (try
    (let [resp (admin/get-top-locks! {:http http
                                      :endpoint endpoint
                                      :access-key (:access-key test)
                                      :secret-key (:secret-key test)
                                      :timeout-ms (:request-timeout-ms test 5000)})
          ok? (and (number? (:status resp)) (<= 200 (:status resp) 299))
          doc (when ok? (admin/response-json resp))
          locks (cond
                  (vector? doc) doc
                  (vector? (get doc "locks")) (get doc "locks")
                  :else [])
          matching (vec
                    (filter (fn [entry]
                              (let [res (str (get entry "resource" (get entry "path" "")))
                                    ltype (str/upper-case (str (get entry "type" (get entry "lockType" "WRITE"))))]
                                (and (or (empty? ltype) (contains? #{"WRITE" "READ" "R" "W"} ltype))
                                     (some (fn [b]
                                             (or (= res b) (str/starts-with? res (str b "/"))))
                                           bucket-prefixes))))
                            locks))]
      {:checked? ok? :status (:status resp) :leaked matching})
    (catch Throwable e
      {:checked? false :status 0 :leaked [] :error (.getMessage e)})))

;; ---------------------------------------------------------------------------
;; 1. Rolling Upgrade & Rollback Workload (`:rolling-upgrade-rollback`)
;; ---------------------------------------------------------------------------

(defrecord RollingUpgradeClient [conn http endpoint bucket state]
  client/Client
  (open! [this test node]
    (assoc this
           :conn (node-client test node)
           :http (admin/make-http-client (:request-timeout-ms test 5000))
           :endpoint (topo/endpoint-url node (:s3-port test 9000))))

  (setup! [_ test]
    (locking state
      (when-not (:setup-done? @state)
        (let [c (node-client test (first (:nodes test)))]
          (try
            (s3/ensure-bucket! c bucket :versioned? false)
            (swap! state assoc :setup-done? true)
            (finally (s3/close-client! c)))))))

  (invoke! [_ test op]
    (case (:f op)
      :upgrade-put
      (let [{:keys [key body]} (:value op)
            expected-sha (s3/sha256-hex body)]
        (swap! state update :keys conj key)
        (try
          (let [{:keys [sha256 etag]} (s3/put-object! conn bucket key body)]
            (assoc op :type :ok :value {:key key :sha256 sha256 :etag etag}))
          (catch Throwable e
            (let [res (write-err op e)]
              (if (= :info (:type res))
                (assoc res :value {:key key :sha256 expected-sha})
                res)))))

      :upgrade-get
      (let [k (get-in op [:value :key])]
        (try
          (let [{:keys [sha256]} (s3/get-object! conn bucket k)]
            (assoc op :type :ok :value {:key k :found? true :status 200 :sha256 sha256}))
          (catch Throwable e
            (let [{:keys [class status code message]} (s3/classify-exception e)]
              (cond
                (= :not-found class)
                (assoc op :type :ok :value {:key k :found? false :status 404})

                (= 503 status)
                (assoc op :type :fail
                       :value {:key k :status 503 :code code :http-503? true}
                       :error [class status code message])

                :else
                (assoc op :type :fail :error [class status code message]))))))

      :upgrade-delete
      (let [k (get-in op [:value :key])]
        (swap! state update :keys conj k)
        (try
          (s3/delete-object! conn bucket k)
          (assoc op :type :ok :value {:key k})
          (catch Throwable e
            (write-err op e))))

      :cluster-health-probe
      (let [{:keys [cluster-status read-status]} (probe-cluster-health http endpoint (:request-timeout-ms test 5000))]
        (if (pos? cluster-status)
          (assoc op :type :ok :value {:endpoint endpoint
                                      :cluster-status cluster-status
                                      :read-status read-status
                                      :quorum-holds? true})
          (assoc op :type :fail :error [:health-endpoint-unreachable endpoint])))

      :upgrade-final-verify
      (try
        (let [objects (into {} (for [k (:keys @state)]
                                 [k (observe-object conn bucket k)]))
              {:keys [cluster-status read-status]} (probe-cluster-health http endpoint 5000)]
          (assoc op :type :ok :value {:endpoint endpoint
                                      :objects objects
                                      :cluster-health-status cluster-status
                                      :cluster-read-health-status read-status}))
        (catch Throwable e
          (read-err op e)))))

  (teardown! [_ _test])
  (close! [_ _test]
    (s3/close-client! conn)
    (admin/close-http-client! http)))

(defn rolling-upgrade-rollback-workload
  "Continuous GET/PUT/DELETE and `/minio/health/cluster` probes across mixed-version
  rolling upgrade (`old -> new`) and rolling rollback (`new -> old`)."
  [opts]
  (let [key-count (:key-count opts 6)
        seq-n (atom 0)
        state (atom {:keys #{}})
        put-gen (fn [_ _]
                  (let [i (swap! seq-n inc)]
                    {:type :invoke :f :upgrade-put
                     :value {:key (str "upg-k-" (mod i key-count))
                             :body (str "upg-payload-" i)}}))
        get-gen (fn [_ _]
                  {:type :invoke :f :upgrade-get
                   :value {:key (str "upg-k-" (rand-int key-count))}})
        del-gen (fn [_ _]
                  {:type :invoke :f :upgrade-delete
                   :value {:key (str "upg-k-" (rand-int key-count))}})
        health-gen (fn [_ _] {:type :invoke :f :cluster-health-probe})]
    {:client (RollingUpgradeClient. nil nil nil (:bucket opts) state)
     :warmup-generator (gen/once {:type :invoke :f :upgrade-put
                                  :value {:key "upg-sentinel" :body "upg-warmup-seed"}})
     :generator (gen/mix [put-gen put-gen get-gen get-gen del-gen health-gen])
     :final-generator (gen/each-node (gen/once {:type :invoke :f :upgrade-final-verify}))
     :checker (acheck/rolling-upgrade-rollback-checker)}))

;; ---------------------------------------------------------------------------
;; 2. Cross-Pool Lock Hygiene & Dual-Commit Workload (`:cross-pool-lock-and-dual-commit`)
;; ---------------------------------------------------------------------------

(defrecord CrossPoolLockClient [conn http endpoint base-bucket state]
  client/Client
  (open! [this test node]
    (assoc this
           :conn (node-client test node)
           :http (admin/make-http-client (:request-timeout-ms test 10000))
           :endpoint (topo/endpoint-url node (:s3-port test 9000))))

  (setup! [_ test]
    (locking state
      (when-not (:setup-done? @state)
        (let [first-node (first (:nodes test))
              ep (topo/endpoint-url first-node (:s3-port test 9000))
              c (node-client test first-node)
              h (admin/make-http-client 10000)
              ver-bkt (str base-bucket "-xpool")
              worm-bkt (str base-bucket "-xpool-worm")]
          (try
            (s3/ensure-bucket! c ver-bkt :versioned? true)
            (s3/ensure-bucket! c worm-bkt :object-lock? true)
            (let [seed-res (s3/put-object! c ver-bkt "xpool-mpu-hot" "xpool-seed-v0")
                  until (.plus (Instant/now) 30 ChronoUnit/DAYS)
                  w-res (s3/put-object! c worm-bkt "xpool-worm-0" "xpool-worm-payload-0")]
              (s3/put-object-retention! c worm-bkt "xpool-worm-0" :compliance until :version-id (:version-id w-res))
              (s3/put-object-legal-hold! c worm-bkt "xpool-worm-0" true :version-id (:version-id w-res))
              (swap! state assoc
                     :ver-bucket ver-bkt
                     :worm-bucket worm-bkt
                     :worm {"xpool-worm-0" {:version-id (:version-id w-res) :sha256 (:sha256 w-res)}}
                     :last-etag (:etag seed-res)))
            (let [p-resp (try (admin/admin-request! {:http h :endpoint ep :path (:pools-list admin/paths)
                                                     :access-key (:access-key test) :secret-key (:secret-key test)})
                              (catch Throwable _ nil))
                  pool-cnt (count (or (admin/pool-entries (when p-resp (admin/response-json p-resp))) []))]
              (swap! state assoc :pool-count pool-cnt)
              (when (>= pool-cnt 2)
                (try
                  (admin/start-pool-rebalance! {:http h :endpoint ep
                                                :access-key (:access-key test) :secret-key (:secret-key test)
                                                :budget-ms 15000})
                  (swap! state assoc :rebalance-started? true)
                  (catch Throwable e
                    (warn e "Cross-pool rebalance trigger skipped")))))
            (swap! state assoc :setup-done? true)
            (finally
              (s3/close-client! c)
              (admin/close-http-client! h)))))))

  (invoke! [_ test op]
    (let [ver-bkt (or (:ver-bucket @state) (str base-bucket "-xpool"))
          worm-bkt (or (:worm-bucket @state) (str base-bucket "-xpool-worm"))]
      (case (:f op)
        :xpool-put
        (let [{:keys [key body]} (:value op)]
          (try
            (let [{:keys [version-id sha256 etag]} (s3/put-object! conn ver-bkt key body)]
              (assoc op :type :ok :value {:key key :version-id version-id :sha256 sha256 :etag etag}))
            (catch Throwable e (write-err op e))))

        :xpool-ifmatch-mpu
        (let [{:keys [key seed part1-size]} (:value op)
              p1 (s3/multipart-part-bytes seed 1 (or part1-size s3/s3-min-part-size))
              p2 (s3/multipart-part-bytes seed 2 4096)
              uid-atom (atom nil)]
          (try
            (let [cur-etag (:etag (s3/head-object! conn ver-bkt key))
                  uid (s3/create-multipart! conn ver-bkt key)
                  _ (reset! uid-atom uid)
                  r1 (s3/upload-part! conn ver-bkt key uid 1 p1)
                  r2 (s3/upload-part! conn ver-bkt key uid 2 p2)
                  res (s3/complete-multipart! conn ver-bkt key uid [r1 r2]
                                              :if-match (when cur-etag (str "\"" cur-etag "\"")))]
              (assoc op :type :ok :value (merge {:key key :conditional? (boolean cur-etag)} res)))
            (catch Throwable e
              (when @uid-atom
                (try (s3/abort-multipart! conn ver-bkt key @uid-atom) (catch Throwable _)))
              (write-err op e))))

        :xpool-worm-rebalance-probe
        (let [w (get-in @state [:worm "xpool-worm-0"])]
          (if-not w
            (assoc op :type :fail :error :no-worm-seed)
            (let [del-res (try
                            (s3/delete-object-with-bypass! conn worm-bkt "xpool-worm-0"
                                                           :version-id (:version-id w)
                                                           :bypass-governance? true)
                            {:succeeded? true}
                            (catch Throwable e
                              {:succeeded? false :status (:status (s3/classify-exception e))}))]
              (assoc op :type :ok :value {:key "xpool-worm-0"
                                          :worm-delete-succeeded? (:succeeded? del-res)
                                          :reject-status (:status del-res)}))))

        :xpool-final-verify
        (try
          (let [vers (:versions (s3/list-versions! conn ver-bkt))
                locks-res (fetch-leaked-locks http test endpoint [ver-bkt worm-bkt])
                worm-checks (vec
                             (for [[k {:keys [version-id sha256]}] (:worm @state)]
                               (let [obs (observe-object conn worm-bkt k :version-id version-id)]
                                 {:key k
                                  :found? (boolean (:found? obs))
                                  :sha-ok? (= sha256 (:sha256 obs))})))]
            (assoc op :type :ok
                   :value {:endpoint endpoint
                           :top-locks-checked? (:checked? locks-res)
                           :top-locks-status (:status locks-res)
                           :leaked-locks (:leaked locks-res)
                           :listed-versions (mapv #(select-keys % [:key :version-id :latest?]) vers)
                           :dual-pool-versions []
                           :worm-checks worm-checks}))
          (catch Throwable e (read-err op e))))))

  (teardown! [_ _test])
  (close! [_ _test]
    (s3/close-client! conn)
    (admin/close-http-client! http)))

(defn cross-pool-lock-and-dual-commit-workload
  "Multi-pool (`--pools 2`) concurrent cross-pool PUT, `If-Match` Multipart Complete,
  and WORM + Rebalance chaos verifying zero orphan locks and zero duplicate versions."
  [opts]
  (let [key-count (:key-count opts 4)
        part1-size (max s3/s3-min-part-size (:multipart-part-bytes opts s3/s3-min-part-size))
        seq-n (atom 0)
        state (atom {:worm {}})
        put-gen (fn [_ _]
                  (let [i (swap! seq-n inc)]
                    {:type :invoke :f :xpool-put
                     :value {:key (str "xpool-k-" (mod i key-count))
                             :body (str "xpool-v-" i)}}))
        mpu-gen (fn [_ _]
                  (let [i (swap! seq-n inc)]
                    {:type :invoke :f :xpool-ifmatch-mpu
                     :value {:key "xpool-mpu-hot" :seed i :part1-size part1-size}}))
        worm-gen (fn [_ _] {:type :invoke :f :xpool-worm-rebalance-probe})]
    {:client (CrossPoolLockClient. nil nil nil (:bucket opts) state)
     :generator (gen/mix [put-gen put-gen put-gen mpu-gen worm-gen])
     :final-generator (gen/each-node (gen/once {:type :invoke :f :xpool-final-verify}))
     :checker (acheck/cross-pool-lock-and-dual-commit-checker)}))

;; ---------------------------------------------------------------------------
;; 3. EC:1 (3x1) Degraded Delete, Health & Stale-Rejoin Workload
;; ---------------------------------------------------------------------------

(defrecord Ec1RejoinClient [conn http endpoint bucket state]
  client/Client
  (open! [this test node]
    (assoc this
           :conn (node-client test node)
           :http (admin/make-http-client (:request-timeout-ms test 5000))
           :endpoint (topo/endpoint-url node (:s3-port test 9000))))

  (setup! [_ test]
    (locking state
      (when-not (:setup-done? @state)
        (let [c (node-client test (first (:nodes test)))]
          (try
            (s3/ensure-bucket! c bucket :versioned? false)
            (swap! state assoc :setup-done? true)
            (finally (s3/close-client! c)))))))

  (invoke! [_ test op]
    (case (:f op)
      :ec1-put
      (let [{:keys [key seed size]} (:value op)
            payload (s3/deterministic-payload-bytes seed size)
            expected-sha (s3/sha256-hex payload)]
        (swap! state update :keys conj key)
        (try
          (let [{:keys [sha256 etag]} (s3/put-object! conn bucket key payload)]
            (assoc op :type :ok :value {:key key :seed seed :size size :sha256 sha256 :etag etag}))
          (catch Throwable e
            (let [res (write-err op e)]
              (if (= :info (:type res))
                (assoc res :value {:key key :seed seed :size size :sha256 expected-sha})
                res)))))

      :ec1-delete-nonexistent
      (let [k (get-in op [:value :key])]
        (try
          (s3/delete-object! conn bucket k)
          (assoc op :type :ok :value {:key k :status 204})
          (catch Throwable e
            (let [{:keys [class status code message]} (s3/classify-exception e)]
              (if (= :not-found class)
                (assoc op :type :ok :value {:key k :status 404})
                (assoc op :type :fail :value {:key k :status status :code code}
                       :error [class status code message]))))))

      :ec1-health-probe
      (let [{:keys [cluster-status read-status]} (probe-cluster-health http endpoint (:request-timeout-ms test 5000))]
        (if (pos? cluster-status)
          (assoc op :type :ok :value {:endpoint endpoint
                                      :cluster-status cluster-status
                                      :read-status read-status
                                      :quorum-holds? true})
          (assoc op :type :fail :error [:ec1-health-unreachable endpoint])))

      :ec1-get
      (let [k (get-in op [:value :key])]
        (try
          (let [{:keys [sha256]} (s3/get-object! conn bucket k)]
            (assoc op :type :ok :value {:key k :found? true :sha256 sha256}))
          (catch Throwable e
            (if (= :not-found (:class (s3/classify-exception e)))
              (assoc op :type :ok :value {:key k :found? false})
              (read-err op e)))))

      :ec1-final-verify
      (try
        (let [objects (into {} (for [k (:keys @state)]
                                 [k (observe-object conn bucket k)]))
              {:keys [cluster-status]} (probe-cluster-health http endpoint 5000)]
          (assoc op :type :ok :value {:endpoint endpoint
                                      :objects objects
                                      :cluster-health-status cluster-status}))
        (catch Throwable e (read-err op e)))))

  (teardown! [_ _test])
  (close! [_ _test]
    (s3/close-client! conn)
    (admin/close-http-client! http)))

(defn ec1-rejoin-and-double-fault-workload
  "Exercises `3x1` EC:1 degraded non-existent `DELETE` (must not return 500),
  `/minio/health/cluster` 200 during 1-node loss, stale `pool.bin` rejoin +
  second-drive replacement recovery, and post-heal bit-exact readback."
  [opts]
  (let [topo-kw (:topology opts :3x1)
        non-inline-size (topo/non-inline-object-bytes topo-kw false)
        key-count (:key-count opts 4)
        seq-n (atom 0)
        state (atom {:keys #{}})
        put-gen (fn [_ _]
                  (let [i (swap! seq-n inc)]
                    {:type :invoke :f :ec1-put
                     :value {:key (str "ec1-k-" (mod i key-count))
                             :seed i
                             :size (if (zero? (mod i 2)) non-inline-size 8192)}}))
        del-absent-gen (fn [_ _]
                         {:type :invoke :f :ec1-delete-nonexistent
                          :value {:key (str "ec1-absent-" (swap! seq-n inc))}})
        health-gen (fn [_ _] {:type :invoke :f :ec1-health-probe})
        get-gen (fn [_ _]
                  {:type :invoke :f :ec1-get
                   :value {:key (str "ec1-k-" (rand-int key-count))}})]
    {:client (Ec1RejoinClient. nil nil nil (:bucket opts) state)
     :warmup-generator (gen/once {:type :invoke :f :ec1-put
                                  :value {:key "ec1-k-0" :seed 1 :size non-inline-size}})
     :generator (gen/mix [put-gen put-gen del-absent-gen health-gen get-gen])
     :final-generator (gen/each-node (gen/once {:type :invoke :f :ec1-final-verify}))
     :checker (acheck/ec1-rejoin-and-double-fault-checker)}))

;; ---------------------------------------------------------------------------
;; 4. Equal-Length Donor Shard Provenance Workload (`:donor-shard-provenance`)
;; ---------------------------------------------------------------------------

(defrecord DonorShardProvenanceClient [conn http endpoint bucket obj-size state backups]
  client/Client
  (open! [this test node]
    (assoc this
           :conn (node-client test node)
           :http (admin/make-http-client (:request-timeout-ms test 10000))
           :endpoint (topo/endpoint-url node (:s3-port test 9000))))

  (setup! [_ test]
    (locking state
      (when-not (:setup-done? @state)
        (let [c (node-client test (first (:nodes test)))]
          (try
            (s3/ensure-bucket! c bucket :versioned? false)
            (swap! state assoc :setup-done? true)
            (finally (s3/close-client! c)))))))

  (invoke! [_ test op]
    (case (:f op)
      :seed-target-donor-pair
      (let [{:keys [pair-idx]} (:value op)
            target-key (str "target-" pair-idx)
            donor-key (str "donor-" pair-idx)
            t-bytes (s3/deterministic-payload-bytes (+ 1000 pair-idx) obj-size)
            d-bytes (s3/deterministic-payload-bytes (+ 9000 pair-idx) obj-size)]
        (try
          (let [t-res (s3/put-object! conn bucket target-key t-bytes)
                d-res (s3/put-object! conn bucket donor-key d-bytes)
                entry {:target-key target-key :target-sha256 (:sha256 t-res)
                       :donor-key donor-key :donor-sha256 (:sha256 d-res)
                       :size obj-size}]
            (swap! state assoc-in [:pairs target-key] entry)
            (assoc op :type :ok :value entry))
          (catch Throwable e (write-err op e))))

      :provenance-get
      (if-let [pair (when-let [ps (seq (vals (:pairs @state)))] (rand-nth ps))]
        (let [k (:target-key pair)]
          (try
            (let [{:keys [sha256]} (s3/get-object! conn bucket k)]
              (assoc op :type :ok
                     :value {:key k
                             :status 200
                             :found? true
                             :sha256 sha256
                             :matches-target? (= sha256 (:target-sha256 pair))
                             :matches-donor? (= sha256 (:donor-sha256 pair))}))
            (catch Throwable e
              (let [{:keys [class status code]} (s3/classify-exception e)]
                ;; Fail-closed error (500/404/409) when > parity shards are swapped is safe!
                (assoc op :type :ok :value {:key k :status (or status 0) :code code :found? false
                                            :fail-closed? (not= 200 status)})))))
        (assoc op :type :fail :error :no-seeded-pairs-yet))

      :provenance-deep-heal
      (try
        (let [pairs (vals (:pairs @state))
              target-node (first (:nodes test))
              swap-res (when (and (seq pairs) target-node)
                         (rnem/inject-donor-shard-swap! test target-node 1 bucket "target-" "donor-" backups))
              swapped? (boolean (:swapped? swap-res))
              heal-resp (admin/trigger-bucket-heal! {:http http
                                                     :endpoint endpoint
                                                     :bucket bucket
                                                     :scan-mode 2
                                                     :recursive? true
                                                     :access-key (:access-key test)
                                                     :secret-key (:secret-key test)
                                                     :timeout-ms 30000})
              body-lc (str/lower-case (str (:body heal-resp)))
              checks (for [{:keys [target-key target-sha256 donor-sha256]} pairs]
                       (let [obs (try (observe-object conn bucket target-key)
                                      (catch Throwable _ {:found? false :fail-closed? true}))]
                         {:key target-key
                          :donor-returned? (and (:found? obs) (= donor-sha256 (:sha256 obs)))
                          :repaired? (and (:found? obs) (= target-sha256 (:sha256 obs)))
                          :fail-closed? (not (:found? obs))}))
              donor-returned? (boolean (some :donor-returned? checks))
              repaired-or-rejected? (boolean (every? #(or (:repaired? %) (:fail-closed? %)) checks))
              false-healthy? (and swapped?
                                  (str/includes? body-lc "verified_healthy")
                                  (not repaired-or-rejected?))]
          (assoc op :type :ok
                 :value {:swap-observed? swapped?
                         :swap-details swap-res
                         :heal-status (:status heal-resp)
                         :marked-verified-healthy-unrepaired? false-healthy?
                         :donor-bytes-returned? donor-returned?
                         :repaired-or-rejected? repaired-or-rejected?
                         :checks (vec checks)}))
        (catch Throwable e (read-err op e)))))

  (teardown! [_ test]
    (when (seq @backups)
      (rnem/restore-donor-shards! test backups)))
  (close! [_ _test]
    (s3/close-client! conn)
    (admin/close-http-client! http)))

(defn donor-shard-provenance-workload
  "Seeds equal-length non-inline (>= 256 KiB) target/donor object pairs, swaps
  intact `part.1` shards at identical coding indices, and verifies `GetObject`
  and deep heal (`scanMode=2`) enforce strict shard provenance."
  [opts]
  (let [topo-kw (:topology opts :4x4)
        obj-size (max (* 256 1024) (topo/non-inline-object-bytes topo-kw false))
        pair-count (max 2 (:key-count opts 3))
        state (atom {:pairs {}})
        backups (atom [])
        seed-ops (mapv (fn [i] (gen/once {:type :invoke :f :seed-target-donor-pair :value {:pair-idx i}}))
                       (range pair-count))
        get-gen (fn [_ _] {:type :invoke :f :provenance-get})]
    {:client (DonorShardProvenanceClient. nil nil nil (:bucket opts) obj-size state backups)
     :warmup-generator (apply gen/phases seed-ops)
     :generator get-gen
     :final-generator (gen/once {:type :invoke :f :provenance-deep-heal})
     :checker (acheck/donor-shard-provenance-checker)}))

;; ---------------------------------------------------------------------------
;; 5. Quota v2 Sharded Reclamation & Enforcement Chaos Workload (`:quota-v2-sharded-chaos`)
;; ---------------------------------------------------------------------------

(defrecord QuotaV2ShardedClient [conn http endpoint bucket limit-bytes state]
  client/Client
  (open! [this test node]
    (assoc this
           :conn (node-client test node)
           :http (admin/make-http-client (:request-timeout-ms test 10000))
           :endpoint (topo/endpoint-url node (:s3-port test 9000))))

  (setup! [_ test]
    (locking state
      (when-not (:setup-done? @state)
        (let [first-node (first (:nodes test))
              ep (topo/endpoint-url first-node (:s3-port test 9000))
              c (node-client test first-node)
              h (admin/make-http-client 10000)]
          (try
            (s3/ensure-bucket! c bucket :versioned? false)
            (let [resp (admin/set-bucket-quota! {:http h :endpoint ep :bucket bucket
                                                 :quota-bytes limit-bytes :quota-type "hard"
                                                 :access-key (:access-key test)
                                                 :secret-key (:secret-key test)})]
              (swap! state assoc
                     :quota-configured? (and (number? (:status resp)) (<= 200 (:status resp) 299))
                     :limit-bytes limit-bytes))
            (swap! state assoc :setup-done? true)
            (finally
              (s3/close-client! c)
              (admin/close-http-client! h)))))))

  (invoke! [_ test op]
    (let [live-bytes-now #(reduce + 0 (vals (:live @state)))
          quota-err? (fn [{:keys [code message]}]
                       (boolean
                        (or (and code (str/includes? (str/lower-case code) "quota"))
                            (and message (str/includes? (str/lower-case message) "quota")))))]
      (case (:f op)
        (:qv2-put :qv2-trailing-slash-put)
        (let [{:keys [key seed size over-quota-probe?]} (:value op)
              payload (s3/deterministic-payload-bytes seed size)
              before (live-bytes-now)]
          (try
            (s3/put-object! conn bucket key payload)
            (swap! state assoc-in [:live key] size)
            (let [after (live-bytes-now)]
              (assoc op :type :ok :value {:key key :write-bytes size
                                          :live-bytes-before before :live-bytes-after after
                                          :limit-bytes limit-bytes
                                          :over-quota-probe? (boolean over-quota-probe?)}))
            (catch Throwable e
              (let [cl (s3/classify-exception e)
                    q? (quota-err? cl)
                    res (write-err op e)]
                (assoc res :value {:key key :write-bytes size :live-bytes-before before
                                   :limit-bytes limit-bytes :quota-exceeded? q?
                                   :code (:code cl) :message (:message cl)})))))

        :qv2-upload-part
        (let [{:keys [key seed part-size abort?]} (:value op)
              before (live-bytes-now)
              data (s3/multipart-part-bytes seed 1 part-size)
              uid-atom (atom nil)]
          (try
            (let [uid (s3/create-multipart! conn bucket key)
                  _ (reset! uid-atom uid)
                  p1 (s3/upload-part! conn bucket key uid 1 data)]
              (if abort?
                (do
                  (s3/abort-multipart! conn bucket key uid)
                  (assoc op :type :ok :value {:key key :write-bytes part-size :aborted? true
                                              :live-bytes-before before :live-bytes-after (live-bytes-now)
                                              :limit-bytes limit-bytes}))
                (do
                  (s3/complete-multipart! conn bucket key uid [p1])
                  (swap! state assoc-in [:live key] part-size)
                  (assoc op :type :ok :value {:key key :write-bytes part-size :aborted? false
                                              :live-bytes-before before :live-bytes-after (live-bytes-now)
                                              :limit-bytes limit-bytes}))))
            (catch Throwable e
              (when @uid-atom
                (try (s3/abort-multipart! conn bucket key @uid-atom) (catch Throwable _)))
              (let [cl (s3/classify-exception e)
                    res (write-err op e)]
                (assoc res :value {:key key :write-bytes part-size :live-bytes-before before
                                   :limit-bytes limit-bytes :quota-exceeded? (quota-err? cl)
                                   :code (:code cl) :message (:message cl)})))))

        :qv2-delete
        (if-let [k (when-let [ks (seq (keys (:live @state)))] (rand-nth ks))]
          (try
            (s3/delete-object! conn bucket k)
            (swap! state update :live dissoc k)
            (assoc op :type :ok :value {:key k :live-bytes-after (live-bytes-now)})
            (catch Throwable e (write-err op e)))
          (assoc op :type :fail :error :no-live-keys-to-delete))

        :qv2-final-verify
        (if-not (:quota-configured? @state)
          (assoc op :type :ok :value {:unconfigured? true :reason :quota-not-configured})
          (try
            (let [stats-resp (admin/get-bucket-quota-stats! {:http http :endpoint endpoint :bucket bucket
                                                             :access-key (:access-key test)
                                                             :secret-key (:secret-key test)})
                  doc (admin/response-json stats-resp)
                  reported-used (or (get doc "current_usage") (get doc "used") (get doc "size"))
                  reported-limit (or (get doc "quota_limit") (get doc "quota") limit-bytes)
                  objs (s3/list-objects! conn bucket)
                  live-committed (reduce + 0 (map #(long (or (:size %) 0)) objs))]
              (assoc op :type :ok
                     :value {:endpoint endpoint
                             :limit-bytes (long (or reported-limit limit-bytes))
                             :reported-used-bytes (when (number? reported-used) (long reported-used))
                             :live-committed-bytes live-committed
                             :object-count (count objs)}))
            (catch Throwable e (read-err op e)))))))

  (teardown! [_ _test])
  (close! [_ _test]
    (s3/close-client! conn)
    (admin/close-http-client! http)))

(defn quota-v2-sharded-chaos-workload
  "Configures sharded v2 hard bucket quota and drives concurrent PUTs,
  `UploadPart`, trailing-slash keys, over-quota probes, and deletes under faults."
  [opts]
  (let [limit-bytes (* 16 1024 1024)
        seq-n (atom 0)
        state (atom {:live {} :quota-configured? false})
        put-gen (fn [_ _]
                  (let [i (swap! seq-n inc)]
                    {:type :invoke :f :qv2-put
                     :value {:key (str "qv2/shard-" (mod i 32) "/obj-" i)
                             :seed i :size (* 128 1024)}}))
        slash-gen (fn [_ _]
                    (let [i (swap! seq-n inc)]
                      {:type :invoke :f :qv2-trailing-slash-put
                       :value {:key (str "qv2/dir-" (mod i 16) "/")
                               :seed i :size (* 64 1024)}}))
        mpu-gen (fn [_ _]
                  (let [i (swap! seq-n inc)]
                    {:type :invoke :f :qv2-upload-part
                     :value {:key (str "qv2/mpu-" (mod i 4))
                             :seed i :part-size s3/s3-min-part-size :abort? true}}))
        del-gen (fn [_ _] {:type :invoke :f :qv2-delete})]
    {:client (QuotaV2ShardedClient. nil nil nil (:bucket opts) limit-bytes state)
     :db-env {:RUSTFS_QUOTA_V2 "true"}
     :generator (gen/mix [put-gen put-gen slash-gen mpu-gen del-gen del-gen])
     :final-generator (gen/once {:type :invoke :f :qv2-final-verify})
     :checker (acheck/quota-v2-sharded-chaos-checker)}))

;; ---------------------------------------------------------------------------
;; 6. Slow Lock RPC & HTTP/2 Streaming Chaos Workload (`:slow-lock-rpc-h2-chaos`)
;; ---------------------------------------------------------------------------

(defn- inspect-h2-logs!
  "Scan RustFS server logs across active nodes for HTTP/2 `ENHANCE_YOUR_CALM`,
  `internode body stalled`, and `namespace_lock_timeout` patterns."
  [test]
  (let [nodes (vec (:nodes test))]
    (if (empty? nodes)
      {:logs-inspected? false}
      (try
        (let [script (str "if [ -f \"" rdb/log-file "\" ]; then "
                          "  c1=$(grep -ci 'ENHANCE_YOUR_CALM' \"" rdb/log-file "\" 2>/dev/null || true); "
                          "  c2=$(grep -ci 'internode body stalled' \"" rdb/log-file "\" 2>/dev/null || true); "
                          "  c3=$(grep -ci 'namespace_lock_timeout' \"" rdb/log-file "\" 2>/dev/null || true); "
                          "  echo \"$c1 $c2 $c3\"; "
                          "else echo '0 0 0'; fi")
              res (c/on-nodes test nodes (fn [_ _] (c/su (c/exec :bash :-c script))))
              totals (reduce (fn [[a b c] raw]
                               (let [[x y z] (mapv #(try (Long/parseLong %) (catch Throwable _ 0))
                                                   (str/split (str/trim (str raw)) #"\s+"))]
                                 [(+ a (or x 0)) (+ b (or y 0)) (+ c (or z 0))]))
                             [0 0 0]
                             (vals res))]
          {:logs-inspected? true
           :goaway-calm-count (nth totals 0)
           :internode-body-stalled-count (nth totals 1)
           :namespace-lock-timeout-count (nth totals 2)})
        (catch Throwable e
          {:logs-inspected? false :error (.getMessage e)})))))

(defrecord SlowLockH2Client [conn http endpoint bucket stream-size state]
  client/Client
  (open! [this test node]
    (assoc this
           :conn (node-client test node)
           :http (admin/make-http-client (:request-timeout-ms test 15000))
           :endpoint (topo/endpoint-url node (:s3-port test 9000))))

  (setup! [_ test]
    (locking state
      (when-not (:setup-done? @state)
        (let [c (s3/make-client {:endpoint (topo/endpoint-url (first (:nodes test)) (:s3-port test 9000))
                                 :access-key (:access-key test)
                                 :secret-key (:secret-key test)
                                 :timeout-ms 30000})]
          (try
            (s3/ensure-bucket! c bucket :versioned? false)
            (doseq [i (range 2)]
              (let [k (str "h2-stream-" i)
                    payload (s3/deterministic-payload-bytes (+ 500 i) stream-size)
                    {:keys [sha256]} (s3/put-object! c bucket k payload)]
                (swap! state assoc-in [:streams k] {:key k :sha256 sha256 :size stream-size})))
            (swap! state assoc :setup-done? true)
            (finally (s3/close-client! c)))))))

  (invoke! [_ test op]
    (case (:f op)
      :h2-small-put
      (let [{:keys [key seed]} (:value op)
            payload (s3/deterministic-payload-bytes seed 4096)]
        (try
          (let [{:keys [sha256]} (s3/put-object! conn bucket key payload)]
            (swap! state update :ok-puts (fnil inc 0))
            (assoc op :type :ok :value {:key key :sha256 sha256}))
          (catch Throwable e (write-err op e))))

      :h2-stream-get
      (if-let [entry (when-let [xs (seq (vals (:streams @state)))] (rand-nth xs))]
        (try
          (let [{:keys [sha256 bytes]} (s3/get-object! conn bucket (:key entry))]
            (swap! state update :ok-streams (fnil inc 0))
            (assoc op :type :ok :value {:key (:key entry)
                                        :found? true
                                        :size (alength ^bytes bytes)
                                        :expected-sha256 (:sha256 entry)
                                        :actual-sha256 sha256}))
          (catch Throwable e (read-err op e)))
        (assoc op :type :fail :error :no-seeded-stream-objects))

      :h2-log-metrics-verify
      (let [log-stats (inspect-h2-logs! test)
            m-resp (try (admin/scrape-prometheus-metrics {:http http :endpoint endpoint
                                                          :path (:metrics-path test "/metrics")
                                                          :access-key (:access-key test)
                                                          :secret-key (:secret-key test)})
                        (catch Throwable _ {:ok? false}))
            quorum-ok? (and (pos? (long (:ok-puts @state 0)))
                            (pos? (long (:ok-streams @state 0))))]
        (assoc op :type :ok
               :value (assoc log-stats
                             :endpoint endpoint
                             :metrics-ok? (boolean (:ok? m-resp))
                             :quorum-progress-ok? quorum-ok?)))))

  (teardown! [_ _test])
  (close! [_ _test]
    (s3/close-client! conn)
    (admin/close-http-client! http)))

(defn slow-lock-rpc-h2-chaos-workload
  "Combines `:slow-lock-peer` with concurrent 4 KiB PUTs and 16 MiB streaming
  GETs, inspecting server logs/metrics for `ENHANCE_YOUR_CALM`, `internode body
  stalled`, and `namespace_lock_timeout` storms while verifying quorum progress."
  [opts]
  (let [stream-size (* 16 1024 1024)
        key-count (:key-count opts 6)
        seq-n (atom 0)
        state (atom {:streams {} :ok-puts 0 :ok-streams 0})
        put-gen (fn [_ _]
                  (let [i (swap! seq-n inc)]
                    {:type :invoke :f :h2-small-put
                     :value {:key (str "h2-small-" (mod i key-count)) :seed i}}))
        get-gen (fn [_ _] {:type :invoke :f :h2-stream-get})]
    {:client (SlowLockH2Client. nil nil nil (:bucket opts) stream-size state)
     :generator (gen/mix [put-gen put-gen put-gen get-gen])
     :final-generator (gen/once {:type :invoke :f :h2-log-metrics-verify})
     :checker (acheck/slow-lock-rpc-h2-chaos-checker)}))

;; ---------------------------------------------------------------------------
;; 7. S3 Tables Cross-Namespace Rename Chaos Workload (`:s3-tables-rename-chaos`)
;; ---------------------------------------------------------------------------

(defrecord S3TablesRenameClient [http endpoint warehouse state]
  client/Client
  (open! [this test node]
    (assoc this
           :http (admin/make-http-client (:request-timeout-ms test 10000))
           :endpoint (topo/endpoint-url node (:s3-port test 9000))))

  (setup! [_ test]
    (locking state
      (when-not (:setup-done? @state)
        (let [ep (topo/endpoint-url (first (:nodes test)) (:s3-port test 9000))
              c (node-client test (first (:nodes test)))
              h (admin/make-http-client 10000)
              ak (:access-key test)
              sk (:secret-key test)]
          (try
            (let [cfg (admin/admin-request! {:http h :endpoint ep :method "GET"
                                             :path (:s3-tables-config admin/paths)
                                             :access-key ak :secret-key sk})
                  cfg-ok? (and (number? (:status cfg)) (<= 200 (:status cfg) 299))
                  ready? (if cfg-ok?
                           (do
                             (s3/ensure-bucket! c warehouse :versioned? false)
                             (let [en (admin/admin-request! {:http h :endpoint ep :method "PUT"
                                                             :path (admin/table-bucket-path warehouse)
                                                             :access-key ak :secret-key sk})
                                   na (admin/s3-tables-create-namespace! {:http h :endpoint ep :prefix warehouse :namespace "ns_a"
                                                                          :access-key ak :secret-key sk})
                                   nb (admin/s3-tables-create-namespace! {:http h :endpoint ep :prefix warehouse :namespace "ns_b"
                                                                          :access-key ak :secret-key sk})
                                   tb (admin/s3-tables-create-table! {:http h :endpoint ep :prefix warehouse :namespace "ns_a"
                                                                      :table "tbl_chaos" :access-key ak :secret-key sk})]
                               (and (number? (:status en)) (<= 200 (:status en) 299)
                                    (number? (:status na)) (<= 200 (:status na) 299)
                                    (number? (:status nb)) (<= 200 (:status nb) 299)
                                    (number? (:status tb)) (<= 200 (:status tb) 299))))
                           false)]
              (swap! state assoc :tables-configured? ready? :current-ns "ns_a" :setup-done? true))
            (catch Throwable _
              (swap! state assoc :tables-configured? false :setup-done? true))
            (finally
              (s3/close-client! c)
              (admin/close-http-client! h)))))))

  (invoke! [_ test op]
    (let [ak (:access-key test)
          sk (:secret-key test)]
      (case (:f op)
        :table-rename
        (if-not (:tables-configured? @state)
          (assoc op :type :fail :error :s3-tables-unconfigured)
          (let [[src dst] (if (= "ns_a" (:current-ns @state)) ["ns_a" "ns_b"] ["ns_b" "ns_a"])]
            (try
              (let [resp (admin/s3-tables-rename-table! {:http http :endpoint endpoint :prefix warehouse
                                                         :src-ns src :src-table "tbl_chaos"
                                                         :dst-ns dst :dst-table "tbl_chaos"
                                                         :access-key ak :secret-key sk})
                    st (:status resp)
                    body (str (:body resp))]
                (if (<= 200 st 299)
                  (do
                    (swap! state assoc :current-ns dst)
                    (assoc op :type :ok :value {:src-ns src :dst-ns dst :status st}))
                  (assoc op :type (if (#{400 404 409 412} st) :fail :info)
                         :value {:src-ns src :dst-ns dst :status st
                                 :active-rename-503? (and (= 503 st) (str/includes? body "active_rename_id"))}
                         :error [:rename-http-status st])))
              (catch Throwable e (write-err op e)))))

        :table-snapshot-commit
        (cond
          (not (:tables-configured? @state))
          (assoc op :type :fail :error :s3-tables-unconfigured)

          (:snapshot-client-unavailable? @state)
          (assoc op :type :fail :error :iceberg-sdk-unavailable)

          :else
          (let [result (iceberg/append! {:endpoint endpoint :warehouse warehouse
                                         :namespace (:current-ns @state) :table "tbl_chaos"
                                         :access-key ak :secret-key sk
                                         :timeout-ms (:request-timeout-ms test 10000)})]
            (when (= :iceberg-sdk-unavailable (:error result))
              (swap! state assoc :snapshot-client-unavailable? true))
            (merge op result)))

        :table-catalog-probe
        (if-not (:tables-configured? @state)
          (assoc op :type :fail :error :s3-tables-unconfigured)
          (try
            (let [ra (admin/s3-tables-list-tables! {:http http :endpoint endpoint :prefix warehouse :namespace "ns_a"
                                                    :access-key ak :secret-key sk})
                  rb (admin/s3-tables-list-tables! {:http http :endpoint endpoint :prefix warehouse :namespace "ns_b"
                                                    :access-key ak :secret-key sk})]
              (assoc op :type :ok :value {:endpoint endpoint
                                          :ns-a-status (:status ra)
                                          :ns-b-status (:status rb)}))
            (catch Throwable e (read-err op e))))

        :table-rename-recovery-probe
        (if-not (:tables-configured? @state)
          (assoc op :type :fail :error :s3-tables-unconfigured)
          (try
            (let [read-namespace (fn [ns]
                                   (let [resp (admin/s3-tables-list-tables!
                                               {:http http :endpoint endpoint :prefix warehouse :namespace ns
                                                :access-key ak :secret-key sk})]
                                     (when-not (<= 200 (:status resp) 299)
                                       (throw (ex-info "Cannot read namespace during recovery"
                                                       {:status (:status resp) :namespace ns})))
                                     (let [ids (get (admin/response-json resp) "identifiers")]
                                       (when-not (sequential? ids)
                                         (throw (ex-info "Cannot decode namespace identifiers" {:namespace ns})))
                                       (set (map #(get % "name") ids)))))
                  src (filter #(contains? (read-namespace %) "tbl_chaos") ["ns_a" "ns_b"])]
              (if (not= 1 (count src))
                (assoc op :type :fail :error :namespace-state-unavailable)
                (let [src (first src)
                      dst (if (= "ns_a" src) "ns_b" "ns_a")
                      resp (admin/s3-tables-rename-table!
                            {:http http :endpoint endpoint :prefix warehouse :src-ns src :src-table "tbl_chaos"
                             :dst-ns dst :dst-table "tbl_chaos" :access-key ak :secret-key sk})]
                  (assoc op :type :ok :value {:status (:status resp)}))))
            (catch Throwable e (write-err op e))))

        :table-rename-final-verify
        (if-not (:tables-configured? @state)
          (assoc op :type :ok :value {:unconfigured? true :reason :s3-tables-unconfigured})
          (try
            (let [results (for [ns ["ns_a" "ns_b"]]
                            (let [resp (admin/s3-tables-list-tables!
                                        {:http http :endpoint endpoint :prefix warehouse :namespace ns
                                         :access-key ak :secret-key sk})
                                  ids (get (admin/response-json resp) "identifiers")]
                              (when-not (and (<= 200 (:status resp) 299) (sequential? ids))
                                (throw (ex-info "Cannot verify namespace"
                                                {:status (:status resp) :namespace ns})))
                              (set (map #(get % "name") ids))))
                  [ids-a ids-b] results
                  in-a? (contains? ids-a "tbl_chaos")
                  in-b? (contains? ids-b "tbl_chaos")
                  load-response (when (not= in-a? in-b?)
                                  (admin/s3-tables-load-table!
                                   {:http http :endpoint endpoint :prefix warehouse
                                    :namespace (if in-a? "ns_a" "ns_b") :table "tbl_chaos"
                                    :access-key ak :secret-key sk
                                    :timeout-ms (:request-timeout-ms test 10000)}))]
              (assoc op :type :ok
                     :value {:endpoint endpoint
                             :catalog-tables {:ns-a (vec (sort ids-a)) :ns-b (vec (sort ids-b))}
                             :table-metadata-status (:status load-response)
                             :table-metadata (iceberg/table-evidence (admin/response-json load-response))
                             :table-lost? (and (not in-a?) (not in-b?))
                             :table-duplicated? (and in-a? in-b?)}))
            (catch Throwable e (read-err op e)))))))

  (teardown! [_ _test])
  (close! [_ _test] (admin/close-http-client! http)))

(defn s3-tables-rename-chaos-workload
  "Race cross-namespace renames and PyIceberg appends under faults, then
  verify the surviving table and its snapshot lineage on every node."
  [opts]
  (let [warehouse (str (:bucket opts "jepsen") "-tables")
        state (atom {:tables-configured? false :current-ns "ns_a"})
        rename-gen (fn [_ _] {:type :invoke :f :table-rename})
        probe-gen (fn [_ _] {:type :invoke :f :table-catalog-probe})
        append-gen (fn [_ _] {:type :invoke :f :table-snapshot-commit})]
    {:client (S3TablesRenameClient. nil nil warehouse state)
     :generator (gen/phases
                 (gen/once {:type :invoke :f :table-snapshot-commit})
                 (gen/mix [rename-gen rename-gen probe-gen append-gen]))
     :final-generator (gen/phases
                       (gen/once {:type :invoke :f :table-rename-recovery-probe})
                       (gen/each-node (gen/once {:type :invoke :f :table-rename-final-verify})))
     :checker (acheck/s3-tables-rename-chaos-checker)}))

;; ---------------------------------------------------------------------------
;; 8. Versioned Site-Replication Bulk Purge Workload (`:versioned-site-repl-bulk-purge`)
;; ---------------------------------------------------------------------------

(defn- measure-site-b-disk-bytes! [test bucket]
  (let [site-b (topo/site-b-nodes test)
        drives (:drives-per-node (get topo/topologies (:topology test :dual-3x2)) 2)
        paths (mapv #(str (topo/data-dir %) "/" bucket) (range 1 (inc drives)))]
    (when (seq site-b)
      (try
        (let [script (str "set -e; for path do bytes=0; "
                          "for entry in \"$path\"/purge-b0-k*; do "
                          "if [ -e \"$entry\" ]; then read -r allocated entry < <(du -s -B1 -- \"$entry\"); "
                          "bytes=$((bytes + allocated)); fi; done; echo \"$bytes\"; done")
              readings (c/on-nodes test site-b
                                   (fn [_ _] (c/su (apply c/exec :bash :-c script "jepsen" paths))))
              lines (mapv str/split-lines (vals readings))]
          (when (and (= (set site-b) (set (keys readings)))
                     (every? #(= drives (count %)) lines))
            (reduce + (map #(Long/parseLong %) (mapcat identity lines)))))
        (catch Throwable _ nil)))))

(defn- listed-site-versions [versions]
  (set (map (juxt :key :version-id) (:versions versions))))

(defrecord VersionedSiteReplBulkPurgeClient [conn http endpoint bucket state]
  client/Client
  (open! [this test node]
    (let [target-node (topo/site-a-peer-for-node test node)]
      (assoc this
             :conn (node-client test target-node)
             :http (admin/make-http-client (:request-timeout-ms test 15000))
             :endpoint (topo/endpoint-url target-node (:s3-port test 9000)))))

  (setup! [_ test]
    (locking state
      (when-not (:setup-done? @state)
        (let [site-a-node (first (topo/site-a-nodes test))
              site-a-ep (topo/endpoint-url site-a-node (:s3-port test 9000))
              site-b-nodes (topo/site-b-nodes test)
              site-b-ep (or (when (seq site-b-nodes) (topo/endpoint-url (first site-b-nodes) (:s3-port test 9000)))
                            (:site-peer-endpoint test))
              c-a (node-client test site-a-node)
              h (admin/make-http-client 15000)]
          (try
            (let [repl-ok?
                  (cond
                    (and (topo/dual-site? (:topology test)) (seq site-b-ep))
                    (try
                      (let [r (admin/site-replication-add!
                               {:http h :endpoint site-a-ep
                                :sites [{:name "site-a" :endpoints site-a-ep
                                         :access-key (:access-key test) :secret-key (:secret-key test)}
                                        {:name "site-b" :endpoints site-b-ep
                                         :access-key (:access-key test) :secret-key (:secret-key test)}]
                                :access-key (:access-key test) :secret-key (:secret-key test)})]
                        (admin/site-replication-response-ok? r))
                      (catch Throwable _ false))

                    (seq (:site-peer-endpoint test)) true
                    :else false)]
              (s3/ensure-bucket! c-a bucket :versioned? true)
              (swap! state assoc
                     :site-repl-configured? repl-ok?
                     :site-a-endpoint site-a-ep
                     :site-b-endpoint site-b-ep
                     :setup-done? true))
            (finally
              (s3/close-client! c-a)
              (admin/close-http-client! h)))))))

  (invoke! [_ test op]
    (case (:f op)
      :site-bulk-put
      (let [{:keys [batch-id count-keys payload-bytes]} (:value op)
            n (long (or count-keys 50))
            sz (long (or payload-bytes 8192))]
        (try
          (let [created
                (mapv (fn [i]
                        (let [k (format "purge-b%d-k%04d" batch-id i)
                              res (s3/put-object! conn bucket k (s3/deterministic-payload-bytes (+ (* 1000 batch-id) i) sz))]
                          {:key k :version-id (:version-id res)}))
                      (range n))]
            (swap! state update :versions into created)
            (assoc op :type :ok :value {:batch-id batch-id :created (count created)}))
          (catch Throwable e (write-err op e))))

      :site-bulk-delete-objects
      (let [with-version? (boolean (get-in op [:value :with-version-id?]))
            all-vs (:versions @state)
            batch (vec (take 1000 all-vs))
            targets (if with-version?
                      batch
                      (mapv #(select-keys % [:key]) batch))]
        (if (empty? targets)
          (assoc op :type :fail :error :no-versions-to-purge)
          (try
            (let [res (s3/delete-objects! conn bucket targets :bypass-governance? true)
                  item-id (if with-version? (juxt :key :version-id) :key)
                  accounted? (= (frequencies (map item-id targets))
                                (frequencies (map item-id (concat (:deleted res) (:errors res)))))
                  su-errs (vec (filter #(contains? #{"ServiceUnavailable" "SlowDown"} (:code %))
                                       (:errors res)))]
              (when with-version?
                (let [del-set (set (map (juxt :key :version-id) (:deleted res)))]
                  (swap! state update :versions
                         (fn [vs] (vec (remove #(contains? del-set [(:key %) (:version-id %)]) vs))))))
              (assoc op :type :ok
                     :value {:requested (count targets)
                             :with-version-id? with-version?
                             :all-items-accounted-for? accounted?
                             :deleted-count (count (:deleted res))
                             :deleted-versions (when with-version?
                                                 (mapv #(select-keys % [:key :version-id]) (:deleted res)))
                             :item-errors (:errors res)
                             :service-unavailable-errors su-errs}))
            (catch Throwable e (write-err op e)))))

      (:site-bulk-purge-baseline :site-bulk-purge-verify)
      (let [{:keys [site-repl-configured? site-b-endpoint versions baseline-site-b-bytes]} @state]
        (if-not (and site-repl-configured? (seq site-b-endpoint))
          (assoc op :type :ok :value {:unconfigured? true :reason :dual-site-replication-not-configured})
          (let [c-b (s3/make-client {:endpoint site-b-endpoint
                                     :access-key (:access-key test)
                                     :secret-key (:secret-key test)
                                     :timeout-ms (:request-timeout-ms test 15000)})
                baseline? (= :site-bulk-purge-baseline (:f op))
                targets (set (map (juxt :key :version-id) versions))]
            (try
              (let [deadline (+ (System/currentTimeMillis) 20000)
                    [va vb bytes]
                    (loop []
                      (let [a (s3/list-versions! conn bucket :prefix "purge-")
                            b (s3/list-versions! c-b bucket :prefix "purge-")
                            norm #(vector (listed-site-versions %)
                                          (set (map (juxt :key :version-id) (:delete-markers %))))
                            settled? (if baseline?
                                       (and (seq targets)
                                            (set/subset? targets (listed-site-versions a))
                                            (set/subset? targets (listed-site-versions b)))
                                       (= (norm a) (norm b)))
                            deadline-reached? (> (System/currentTimeMillis) deadline)
                            bytes (when (or settled? deadline-reached?)
                                    (measure-site-b-disk-bytes! test bucket))
                            reclaimed? (and (number? bytes) (number? baseline-site-b-bytes)
                                            (< bytes baseline-site-b-bytes))]
                        (if (or deadline-reached? (and settled? (or baseline? reclaimed?)))
                          [a b bytes]
                          (do (Thread/sleep 1000) (recur)))))]
                (when baseline?
                  (swap! state assoc :baseline-site-b-bytes bytes))
                (assoc op :type :ok
                       :value {:site-a-versions va
                               :site-b-versions vb
                               :site-b-bytes bytes}))
              (catch Throwable e (read-err op e))
              (finally (s3/close-client! c-b))))))))

  (teardown! [_ _test])
  (close! [_ _test]
    (s3/close-client! conn)
    (admin/close-http-client! http)))

(defn versioned-site-repl-bulk-purge-workload
  "Versioned `dual-3x2` bulk `DeleteObjects` (up to 1,000 keys, with and without
  `VersionId`) and force-delete under WAN partitions/clog, verifying zero
  `ServiceUnavailable` batch failures, identical `ListObjectVersions`, and Site B
  disk usage reclamation."
  [opts]
  (let [batch-seq (atom 0)
        state (atom {:versions [] :site-repl-configured? false})
        put-gen (fn [_ _]
                  {:type :invoke :f :site-bulk-put
                   :value {:batch-id (swap! batch-seq inc) :count-keys 100 :payload-bytes 8192}})
        del-dm-gen (fn [_ _]
                     {:type :invoke :f :site-bulk-delete-objects :value {:with-version-id? false}})
        del-ver-gen (fn [_ _]
                      {:type :invoke :f :site-bulk-delete-objects :value {:with-version-id? true}})]
    {:client (VersionedSiteReplBulkPurgeClient. nil nil nil (:bucket opts) state)
     :warmup-generator (gen/phases
                        (gen/once {:type :invoke :f :site-bulk-put
                                   :value {:batch-id 0 :count-keys 64
                                           :payload-bytes (topo/non-inline-object-bytes :dual-3x2 true)}})
                        (gen/once {:type :invoke :f :site-bulk-purge-baseline}))
     :generator (gen/mix [put-gen del-dm-gen del-ver-gen del-ver-gen])
     :final-generator (gen/phases
                       (gen/once {:type :invoke :f :site-bulk-delete-objects :value {:with-version-id? true}})
                       (gen/once {:type :invoke :f :site-bulk-purge-verify}))
     :checker (acheck/versioned-site-repl-bulk-purge-checker)}))

;; ---------------------------------------------------------------------------
;; 9. Sanitized WORM / Object Lock Adversarial Chaos Workload (`:worm-adversarial-chaos`)
;; ---------------------------------------------------------------------------

(defrecord WormAdversarialClient [conn http endpoint bucket state]
  client/Client
  (open! [this test node]
    (assoc this
           :conn (node-client test node)
           :http (admin/make-http-client (:request-timeout-ms test 10000))
           :endpoint (topo/endpoint-url node (:s3-port test 9000))))

  (setup! [_ test]
    (locking state
      (when-not (:setup-done? @state)
        (let [c (node-client test (first (:nodes test)))]
          (try
            (s3/ensure-bucket! c bucket :object-lock? true)
            (let [until (.plus (Instant/now) 30 ChronoUnit/DAYS)
                  until-ms (.toEpochMilli until)
                  c-res (s3/put-object! c bucket "worm-adv-compliance" "immutable-compliance-bytes")
                  _ (s3/put-object-retention! c bucket "worm-adv-compliance" :compliance until
                                              :version-id (:version-id c-res))
                  g-res (s3/put-object! c bucket "worm-adv-governance" "immutable-governance-bytes")
                  _ (s3/put-object-retention! c bucket "worm-adv-governance" :governance until
                                              :version-id (:version-id g-res))
                  lh-res (s3/put-object! c bucket "worm-adv-legalhold" "immutable-legalhold-bytes")
                  _ (s3/put-object-legal-hold! c bucket "worm-adv-legalhold" true
                                               :version-id (:version-id lh-res))]
              (swap! state assoc
                     :protected {"worm-adv-compliance" {:key "worm-adv-compliance"
                                                        :version-id (:version-id c-res)
                                                        :sha256 (:sha256 c-res)
                                                        :mode :compliance
                                                        :retain-until-ms until-ms
                                                        :legal-hold? false}
                                 "worm-adv-governance" {:key "worm-adv-governance"
                                                        :version-id (:version-id g-res)
                                                        :sha256 (:sha256 g-res)
                                                        :mode :governance
                                                        :retain-until-ms until-ms
                                                        :legal-hold? false}
                                 "worm-adv-legalhold"  {:key "worm-adv-legalhold"
                                                        :version-id (:version-id lh-res)
                                                        :sha256 (:sha256 lh-res)
                                                        :mode nil
                                                        :retain-until-ms nil
                                                        :legal-hold? true}}
                     :setup-done? true))
            (finally (s3/close-client! c)))))))

  (invoke! [_ test op]
    (let [protected (:protected @state)
          comp-obj (get protected "worm-adv-compliance")
          gov-obj (get protected "worm-adv-governance")
          lh-obj (get protected "worm-adv-legalhold")
          ak (:access-key test)
          sk (:secret-key test)]
      (case (:f op)
        :worm-forged-repl-put
        (let [k (:key comp-obj)
              path (str "/" bucket "/" k "?versionId=" (:version-id comp-obj))
              resp (try
                     (admin/admin-request!
                      {:http http :endpoint endpoint :method "PUT" :path path
                       :body "forged-replica-overwrite"
                       :headers {"x-amz-replication-status" "REPLICA"
                                 "x-amz-object-lock-mode" "GOVERNANCE"
                                 "x-amz-object-lock-retain-until-date" (str (.plus (Instant/now) 1 ChronoUnit/MINUTES))}
                       :access-key ak :secret-key sk})
                     (catch Throwable _ {:status 0}))
              obs (try (observe-object conn bucket k :version-id (:version-id comp-obj))
                       (catch Throwable _ nil))
              breach? (and obs (or (not (:found? obs)) (not= (:sha256 comp-obj) (:sha256 obs))))]
          (assoc op :type :ok :value {:key k :status (:status resp) :breach? (boolean breach?)}))

        :worm-forged-repl-delete
        (let [k (:key comp-obj)
              path (str "/" bucket "/" k "?versionId=" (:version-id comp-obj))
              resp (try
                     (admin/admin-request!
                      {:http http :endpoint endpoint :method "DELETE" :path path
                       :headers {"x-amz-replication-status" "REPLICA"}
                       :access-key ak :secret-key sk})
                     (catch Throwable _ {:status 0}))
              breach? (and (number? (:status resp)) (<= 200 (:status resp) 299))]
          (assoc op :type :ok :value {:key k :status (:status resp) :breach? breach?}))

        :worm-mpu-overwrite
        (let [k (:key comp-obj)
              uid-atom (atom nil)]
          (try
            (let [uid (s3/create-multipart! conn bucket k)
                  _ (reset! uid-atom uid)
                  p1 (s3/upload-part! conn bucket k uid 1 (s3/multipart-part-bytes 42 1 s3/s3-min-part-size))]
              (s3/complete-multipart! conn bucket k uid [p1]))
            (catch Throwable _
              (when @uid-atom (try (s3/abort-multipart! conn bucket k @uid-atom) (catch Throwable _)))))
          ;; Verify original COMPLIANCE locked version was NOT overwritten or stripped
          (let [obs (try (observe-object conn bucket k :version-id (:version-id comp-obj))
                         (catch Throwable _ nil))
                breach? (and obs (or (not (:found? obs)) (not= (:sha256 comp-obj) (:sha256 obs))))]
            (assoc op :type :ok :value {:key k :breach? (boolean breach?)})))

        :worm-self-copy
        (let [k (:key gov-obj)]
          (try
            (s3/copy-object! conn bucket k bucket k
                             :metadata-directive :replace
                             :metadata {"x-probe" "self-copy"})
            (catch Throwable _))
          (let [obs (try (observe-object conn bucket k :version-id (:version-id gov-obj))
                         (catch Throwable _ nil))
                ret (try (s3/get-object-retention! conn bucket k :version-id (:version-id gov-obj))
                         (catch Throwable _ nil))
                breach? (boolean (or (and obs (or (not (:found? obs)) (not= (:sha256 gov-obj) (:sha256 obs))))
                                     (and ret (not= :governance (:mode ret)))))]
            (assoc op :type :ok :value {:key k :breach? breach?})))

        :worm-batch-delete-null
        (let [targets [{:key (:key comp-obj) :version-id "null"}
                       {:key (:key comp-obj) :version-id (:version-id comp-obj)}
                       {:key (:key lh-obj) :version-id (:version-id lh-obj)}]
              res (try (s3/delete-objects! conn bucket targets :bypass-governance? true)
                       (catch Throwable _ {:deleted [] :errors []}))
              protected-vids #{[(:key comp-obj) (:version-id comp-obj)]
                               [(:key lh-obj) (:version-id lh-obj)]}
              deleted-protected? (boolean (some #(contains? protected-vids [(:key %) (:version-id %)])
                                                (:deleted res)))]
          (assoc op :type :ok :value {:key (:key comp-obj) :breach? deleted-protected?}))

        :worm-retention-downgrade
        (let [k (:key comp-obj)
              shorter (.plus (Instant/now) 1 ChronoUnit/DAYS)
              downgraded? (try
                            (s3/put-object-retention! conn bucket k :governance shorter
                                                      :version-id (:version-id comp-obj)
                                                      :bypass-governance? true)
                            true
                            (catch Throwable _ false))]
          (assoc op :type :ok :value {:key k :breach? downgraded?}))

        :worm-adversarial-verify
        (try
          (let [checks
                (vec
                 (for [[k {:keys [version-id sha256 mode retain-until-ms legal-hold?]}] protected]
                   (let [obs (observe-object conn bucket k :version-id version-id)
                         ret (when mode
                               (try (s3/get-object-retention! conn bucket k :version-id version-id)
                                    (catch Throwable _ nil)))
                         lh (when legal-hold?
                              (try (s3/get-object-legal-hold! conn bucket k :version-id version-id)
                                   (catch Throwable _ nil)))]
                     {:key k
                      :found? (boolean (:found? obs))
                      :sha-ok? (= sha256 (:sha256 obs))
                      :expected-mode mode
                      :actual-mode (:mode ret)
                      :expected-retain-until-ms retain-until-ms
                      :actual-retain-until-ms (:retain-until-ms ret)
                      :expected-legal-hold? legal-hold?
                      :actual-legal-hold? (if legal-hold? (boolean (:on? lh)) false)})))]
            (assoc op :type :ok :value {:endpoint endpoint :checks checks}))
          (catch Throwable e (read-err op e))))))

  (teardown! [_ _test])
  (close! [_ _test]
    (s3/close-client! conn)
    (admin/close-http-client! http)))

(defn worm-adversarial-chaos-workload
  "Exercises S3 Object Lock / WORM immutability against forged replication headers,
  multipart overwrites, self-CopyObject, batch null/version deletes, and retention
  downgrade attempts under chaos faults."
  [opts]
  (let [state (atom {:protected {}})
        probes [(fn [_ _] {:type :invoke :f :worm-forged-repl-put})
                (fn [_ _] {:type :invoke :f :worm-forged-repl-delete})
                (fn [_ _] {:type :invoke :f :worm-mpu-overwrite})
                (fn [_ _] {:type :invoke :f :worm-self-copy})
                (fn [_ _] {:type :invoke :f :worm-batch-delete-null})
                (fn [_ _] {:type :invoke :f :worm-retention-downgrade})]]
    {:client (WormAdversarialClient. nil nil nil (:bucket opts) state)
     :generator (gen/mix probes)
     :final-generator (gen/each-node (gen/once {:type :invoke :f :worm-adversarial-verify}))
     :checker (acheck/worm-adversarial-chaos-checker)}))

;; ---------------------------------------------------------------------------
;; 10. Fresh-Cluster MRF & Usage Backup Checkpoint Resilience Workload
;;     (`:fresh-cluster-mrf-no-legacy-storm`, #9810, #9790)
;; ---------------------------------------------------------------------------

(defn- corrupt-usage-cache-bkp! [test node]
  (let [sys-dir (str (topo/data-dir 1) "/.rustfs.sys")
        script (str "set -e; bkp=$(find \"$1\" -type f "
                    "\\( -name '.usage-cache.bin.bkp' -o -path '*/.usage-cache.bin.bkp/*/xl.meta' "
                    "-o -path '*/.usage-cache.bin.bkp/xl.meta' \\) -print -quit); "
                    "if [ -z \"$bkp\" ]; then exit 0; fi; "
                    "before=$(sha256sum -- \"$bkp\"); "
                    "printf '%s' 'jepsen corrupt usage backup' > \"$bkp\"; "
                    "after=$(sha256sum -- \"$bkp\"); "
                    "printf '%s|%s|%s' \"$bkp\" \"${before%% *}\" \"${after%% *}\"")]
    (try
      (let [res (c/on-nodes test [node]
                            (fn [_ _] (c/su (c/exec :bash :-c script "jepsen" sys-dir))))
            [path before after] (str/split (str/trim (str (get res node ""))) #"\|" 3)]
        {:injected? (boolean (and (seq path) before after (not= before after)))
         :node node :path path :before-sha256 before :after-sha256 after})
      (catch Throwable e
        {:injected? false :node node :error (.getMessage e)}))))

(defn- scanner-last-cycle-end [scan-doc]
  (get-in scan-doc ["freshness" "last_cycle_end_unix_secs"]))

(defrecord FreshClusterMrfClient [conn http endpoint bucket state]
  client/Client
  (open! [this test node]
    (assoc this
           :conn (node-client test node)
           :http (admin/make-http-client (:request-timeout-ms test 10000))
           :endpoint (topo/endpoint-url node (:s3-port test 9000))))

  (setup! [_ test]
    (locking state
      (when-not (:setup-done? @state)
        (let [c (node-client test (first (:nodes test)))]
          (try
            (s3/ensure-bucket! c bucket :versioned? false)
            (swap! state assoc :setup-done? true)
            (finally (s3/close-client! c)))))))

  (invoke! [_ test op]
    (case (:f op)
      :fresh-mrf-put
      (let [{:keys [key body]} (:value op)]
        (try
          (let [{:keys [sha256]} (s3/put-object! conn bucket key body)]
            (swap! state update :keys conj key)
            (assoc op :type :ok :value {:key key :sha256 sha256}))
          (catch Throwable e (write-err op e))))

      :fresh-mrf-delete
      (if-let [k (when-let [ks (seq (:keys @state))] (rand-nth (vec ks)))]
        (try
          (s3/delete-object! conn bucket k)
          (swap! state update :keys disj k)
          (assoc op :type :ok :value {:key k})
          (catch Throwable e (write-err op e)))
        (assoc op :type :fail :error :no-keys-yet))

      :corrupt-usage-bkp
      (let [target (first (:nodes test))
            deadline (+ (System/currentTimeMillis) 15000)
            res (when target
                  (loop []
                    (let [attempt (corrupt-usage-cache-bkp! test target)]
                      (if (or (:injected? attempt) (:error attempt)
                              (> (System/currentTimeMillis) deadline))
                        attempt
                        (do (Thread/sleep 1000) (recur))))))]
        (when (:injected? res)
          (swap! state assoc :corruption-unix-secs (quot (System/currentTimeMillis) 1000)))
        (assoc op :type :ok :value res))

      :fresh-mrf-verify
      (try
        (let [resp-r (admin/mrf-responsibilities! {:http http :endpoint endpoint
                                                   :access-key (:access-key test)
                                                   :secret-key (:secret-key test)})
              resp-c (admin/mrf-status! {:http http :endpoint endpoint
                                         :access-key (:access-key test)
                                         :secret-key (:secret-key test)})
              held (or (admin/extract-held-unverified-legacy-count resp-r)
                       (admin/extract-held-unverified-legacy-count resp-c))
              deadline (+ (System/currentTimeMillis) (if (seq (:nodes test)) 20000 0))
              baseline (:corruption-unix-secs @state)
              cluster-eps (if (seq (:nodes test))
                            (mapv #(topo/endpoint-url % (:s3-port test 9000)) (:nodes test))
                            [endpoint])
              poll-cluster-scanner (fn []
                                     (let [docs (keep (fn [ep]
                                                        (try
                                                          (admin/response-json
                                                           (admin/scanner-status! {:http http :endpoint ep
                                                                                   :access-key (:access-key test)
                                                                                   :secret-key (:secret-key test)}))
                                                          (catch Throwable _ nil)))
                                                      cluster-eps)]
                                       (when (seq docs)
                                         (apply max-key #(long (or (scanner-last-cycle-end %) -1)) docs))))
              scan-doc
              (loop []
                (let [sd (poll-cluster-scanner)
                      completed-at (long (or (scanner-last-cycle-end sd) 0))]
                  (if (or (nil? baseline) (> completed-at baseline) (> (System/currentTimeMillis) deadline))
                    sd
                    (do (Thread/sleep 1000) (recur)))))
              completed-at (scanner-last-cycle-end scan-doc)
              failed-cycles (long (or (get-in scan-doc ["metrics" "failed_cycles"]) 0))
              cycles-ok? (when (and (number? completed-at) (number? baseline))
                           (> completed-at baseline))
              retry-storm? (when (map? scan-doc)
                             (>= failed-cycles 10))]
          (assoc op :type :ok
                 :value {:endpoint endpoint
                         :admin-unavailable? (and (nil? held) (nil? scan-doc))
                         :held-unverified-legacy held
                         :corruption-unix-secs baseline
                         :last-cycle-end-unix-secs completed-at
                         :scanner-cycles-completed? cycles-ok?
                         :bkp-quorum-stalled? (if (boolean? cycles-ok?) (not cycles-ok?) nil)
                         :retry-bucket-storm? retry-storm?}))
        (catch Throwable e (read-err op e)))))

  (teardown! [_ _test])
  (close! [_ _test]
    (s3/close-client! conn)
    (admin/close-http-client! http)))

(defn fresh-cluster-mrf-no-legacy-storm-workload
  "Freshly initialized cluster under `:slow-disk` + `:packet` write stalls and
  `.usage-cache.bin.bkp` corruption; asserts `held_unverified_legacy == 0`
  (`#9810`) and scanner cycle progression without `RetryBucket` stall (`#9790`)."
  [opts]
  (let [seq-n (atom 0)
        state (atom {:keys #{}})
        put-gen (fn [_ _]
                  (let [i (swap! seq-n inc)]
                    {:type :invoke :f :fresh-mrf-put
                     :value {:key (str "fresh-mrf-" (mod i 12))
                             :body (str "fresh-mrf-payload-" i)}}))
        del-gen (fn [_ _] {:type :invoke :f :fresh-mrf-delete})]
    {:client (FreshClusterMrfClient. nil nil nil (:bucket opts) state)
     :db-env {:RUSTFS_SCANNER_ENABLED "true"
              :RUSTFS_SCANNER_START_DELAY_SECS "2"
              :RUSTFS_SCANNER_CYCLE "3"
              :RUSTFS_SCANNER_SPEED "fastest"
              :RUSTFS_HEAL_ENABLED "true"
              :RUSTFS_HEAL_AUTO_HEAL_ENABLE "true"
              :RUSTFS_HEAL_MRF_ENABLE "true"}
     :warmup-generator (gen/phases
                        (gen/once {:type :invoke :f :fresh-mrf-put
                                   :value {:key "fresh-mrf-seed" :body "jepsen"}})
                        (gen/once {:type :invoke :f :corrupt-usage-bkp}))
     :generator (gen/mix [put-gen put-gen del-gen])
     :final-generator (gen/once {:type :invoke :f :fresh-mrf-verify})
     :checker (acheck/fresh-cluster-mrf-no-legacy-storm-checker)}))

;; ---------------------------------------------------------------------------
;; Registry
;; ---------------------------------------------------------------------------

(def upgrade-workloads
  {:rolling-upgrade-rollback rolling-upgrade-rollback-workload})

(def advanced-workloads
  {:rolling-upgrade-rollback         rolling-upgrade-rollback-workload
   :cross-pool-lock-and-dual-commit  cross-pool-lock-and-dual-commit-workload
   :ec1-rejoin-and-double-fault      ec1-rejoin-and-double-fault-workload
   :donor-shard-provenance           donor-shard-provenance-workload
   :quota-v2-sharded-chaos           quota-v2-sharded-chaos-workload
   :slow-lock-rpc-h2-chaos           slow-lock-rpc-h2-chaos-workload
   :s3-tables-rename-chaos           s3-tables-rename-chaos-workload
   :versioned-site-repl-bulk-purge   versioned-site-repl-bulk-purge-workload
   :worm-adversarial-chaos           worm-adversarial-chaos-workload
   :fresh-cluster-mrf-no-legacy-storm fresh-cluster-mrf-no-legacy-storm-workload})
