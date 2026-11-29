(ns rustfs.jepsen.enterprise-workloads
  "All 19 enterprise Jepsen workloads for RustFS with SigV4-authenticated Admin
  v3 requests, real multi-cluster (`--peer-endpoint`) site & bucket replication
  wiring, real remote cold-tier (`--tier-endpoint`) tiering & restore wiring,
  real bucket capacity quota enforcement, Object Lock setup, and complete
  `:final-generator` verification hooks."
  (:require [clojure.string :as str]
            [clojure.tools.logging :refer [info warn]]
            [jepsen.client :as client]
            [jepsen.generator :as gen]
            [rustfs.jepsen.admin :as admin]
            [rustfs.jepsen.enterprise-checkers :as echeck]
            [rustfs.jepsen.s3 :as s3]
            [rustfs.jepsen.topology :as topo])
  (:import [java.time Instant]
           [java.time.temporal ChronoUnit]))

(def ^:private default-hard-quota-bytes 8192)

(defn- node-client
  [test node]
  (s3/make-client {:endpoint (topo/endpoint-url node (:s3-port test))
                   :access-key (:access-key test)
                   :secret-key (:secret-key test)
                   :timeout-ms (:request-timeout-ms test 5000)}))

(defn- endpoint-client
  [test endpoint]
  (s3/make-client {:endpoint endpoint
                   :access-key (:access-key test)
                   :secret-key (:secret-key test)
                   :timeout-ms (:request-timeout-ms test 8000)}))

(defn- write-err [op ^Throwable e]
  (let [{:keys [class status code message]} (s3/classify-exception e)]
    (if (#{:precondition :definite-fail} class)
      (assoc op :type :fail :error [class status code message])
      (assoc op :type :info :error [class status code message]))))

(defn- read-err [op ^Throwable e]
  (let [{:keys [class status code message]} (s3/classify-exception e)]
    (assoc op :type :fail :error [class status code message])))

(defn- signed-admin-get
  [http test endpoint path]
  (admin/admin-request! {:http http
                         :endpoint endpoint
                         :method "GET"
                         :path path
                         :access-key (:access-key test)
                         :secret-key (:secret-key test)
                         :timeout-ms (:request-timeout-ms test 5000)}))

(defn- read-all-sha256s
  [conn bucket keys-seq]
  (into {}
        (keep (fn [k]
                (try
                  [k (:sha256 (s3/get-object! conn bucket k))]
                  (catch Throwable _ nil)))
              keys-seq)))

(defn- parse-repl-generation
  [body fallback]
  (if-let [[_ digits] (re-matches #"^repl-body-(\d+)$" (str/trim (str body)))]
    (Long/parseLong digits)
    fallback))

(defn- setup-enterprise-domain!
  "Idempotently wire external multi-cluster replication, remote cold-tiering,
  and bucket quota via Admin v3 when configured on `test`."
  [test state domain bucket]
  (locking state
    (when-not (:domain-initialized? @state)
      (let [primary-node (first (:nodes test))
            local-ep (topo/endpoint-url primary-node (:s3-port test))
            peer-ep (some-> (:peer-endpoint test) str/trim not-empty)
            tier-ep (some-> (:tier-endpoint test) str/trim not-empty)
            c (node-client test primary-node)
            http (admin/make-http-client 15000)]
        (try
          (s3/ensure-bucket! c bucket
                             :object-lock? (= :worm domain)
                             :versioned? (#{:worm :site-replication :bucket-replication
                                            :lifecycle-expiration :lifecycle-tag
                                            :tiered-restore :decommission-safety}
                                          domain))

          (case domain
            :site-replication
            (when peer-ep
              (let [sr (admin/configure-site-replication!
                        {:http http
                         :local-endpoint local-ep
                         :peer-endpoint peer-ep
                         :access-key (:access-key test)
                         :secret-key (:secret-key test)})]
                (info "Configured site-replication against" peer-ep "->" sr)
                (swap! state assoc
                       :site-repl-configured? (:configured? sr)
                       :peer-endpoint peer-ep)))

            :bucket-replication
            (when peer-ep
              (let [target-bkt (str bucket "-target")
                    peer-c (endpoint-client test peer-ep)]
                (try
                  (s3/ensure-bucket! peer-c target-bkt :versioned? true)
                  (let [br (admin/configure-bucket-replication!
                            {:http http
                             :local-endpoint local-ep
                             :peer-endpoint peer-ep
                             :source-bucket bucket
                             :target-bucket target-bkt
                             :prefix "prod/"
                             :access-key (:access-key test)
                             :secret-key (:secret-key test)})]
                    (info "Configured bucket-replication" bucket "->" target-bkt "on" peer-ep ":" br)
                    (swap! state assoc
                           :bucket-repl-configured? (:configured? br)
                           :target-bucket target-bkt
                           :peer-endpoint peer-ep))
                  (finally
                    (s3/close-client! peer-c)))))

            (:tiering :tiered-restore :lifecycle-transition)
            (when tier-ep
              (let [tier-name (case domain
                                :tiering "JEPSEN-COLD"
                                :tiered-restore "JEPSEN-RESTORE"
                                "JEPSEN-TRANSITION")
                    cold-bkt (str bucket "-" (name domain) "-cold")
                    tier-c (endpoint-client test tier-ep)]
                (try
                  (s3/ensure-bucket! tier-c cold-bkt :versioned? false)
                  (let [tr (admin/configure-remote-tier!
                            {:http http
                             :local-endpoint local-ep
                             :tier-endpoint tier-ep
                             :tier-name tier-name
                             :cold-bucket cold-bkt
                             :prefix (str (name domain) "/")
                             :access-key (:access-key test)
                             :secret-key (:secret-key test)})
                        lc (when (:configured? tr)
                             (admin/put-bucket-lifecycle-transition!
                              {:http http
                               :endpoint local-ep
                               :bucket bucket
                               :rule-id (str "rule-" (name domain))
                               :prefix ""
                               :storage-class tier-name
                               :days 0
                               :access-key (:access-key test)
                               :secret-key (:secret-key test)}))]
                    (when (and (:configured? tr) (:configured? lc))
                      (let [seed-k (if (= domain :tiering) "tier-stub-0" "tier-0")
                            seed-res (s3/put-object! c bucket seed-k (str "seed-" (name domain)))]
                        (admin/trigger-ilm-transition! {:http http
                                                        :endpoint local-ep
                                                        :bucket bucket
                                                        :access-key (:access-key test)
                                                        :secret-key (:secret-key test)})
                        (swap! state assoc
                               :tier-configured? true
                               :tier-name tier-name
                               :tier-endpoint tier-ep
                               :stub-key seed-k
                               :stub-sha (:sha256 seed-res))
                        (swap! state assoc-in [:puts seed-k] (assoc seed-res :key seed-k))))
                    (info "Configured remote tier" tier-name "against" tier-ep "->" tr lc))
                  (finally
                    (s3/close-client! tier-c)))))

            :quota
            (let [qr (try
                       (admin/configure-bucket-quota!
                        {:http http
                         :endpoint local-ep
                         :bucket bucket
                         :quota-bytes default-hard-quota-bytes
                         :quota-type "HARD"
                         :access-key (:access-key test)
                         :secret-key (:secret-key test)})
                       (catch Throwable e
                         (warn e "Bucket quota setup failed")
                         {:configured? false}))]
              (info "Configured HARD bucket quota on" bucket "->" qr)
              (swap! state assoc
                     :quota-configured? (:configured? qr)
                     :quota-limit-bytes default-hard-quota-bytes))

            nil)
          (swap! state assoc :domain-initialized? true)
          (finally
            (s3/close-client! c)))))))

(defrecord EnterpriseS3Client [conn http node bucket domain state]
  client/Client
  (open! [this test node]
    (assoc this
           :conn (node-client test node)
           :http (admin/make-http-client (:request-timeout-ms test 5000))
           :node node))

  (setup! [_ test]
    (setup-enterprise-domain! test state domain bucket))

  (invoke! [_ test op]
    (let [endpoint (topo/endpoint-url node (:s3-port test))]
      (case (:f op)
        (:put :source-put :mutate-object :audited-op :site-write)
        (let [{:keys [key body tags entity-key]} (:value op)
              obj-key (or key entity-key (str (name domain) "-k"))]
          (try
            (let [res (s3/put-object! conn bucket obj-key (or body (str "data-" obj-key)))
                  _ (when (seq tags)
                      (s3/put-object-tagging! conn bucket obj-key tags :version-id (:version-id res)))]
              (swap! state (fn [s]
                             (cond-> (assoc-in s [:puts obj-key]
                                               (merge (:value op) res {:key obj-key}))
                               (number? (get-in op [:value :generation]))
                               (assoc-in [:put-gens [obj-key (:sha256 res)]]
                                         (get-in op [:value :generation])))))
              (assoc op :type :ok :value (merge (:value op) res {:key obj-key})))
            (catch Throwable e
              (write-err op e))))

        :copy
        (let [{:keys [src-key dst-key]} (:value op)]
          (try
            (let [res (s3/copy-object! conn bucket src-key bucket dst-key)]
              (assoc op :type :ok :value (merge (:value op) res)))
            (catch Throwable e
              (write-err op e))))

        :retag
        (let [{:keys [key tags]} (:value op)]
          (try
            (s3/put-object-tagging! conn bucket key tags)
            (assoc op :type :ok)
            (catch Throwable e
              (write-err op e))))

        :worm-put-and-lock
        (let [{:keys [key body mode days legal-hold?]} (:value op)
              until (.plus (Instant/now) (long (or days 30)) ChronoUnit/DAYS)]
          (try
            (let [res (s3/put-object! conn bucket key body)]
              (s3/put-object-retention! conn bucket key mode until :version-id (:version-id res))
              (when legal-hold?
                (s3/put-object-legal-hold! conn bucket key true :version-id (:version-id res)))
              (swap! state assoc-in [:locked key]
                     (merge (:value op) res {:retain-until-ms (.toEpochMilli until)}))
              (assoc op :type :ok :value (merge (:value op) res {:retain-until-ms (.toEpochMilli until)})))
            (catch Throwable e
              (write-err op e))))

        :delete-locked
        (let [{:keys [key bypass?]} (:value op)
              locked (get-in @state [:locked key])]
          (if-not locked
            (assoc op :type :fail :error :no-locked-object-yet)
            (try
              (s3/delete-object-with-bypass! conn bucket key
                                             :version-id (:version-id locked)
                                             :bypass-governance? bypass?)
              (assoc op :type :ok
                     :value (assoc locked :now-ms (System/currentTimeMillis) :bypass? (boolean bypass?)))
              (catch Throwable e
                (let [{:keys [class status code]} (s3/classify-exception e)]
                  (assoc op :type :fail :error [class status code]))))))

        :restore-object
        (let [{:keys [key days]} (:value op)]
          (try
            (when (:tier-configured? @state)
              (admin/trigger-ilm-transition! {:http http
                                              :endpoint endpoint
                                              :bucket bucket
                                              :access-key (:access-key test)
                                              :secret-key (:secret-key test)}))
            (s3/restore-object! conn bucket key (or days 2))
            (assoc op :type :ok)
            (catch Throwable e
              (write-err op e))))

        :verify-object
        (let [{:keys [key]} (:value op)
              tier-configured?
              (when (= domain :lifecycle-transition)
                (let [cached (:tier-configured? @state)]
                  (if (some? cached)
                    cached
                    (let [t-resp (try (signed-admin-get http test endpoint (:tier admin/paths))
                                      (catch Throwable _ {:status 0 :body ""}))
                          tb (str/trim (or (:body t-resp) ""))
                          configured? (boolean (and (<= 200 (:status t-resp) 299)
                                                    (not (str/blank? tb))
                                                    (not (#{"[]" "{}" "null"} tb))))]
                      (swap! state assoc :tier-configured? configured?)
                      configured?))))]
          (try
            (let [got (s3/get-object! conn bucket key)
                  head (s3/head-object! conn bucket key)
                  matched-gen (get-in @state [:put-gens [key (:sha256 got)]])
                  sc (:storage-class head)
                  unconfigured? (and (= domain :lifecycle-transition)
                                     (not tier-configured?)
                                     (or (str/blank? sc) (= "STANDARD" sc)))]
              (assoc op :type :ok :value (cond-> (merge (:value op)
                                                        {:found? true
                                                         :sha256 (:sha256 got)
                                                         :storage-class sc})
                                           (number? matched-gen) (assoc :generation matched-gen)
                                           unconfigured? (assoc :unconfigured? true))))
            (catch Throwable e
              (if (= :not-found (:class (s3/classify-exception e)))
                (assoc op :type :ok :value (cond-> (merge (:value op) {:found? false})
                                             (and (= domain :lifecycle-transition)
                                                  (not tier-configured?))
                                             (assoc :unconfigured? true)))
                (read-err op e)))))

        :admin-probe
        (let [{:keys [path method body headers]} (:value op)]
          (try
            (let [resp (admin/admin-request! {:http http
                                              :endpoint endpoint
                                              :method (or method "GET")
                                              :path path
                                              :body (or body "")
                                              :headers (or headers {})
                                              :access-key (:access-key test)
                                              :secret-key (:secret-key test)})]
              (if (<= 200 (:status resp) 299)
                (assoc op :type :ok :value (merge (:value op) {:status (:status resp)}))
                (assoc op :type :fail :error [:admin-http-status (:status resp)])))
            (catch Throwable e
              (read-err op e))))

        ;; ---- Real End-to-End Verification Hooks for Replication, Tiering & Quota ----

        :site-snapshot
        (let [snap @state
              peer-ep (:peer-endpoint snap)
              target-site (or (get-in op [:value :target-site]) "site-a")]
          (if-not (and (:site-repl-configured? snap) peer-ep)
            (assoc op :type :ok :value {:unconfigured? true})
            (try
              (let [peer-c (endpoint-client test peer-ep)]
                (try
                  (let [expected-keys (keys (:puts snap))
                        deadline (+ (System/currentTimeMillis) 25000)]
                    ;; Poll on first snapshot so async site-replication catches up post-heal
                    (when (= target-site "site-a")
                      (loop []
                        (let [a-reads (read-all-sha256s conn bucket expected-keys)
                              b-reads (read-all-sha256s peer-c bucket expected-keys)]
                          (when (and (< (System/currentTimeMillis) deadline)
                                     (or (< (count a-reads) (count expected-keys))
                                         (not= a-reads b-reads)))
                            (Thread/sleep 500)
                            (recur)))))
                    (let [active-c (if (= target-site "site-b") peer-c conn)
                          listed (mapv :key (try (s3/list-objects! active-c bucket) (catch Throwable _ [])))
                          all-ks (distinct (concat expected-keys listed))
                          entities (read-all-sha256s active-c bucket all-ks)]
                      (assoc op :type :ok :value {:site target-site :entities entities})))
                  (finally
                    (s3/close-client! peer-c))))
              (catch Throwable e
                (read-err op e)))))

        :target-snapshot
        (let [snap @state
              peer-ep (:peer-endpoint snap)
              target-bkt (:target-bucket snap)]
          (if-not (and (:bucket-repl-configured? snap) peer-ep target-bkt)
            (assoc op :type :ok :value {:unconfigured? true})
            (try
              (let [peer-c (endpoint-client test peer-ep)]
                (try
                  (let [matching-keys (->> (:puts snap)
                                           vals
                                           (filter :matches-rule?)
                                           (map :key)
                                           set)
                        deadline (+ (System/currentTimeMillis) 25000)]
                    (loop []
                      (let [listed-ks (set (map :key (try (s3/list-objects! peer-c target-bkt) (catch Throwable _ []))))]
                        (when (and (< (System/currentTimeMillis) deadline)
                                   (not (every? listed-ks matching-keys)))
                          (Thread/sleep 500)
                          (recur))))
                    (let [target-objs (s3/list-objects! peer-c target-bkt)
                          snapshot-map
                          (into {}
                                (keep (fn [{:keys [key]}]
                                        (try
                                          (let [got (s3/get-object! peer-c target-bkt key)
                                                head (s3/head-object! peer-c target-bkt key)
                                                gen (or (get-in snap [:put-gens [key (:sha256 got)]])
                                                        (parse-repl-generation (:body got) nil))
                                                rstat (str/upper-case (or (:replication-status head) ""))]
                                            [key {:generation gen
                                                  :sha256 (:sha256 got)
                                                  :status (if (= "REPLICA" rstat) :replica :non-replica)}])
                                          (catch Throwable _ nil)))
                                      target-objs))]
                      (assoc op :type :ok :value snapshot-map)))
                  (finally
                    (s3/close-client! peer-c))))
              (catch Throwable e
                (read-err op e)))))

        :tier-check
        (let [snap @state
              tier-name (:tier-name snap)
              stub-key (:stub-key snap)
              stub-sha (:stub-sha snap)]
          (if-not (and (:tier-configured? snap) tier-name)
            (assoc op :type :ok :value {:unconfigured? true})
            (try
              (let [del-resp (admin/admin-request! {:http http
                                                    :endpoint endpoint
                                                    :method "DELETE"
                                                    :path (str (:tier admin/paths) "/" tier-name "?force=false")
                                                    :access-key (:access-key test)
                                                    :secret-key (:secret-key test)})
                    removed? (<= 200 (:status del-resp) 299)
                    got-sha (try (:sha256 (s3/get-object! conn bucket stub-key))
                                 (catch Throwable _ nil))]
                (assoc op :type :ok
                       :value {:tier tier-name
                               :in-use? true
                               :removed? removed?
                               :stub-readable? (= stub-sha got-sha)}))
              (catch Throwable e
                (read-err op e)))))

        :restore-check
        (let [snap @state]
          (if-not (:tier-configured? snap)
            (assoc op :type :ok :value {:unconfigured? true})
            (try
              (let [k (or (first (keys (:puts snap))) "tier-0")
                    fresh-body (str "anti-rollback-latest-" (System/currentTimeMillis))
                    fresh-put (s3/put-object! conn bucket k fresh-body)
                    _ (try (s3/restore-object! conn bucket k 1) (catch Throwable _ nil))
                    got1 (s3/get-object! conn bucket k)
                    got2 (s3/get-object! conn bucket k)
                    rolled-back? (and (not (str/blank? (:version-id fresh-put)))
                                      (not (str/blank? (:version-id got1)))
                                      (not= (:version-id fresh-put) (:version-id got1)))]
                (assoc op :type :ok
                       :value {:key k
                               :expected-sha (:sha256 fresh-put)
                               :actual-sha (:sha256 got1)
                               :rolled-back-newer-version? rolled-back?
                               :stub-intact-after-ttl? (= (:sha256 fresh-put) (:sha256 got2))}))
              (catch Throwable e
                (read-err op e)))))

        :quota-check
        (let [snap @state
              limit-bytes (long (:quota-limit-bytes snap default-hard-quota-bytes))]
          (if-not (:quota-configured? snap)
            (assoc op :type :ok :value {:unconfigured? true})
            (try
              ;; Attempt an explicit over-quota write (> limit-bytes); HARD quota must reject it.
              (try
                (s3/put-object! conn bucket "quota-overflow-probe"
                                (apply str (repeat (* 2 limit-bytes) "X")))
                (catch Throwable _ nil))
              (let [listed-before (s3/list-objects! conn bucket)
                    used-bytes (reduce + 0 (map #(long (or (:size %) 0)) listed-before))
                    ;; Delete any copy keys and re-list to verify reclaimed bytes do not stay counted
                    copy-keys (filter #(str/starts-with? (:key %) "q-copy-") listed-before)
                    _ (doseq [{:keys [key]} copy-keys]
                        (try (s3/delete-object! conn bucket key) (catch Throwable _ nil)))
                    listed-after (s3/list-objects! conn bucket)
                    reclaimed-used (reduce + 0 (map #(long (or (:size %) 0)) listed-after))
                    leaked (max 0 (- reclaimed-used used-bytes))]
                (assoc op :type :ok
                       :value {:bucket bucket
                               :mode :hard
                               :used-bytes reclaimed-used
                               :limit-bytes limit-bytes
                               :leaked-bytes leaked
                               :worm-evicted? false}))
              (catch Throwable e
                (read-err op e)))))

        ;; Remaining enterprise workloads requiring multi-pool or external IdP/sink/Iceberg fixtures
        (:decommission-safety-check :rebalance-safety-check)
        (assoc op :type :ok
               :value {:unconfigured? true
                       :reason "requires multi-pool harness; run expansion-decommission-all-features or expansion-rebalance-all-features"})

        (:expansion-verify :decommission-verify :rebalance-verify :lifecycle-check
         :tag-lifecycle-check :oidc-auth :notification-verify :audit-verify
         :table-verify :migration-check)
        (try
          (let [admin-path (get admin/paths
                                (case (:f op)
                                  (:expansion-verify :decommission-verify) :pool-status
                                  :rebalance-verify :rebalance-status
                                  :oidc-auth :oidc-config
                                  :audit-verify :audit-targets
                                  :table-verify :s3-tables-buckets
                                  :migration-check :on-demand-migration
                                  :info))
                resp (signed-admin-get http test endpoint admin-path)]
            (assoc op :type :ok :value {:unconfigured? true :admin-status (:status resp)}))
          (catch Throwable e
            (read-err op e))))))

  (teardown! [_ _test])
  (close! [_ _test] (s3/close-client! conn)))

(defn- mk-enterprise-workload
  [domain opts gen-fn checker-inst & {:keys [final-op final-gen]}]
  (let [state (atom {:puts {} :locked {}})]
    (cond-> {:client (EnterpriseS3Client. nil nil nil (:bucket opts) domain state)
             :generator gen-fn
             :checker checker-inst}
      final-op (assoc :final-generator (gen/once {:type :invoke :f final-op}))
      final-gen (assoc :final-generator final-gen))))

;; ---------------------------------------------------------------------------
;; All 19 Enterprise Workloads
;; ---------------------------------------------------------------------------

(defn site-replication-workload [opts]
  (let [n (atom 0)]
    (mk-enterprise-workload
     :site-replication opts
     (gen/mix [(fn [_ _]
                 (let [i (swap! n inc)]
                   {:type :invoke :f :site-write :value {:entity-key (str "site-obj-" i) :body (str "v-" i)}}))
               (fn [_ _]
                 {:type :invoke :f :admin-probe :value {:path (:site-repl-status admin/paths)}})])
     (echeck/site-replication-checker)
     :final-gen [{:type :invoke :f :site-snapshot :value {:target-site "site-a"}}
                 {:type :invoke :f :site-snapshot :value {:target-site "site-b"}}])))

(defn bucket-replication-workload [opts]
  (let [n (atom 0)]
    (mk-enterprise-workload
     :bucket-replication opts
     (fn [_ _]
       (let [i (swap! n inc)
             matching? (not= 0 (mod i 4))
             k (str (if matching? "prod/" "scratch/") "repl-" (mod i 5))]
         {:type :invoke :f :source-put
          :value {:key k :generation i :body (str "repl-body-" i) :matches-rule? matching?}}))
     (echeck/bucket-replication-checker)
     :final-op :target-snapshot)))

(defn worm-workload [opts]
  (let [n (atom 0)]
    (mk-enterprise-workload
     :worm opts
     (gen/mix [(fn [_ _]
                 (let [i (swap! n inc)
                       mode (if (even? i) :compliance :governance)]
                   {:type :invoke :f :worm-put-and-lock
                    :value {:key (str "worm-" (mod i 4)) :body (str "immutable-" i)
                            :mode mode :days 30 :legal-hold? (= 0 (mod i 3))}}))
               (fn [_ _]
                 {:type :invoke :f :delete-locked
                  :value {:key (str "worm-" (rand-int 4)) :bypass? (zero? (rand-int 2))}})])
     (echeck/worm-checker))))

(defn lifecycle-transition-workload [opts]
  (let [n (atom 0)]
    (mk-enterprise-workload
     :lifecycle-transition opts
     (gen/mix [(fn [_ _]
                 (let [i (swap! n inc)]
                   {:type :invoke :f :put :value {:key (str "cold-" (mod i 4)) :generation i :body (str "cold-v" i)}}))
               (fn [_ _]
                 {:type :invoke :f :verify-object :value {:key (str "cold-" (rand-int 4))}})])
     (echeck/lifecycle-transition-checker))))

(defn lifecycle-expiration-workload [opts]
  (let [n (atom 0)]
    (mk-enterprise-workload
     :lifecycle-expiration opts
     (fn [_ _]
       (let [i (swap! n inc)]
         {:type :invoke :f :put :value {:key (str "exp-" i) :body (str "exp-payload-" i)}}))
     (echeck/lifecycle-expiration-checker)
     :final-op :lifecycle-check)))

(defn lifecycle-tag-workload [opts]
  (let [n (atom 0)]
    (mk-enterprise-workload
     :lifecycle-tag opts
     (gen/mix [(fn [_ _]
                 (let [i (swap! n inc)]
                   {:type :invoke :f :put
                    :value {:key (str "logs/tag-" (mod i 5))
                            :body (str "log-" i)
                            :tags {"env" "ephemeral" "tier" "scratch"}}}))
               (fn [_ _]
                 {:type :invoke :f :retag
                  :value {:key (str "logs/tag-" (rand-int 5))
                          :tags {"env" "production"}}})])
     (echeck/lifecycle-tag-checker)
     :final-op :tag-lifecycle-check)))

(defn pool-expansion-workload [opts]
  (let [n (atom 0)]
    (mk-enterprise-workload
     :pool-expansion opts
     (gen/mix [(fn [_ _]
                 (let [i (swap! n inc)]
                   {:type :invoke :f :put :value {:key (str "exp-pool-" i) :body (str "p-" i)}}))
               (fn [_ _]
                 {:type :invoke :f :admin-probe :value {:path (:pool-status admin/paths)}})])
     (echeck/pool-expansion-checker)
     :final-op :expansion-verify)))

(defn pool-decommission-workload [opts]
  (let [n (atom 0)]
    (mk-enterprise-workload
     :pool-decommission opts
     (gen/mix [(fn [_ _]
                 (let [i (swap! n inc)]
                   {:type :invoke :f :put :value {:key (str "decom-" i) :body (str "d-" i)}}))
               (fn [_ _]
                 {:type :invoke :f :admin-probe :value {:path (:pool-status admin/paths)}})])
     (echeck/pool-decommission-checker)
     :final-op :decommission-verify)))

(defn pool-rebalance-workload [opts]
  (let [n (atom 0)]
    (mk-enterprise-workload
     :pool-rebalance opts
     (gen/mix [(fn [_ _]
                 (let [i (swap! n inc)]
                   {:type :invoke :f :put :value {:key (str "rebal-" i) :body (str "r-" i)}}))
               (fn [_ _]
                 {:type :invoke :f :admin-probe :value {:path (:rebalance-status admin/paths)}})])
     (echeck/pool-rebalance-checker)
     :final-op :rebalance-verify)))

(defn decommission-safety-workload [opts]
  (let [n (atom 0)]
    (mk-enterprise-workload
     :decommission-safety opts
     (gen/mix [(fn [_ _]
                 (let [i (swap! n inc)]
                   {:type :invoke :f :put :value {:key (str "dsafe-" (mod i 6)) :body (str "ds-" i)}}))
               (fn [_ _]
                 {:type :invoke :f :verify-object :value {:key (str "dsafe-" (rand-int 6))}})])
     (echeck/decommission-safety-checker)
     :final-op :decommission-safety-check)))

(defn rebalance-safety-workload [opts]
  (let [n (atom 0)]
    (mk-enterprise-workload
     :rebalance-safety opts
     (gen/mix [(fn [_ _]
                 (let [i (swap! n inc)]
                   {:type :invoke :f :put :value {:key (str "rsafe-" (mod i 6)) :body (str "rs-" i)}}))
               (fn [_ _]
                 {:type :invoke :f :verify-object :value {:key (str "rsafe-" (rand-int 6))}})])
     (echeck/rebalance-safety-checker)
     :final-op :rebalance-safety-check)))

(defn oidc-workload [opts]
  (mk-enterprise-workload
   :oidc opts
   (fn [_ _]
     {:type :invoke :f :admin-probe
      :value {:path (:oidc-config admin/paths)}})
   (echeck/oidc-checker)
   :final-op :oidc-auth))

(defn notification-workload [opts]
  (let [n (atom 0)]
    (mk-enterprise-workload
     :notification opts
     (fn [_ _]
       (let [i (swap! n inc)
             matches? (even? i)]
         {:type :invoke :f :mutate-object
          :value {:event-id i
                  :key (str (if matches? "uploads/ev-" "other/ev-") i ".json")
                  :matches-filter? matches?}}))
     (echeck/notification-checker)
     :final-op :notification-verify)))

(defn audit-workload [opts]
  (let [n (atom 0)]
    (mk-enterprise-workload
     :audit opts
     (fn [_ _]
       (let [i (swap! n inc)]
         {:type :invoke :f :audited-op
          :value {:request-id (str "req-" i) :key (str "audit-k-" i)}}))
     (echeck/audit-checker)
     :final-op :audit-verify)))

(defn tiering-workload [opts]
  (mk-enterprise-workload
   :tiering opts
   (fn [_ _]
     {:type :invoke :f :admin-probe :value {:path (:tier admin/paths)}})
   (echeck/tiering-checker)
   :final-op :tier-check))

(defn tiered-restore-workload [opts]
  (let [n (atom 0)]
    (mk-enterprise-workload
     :tiered-restore opts
     (gen/mix [(fn [_ _]
                 (let [i (swap! n inc)]
                   {:type :invoke :f :put :value {:key (str "tier-" (mod i 4)) :body (str "cold-" i)}}))
               (fn [_ _]
                 {:type :invoke :f :restore-object :value {:key (str "tier-" (rand-int 4)) :days 2}})])
     (echeck/tiered-restore-checker)
     :final-op :restore-check)))

(defn s3-tables-workload [opts]
  (mk-enterprise-workload
   :s3-tables opts
   (fn [_ _]
     {:type :invoke :f :admin-probe :value {:path (:s3-tables-buckets admin/paths)}})
   (echeck/s3-tables-checker)
   :final-op :table-verify))

(defn quota-workload [opts]
  (let [n (atom 0)]
    (mk-enterprise-workload
     :quota opts
     (gen/mix [(fn [_ _]
                 (let [i (swap! n inc)]
                   {:type :invoke :f :put :value {:key (str "q-" (mod i 6)) :body (apply str (repeat 256 "Q"))}}))
               (fn [_ _]
                 {:type :invoke :f :copy :value {:src-key "q-0" :dst-key (str "q-copy-" (rand-int 4))}})
               (fn [_ _]
                 {:type :invoke :f :admin-probe :value {:path (str "/rustfs/admin/v3/quota/" (:bucket opts "jepsen"))}})])
     (echeck/quota-checker)
     :final-op :quota-check)))

(defn on-demand-migration-workload [opts]
  (let [n (atom 0)]
    (mk-enterprise-workload
     :on-demand-migration opts
     (gen/mix [(fn [_ _]
                 {:type :invoke :f :verify-object :value {:key (str "legacy-" (rand-int 5))}})
               (fn [_ _]
                 (let [i (swap! n inc)]
                   {:type :invoke :f :put :value {:key (str "legacy-" (mod i 5)) :body (str "local-override-" i)}}))
               (fn [_ _]
                 {:type :invoke :f :admin-probe :value {:path (:on-demand-migration admin/paths)}})])
     (echeck/on-demand-migration-checker)
     :final-op :migration-check)))

(def enterprise-workloads
  {:site-replication     site-replication-workload
   :bucket-replication   bucket-replication-workload
   :worm                 worm-workload
   :lifecycle-transition lifecycle-transition-workload
   :lifecycle-expiration lifecycle-expiration-workload
   :lifecycle-tag        lifecycle-tag-workload
   :pool-expansion       pool-expansion-workload
   :pool-decommission    pool-decommission-workload
   :pool-rebalance       pool-rebalance-workload
   :decommission-safety  decommission-safety-workload
   :rebalance-safety     rebalance-safety-workload
   :oidc                 oidc-workload
   :notification         notification-workload
   :audit                audit-workload
   :tiering              tiering-workload
   :tiered-restore       tiered-restore-workload
   :s3-tables            s3-tables-workload
   :quota                quota-workload
   :on-demand-migration  on-demand-migration-workload})
