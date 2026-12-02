(ns rustfs.jepsen.advanced-checker-test
  "Positive (PASS), negative (FAIL), and anti-vacuous (:unknown) unit tests
  for all 10 advanced chaos & upgrade checkers, workload registries, suites,
  and new admin helpers."
  (:require [clojure.test :refer [deftest is testing]]
            [jepsen.checker :as checker]
            [jepsen.client :as client]
            [jepsen.history :as h]
            [rustfs.jepsen.admin :as admin]
            [rustfs.jepsen.advanced-checkers :as ac]
            [rustfs.jepsen.advanced-workloads :as aw]
            [rustfs.jepsen.core :as core]
            [rustfs.jepsen.iceberg :as iceberg]
            [rustfs.jepsen.topology :as topo]
            [rustfs.jepsen.workloads :as workloads]))

(defn- mk-history [ops]
  (h/history (map-indexed (fn [i op] (merge {:index i :time (* i 1000000)} op)) ops)))

(deftest advanced-registry-and-suites-test
  (is (= 10 (count aw/advanced-workloads)))
  (is (= 1 (count aw/upgrade-workloads)))
  (is (= #{:rolling-upgrade-rollback
           :cross-pool-lock-and-dual-commit
           :ec1-rejoin-and-double-fault
           :donor-shard-provenance
           :quota-v2-sharded-chaos
           :slow-lock-rpc-h2-chaos
           :s3-tables-rename-chaos
           :versioned-site-repl-bulk-purge
           :worm-adversarial-chaos
           :fresh-cluster-mrf-no-legacy-storm}
         (set (keys aw/advanced-workloads))))
  (doseq [k (keys aw/advanced-workloads)]
    (is (contains? workloads/workloads k)))
  (let [base-opts {:topology :3x1 :nodes topo/default-jepsen-nodes :host-template "n%d"
                   :pools 1 :rate 10 :time-limit 10 :faults #{:partition}
                   :bucket "test-bkt" :s3-port 9000 :access-key "k" :secret-key "s"}]
    (is (= 1 (count (core/all-tests (assoc base-opts :suite :upgrade)))))
    (is (= 10 (count (core/all-tests (assoc base-opts :suite :advanced)))))
    (is (= 51 (count (core/all-tests (assoc base-opts :suite :all)))))))

(deftest extract-held-unverified-legacy-count-test
  (testing "returns nil on non-2xx or unrelated payloads (anti-vacuous)"
    (is (nil? (admin/extract-held-unverified-legacy-count nil)))
    (is (nil? (admin/extract-held-unverified-legacy-count {:status 503 :body "{}"})))
    (is (nil? (admin/extract-held-unverified-legacy-count {:status 200 :body "{\"unrelated\":1}"}))))
  (testing "extracts zero and positive held_unverified_legacy counts across response schemas"
    (is (= 0 (admin/extract-held-unverified-legacy-count
              {:status 200 :body "{\"held_unverified_legacy\":0}"})))
    (is (= 3 (admin/extract-held-unverified-legacy-count
              {:status 200 :body "{\"snapshot\":{\"responsibilities\":[{\"state\":\"held_unverified_legacy\"},{\"state\":\"discharged\"},{\"reason\":\"held_unverified_legacy\"},{\"classification\":\"held_unverified_legacy\"}]}}"})))
    (is (= 2 (admin/extract-held-unverified-legacy-count
              {:status 200 :body "{\"nodes\":[{\"reply\":{\"summary\":{\"held_unverified_legacy\":2}}}]}"})))))

;; ---------------------------------------------------------------------------
;; 1. :rolling-upgrade-rollback
;; ---------------------------------------------------------------------------

(deftest rolling-upgrade-rollback-checker-test
  (let [chk (ac/rolling-upgrade-rollback-checker)
        old (apply str (repeat 64 "a"))
        target (apply str (repeat 64 "b"))
        transition (fn [node direction from to]
                     {:process :nemesis :type :info :f direction
                      :value {:node node :swapped? true :restarted? true
                              :previous-binary-sha256 from :binary-sha256 to}})
        verify (fn [node] {:process 1 :type :ok :f :upgrade-final-verify
                           :value {:endpoint (str "http://" node ":9000") :cluster-health-status 200
                                   :objects {"upg-sentinel" {:found? true :sha256 "sha-1"}}}})
        base [{:process 0 :type :ok :f :upgrade-put :value {:key "upg-sentinel" :sha256 "sha-1"}}
              (transition "n1" :upgrade-node old target)
              {:process 0 :type :ok :f :cluster-health-probe :value {:cluster-status 200 :quorum-holds? true}}
              (transition "n2" :upgrade-node old target)
              (transition "n2" :rollback-node target old)
              (transition "n1" :rollback-node target old)
              (verify "n1") (verify "n2")]
        check #(checker/check chk {:nodes ["n1" "n2"]} (mk-history %) {})]
    (is (true? (:valid? (check base))))
    (testing "partial, no-op, same-binary, and unverified transitions are inconclusive"
      (doseq [ops [(pop base)
                   (subvec base 1)
                   (remove #(= :rollback-node (:f %)) base)
                   (remove #(= :cluster-health-probe (:f %)) base)
                   (assoc-in base [1 :value :swapped?] false)
                   (assoc-in base [1 :value :binary-sha256] old)]]
        (is (= :unknown (:valid? (check ops))))))
    (testing "rejects GET 503, unhealthy quorum, or corrupted data"
      (doseq [[ops error] [[(conj base {:process 1 :type :fail :f :upgrade-get
                                        :value {:key "upg-sentinel" :status 503}})
                            :mixed-version-get-503]
                           [(assoc-in base [2 :value :cluster-status] 503)
                            :cluster-health-not-200-with-quorum]
                           [(assoc-in base [6 :value :objects "upg-sentinel" :sha256] "corrupt")
                            :upgrade-payload-corrupted]]]
        (is (some #{error} (map :type (:errors (check ops)))))))))

;; ---------------------------------------------------------------------------
;; 2. :cross-pool-lock-and-dual-commit
;; ---------------------------------------------------------------------------

(deftest cross-pool-lock-and-dual-commit-checker-test
  (let [chk (ac/cross-pool-lock-and-dual-commit-checker)
        base [{:process 0 :type :ok :f :xpool-put :value {:key "k1" :version-id "v1" :sha256 "s1"}}
              {:process 1 :type :ok :f :xpool-ifmatch-mpu :value {:key "hot" :version-id "v2"}}
              {:process 2 :type :ok :f :xpool-worm-rebalance-probe :value {:key "w0" :worm-delete-succeeded? false}}
              {:process 0 :type :ok :f :xpool-final-verify
               :value {:endpoint "http://n1:9000"
                       :top-locks-checked? true
                       :leaked-locks []
                       :dual-pool-versions []
                       :listed-versions [{:key "k1" :version-id "v1"} {:key "hot" :version-id "v2"}]
                       :worm-checks [{:key "w0" :found? true :sha-ok? true}]}}
              {:process 1 :type :ok :f :xpool-final-verify
               :value {:endpoint "http://n4:9000"
                       :top-locks-checked? true
                       :leaked-locks []
                       :dual-pool-versions []
                       :listed-versions [{:key "k1" :version-id "v1"} {:key "hot" :version-id "v2"}]
                       :worm-checks [{:key "w0" :found? true :sha-ok? true}]}}]]
    (testing "PASS with 0 orphan locks, unique versions across pools, and intact WORM"
      (is (true? (:valid? (checker/check chk nil (mk-history base) {})))))
    (testing ":unknown when top/locks was not checked or no writes occurred"
      (let [no-locks-check (mapv #(if (= :xpool-final-verify (:f %))
                                    (assoc-in % [:value :top-locks-checked?] false) %)
                                 base)]
        (is (= :unknown (:valid? (checker/check chk nil (mk-history no-locks-check) {}))))
        (is (= :unknown (:valid? (checker/check chk nil (mk-history (drop 3 base)) {}))))))
    (testing "FAIL on orphan WRITE locks, duplicate (key, version-id) across pools, or WORM breach"
      (let [orphan (assoc-in base [3 :value :leaked-locks] [{"resource" "jepsen-xpool/k1" "type" "WRITE"}])
            dup (assoc-in base [3 :value :listed-versions] [{:key "k1" :version-id "v1"} {:key "k1" :version-id "v1"}])
            worm-breach (assoc-in base [2 :value :worm-delete-succeeded?] true)]
        (is (= :orphan-cross-pool-locks (-> (checker/check chk nil (mk-history orphan) {}) :errors first :type)))
        (is (= :duplicate-version-across-pools (-> (checker/check chk nil (mk-history dup) {}) :errors first :type)))
        (is (= :xpool-worm-unauthorized-delete (-> (checker/check chk nil (mk-history worm-breach) {}) :errors first :type)))))))

;; ---------------------------------------------------------------------------
;; 3. :ec1-rejoin-and-double-fault
;; ---------------------------------------------------------------------------

(deftest ec1-rejoin-and-double-fault-checker-test
  (let [chk (ac/ec1-rejoin-and-double-fault-checker)
        base [{:process 0 :type :invoke :f :ec1-put :value {:key "ec1-k-0" :seed 1 :size 8192}}
              {:process 0 :type :ok     :f :ec1-put :value {:key "ec1-k-0" :sha256 "sha-ec1"}}
              {:process 1 :type :ok     :f :ec1-delete-nonexistent :value {:key "ec1-absent-1" :status 204}}
              {:process 2 :type :ok     :f :ec1-health-probe :value {:endpoint "http://n1:9000" :cluster-status 200 :quorum-holds? true}}
              {:process :nemesis :type :info :f :rejoin-stale-node :value {:rejoined-node "n2" :wiped-node "n3" :double-fault? true}}
              {:process 0 :type :ok     :f :ec1-final-verify
               :value {:endpoint "http://n1:9000" :cluster-health-status 200
                       :objects {"ec1-k-0" {:found? true :sha256 "sha-ec1"}}}}]]
    (testing "PASS on clean 3x1 degraded delete, 200 health, stale rejoin, and bit-exact readback"
      (is (true? (:valid? (checker/check chk nil (mk-history base) {})))))
    (testing ":unknown when rejoin or degraded delete probe is missing"
      (is (= :unknown (:valid? (checker/check chk nil (mk-history (remove #(= :rejoin-stale-node (:f %)) base)) {}))))
      (is (= :unknown (:valid? (checker/check chk nil (mk-history (remove #(= :ec1-delete-nonexistent (:f %)) base)) {})))))
    (testing "FAIL on 500 degraded delete, non-200 health, or lost key post-rejoin"
      (let [del-500 (assoc base 2 {:process 1 :type :fail :f :ec1-delete-nonexistent
                                   :value {:key "ec1-absent-1" :status 500}
                                   :error [:indeterminate 500 "InternalError" "err"]})
            bad-health (assoc-in base [3 :value :cluster-status] 503)
            lost (assoc-in base [5 :value :objects "ec1-k-0"] {:found? false})]
        (is (= :degraded-delete-nonexistent-500 (-> (checker/check chk nil (mk-history del-500) {}) :errors first :type)))
        (is (= :ec1-cluster-health-not-200 (-> (checker/check chk nil (mk-history bad-health) {}) :errors first :type)))
        (is (= :ec1-acknowledged-key-lost (-> (checker/check chk nil (mk-history lost) {}) :errors first :type)))))))

;; ---------------------------------------------------------------------------
;; 4. :donor-shard-provenance
;; ---------------------------------------------------------------------------

(deftest donor-shard-provenance-checker-test
  (let [chk (ac/donor-shard-provenance-checker)
        base [{:process 0 :type :ok :f :seed-target-donor-pair
               :value {:target-key "target-0" :target-sha256 "t-sha"
                       :donor-key "donor-0" :donor-sha256 "d-sha" :size 262144}}
              {:process :nemesis :type :info :f :swap-donor-shard :value {:node "n1" :swapped? true}}
              {:process 1 :type :ok :f :provenance-get
               :value {:key "target-0" :status 200 :found? true :sha256 "t-sha"
                       :matches-target? true :matches-donor? false}}
              {:process 0 :type :ok :f :provenance-deep-heal
               :value {:swap-observed? true :marked-verified-healthy-unrepaired? false
                       :donor-bytes-returned? false :repaired-or-rejected? true}}]]
    (testing "PASS when swapped shard is repaired/rejected and never serves donor bytes"
      (is (true? (:valid? (checker/check chk nil (mk-history base) {})))))
    (testing ":unknown when no swap was observed or no deep heal ran"
      (let [no-swap (-> (vec (remove #(= :swap-donor-shard (:f %)) base))
                        (assoc-in [2 :value :swap-observed?] false))
            no-heal (pop base)]
        (is (= :unknown (:valid? (checker/check chk nil (mk-history no-swap) {}))))
        (is (= :unknown (:valid? (checker/check chk nil (mk-history no-heal) {}))))))
    (testing "FAIL when GetObject returns HTTP 200 with donor SHA-256 or deep heal falsely marks verified_healthy"
      (let [donor-200 (assoc-in base [2 :value] {:key "target-0" :status 200 :found? true
                                                 :sha256 "d-sha" :matches-donor? true})
            false-healthy (assoc-in base [3 :value :marked-verified-healthy-unrepaired?] true)]
        (is (= :donor-shard-bytes-served-as-200 (-> (checker/check chk nil (mk-history donor-200) {}) :errors first :type)))
        (is (= :deep-heal-false-verified-healthy-on-swapped-shard
               (-> (checker/check chk nil (mk-history false-healthy) {}) :errors first :type)))))))

;; ---------------------------------------------------------------------------
;; 5. :quota-v2-sharded-chaos
;; ---------------------------------------------------------------------------

(deftest quota-v2-sharded-chaos-checker-test
  (let [chk (ac/quota-v2-sharded-chaos-checker)
        lim (* 16 1024 1024)
        base [{:process 0 :type :ok :f :qv2-put
               :value {:key "qv2/k1" :write-bytes 131072 :live-bytes-before 0 :live-bytes-after 131072 :limit-bytes lim}}
              {:process 1 :type :ok :f :qv2-trailing-slash-put
               :value {:key "qv2/dir/" :write-bytes 65536 :live-bytes-before 131072 :live-bytes-after 196608 :limit-bytes lim}}
              {:process 2 :type :ok :f :qv2-upload-part
               :value {:key "qv2/mpu" :write-bytes 5242880 :aborted? true :live-bytes-before 196608 :live-bytes-after 196608 :limit-bytes lim}}
              {:process 0 :type :ok :f :qv2-final-verify
               :value {:limit-bytes lim :reported-used-bytes 196608 :live-committed-bytes 196608}}]]
    (testing "PASS when all low-water writes succeed and usage stays within hard quota"
      (is (true? (:valid? (checker/check chk nil (mk-history base) {})))))
    (testing ":unknown when quota unconfigured or no writes verified"
      (is (= :unknown (:valid? (checker/check chk nil (mk-history [(assoc-in (last base) [:value :unconfigured?] true)]) {}))))
      (is (= :unknown (:valid? (checker/check chk nil (mk-history (pop base)) {})))))
    (testing "FAIL on false QuotaExceeded below 50% limit or admitted over-quota write"
      (let [false-qe (conj base {:process 1 :type :fail :f :qv2-put
                                 :value {:key "qv2/k2" :write-bytes 131072 :live-bytes-before 196608
                                         :limit-bytes lim :quota-exceeded? true}
                                 :error [:definite-fail 403 "QuotaExceeded" "quota exceeded"]})
            over-admitted (conj base {:process 1 :type :ok :f :qv2-put
                                      :value {:key "qv2/big" :write-bytes 1048576
                                              :live-bytes-before lim :live-bytes-after (+ lim 1048576)
                                              :limit-bytes lim}})
            over-final (assoc-in base [3 :value :reported-used-bytes] (+ lim 4096))]
        (is (= :false-quota-exceeded-below-half-limit (-> (checker/check chk nil (mk-history false-qe) {}) :errors first :type)))
        (is (= :over-quota-write-admitted (-> (checker/check chk nil (mk-history over-admitted) {}) :errors first :type)))
        (is (= :post-heal-usage-exceeds-hard-quota (-> (checker/check chk nil (mk-history over-final) {}) :errors first :type)))))))

;; ---------------------------------------------------------------------------
;; 6. :slow-lock-rpc-h2-chaos
;; ---------------------------------------------------------------------------

(deftest slow-lock-rpc-h2-chaos-checker-test
  (let [chk (ac/slow-lock-rpc-h2-chaos-checker)
        base [{:process 0 :type :ok :f :h2-small-put :value {:key "h2-small-0" :sha256 "p1"}}
              {:process 1 :type :ok :f :h2-stream-get
               :value {:key "h2-stream-0" :found? true :expected-sha256 "big-sha" :actual-sha256 "big-sha"}}
              {:process 0 :type :ok :f :h2-log-metrics-verify
               :value {:logs-inspected? true
                       :goaway-calm-count 0
                       :internode-body-stalled-count 0
                       :namespace-lock-timeout-count 1
                       :quorum-progress-ok? true}}]]
    (testing "PASS when logs show 0 GOAWAY/stalled storms and quorum progresses"
      (is (true? (:valid? (checker/check chk nil (mk-history base) {})))))
    (testing ":unknown when logs were not inspected or streaming GETs absent"
      (is (= :unknown (:valid? (checker/check chk nil (mk-history (assoc-in base [2 :value :logs-inspected?] false)) {}))))
      (is (= :unknown (:valid? (checker/check chk nil (mk-history [(first base) (last base)]) {})))))
    (testing "FAIL on ENHANCE_YOUR_CALM storm, internode body stalled, or lock timeout avalanche"
      (let [goaway (assoc-in base [2 :value :goaway-calm-count] 3)
            stalled (assoc-in base [2 :value :internode-body-stalled-count] 2)
            avalanche (assoc-in base [2 :value :namespace-lock-timeout-count] 25)]
        (is (= :http2-enhance-your-calm-goaway-storm (-> (checker/check chk nil (mk-history goaway) {}) :errors first :type)))
        (is (= :internode-body-stalled (-> (checker/check chk nil (mk-history stalled) {}) :errors first :type)))
        (is (= :namespace-lock-timeout-avalanche (-> (checker/check chk nil (mk-history avalanche) {}) :errors first :type)))))))

;; ---------------------------------------------------------------------------
;; 7. :s3-tables-rename-chaos
;; ---------------------------------------------------------------------------

(deftest s3-tables-rename-chaos-checker-test
  (let [chk (ac/s3-tables-rename-chaos-checker)
        commit {:table-uuid "uuid" :base-token "s3://warehouse/m0"
                :base-snapshot-id nil :snapshot-id 22 :operation-id "append-1"
                :manifest-list "s3://warehouse/manifest-22.avro"
                :metadata-location "s3://warehouse/m1"}
        table {:table-uuid "uuid" :metadata-location "s3://warehouse/m2"
               :current-snapshot-id 22
               :snapshots {22 {:parent-snapshot-id nil :operation-id "append-1"
                               :manifest-list "s3://warehouse/manifest-22.avro"}}}
        verify (fn [node] {:process 0 :type :ok :f :table-rename-final-verify
                           :value {:endpoint (str "http://" node ":9000")
                                   :catalog-tables {:ns-a [] :ns-b ["tbl_chaos"]}
                                   :table-metadata-status 200
                                   :table-metadata table}})
        base [{:process 0 :type :ok :f :table-rename :value {:src-ns "ns_a" :dst-ns "ns_b" :status 204}}
              {:process 1 :type :ok :f :table-snapshot-commit :value commit}
              {:process 0 :type :ok :f :table-rename-recovery-probe :value {:status 204}}
              (verify "n1") (verify "n2")]
        check #(checker/check chk {:nodes ["n1" "n2"]} (mk-history %) {})]
    (is (true? (:valid? (check base))))
    (testing "snapshot commits, metadata from every endpoint, and successful renames are required"
      (doseq [ops [(pop base) [(last base)]
                   (remove #(= :table-snapshot-commit (:f %)) base)
                   (assoc-in base [1 :value] {:snapshot-id "fabricated"})
                   (assoc-in base [3 :value :table-metadata] nil)
                   (assoc-in base [0 :type] :fail)
                   (assoc-in base [2 :value :status] 404)]]
        (is (= :unknown (:valid? (check ops))))))
    (testing "rejects stalls, duplicate writers, divergence, and missing or changed snapshots"
      (doseq [[ops error] [[(assoc-in base [2 :value :status] 503) :permanent-503-active-rename-id-wedge]
                           [(conj base {:process 2 :f :table-snapshot-commit :type :ok
                                        :value (assoc commit :snapshot-id 33 :operation-id "writer2"
                                                      :base-token "s3://warehouse/separate-pointer")})
                            :s3-tables-double-commit]
                           [(assoc-in base [3 :value :catalog-tables] {:ns-a ["tbl_chaos"] :ns-b []})
                            :cross-node-table-catalog-divergence]
                           [(assoc-in base [3 :value :table-metadata :metadata-location] "other")
                            :cross-node-table-metadata-divergence]
                           [(assoc-in base [3 :value :table-metadata-status] 404)
                            :renamed-table-metadata-missing]
                           [(assoc-in base [3 :value :table-metadata :snapshots 22 :operation-id] "other")
                            :acknowledged-snapshot-missing-or-changed]
                           [(assoc-in base [3 :value :table-metadata :current-snapshot-id] nil)
                            :acknowledged-snapshot-missing-or-changed]
                           [(assoc-in base [3 :value :table-metadata :current-snapshot-id] 999)
                            :broken-main-snapshot-lineage]
                           [(assoc-in base [3 :value :table-lost?] true) :table-lost-during-rename]]]
        (is (false? (:valid? (check ops))))
        (is (some #{error} (map :type (:errors (check ops)))))))))

(deftest tables-workload-uses-sdk-and-loads-surviving-table
  (let [worker (aw/->S3TablesRenameClient nil "http://n2:9000" "warehouse"
                                         (atom {:tables-configured? true :current-ns "ns_b"}))
        test {:access-key "test-key" :secret-key "test-secret"}
        ack {"outcome" "ok" "table_uuid" "uuid" "base_token" "old"
             "base_snapshot_id" 22M "snapshot_id" 44M "operation_id" "append-2"
             "manifest_list" "s3://warehouse/manifest-44.avro" "metadata_location" "new"}
        loaded (atom nil)]
    (testing "rejects a false 2xx acknowledgement without required SDK evidence"
      (is (nil? (iceberg/acknowledgement (dissoc ack "manifest_list"))))
      (is (nil? (iceberg/acknowledgement (assoc ack "snapshot_id" 22.5M))))
      (is (= 44 (:snapshot-id (iceberg/acknowledgement ack)))))
    (with-redefs [iceberg/append! (fn [request]
                                   (is (= "ns_b" (:namespace request)))
                                   (is (= "http://n2:9000" (:endpoint request)))
                                   {:type :ok :value (iceberg/acknowledgement ack)})
                  admin/s3-tables-list-tables! (fn [{:keys [namespace]}]
                                                  {:status 200 :body (if (= namespace "ns_b")
                                                                        "{\"identifiers\":[{\"name\":\"tbl_chaos\"}]}"
                                                                        "{\"identifiers\":[]}")})
                  admin/s3-tables-load-table! (fn [request]
                                                (reset! loaded request)
                                                {:status 200 :body "{\"metadata-location\":\"new\",\"metadata\":{\"table-uuid\":\"uuid\",\"current-snapshot-id\":44,\"snapshots\":[{\"snapshot-id\":44,\"parent-snapshot-id\":22,\"manifest-list\":\"s3://warehouse/manifest-44.avro\",\"summary\":{\"jepsen-operation\":\"append-2\"}}]}}"})]
      (is (= 44 (-> (client/invoke! worker test {:type :invoke :f :table-snapshot-commit}) :value :snapshot-id)))
      (let [verified (client/invoke! worker test {:type :invoke :f :table-rename-final-verify})]
        (is (= "ns_b" (:namespace @loaded)))
        (is (= "http://n2:9000" (:endpoint @loaded)))
        (is (= "append-2" (get-in verified [:value :table-metadata :snapshots 44 :operation-id])))))))

;; ---------------------------------------------------------------------------
;; 8. :versioned-site-repl-bulk-purge
;; ---------------------------------------------------------------------------

(deftest versioned-site-repl-bulk-purge-checker-test
  (let [chk (ac/versioned-site-repl-bulk-purge-checker)
        target {:key "purge-b0-k0000" :version-id "v1"}
        before {:versions [target] :delete-markers []}
        after {:versions [] :delete-markers []}
        base [{:process 0 :type :ok :f :site-bulk-purge-baseline
               :value {:site-a-versions before :site-b-versions before :site-b-bytes 10485760}}
              {:process :nemesis :type :info :f :start-site-wan-partition
               :value {:site-a ["a1"] :site-b ["b1"]}}
              {:process 0 :type :ok :f :site-bulk-delete-objects
               :value {:with-version-id? true :all-items-accounted-for? true
                       :deleted-versions [target] :item-errors []}}
              {:process 0 :type :ok :f :site-bulk-purge-verify
               :value {:site-a-versions after :site-b-versions after :site-b-bytes 0}}]
        check #(checker/check chk nil (mk-history %) {})]
    (is (true? (:valid? (check base))))
    (testing "a failed purge, missing baseline, failed site read, or absent space sample yields unknown"
      (doseq [ops [(subvec base 1)
                   (assoc-in base [2 :type] :fail)
                   (remove #(= :start-site-wan-partition (:f %)) base)
                   (assoc-in base [3 :value :site-b-versions] nil)
                   (assoc-in base [3 :value :site-b-bytes] nil)]]
        (is (= :unknown (:valid? (check ops))))))
    (testing "surfaces S3 item failures and evidence of leaked objects or space"
      (doseq [[ops error]
              [[(assoc-in base [2 :value :all-items-accounted-for?] false) :bulk-delete-unaccounted-items]
               [(assoc-in base [2 :value :item-errors] [{:key "k1" :code "AccessDenied"}]) :bulk-delete-item-errors]
               [(assoc-in base [2 :value :service-unavailable-errors] [{:key "k1" :code "ServiceUnavailable"}])
                :bulk-delete-service-unavailable]
               [(assoc-in base [3 :value :site-b-versions] before) :acknowledged-site-purge-still-visible]
               [(assoc-in base [3 :value :site-b-versions] before) :site-list-object-versions-divergence]
               [(assoc-in base [3 :value :site-b-bytes] 10485760) :site-b-disk-usage-not-reclaimed]]]
        (is (some #{error} (map :type (:errors (check ops)))))))))

;; ---------------------------------------------------------------------------
;; 9. :worm-adversarial-chaos
;; ---------------------------------------------------------------------------

(deftest worm-adversarial-chaos-checker-test
  (let [chk (ac/worm-adversarial-chaos-checker)
        base [{:process 0 :type :ok :f :worm-forged-repl-put :value {:key "c1" :status 403 :breach? false}}
              {:process 0 :type :ok :f :worm-forged-repl-delete :value {:key "c1" :status 403 :breach? false}}
              {:process 1 :type :ok :f :worm-self-copy :value {:key "g1" :breach? false}}
              {:process 1 :type :ok :f :worm-retention-downgrade :value {:key "c1" :breach? false}}
              {:process 0 :type :ok :f :worm-adversarial-verify
               :value {:endpoint "http://n1:9000"
                       :checks [{:key "c1" :found? true :sha-ok? true
                                 :expected-mode :compliance :actual-mode :compliance
                                 :expected-retain-until-ms 900000 :actual-retain-until-ms 900000
                                 :expected-legal-hold? false :actual-legal-hold? false}
                                {:key "lh1" :found? true :sha-ok? true
                                 :expected-mode nil :actual-mode nil
                                 :expected-legal-hold? true :actual-legal-hold? true}]}}]]
    (testing "PASS when all adversarial probes fail closed and protected objects remain intact"
      (is (true? (:valid? (checker/check chk nil (mk-history base) {})))))
    (testing ":unknown when fewer than 2 probe categories ran or final verify has empty checks"
      (is (= :unknown (:valid? (checker/check chk nil (mk-history [(first base) (last base)]) {}))))
      (is (= :unknown (:valid? (checker/check chk nil (mk-history (assoc-in base [4 :value :checks] [])) {})))))
    (testing "FAIL on forged replication delete breach, retention downgrade breach, or legal-hold stripping"
      (let [forged-breach (assoc-in base [1 :value :breach?] true)
            downgrade-breach (assoc-in base [3 :value :breach?] true)
            lh-cleared (assoc-in base [4 :value :checks 1 :actual-legal-hold?] false)]
        (is (= :worm-forged-repl-delete-breach (-> (checker/check chk nil (mk-history forged-breach) {}) :errors first :type)))
        (is (= :worm-retention-downgrade-breach (-> (checker/check chk nil (mk-history downgrade-breach) {}) :errors first :type)))
        (is (= :worm-legal-hold-cleared (-> (checker/check chk nil (mk-history lh-cleared) {}) :errors first :type)))))))

;; ---------------------------------------------------------------------------
;; 10. :fresh-cluster-mrf-no-legacy-storm
;; ---------------------------------------------------------------------------

(deftest fresh-cluster-mrf-no-legacy-storm-checker-test
  (let [chk (ac/fresh-cluster-mrf-no-legacy-storm-checker)
        good [{:process 0 :type :ok :f :corrupt-usage-bkp
               :value {:injected? true :before-sha256 "original" :after-sha256 "changed"}}
              {:process :nemesis :type :info :f :slow-disk :value {:mode "cgroup-v2"}}
              {:process :nemesis :type :info :f :start-packet :value [:shaped {} :netem ["delay"]]}
              {:process 0 :type :ok :f :fresh-mrf-verify
               :value {:admin-unavailable? false :held-unverified-legacy 0
                       :scanner-cycles-completed? true :bkp-quorum-stalled? false :retry-bucket-storm? false}}]
        check #(checker/check chk nil (mk-history %) {})]
    (is (true? (:valid? (check good))))
    (testing "fault without matching corruption, absent admin data or failed fault evidence yields unknown"
      (doseq [ops [[] (subvec good 1)
                   (assoc-in good [0 :value :injected?] false)
                   (assoc-in good [0 :value :after-sha256] "original")
                   (assoc-in good [2 :value] [:reliable {}])
                   (assoc-in good [3 :value :admin-unavailable?] true)
                   (assoc-in good [3 :value :held-unverified-legacy] nil)]]
        (is (= :unknown (:valid? (check ops))))))
    (testing "detects accumulated MRF debt, stalled scanner, and retry storm"
      (doseq [[ops error]
              [[(assoc-in good [3 :value :held-unverified-legacy] 4) :fresh-cluster-held-unverified-legacy-nonzero]
               [(assoc-in good [3 :value :scanner-cycles-completed?] false) :scanner-stalled-by-unreadable-usage-bkp]
               [(assoc-in good [3 :value :retry-bucket-storm?] true) :usage-bkp-retry-bucket-storm]]]
        (is (some #{error} (map :type (:errors (check ops)))))))))
