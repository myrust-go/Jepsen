(ns rustfs.jepsen.advanced-checker-test
  "Positive (PASS), negative (FAIL), and anti-vacuous (:unknown) unit tests
  for all 10 advanced chaos & upgrade checkers, workload registries, suites,
  and new admin helpers."
  (:require [clojure.test :refer [deftest is testing]]
            [jepsen.checker :as checker]
            [jepsen.history :as h]
            [rustfs.jepsen.admin :as admin]
            [rustfs.jepsen.advanced-checkers :as ac]
            [rustfs.jepsen.advanced-workloads :as aw]
            [rustfs.jepsen.core :as core]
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
        base [{:process 0 :type :invoke :f :upgrade-put :value {:key "upg-k-0" :body "v1"}}
              {:process 0 :type :ok     :f :upgrade-put :value {:key "upg-k-0" :sha256 "sha-1"}}
              {:process :nemesis :type :info :f :upgrade-node :value {:node "n1" :direction :upgrade}}
              {:process 1 :type :invoke :f :upgrade-get :value {:key "upg-k-0"}}
              {:process 1 :type :ok     :f :upgrade-get :value {:key "upg-k-0" :found? true :status 200 :sha256 "sha-1"}}
              {:process 2 :type :ok     :f :cluster-health-probe :value {:endpoint "http://n2:9000" :cluster-status 200 :quorum-holds? true}}
              {:process :nemesis :type :info :f :rollback-node :value {:node "n1" :direction :rollback}}
              {:process 0 :type :ok     :f :upgrade-final-verify
               :value {:endpoint "http://n1:9000" :cluster-health-status 200
                       :objects {"upg-k-0" {:found? true :sha256 "sha-1"}}}}
              {:process 1 :type :ok     :f :upgrade-final-verify
               :value {:endpoint "http://n2:9000" :cluster-health-status 200
                       :objects {"upg-k-0" {:found? true :sha256 "sha-1"}}}}]]
    (testing "PASS on clean upgrade + rollback with 0 GET 503, health 200, and exact SHA-256"
      (is (true? (:valid? (checker/check chk nil (mk-history base) {})))))
    (testing ":unknown when rollback transition or health probes are missing"
      (let [no-rollback (remove #(= :rollback-node (:f %)) base)
            no-health (remove #(= :cluster-health-probe (:f %)) base)]
        (is (= :unknown (:valid? (checker/check chk nil (mk-history no-rollback) {}))))
        (is (= :unknown (:valid? (checker/check chk nil (mk-history no-health) {}))))))
    (testing "FAIL on mixed-version GET 503, non-200 cluster health, or payload corruption"
      (let [get-503 (conj base {:process 1 :type :fail :f :upgrade-get
                                :value {:key "upg-k-0" :status 503 :http-503? true}
                                :error [:indeterminate 503 "ServiceUnavailable" "503"]})
            bad-health (assoc-in base [5 :value :cluster-status] 503)
            corrupt (assoc-in base [7 :value :objects "upg-k-0" :sha256] "corrupt")]
        (is (= :mixed-version-get-503 (-> (checker/check chk nil (mk-history get-503) {}) :errors first :type)))
        (is (= :cluster-health-not-200-with-quorum (-> (checker/check chk nil (mk-history bad-health) {}) :errors first :type)))
        (is (= :upgrade-payload-corrupted (-> (checker/check chk nil (mk-history corrupt) {}) :errors first :type)))))))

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
        base [{:process 0 :type :ok :f :table-rename :value {:src-ns "ns_a" :dst-ns "ns_b" :status 204}}
              {:process 1 :type :ok :f :table-snapshot-commit :value {:base-token "t0" :snapshot-id "s1"}}
              {:process 0 :type :ok :f :table-rename-final-verify
               :value {:endpoint "http://n1:9000"
                       :catalog-tables {:ns-a [] :ns-b ["tbl_chaos"]}
                       :active-rename-id-stuck? false
                       :post-heal-rename-503? false
                       :table-lost? false
                       :table-duplicated? false
                       :rename-attempts-observed? true}}
              {:process 1 :type :ok :f :table-rename-final-verify
               :value {:endpoint "http://n2:9000"
                       :catalog-tables {:ns-a [] :ns-b ["tbl_chaos"]}
                       :active-rename-id-stuck? false
                       :post-heal-rename-503? false
                       :table-lost? false
                       :table-duplicated? false
                       :rename-attempts-observed? true}}]]
    (testing "PASS when warehouse recovers cleanly with matching cross-node catalog metadata"
      (is (true? (:valid? (checker/check chk nil (mk-history base) {})))))
    (testing ":unknown when S3 Tables is unconfigured or no rename attempts observed"
      (is (= :unknown (:valid? (checker/check chk nil (mk-history [{:process 0 :type :ok :f :table-rename-final-verify
                                                                    :value {:unconfigured? true}}]) {}))))
      (is (= :unknown (:valid? (checker/check chk nil (mk-history [(assoc-in (nth base 2) [:value :rename-attempts-observed?] false)]) {})))))
    (testing "FAIL on permanent 503 active_rename_id wedge, cross-node divergence, or table lost"
      (let [wedged (assoc-in base [2 :value :active-rename-id-stuck?] true)
            diverged (assoc-in base [3 :value :catalog-tables] {:ns-a ["tbl_chaos"] :ns-b []})
            lost (assoc-in base [2 :value :table-lost?] true)]
        (is (= :permanent-503-active-rename-id-wedge (-> (checker/check chk nil (mk-history wedged) {}) :errors first :type)))
        (is (= :cross-node-table-catalog-divergence (-> (checker/check chk nil (mk-history diverged) {}) :errors first :type)))
        (is (= :table-lost-during-rename (-> (checker/check chk nil (mk-history lost) {}) :errors first :type)))))))

;; ---------------------------------------------------------------------------
;; 8. :versioned-site-repl-bulk-purge
;; ---------------------------------------------------------------------------

(deftest versioned-site-repl-bulk-purge-checker-test
  (let [chk (ac/versioned-site-repl-bulk-purge-checker)
        base [{:process 0 :type :ok :f :site-bulk-delete-objects
               :value {:requested 1000 :with-version-id? true :deleted-count 1000
                       :error-count 0 :service-unavailable-errors []}}
              {:process 0 :type :ok :f :site-bulk-purge-verify
               :value {:site-a-versions {:versions [] :delete-markers [{:key "k1" :version-id "dm1"}]}
                       :site-b-versions {:versions [] :delete-markers [{:key "k1" :version-id "dm1"}]}
                       :peak-site-b-bytes 10485760
                       :post-purge-site-b-bytes 1048576}}]]
    (testing "PASS with 0 ServiceUnavailable batch errors, identical Site A/B versions, and reclaimed Site B space"
      (is (true? (:valid? (checker/check chk nil (mk-history base) {})))))
    (testing ":unknown when dual-site unconfigured or no bulk delete batch executed"
      (is (= :unknown (:valid? (checker/check chk nil (mk-history [{:process 0 :type :ok :f :site-bulk-purge-verify :value {:unconfigured? true}}]) {}))))
      (is (= :unknown (:valid? (checker/check chk nil (mk-history [(second base)]) {})))))
    (testing "FAIL on ServiceUnavailable batch failure, ListObjectVersions divergence, or unreclaimed Site B usage"
      (let [su-err (assoc-in base [0 :value :service-unavailable-errors] [{:key "k1" :code "ServiceUnavailable"}])
            diverge (assoc-in base [1 :value :site-b-versions :versions] [{:key "k-orphan" :version-id "v9"}])
            no-reclaim (assoc-in base [1 :value :post-purge-site-b-bytes] 10485760)]
        (is (= :bulk-delete-service-unavailable (-> (checker/check chk nil (mk-history su-err) {}) :errors first :type)))
        (is (= :site-list-object-versions-divergence (-> (checker/check chk nil (mk-history diverge) {}) :errors first :type)))
        (is (= :site-b-disk-usage-not-reclaimed (-> (checker/check chk nil (mk-history no-reclaim) {}) :errors first :type)))))))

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
        good [{:process 0 :type :ok :f :fresh-mrf-verify
               :value {:admin-unavailable? false
                       :held-unverified-legacy 0
                       :scanner-cycles-completed? true
                       :bkp-quorum-stalled? false
                       :retry-bucket-storm? false}}]]
    (testing "PASS when held_unverified_legacy == 0 and scanner completes cycles past corrupt .bkp"
      (is (true? (:valid? (checker/check chk nil (mk-history good) {})))))
    (testing ":unknown when admin unavailable or required fields missing"
      (is (= :unknown (:valid? (checker/check chk nil (mk-history []) {}))))
      (is (= :unknown (:valid? (checker/check chk nil (mk-history [(assoc-in (first good) [:value :admin-unavailable?] true)]) {}))))
      (is (= :unknown (:valid? (checker/check chk nil (mk-history [(update (first good) :value dissoc :held-unverified-legacy)]) {})))))
    (testing "FAIL when held_unverified_legacy > 0 or scanner stalls on unreadable .usage-cache.bin.bkp"
      (let [legacy-nonzero (assoc-in good [0 :value :held-unverified-legacy] 4)
            stalled (assoc-in good [0 :value :scanner-cycles-completed?] false)
            retry-storm (assoc-in good [0 :value :retry-bucket-storm?] true)]
        (is (= :fresh-cluster-held-unverified-legacy-nonzero
               (-> (checker/check chk nil (mk-history legacy-nonzero) {}) :errors first :type)))
        (is (= :scanner-stalled-by-unreadable-usage-bkp
               (-> (checker/check chk nil (mk-history stalled) {}) :errors first :type)))
        (is (= :usage-bkp-retry-bucket-storm
               (-> (checker/check chk nil (mk-history retry-storm) {}) :errors first :type)))))))
