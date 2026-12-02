(ns rustfs.jepsen.storage-checker-test
  "Positive, negative, and anti-vacuous unit tests for the 5 core storage-engine
  chaos workloads and checkers added during the full Jepsen audit."
  (:require [clojure.test :refer [deftest is testing]]
            [jepsen.checker :as checker]
            [jepsen.history :as h]
            [rustfs.jepsen.checker :as rcheck]
            [rustfs.jepsen.storage-workloads :as stw]
            [rustfs.jepsen.workloads :as workloads]))

(defn- mk-history [ops]
  (h/history (map-indexed (fn [i op] (merge {:index i :time (* i 1000000)} op)) ops)))

(deftest storage-workloads-registry-test
  (is (= #{:crash-recovery :bitrot-heal :batch-delete :dlock-cache-coherence :bucket-lifecycle :hdd-slow-disk}
         (set (keys stw/storage-workloads))))
  (doseq [k (keys stw/storage-workloads)]
    (is (contains? workloads/workloads k))))

(deftest crash-recovery-checker-test
  (let [chk (rcheck/crash-recovery-checker)
        keys (vec (sort (vals rcheck/crash-recovery-sentinels)))
        puts (mapv (fn [k] {:process 0 :type :ok :f :durable-put
                             :value {:key k :sha256 (str "sha-" k) :etag (str "etag-" k)}}) keys)
        killed {:process :nemesis :type :info :f :crash-all :value {"n1" :killed "n2" :killed}}
        restarted {:process :nemesis :type :info :f :restart-all :value {"n1" :started "n2" :started}}
        verify-n1 {:process 0 :type :ok :f :crash-final-verify
                   :value {:endpoint "http://n1:9000" :listed-keys keys
                           :objects (into {} (map (fn [k] [k {:found? true :sha256 (str "sha-" k)
                                                            :etag (str "etag-" k)}]) keys))}}
        verify-n2 (assoc-in verify-n1 [:value :endpoint] "http://n2:9000")
        check #(checker/check chk {:nodes ["n1" "n2"]} (mk-history %) {})
        crash (into puts [killed restarted])
        complete (into crash [verify-n1 verify-n2])
        first-key (first keys)]
    (testing "passes with immutable pre-crash objects, confirmed restart, and readback from each node"
      (is (true? (:valid? (check complete)))))
    (testing "missing crash, restart, sentinel timing, or endpoint yields unknown"
      (doseq [ops [(into puts [verify-n1 verify-n2])
                   (into puts [killed verify-n1 verify-n2])
                   (into [killed restarted] (concat puts [verify-n1 verify-n2]))
                   (conj crash verify-n1)
                   (into (conj puts (assoc-in killed [:value "n2"] :inactive-pool-node))
                         [restarted verify-n1 verify-n2])]]
        (is (= :unknown (:valid? (check ops))))))
    (testing "detects loss, corruption, ETag changes, and phantom keys"
      (doseq [[probe error] [[(assoc-in verify-n1 [:value :objects first-key] {:found? false})
                             :acknowledged-write-lost-after-crash]
                            [(assoc-in verify-n1 [:value :objects first-key :sha256] "wrong")
                             :payload-corrupted-after-crash]
                            [(assoc-in verify-n1 [:value :objects first-key :etag] "wrong")
                             :sentinel-etag-changed-after-crash]
                            [(update-in verify-n1 [:value :listed-keys] conj "phantom")
                             :phantom-key-after-crash]]]
        (is (false? (:valid? (check (conj crash probe)))))
        (is (some #{error} (map :type (:errors (check (conj crash probe))))))))))

(deftest bitrot-heal-checker-test
  (let [chk (rcheck/bitrot-heal-checker)
        put {:process 0 :type :ok :f :ec-put :value {:key "ec-0" :sha256 "full-sha" :size 300000}}
        range-ok {:process 1 :type :ok :f :ec-range-get
                  :value {:key "ec-0" :start 100 :end 8291 :found? true
                          :expected-sha256 "slice-sha" :actual-sha256 "slice-sha"}}
        final-ok {:process 0 :type :ok :f :bitrot-final-verify
                  :value {:corruption-injected? true :heal-succeeded? true
                          :physical-shards-healed? true :payload-mismatches 0 :range-mismatches 0}}]
    (testing "accepts injected corruption + deep heal + physical repair + exact full & range reads"
      (is (true? (:valid? (checker/check chk nil (mk-history [put range-ok final-ok]) {})))))
    (testing "returns :unknown when corruption was never injected or heal did not succeed"
      (is (= :unknown (:valid? (checker/check chk nil (mk-history [put (assoc-in final-ok [:value :corruption-injected?] false)]) {}))))
      (is (= :unknown (:valid? (checker/check chk nil (mk-history [put (assoc-in final-ok [:value :heal-succeeded?] false)]) {})))))
    (testing "rejects range-read bitrot corruption and unhealed physical on-disk shards"
      (let [bad-range (assoc-in range-ok [:value :actual-sha256] "wrong-slice")
            unhealed (assoc-in final-ok [:value :physical-shards-healed?] false)]
        (is (= :range-read-bitrot-corruption
               (-> (checker/check chk nil (mk-history [put bad-range final-ok]) {}) :errors first :type)))
        (is (= :on-disk-shards-not-physically-healed
               (-> (checker/check chk nil (mk-history [put range-ok unhealed]) {}) :errors first :type)))))
    (testing "accepts concurrent overlapping :ok and :info PUTs without false mismatch, while rejecting corrupt and stale reads"
      (let [overlapping-ok
            [{:process 0 :type :invoke :f :ec-put :value {:key "ec-0" :seed 1 :size 300000}}
             {:process 1 :type :invoke :f :ec-put :value {:key "ec-0" :seed 2 :size 300000}}
             {:process 2 :type :invoke :f :ec-get :value {:key "ec-0"}}
             {:process 0 :type :ok     :f :ec-put :value {:key "ec-0" :sha256 "sha-1" :size 300000 :version-id "v1"}}
             {:process 1 :type :info   :f :ec-put :value {:key "ec-0" :sha256 "sha-2" :size 300000}}
             {:process 2 :type :ok     :f :ec-get :value {:key "ec-0" :found? true :actual-sha256 "sha-2"}}
             {:process 3 :type :invoke :f :ec-get :value {:key "ec-0"}}
             {:process 3 :type :ok     :f :ec-get :value {:key "ec-0" :found? true :actual-sha256 "sha-1"}}
             final-ok]
            corrupt-digest
            (assoc-in overlapping-ok [5 :value :actual-sha256] "corrupt-unwritten-sha")
            stale-sequential
            [{:process 0 :type :invoke :f :ec-put :value {:key "ec-0" :seed 1 :size 300000}}
             {:process 0 :type :ok     :f :ec-put :value {:key "ec-0" :sha256 "sha-1" :size 300000}}
             {:process 0 :type :invoke :f :ec-put :value {:key "ec-0" :seed 2 :size 300000}}
             {:process 0 :type :ok     :f :ec-put :value {:key "ec-0" :sha256 "sha-2" :size 300000}}
             {:process 1 :type :invoke :f :ec-get :value {:key "ec-0"}}
             {:process 1 :type :ok     :f :ec-get :value {:key "ec-0" :found? true :actual-sha256 "sha-1"}}
             final-ok]
            post-quiescence-diverge
            [{:process 0 :type :invoke :f :ec-put :value {:key "ec-0" :seed 1 :size 300000}}
             {:process 0 :type :ok     :f :ec-put :value {:key "ec-0" :sha256 "sha-1" :size 300000}}
             (assoc-in final-ok [:value :objects] {"ec-0" {:found? true :sha256 "sha-1"}})
             (-> final-ok
                 (assoc-in [:value :endpoint] "http://n2:9000")
                 (assoc-in [:value :objects] {"ec-0" {:found? true :sha256 "sha-old"}}))]]
        (is (true? (:valid? (checker/check chk nil (mk-history overlapping-ok) {}))))
        (is (= :full-read-bitrot-corruption
               (-> (checker/check chk nil (mk-history corrupt-digest) {}) :errors first :type)))
        (is (= :full-read-bitrot-corruption
               (-> (checker/check chk nil (mk-history stale-sequential) {}) :errors first :type)))
        (is (false? (:valid? (checker/check chk nil (mk-history post-quiescence-diverge) {}))))))))

(deftest batch-delete-checker-test
  (let [chk (rcheck/batch-delete-checker)
        base [{:process 0 :type :invoke :f :batch-put :value {:key "batch-plain-1"}}
              {:process 0 :type :ok     :f :batch-put :value {:key "batch-plain-1" :sha256 "p1"}}
              {:process 0 :type :invoke :f :batch-put :value {:key "batch-plain-2"}}
              {:process 0 :type :ok     :f :batch-put :value {:key "batch-plain-2" :sha256 "p2"}}
              {:process 0 :type :ok     :f :batch-put-worm :value {:key "batch-worm-0" :sha256 "w0" :version-id "v1"}}
              {:process 1 :type :invoke :f :batch-delete}
              {:process 1 :type :ok     :f :batch-delete
               :value {:requested-keys ["batch-plain-1" "batch-worm-0"]
                       :deleted [{:key "batch-plain-1"}]
                       :errors [{:key "batch-worm-0" :code "AccessDenied"}]}}]
        verify-ok {:process 0 :type :ok :f :batch-final-verify
                   :value {:endpoint "http://n1:9000"
                           :listed-keys ["batch-plain-2" "batch-worm-0"]
                           :worm-checks {"batch-worm-0" {:found? true :sha256 "w0"}}}}]
    (testing "accepts clean mixed batch delete with WORM preserved"
      (is (true? (:valid? (checker/check chk nil (mk-history (conj base verify-ok)) {})))))
    (testing "rejects WORM deleted in batch, resurrected deleted key, and lost live key"
      (let [worm-breach (assoc-in base [6 :value :deleted] [{:key "batch-plain-1"} {:key "batch-worm-0"}])
            resurrected (assoc-in verify-ok [:value :listed-keys] ["batch-plain-1" "batch-plain-2" "batch-worm-0"])
            worm-lost (assoc-in verify-ok [:value :worm-checks "batch-worm-0"] {:found? false})]
        (is (= :worm-object-deleted-in-batch
               (-> (checker/check chk nil (mk-history (conj worm-breach verify-ok)) {}) :errors first :type)))
        (is (= :batch-deleted-key-resurrected
               (-> (checker/check chk nil (mk-history (conj base resurrected)) {}) :errors first :type)))
        (is (= :batch-worm-object-lost-or-corrupt
               (-> (checker/check chk nil (mk-history (conj base worm-lost)) {}) :errors first :type)))))))

(deftest dlock-cache-coherence-checker-test
  (let [chk (rcheck/dlock-cache-coherence-checker)
        put [{:process 0 :type :invoke :f :coherence-put :value {:key "coh-0" :body "v1"}}
             {:process 0 :type :ok     :f :coherence-put :value {:key "coh-0" :sha256 "sha1"}}]
        read-ok {:process 1 :type :ok :f :coherence-read
                 :value {:key "coh-0" :found? true :head-etag "e1" :get-etag "e1"
                         :head-len 2 :get-len 2 :sha256 "sha1" :range-ok? true}}
        final-ok {:process 0 :type :ok :f :coherence-final-verify
                  :value {:endpoint "http://n1:9000"
                          :objects {"coh-0" {:found? true :sha256 "sha1"}}
                          :leaked-locks []}}]
    (testing "accepts coherent Head/Get/Range and zero leaked locks"
      (is (true? (:valid? (checker/check chk nil (mk-history (concat put [read-ok final-ok])) {})))))
    (testing "rejects Head/Get ETag mismatch, stale cached overwrite, and orphaned distributed locks"
      (is (= :head-get-etag-mismatch
             (-> (checker/check chk nil (mk-history (concat put [(assoc-in read-ok [:value :head-etag] "stale") final-ok])) {})
                 :errors first :type)))
      (is (= :stale-cached-overwrite-value
             (-> (checker/check chk nil (mk-history (concat put [(assoc-in final-ok [:value :objects "coh-0" :sha256] "old")])) {})
                 :errors first :type)))
      (is (= :orphaned-distributed-locks-after-heal
             (-> (checker/check chk nil (mk-history (concat put [(assoc-in final-ok [:value :leaked-locks] [{"resource" "jepsen/coh-0"}])])) {})
                 :errors first :type))))))

(deftest bucket-lifecycle-checker-test
  (let [chk (rcheck/bucket-lifecycle-checker)
        ops [{:process 0 :type :invoke :f :create-bucket :value {:bucket "b-0"}}
             {:process 0 :type :ok     :f :create-bucket :value {:bucket "b-0"}}
             {:process 0 :type :invoke :f :create-bucket :value {:bucket "b-1"}}
             {:process 0 :type :ok     :f :create-bucket :value {:bucket "b-1"}}
             {:process 0 :type :invoke :f :delete-bucket :value {:bucket "b-1"}}
             {:process 0 :type :ok     :f :delete-bucket :value {:bucket "b-1"}}
             {:process 1 :type :ok     :f :recreate-bucket :value {:bucket "b-rec"}}]
        verify-ok {:process 0 :type :ok :f :bucket-final-verify
                   :value {:endpoint "http://n1:9000"
                           :buckets ["b-0" "b-rec"]
                           :stale-objects-in-recreated {"b-rec" []}}}]
    (testing "accepts clean bucket lifecycle and clean recreate"
      (is (true? (:valid? (checker/check chk nil (mk-history (conj ops verify-ok)) {})))))
    (testing "rejects non-empty bucket deletion, resurrected bucket (#9647), and stale object ghosting"
      (let [non-empty (conj ops {:process 1 :type :ok :f :delete-non-empty-bucket :value {:bucket "b-guard"}} verify-ok)
            resurrected (conj ops (assoc-in verify-ok [:value :buckets] ["b-0" "b-1" "b-rec"]))
            ghost (conj ops (assoc-in verify-ok [:value :stale-objects-in-recreated "b-rec"] ["pre-delete-ghost"]))]
        (is (= :non-empty-bucket-deleted (-> (checker/check chk nil (mk-history non-empty) {}) :errors first :type)))
        (is (= :deleted-bucket-resurrected (-> (checker/check chk nil (mk-history resurrected) {}) :errors first :type)))
        (is (= :old-objects-resurrected-after-bucket-recreate (-> (checker/check chk nil (mk-history ghost) {}) :errors first :type)))))))

(deftest hdd-slow-disk-checker-test
  (let [chk (rcheck/hdd-slow-disk-checker)
        put [{:process 0 :type :invoke :f :hdd-put :value {:key "hdd-k-0" :seed 1 :size 32768}}
             {:process 0 :type :ok     :f :hdd-put :value {:key "hdd-k-0" :sha256 "s1" :latency-ms 42.5}}]
        read-ok {:process 1 :type :ok :f :hdd-get
                 :value {:key "hdd-k-0" :found? true :actual-sha256 "s1" :valid-shas #{"s1"} :latency-ms 18.0}}
        final-ok {:process 0 :type :ok :f :hdd-final-verify
                  :value {:endpoint "http://n1:9000"
                          :objects {"hdd-k-0" {:found? true :sha256 "s1"}}
                          :scanner-concurrency-limit 4}}]
    (testing "accepts zero-loss HDD slow-disk run with recovered scanner concurrency"
      (let [res (checker/check chk nil (mk-history (concat put [read-ok final-ok])) {})]
        (is (true? (:valid? res)))
        (is (= 42.5 (get-in res [:put-latency-ms :p50])))))
    (testing "returns :unknown if reads or puts or final verifies are absent"
      (is (= :unknown (:valid? (checker/check chk nil (mk-history (concat put [final-ok])) {})))))
    (testing "rejects lost write, mid-run corrupt read, pinned scanner concurrency, and node divergence"
      (is (= :hdd-slow-disk-lost-acknowledged-write
             (-> (checker/check chk nil (mk-history (concat put [read-ok (assoc-in final-ok [:value :objects "hdd-k-0"] {:found? false})])) {})
                 :errors first :type)))
      (is (= :hdd-mid-run-corrupt-read
             (-> (checker/check chk nil (mk-history (concat put [(assoc-in read-ok [:value :actual-sha256] "bad") final-ok])) {})
                 :errors first :type)))
      (is (= :scanner-concurrency-stuck-at-one-after-slow-disk
             (-> (checker/check chk nil (mk-history (concat put [read-ok (assoc-in final-ok [:value :scanner-concurrency-limit] 1)])) {})
                 :errors first :type))))
    (testing "accepts overlapping in-flight :ok/:info PUTs observed by concurrent GETs, while rejecting corrupt and stale reads"
      (let [concurrent-ok
            [{:process 0 :type :invoke :f :hdd-put :value {:key "hdd-k-0" :seed 1 :size 32768}}
             {:process 0 :type :ok     :f :hdd-put :value {:key "hdd-k-0" :sha256 "s1" :latency-ms 20.0}}
             {:process 2 :type :invoke :f :hdd-get :value {:key "hdd-k-0"}}
             {:process 1 :type :invoke :f :hdd-put :value {:key "hdd-k-0" :seed 2 :size 32768}}
             {:process 1 :type :info   :f :hdd-put :value {:key "hdd-k-0" :sha256 "s2"}}
             ;; Even if client snapshotted stale :valid-shas #{"s1"} pre-read, history shows s2 overlapped!
             {:process 2 :type :ok     :f :hdd-get :value {:key "hdd-k-0" :found? true :actual-sha256 "s2" :valid-shas #{"s1"} :latency-ms 30.0}}
             (assoc-in final-ok [:value :objects "hdd-k-0"] {:found? true :sha256 "s2"})]
            corrupt-concurrent
            (assoc-in concurrent-ok [5 :value :actual-sha256] "unwritten-corrupt")
            stale-after-overwrite
            [{:process 0 :type :invoke :f :hdd-put :value {:key "hdd-k-0" :seed 1 :size 32768}}
             {:process 0 :type :ok     :f :hdd-put :value {:key "hdd-k-0" :sha256 "s1" :latency-ms 10.0}}
             {:process 0 :type :invoke :f :hdd-put :value {:key "hdd-k-0" :seed 2 :size 32768}}
             {:process 0 :type :ok     :f :hdd-put :value {:key "hdd-k-0" :sha256 "s2" :latency-ms 10.0}}
             {:process 2 :type :invoke :f :hdd-get :value {:key "hdd-k-0"}}
             {:process 2 :type :ok     :f :hdd-get :value {:key "hdd-k-0" :found? true :actual-sha256 "s1" :valid-shas #{"s1" "s2"} :latency-ms 15.0}}
             (assoc-in final-ok [:value :objects "hdd-k-0"] {:found? true :sha256 "s2"})]]
        (is (true? (:valid? (checker/check chk nil (mk-history concurrent-ok) {}))))
        (is (= :hdd-mid-run-corrupt-read
               (-> (checker/check chk nil (mk-history corrupt-concurrent) {}) :errors first :type)))
        (is (= :hdd-mid-run-corrupt-read
               (-> (checker/check chk nil (mk-history stale-after-overwrite) {}) :errors first :type)))))))
