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
        put-ok [{:process 0 :type :invoke :f :durable-put :value {:key "crash-k-1" :seed 1 :size 4096}}
                {:process 0 :type :ok     :f :durable-put :value {:key "crash-k-1" :sha256 "sha1"}}]
        verify-n1 {:process 0 :type :ok :f :crash-final-verify
                   :value {:endpoint "http://n1:9000"
                           :listed-keys ["crash-k-1"]
                           :duplicate-in-list? false
                           :objects {"crash-k-1" {:found? true :sha256 "sha1"}}}}
        verify-n2 (assoc-in verify-n1 [:value :endpoint] "http://n2:9000")]
    (testing "accepts full cross-node survival after power-loss crashes"
      (is (true? (:valid? (checker/check chk nil (mk-history (concat put-ok [verify-n1 verify-n2])) {})))))
    (testing "returns :unknown on empty or unverified histories"
      (is (= :unknown (:valid? (checker/check chk nil (mk-history put-ok) {}))))
      (is (= :unknown (:valid? (checker/check chk nil (mk-history [verify-n1]) {})))))
    (testing "rejects lost acknowledged write, corruption, and cross-node divergence"
      (let [lost (assoc-in verify-n1 [:value :objects "crash-k-1"] {:found? false})
            corrupt (assoc-in verify-n1 [:value :objects "crash-k-1"] {:found? true :sha256 "bad"})]
        (is (= :acknowledged-write-lost-after-crash
               (-> (checker/check chk nil (mk-history (concat put-ok [lost])) {}) :errors first :type)))
        (is (= :payload-corrupted-after-crash
               (-> (checker/check chk nil (mk-history (concat put-ok [corrupt])) {}) :errors first :type)))
        (is (false? (:valid? (checker/check chk nil (mk-history (concat put-ok [verify-n1 (assoc-in verify-n2 [:value :objects "crash-k-1"] {:found? false})])) {}))))))))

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
    (testing "allows cross-request Head/Get ETag transition only when a concurrent mutation overlaps the read"
      (let [concurrent-history
            (mk-history
             (concat put
                     [{:process 1 :type :invoke :f :coherence-read :value {:key "coh-0"}}
                      {:process 2 :type :invoke :f :coherence-put  :value {:key "coh-0" :body "v2"}}
                      {:process 2 :type :ok     :f :coherence-put  :value {:key "coh-0" :sha256 "sha2"}}
                      {:process 1 :type :ok     :f :coherence-read
                       :value {:key "coh-0" :found? true :head-etag "e1" :get-etag "e2" :range-etag "e2"
                               :head-len 2 :get-len 2 :sha256 "sha2" :range-ok? true}}
                      (assoc-in final-ok [:value :objects "coh-0" :sha256] "sha2")]))
            corrupt-same-etag-range
            (assoc-in concurrent-history [5 :value :range-ok?] false)]
        (is (true? (:valid? (checker/check chk nil concurrent-history {}))))
        (is (= :range-get-content-mismatch
               (-> (checker/check chk nil corrupt-same-etag-range {}) :errors first :type)))))
    (testing "accepts indeterminate (:info) PutObject and CopyObject that finish after SIGCONT resume"
      (let [resumed-history
            (mk-history
             [{:process 0 :type :invoke :f :coherence-put  :value {:key "coh-0" :body "v1"}}
              {:process 0 :type :ok     :f :coherence-put  :value {:key "coh-0" :sha256 "sha1"}}
              ;; Worker 1 times out on paused node while writing sha-paused, before Worker 2 commits sha2
              {:process 1 :type :invoke :f :coherence-put  :value {:key "coh-0" :body "vpaused"}}
              {:process 1 :type :info   :f :coherence-put  :value {:key "coh-0" :sha256 "sha-paused"}}
              ;; Worker 3 times out on CopyObject from coh-0 -> coh-copy-0
              {:process 3 :type :invoke :f :coherence-copy :value {:src-key "coh-0" :dst-key "coh-copy-0"}}
              {:process 3 :type :info   :f :coherence-copy :value {:src-key "coh-0" :dst-key "coh-copy-0"}}
              {:process 2 :type :invoke :f :coherence-put  :value {:key "coh-0" :body "v2"}}
              {:process 2 :type :ok     :f :coherence-put  :value {:key "coh-0" :sha256 "sha2"}}
              ;; After SIGCONT, Worker 1 and Worker 3 complete on the resumed server
              {:process 0 :type :ok     :f :coherence-final-verify
               :value {:endpoint "http://n1:9000"
                       :objects {"coh-0" {:found? true :sha256 "sha-paused"}
                                 "coh-copy-0" {:found? true :sha256 "sha2"}}
                       :leaked-locks []}}])]
        (is (true? (:valid? (checker/check chk nil resumed-history {}))))))
    (testing "rejects acknowledged CopyObject from a deleted source with no legal digest"
      (let [bad-copy-history
            (mk-history
             [{:process 0 :type :invoke :f :coherence-put    :value {:key "coh-0" :body "v1"}}
              {:process 0 :type :ok     :f :coherence-put    :value {:key "coh-0" :sha256 "sha1"}}
              {:process 0 :type :invoke :f :coherence-delete :value {:key "coh-0"}}
              {:process 0 :type :ok     :f :coherence-delete :value {:key "coh-0"}}
              {:process 1 :type :invoke :f :coherence-copy   :value {:src-key "coh-0" :dst-key "coh-copy-0"}}
              {:process 1 :type :ok     :f :coherence-copy   :value {:key "coh-copy-0" :src-key "coh-0"}}
              {:process 0 :type :ok     :f :coherence-final-verify
               :value {:endpoint "http://n1:9000"
                       :objects {"coh-0" {:found? false}
                                 "coh-copy-0" {:found? true :sha256 "bogus-sha"}}
                       :leaked-locks []}}])]
        (is (= :copy-from-deleted-or-missing-source
               (-> (checker/check chk nil bad-copy-history {}) :errors first :type)))))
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
