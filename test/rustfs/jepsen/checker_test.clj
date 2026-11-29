(ns rustfs.jepsen.checker-test
  (:require [clojure.test :refer [deftest is testing]]
            [jepsen.checker :as checker]
            [jepsen.history :as h]
            [rustfs.jepsen.checker :as rcheck]
            [rustfs.jepsen.s3 :as s3]
            [rustfs.jepsen.workloads :as rwork]))

(defn- mk-history
  [ops]
  (h/history
   (map-indexed (fn [idx op]
                  (merge {:index idx :time (* idx 1000000)} op))
                ops)))

(deftest nemesis-exception-makes-the-fault-campaign-inconclusive
  (let [chk (rcheck/nemesis-exceptions-checker)
        fault {:process :nemesis :type :info :f :fail-drive}
        error {:cause "cannot change drive mode"}
        failed-heal (assoc fault :f :restore-drive :exception error :error (:cause error))]
    (is (true? (:valid? (checker/check chk nil (mk-history []) {}))))
    (is (true? (:valid? (checker/check chk nil (mk-history [fault]) {}))))
    (is (true? (:valid? (checker/check chk nil (mk-history [(assoc fault :process 0 :exception error)]) {}))))
    (let [result (checker/check chk nil (mk-history [fault failed-heal]) {})]
      (is (= :unknown (:valid? result)))
      (is (= 1 (:error-count result)))
      (is (= [{:index 1 :f :restore-drive :error "cannot change drive mode"}]
             (:errors result)))
      (is (false? (checker/merge-valid [false (:valid? result)]))))))

(deftest knossos-s3-register-linearizability-test
  (let [chk (rcheck/linearizable-register-checker)]
    (testing "accepts a valid linearizable PUT -> GET -> CAS -> DELETE history"
      (let [hist (mk-history
                  [{:process 0 :type :invoke :f :write :value 1}
                   {:process 0 :type :ok     :f :write :value 1}
                   {:process 1 :type :invoke :f :read  :value nil}
                   {:process 1 :type :ok     :f :read  :value 1}
                   {:process 0 :type :invoke :f :cas   :value [1 2]}
                   {:process 0 :type :ok     :f :cas   :value [1 2]}
                   {:process 1 :type :invoke :f :read  :value nil}
                   {:process 1 :type :ok     :f :read  :value 2}
                   {:process 0 :type :invoke :f :delete :value nil}
                   {:process 0 :type :ok     :f :delete :value nil}
                   {:process 1 :type :invoke :f :read  :value nil}
                   {:process 1 :type :ok     :f :read  :value nil}])]
        (is (true? (:valid? (checker/check chk nil hist {}))))))

    (testing "rejects a stale read after an acknowledged overwrite"
      (let [hist (mk-history
                  [{:process 0 :type :invoke :f :write :value 1}
                   {:process 0 :type :ok     :f :write :value 1}
                   {:process 0 :type :invoke :f :write :value 2}
                   {:process 0 :type :ok     :f :write :value 2}
                   {:process 1 :type :invoke :f :read  :value nil}
                   {:process 1 :type :ok     :f :read  :value 1}])]
        (is (false? (:valid? (checker/check chk nil hist {}))))))

    (testing "rejects concurrent double-success CAS from same expected value"
      (let [hist (mk-history
                  [{:process 0 :type :invoke :f :write :value 1}
                   {:process 0 :type :ok     :f :write :value 1}
                   {:process 1 :type :invoke :f :cas   :value [1 2]}
                   {:process 2 :type :invoke :f :cas   :value [1 3]}
                   {:process 1 :type :ok     :f :cas   :value [1 2]}
                   {:process 2 :type :ok     :f :cas   :value [1 3]}])]
        (is (false? (:valid? (checker/check chk nil hist {}))))))))

(deftest elle-list-append-checker-test
  (let [chk (rcheck/elle-append-checker)]
    (testing "accepts a valid strictly serializable append history"
      (let [hist (mk-history
                  [{:process 0 :type :invoke :f :txn :value [[:append 0 1]]}
                   {:process 0 :type :ok     :f :txn :value [[:append 0 1]]}
                   {:process 1 :type :invoke :f :txn :value [[:append 0 2]]}
                   {:process 1 :type :ok     :f :txn :value [[:append 0 2]]}
                   {:process 2 :type :invoke :f :txn :value [[:r 0 nil]]}
                   {:process 2 :type :ok     :f :txn :value [[:r 0 [1 2]]]}])]
        (is (true? (:valid? (checker/check chk nil hist {}))))))

    (testing "rejects an aborted read (G1a) anomaly"
      (let [hist (mk-history
                  [{:process 0 :type :invoke :f :txn :value [[:append 0 1]]}
                   {:process 0 :type :fail   :f :txn :value [[:append 0 1]]}
                   {:process 1 :type :invoke :f :txn :value [[:r 0 nil]]}
                   {:process 1 :type :ok     :f :txn :value [[:r 0 [1]]]}])]
        (is (false? (:valid? (checker/check chk nil hist {}))))))))

(deftest versioned-multipart-and-list-checkers-test
  (testing "versioned checker accepts durable versions and rejects lost version"
    (let [chk (rcheck/versioned-checker)
          good (mk-history
                [{:process 0 :type :ok :f :put-version :value {:key "ver-0" :version-id "v1" :sha256 "aaa"}}
                 {:process 1 :type :ok :f :get-version :value {:key "ver-0" :version-id "v1" :found? true :sha256 "aaa"}}
                 {:process 0 :type :ok :f :final-list-versions :value {:versions [{:key "ver-0" :version-id "v1"}]}}])
          bad (mk-history
               [{:process 0 :type :ok :f :put-version :value {:key "ver-0" :version-id "v1" :sha256 "aaa"}}
                {:process 1 :type :ok :f :get-version :value {:key "ver-0" :version-id "v1" :found? false}}])]
      (is (true? (:valid? (checker/check chk nil good {}))))
      (is (false? (:valid? (checker/check chk nil bad {}))))))

  (testing "versioned checker rejects reused version ids and a current object left behind a delete marker"
    (let [chk (rcheck/versioned-checker)
          dup (mk-history
               [{:process 0 :type :ok :f :put-version :value {:key "ver-0" :version-id "v1" :sha256 "aaa"}}
                {:process 0 :type :ok :f :put-version :value {:key "ver-0" :version-id "v1" :sha256 "bbb"}}
                {:process 0 :type :ok :f :final-list-versions
                 :value {:versions [{:key "ver-0" :version-id "v1"}] :delete-markers []}}])
          marker (mk-history
                  [{:process 0 :type :ok :f :put-version :value {:key "ver-0" :version-id "v1" :sha256 "aaa"}}
                   {:process 0 :type :ok :f :delete-marker :value {:key "ver-0" :version-id "dm1" :delete-marker? true}}
                   {:process 1 :type :ok :f :get-version :value {:key "ver-0" :version-id "v1" :found? true :sha256 "aaa"}}
                   {:process 1 :type :ok :f :final-get-current :value {:key "ver-0" :found? true :sha256 "aaa"}}
                   {:process 0 :type :ok :f :final-list-versions
                    :value {:versions [{:key "ver-0" :version-id "v1"}]
                            :delete-markers [{:key "ver-0" :version-id "dm1"}]}}])
          hidden (mk-history
                  [{:process 0 :type :ok :f :put-version :value {:key "ver-0" :version-id "v1" :sha256 "aaa"}}
                   {:process 0 :type :ok :f :delete-marker :value {:key "ver-0" :version-id "dm1" :delete-marker? true}}
                   {:process 1 :type :ok :f :final-get-current :value {:key "ver-0" :found? false}}
                   {:process 0 :type :ok :f :final-list-versions
                    :value {:versions [{:key "ver-0" :version-id "v1"}]
                            :delete-markers [{:key "ver-0" :version-id "dm1"}]}}])]
      (is (false? (:valid? (checker/check chk nil dup {}))))
      (is (false? (:valid? (checker/check chk nil marker {}))))
      (is (true? (:valid? (checker/check chk nil hidden {}))))))

  (testing "an indeterminate delete marker may hide the current object ONLY when listed in final-list-versions"
    (let [chk (rcheck/versioned-checker)
          committed-marker (mk-history
                            [{:process 0 :type :ok :f :put-version :value {:key "ver-0" :version-id "v1" :sha256 "aaa"}}
                             {:process 1 :type :info :f :delete-marker :value {:key "ver-0"}}
                             {:process 1 :type :ok :f :final-get-current :value {:key "ver-0" :found? false}}
                             {:process 0 :type :ok :f :final-list-versions
                              :value {:versions [{:key "ver-0" :version-id "v1"}]
                                      :delete-markers [{:key "ver-0" :version-id "dm-info"}]}}])
          disappearing-no-marker (mk-history
                                  [{:process 0 :type :ok :f :put-version :value {:key "ver-0" :version-id "v1" :sha256 "aaa"}}
                                   {:process 1 :type :info :f :delete-marker :value {:key "ver-0"}}
                                   {:process 1 :type :ok :f :final-get-current :value {:key "ver-0" :found? false}}
                                   {:process 0 :type :ok :f :final-list-versions
                                    :value {:versions [{:key "ver-0" :version-id "v1"}] :delete-markers []}}])]
      (is (true? (:valid? (checker/check chk nil committed-marker {}))))
      (let [res (checker/check chk nil disappearing-no-marker {})]
        (is (false? (:valid? res)))
        (is (= :missing-current-without-delete-marker (-> res :errors first :type))))))

  (testing "multipart checker accepts full assembly and rejects partial/corrupt bytes"
    (let [chk (rcheck/multipart-checker)
          good (mk-history
                [{:process 0 :type :invoke :f :complete-multipart :value {:key "mp-0" :expected-sha256 "fullhash"}}
                 {:process 0 :type :ok     :f :complete-multipart :value {:key "mp-0" :expected-sha256 "fullhash"}}
                 {:process 1 :type :ok     :f :final-get          :value {:key "mp-0" :found? true :sha256 "fullhash"}}])
          bad (mk-history
               [{:process 0 :type :invoke :f :complete-multipart :value {:key "mp-0" :expected-sha256 "fullhash"}}
                {:process 1 :type :ok     :f :get-object         :value {:key "mp-0" :found? true :sha256 "partial-garbage"}}])]
      (is (true? (:valid? (checker/check chk nil good {}))))
      (is (false? (:valid? (checker/check chk nil bad {}))))))

  (testing "multipart checker rejects a definitely failed complete that becomes visible, and a final read of an older assembly"
    (let [chk (rcheck/multipart-checker)
          failed (mk-history
                  [{:process 0 :type :invoke :f :complete-multipart :value {:key "mp-0" :expected-sha256 "fullhash"}}
                   {:process 0 :type :fail   :f :complete-multipart :value {:key "mp-0" :expected-sha256 "fullhash"} :error [:definite-fail 400 "EntityTooSmall" "too small"]}
                   {:process 1 :type :ok     :f :get-object         :value {:key "mp-0" :found? true :sha256 "fullhash"}}])
          stale (mk-history
                 [{:process 0 :type :ok :f :complete-multipart :value {:key "mp-0" :expected-sha256 "old"}}
                  {:process 0 :type :ok :f :complete-multipart :value {:key "mp-0" :expected-sha256 "new"}}
                  {:process 1 :type :ok :f :final-get          :value {:key "mp-0" :found? true :sha256 "old"}}])]
      (is (false? (:valid? (checker/check chk nil failed {}))))
      (is (false? (:valid? (checker/check chk nil stale {}))))))

  (testing "list-consistency checker detects missing committed keys and phantom keys"
    (let [chk (rcheck/list-consistency-checker)
          good (mk-history
                [{:process 0 :type :ok :f :put :value {:key "list-k-1" :sha256 "h1"}}
                 {:process 0 :type :ok :f :put :value {:key "list-k-2" :sha256 "h2"}}
                 {:process 0 :type :ok :f :delete :value {:key "list-k-2"}}
                 {:process 1 :type :ok :f :final-list :value [{:key "list-k-1"}]}])
          missing (mk-history
                   [{:process 0 :type :ok :f :put :value {:key "list-k-1" :sha256 "h1"}}
                    {:process 1 :type :ok :f :final-list :value []}])
          phantom (mk-history
                   [{:process 0 :type :ok :f :put :value {:key "list-k-1" :sha256 "h1"}}
                    {:process 1 :type :ok :f :final-list :value [{:key "list-k-1"} {:key "ghost"}]}])]
      (is (true? (:valid? (checker/check chk nil good {}))))
      (is (false? (:valid? (checker/check chk nil missing {}))))
      (is (false? (:valid? (checker/check chk nil phantom {}))))))

  (testing "list-consistency checker rejects a definitely failed put that is listed"
    (let [chk (rcheck/list-consistency-checker)
          failed-visible (mk-history
                          [{:process 0 :type :invoke :f :put :value {:key "list-k-9" :sha256 "h"}}
                           {:process 0 :type :fail   :f :put :value {:key "list-k-9" :sha256 "h"}
                            :error [:definite-fail 400 "InvalidArgument" "no"]}
                           {:process 1 :type :ok :f :final-list :value [{:key "list-k-9"}]}])]
      (is (false? (:valid? (checker/check chk nil failed-visible {}))))))

  (testing "conditional-write checker rejects NotImplemented instead of a vacuous pass"
    (let [chk (rcheck/conditional-write-checker :cas)
          unsupported (mk-history
                       [{:process 0 :type :invoke :f :cas :value [nil 1]}
                        {:process 0 :type :fail :f :cas :value [nil 1]
                         :error [:definite-fail 501 "NotImplemented" "conditional writes"]}])
          conflict (mk-history
                    [{:process 0 :type :invoke :f :cas :value [1 2]}
                     {:process 0 :type :fail :f :cas :value [1 2]
                      :error [:precondition 412 "PreconditionFailed" "mismatch"]}])]
      (is (false? (:valid? (checker/check chk nil unsupported {}))))
      (is (true? (:valid? (checker/check chk nil conflict {})))))))

(deftest multipart-checker-attaches-assemblies-to-their-key-and-invocation
  (let [chk (rcheck/multipart-checker)
        complete {:process 0 :f :complete-multipart
                  :value {:key "mp-0" :expected-sha256 "full"}}
        read {:process 1 :type :ok :f :get-object
              :value {:key "mp-0" :found? true :sha256 "full"}}]
    (testing "a full assembly for a different key is still corruption"
      (let [hist (mk-history [(assoc complete :type :invoke)
                              (assoc complete :type :ok)
                              (assoc-in read [:value :key] "mp-1")])]
        (is (false? (:valid? (checker/check chk nil hist {}))))))
    (testing "an assembly invoked after the read cannot explain it"
      (let [hist (mk-history [read (assoc complete :type :invoke) (assoc complete :type :ok)])]
        (is (false? (:valid? (checker/check chk nil hist {}))))))))

(deftest multipart-checker-requires-post-heal-evidence-for-every-acknowledged-key
  (let [chk (rcheck/multipart-checker)
        complete {:process 0 :f :complete-multipart
                  :value {:key "mp-0" :expected-sha256 "full"}}
        final-get {:process 1 :type :ok :f :final-get
                   :value {:key "mp-0" :found? true :sha256 "full"}}]
    (testing "a successful final GET of another key is insufficient"
      (let [hist (mk-history [(assoc complete :type :invoke)
                              (assoc complete :type :ok)
                              (assoc final-get :value {:key "mp-1" :found? false})])
            result (checker/check chk nil hist {})]
        (is (= :unknown (:valid? result)))
        (is (= ["mp-0"] (:missing-final-gets result)))))
    (testing "the test is inconclusive when no complete succeeded"
      (let [hist (mk-history [(assoc complete :type :invoke)
                              (assoc complete :type :fail)
                              (assoc final-get :value {:key "mp-0" :found? false})])]
        (is (= :unknown (:valid? (checker/check chk nil hist {}))))))))

(deftest multipart-checker-allows-both-orders-of-overlapping-completes
  (let [chk (rcheck/multipart-checker)
        first-upload {:process 0 :f :complete-multipart
                      :value {:key "mp-0" :expected-sha256 "one"}}
        second-upload {:process 1 :f :complete-multipart
                       :value {:key "mp-0" :expected-sha256 "two"}}
        final-get {:process 2 :type :ok :f :final-get
                   :value {:key "mp-0" :found? true :sha256 "two"}}
        hist (mk-history [(assoc first-upload :type :invoke)
                          (assoc second-upload :type :invoke)
                          (assoc second-upload :type :ok)
                          (assoc first-upload :type :ok)
                          final-get])]
    (is (true? (:valid? (checker/check chk nil hist {}))))
    (is (true? (:valid? (checker/check chk nil
                                      (mk-history (conj (vec (butlast hist))
                                                        (assoc-in final-get [:value :sha256] "one")))
                                      {}))))))

(deftest multipart-checker-rejects-only-missing-reads-that-start-after-acknowledgment
  (let [chk (rcheck/multipart-checker)
        upload {:process 0 :f :complete-multipart
                :value {:key "mp-0" :expected-sha256 "full"}}
        read {:process 1 :f :get-object :value {:key "mp-0" :found? false}}
        final-get {:process 1 :type :ok :f :final-get
                   :value {:key "mp-0" :found? true :sha256 "full"}}
        events [(assoc upload :type :invoke) (assoc upload :type :ok)
                (assoc read :type :invoke) (assoc read :type :ok) final-get]
        lost (mk-history events)
        overlapping (mk-history (mapv events [0 2 1 3 4]))]
    (is (= :lost-completed-multipart
           (-> (checker/check chk nil lost {}) :errors first :type)))
    (is (true? (:valid? (checker/check chk nil overlapping {}))))))

(deftest list-checker-requires-final-evidence-and-unique-listed-keys
  (let [chk (rcheck/list-consistency-checker)
        put {:process 0 :type :ok :f :put :value {:key "list-k-1" :sha256 "h1"}}
        list-op {:process 1 :f :final-list}]
    (is (= :unknown (:valid? (checker/check chk nil (mk-history [put (assoc list-op :type :fail)]) {}))))
    (let [hist (mk-history [put (assoc list-op :type :ok :value [{:key "list-k-1"} {:key "list-k-1"}])])
          result (checker/check chk nil hist {})]
      (is (false? (:valid? result)))
      (is (= [{:type :duplicate-listed-key :key "list-k-1" :count 2}] (:errors result))))))

(deftest parse-edn-body-and-payload-integrity-checker-test
  (testing "parse-edn-body rejects empty, blank, malformed, trailing-garbage, and wrong-type bodies"
    (is (= {:ok? true :value 42} (rwork/parse-edn-body "42" integer?)))
    (is (= {:ok? true :value [1 2]} (rwork/parse-edn-body "[1 2]" vector?)))
    (is (false? (:ok? (rwork/parse-edn-body "" integer?))))
    (is (= :empty-body (second (:corrupt (rwork/parse-edn-body "   " integer?)))))
    (is (= :edn-parse-error (second (:corrupt (rwork/parse-edn-body "[1 2" vector?)))))
    (is (= :trailing-garbage (second (:corrupt (rwork/parse-edn-body "1 2" integer?)))))
    (is (= :unexpected-type (second (:corrupt (rwork/parse-edn-body "nil" integer?)))))
    (is (= :unexpected-type (second (:corrupt (rwork/parse-edn-body "42" vector?))))))

  (testing "corrupt/empty 200 OK body fails both Knossos and payload-integrity-checker"
    (let [lin (rcheck/linearizable-register-checker)
          integrity (rcheck/payload-integrity-checker)
          corrupt [:corrupt-body :empty-body "\"\""]
          reg-read-hist (mk-history
                         [{:process 0 :type :invoke :f :write :value 1}
                          {:process 0 :type :ok     :f :write :value 1}
                          {:process 1 :type :invoke :f :read  :value nil}
                          {:process 1 :type :ok     :f :read  :value corrupt :corrupt-read corrupt}])
          reg-cas-hist (mk-history
                        [{:process 0 :type :invoke :f :write :value 1}
                         {:process 0 :type :ok     :f :write :value 1}
                         {:process 1 :type :invoke :f :cas   :value [1 2]}
                         {:process 1 :type :ok     :f :cas   :value corrupt :corrupt-read corrupt}])
          elle-r-hist (mk-history
                       [{:process 0 :type :invoke :f :txn :value [[:r 0 nil]]}
                        {:process 0 :type :ok     :f :txn :value [[:r 0 corrupt]]}])
          elle-a-hist (mk-history
                       [{:process 0 :type :invoke :f :txn :value [[:append 0 1]]}
                        {:process 0 :type :fail   :f :txn :value [[:append 0 1]]
                         :error corrupt :corrupt-read corrupt}])]
      (is (false? (:valid? (checker/check lin nil reg-read-hist {}))))
      (is (false? (:valid? (checker/check integrity nil reg-read-hist {}))))
      (is (false? (:valid? (checker/check lin nil reg-cas-hist {}))))
      (is (false? (:valid? (checker/check integrity nil reg-cas-hist {}))))
      (is (false? (:valid? (checker/check integrity nil elle-r-hist {}))))
      (is (false? (:valid? (checker/check integrity nil elle-a-hist {})))))))

(deftest conditional-write-checker-flags-all-local-skips-as-unknown
  (let [chk (rcheck/conditional-write-checker :cas)
        only-local-skips (mk-history
                          [{:process 0 :type :invoke :f :cas :value [1 2]}
                           {:process 0 :type :fail   :f :cas :value [1 2] :error :cas-value-mismatch}])]
    (is (= :unknown (:valid? (checker/check chk nil only-local-skips {}))))))

(deftest versioned-checker-hardened-invariants-test
  (let [chk (rcheck/versioned-checker)]
    (testing "indeterminate :info PUT still validates SHA-256 from invoke body"
      (let [v2-sha (s3/sha256-hex "body-v2")
            valid-info (mk-history
                        [{:process 0 :type :invoke :f :put-version :value {:key "ver-0" :body "body-v1"}}
                         {:process 0 :type :ok     :f :put-version :value {:key "ver-0" :version-id "v1" :sha256 (s3/sha256-hex "body-v1")}}
                         {:process 1 :type :invoke :f :put-version :value {:key "ver-0" :body "body-v2"}}
                         {:process 1 :type :info   :f :put-version :value {:key "ver-0" :body "body-v2"}}
                         {:process 2 :type :ok     :f :final-get-current :value {:key "ver-0" :found? true :sha256 v2-sha}}
                         {:process 2 :type :ok     :f :final-list-versions :value {:versions [{:key "ver-0" :version-id "v1"}] :delete-markers []}}])
            corrupt-info (mk-history
                          [{:process 0 :type :invoke :f :put-version :value {:key "ver-0" :body "body-v1"}}
                           {:process 0 :type :ok     :f :put-version :value {:key "ver-0" :version-id "v1" :sha256 (s3/sha256-hex "body-v1")}}
                           {:process 1 :type :invoke :f :put-version :value {:key "ver-0" :body "body-v2"}}
                           {:process 1 :type :info   :f :put-version :value {:key "ver-0" :body "body-v2"}}
                           {:process 2 :type :ok     :f :final-get-current :value {:key "ver-0" :found? true :sha256 "corrupt-bytes"}}
                           {:process 2 :type :ok     :f :final-list-versions :value {:versions [{:key "ver-0" :version-id "v1"}] :delete-markers []}}])]
        (is (true? (:valid? (checker/check chk nil valid-info {}))))
        (let [res (checker/check chk nil corrupt-info {})]
          (is (false? (:valid? res)))
          (is (= :current-payload-corruption (-> res :errors first :type))))))

    (testing "rejects duplicate listed versions/markers and missing final checks after mutations"
      (let [dup-listed (mk-history
                        [{:process 0 :type :ok :f :put-version :value {:key "ver-0" :version-id "v1" :sha256 "aaa"}}
                         {:process 1 :type :ok :f :final-list-versions
                          :value {:versions [{:key "ver-0" :version-id "v1"}
                                             {:key "ver-0" :version-id "v1"}]
                                  :delete-markers []}}])
            missing-list (mk-history
                          [{:process 0 :type :ok :f :put-version :value {:key "ver-0" :version-id "v1" :sha256 "aaa"}}])
            failed-gets (mk-history
                         [{:process 0 :type :ok   :f :put-version :value {:key "ver-0" :version-id "v1" :sha256 "aaa"}}
                          {:process 1 :type :ok   :f :final-list-versions :value {:versions [{:key "ver-0" :version-id "v1"}] :delete-markers []}}
                          {:process 2 :type :invoke :f :final-get-current :value {:key "ver-0"}}
                          {:process 2 :type :fail   :f :final-get-current :value {:key "ver-0"} :error [:indeterminate 503]}])]
        (is (false? (:valid? (checker/check chk nil dup-listed {}))))
        (is (= :duplicate-listed-version (-> (checker/check chk nil dup-listed {}) :errors first :type)))
        (is (false? (:valid? (checker/check chk nil missing-list {}))))
        (is (= :missing-final-list-versions (-> (checker/check chk nil missing-list {}) :errors first :type)))
        (is (false? (:valid? (checker/check chk nil failed-gets {}))))
        (is (= :all-final-get-current-failed (-> (checker/check chk nil failed-gets {}) :errors first :type)))))))

(deftest multipart-mid-run-staleness-and-list-concurrent-fail-test
  (testing "multipart-checker catches stale mid-run :get-object after newer assembly completed"
    (let [chk (rcheck/multipart-checker)
          stale-mid (mk-history
                     [{:process 0 :type :invoke :f :complete-multipart :value {:key "mp-0" :expected-sha256 "old"}}
                      {:process 0 :type :ok     :f :complete-multipart :value {:key "mp-0" :expected-sha256 "old"}}
                      {:process 0 :type :invoke :f :complete-multipart :value {:key "mp-0" :expected-sha256 "new"}}
                      {:process 0 :type :ok     :f :complete-multipart :value {:key "mp-0" :expected-sha256 "new"}}
                      {:process 1 :type :invoke :f :get-object         :value {:key "mp-0"}}
                      {:process 1 :type :ok     :f :get-object         :value {:key "mp-0" :found? true :sha256 "old"}}
                      {:process 2 :type :ok     :f :final-get          :value {:key "mp-0" :found? true :sha256 "new"}}])
          overlap-mid (mk-history
                       [{:process 0 :type :invoke :f :complete-multipart :value {:key "mp-0" :expected-sha256 "old"}}
                        {:process 0 :type :ok     :f :complete-multipart :value {:key "mp-0" :expected-sha256 "old"}}
                        {:process 0 :type :invoke :f :complete-multipart :value {:key "mp-0" :expected-sha256 "new"}}
                        {:process 1 :type :invoke :f :get-object         :value {:key "mp-0"}}
                        {:process 0 :type :ok     :f :complete-multipart :value {:key "mp-0" :expected-sha256 "new"}}
                        {:process 1 :type :ok     :f :get-object         :value {:key "mp-0" :found? true :sha256 "old"}}
                        {:process 2 :type :ok     :f :final-get          :value {:key "mp-0" :found? true :sha256 "new"}}])]
      (let [res (checker/check chk nil stale-mid {})]
        (is (false? (:valid? res)))
        (is (= :stale-multipart-read (-> res :errors first :type))))
      (is (true? (:valid? (checker/check chk nil overlap-mid {}))))))

  (testing "list-consistency-checker does not let one process's :fail overwrite another process's active :inflight PUT"
    (let [chk (rcheck/list-consistency-checker)
          hist (mk-history
                [{:process 0 :type :invoke :f :put :value {:key "list-k-1" :body "v1"}}
                 {:process 1 :type :invoke :f :put :value {:key "list-k-1" :body "v2"}}
                 {:process 1 :type :fail   :f :put :value {:key "list-k-1" :body "v2"}
                  :error [:definite-fail 400 "InvalidArgument" "rejected"]}
                 {:process 2 :type :ok     :f :final-list :value [{:key "list-k-1"}]}])]
      (is (true? (:valid? (checker/check chk nil hist {})))))))

(deftest hardened-multipart-race-and-leaked-uploads-checker-test
  (let [chk (rcheck/multipart-checker {:require-list-uploads? true})]
    (testing "accepts race-abort-complete (:completed and :aborted) with zero leaked uploads"
      (let [hist (mk-history
                  [{:process 0 :type :invoke :f :race-abort-complete :value {:key "mp-0" :expected-sha256 "aborted-sha"}}
                   {:process 0 :type :ok     :f :race-abort-complete :value {:key "mp-0" :expected-sha256 "aborted-sha" :outcome :aborted}}
                   {:process 1 :type :invoke :f :race-abort-complete :value {:key "mp-0" :expected-sha256 "winner-sha"}}
                   {:process 1 :type :ok     :f :race-abort-complete :value {:key "mp-0" :expected-sha256 "winner-sha" :outcome :completed}}
                   {:process 2 :type :ok     :f :final-get           :value {:key "mp-0" :found? true :sha256 "winner-sha"}}
                   {:process 2 :type :ok     :f :final-list-uploads  :value {:uploads []}}])]
        (is (true? (:valid? (checker/check chk nil hist {}))))))

    (testing "rejects reading an aborted race assembly or leaking in-progress uploads"
      (let [aborted-visible (mk-history
                             [{:process 0 :type :invoke :f :race-abort-complete :value {:key "mp-0" :expected-sha256 "aborted-sha"}}
                              {:process 0 :type :ok     :f :race-abort-complete :value {:key "mp-0" :expected-sha256 "aborted-sha" :outcome :aborted}}
                              {:process 1 :type :ok     :f :get-object          :value {:key "mp-0" :found? true :sha256 "aborted-sha"}}
                              {:process 1 :type :ok     :f :final-list-uploads  :value {:uploads []}}])
            leaked-mpu (mk-history
                        [{:process 0 :type :invoke :f :complete-multipart :value {:key "mp-0" :expected-sha256 "ok-sha"}}
                         {:process 0 :type :ok     :f :complete-multipart :value {:key "mp-0" :expected-sha256 "ok-sha"}}
                         {:process 1 :type :ok     :f :final-get          :value {:key "mp-0" :found? true :sha256 "ok-sha"}}
                         {:process 1 :type :ok     :f :final-list-uploads :value {:uploads [{:key "mp-0" :upload-id "leaked-uid-1"}]}}])]
        (is (false? (:valid? (checker/check chk nil aborted-visible {}))))
        (let [res (checker/check chk nil leaked-mpu {})]
          (is (false? (:valid? res)))
          (is (= :leaked-in-progress-multipart-uploads (-> res :errors first :type))))))))

(deftest rolling-upgrade-and-filtered-register-checker-test
  (let [reg-chk (rcheck/filtered-register-checker (rcheck/linearizable-register-checker))
        upg-chk (rcheck/rolling-upgrade-checker)]
    (testing "filtered register + rolling-upgrade checkers validate mixed register + multipart + OLD->NEW->OLD waves"
      (let [hist (mk-history
                  [{:process 0 :type :invoke :f :write :value 1}
                   {:process 0 :type :ok     :f :write :value 1}
                   {:process :nemesis :type :info :f :rolling-upgrade-wave
                    :value {:direction "OLD->NEW" :upgraded-nodes ["n1" "n2" "n3"] :failed-nodes [] :completed? true}}
                   {:process 1 :type :invoke :f :complete-multipart :value {:key "mp-0" :expected-sha256 "mp-sha"}}
                   {:process 1 :type :ok     :f :complete-multipart :value {:key "mp-0" :expected-sha256 "mp-sha"}}
                   {:process :nemesis :type :info :f :rolling-rollback-wave
                    :value {:direction "NEW->OLD" :upgraded-nodes ["n1" "n2" "n3"] :failed-nodes [] :completed? true}}
                   {:process 0 :type :invoke :f :read  :value nil}
                   {:process 0 :type :ok     :f :read  :value 1}])]
        (is (true? (:valid? (checker/check reg-chk nil hist {}))))
        (is (true? (:valid? (checker/check upg-chk nil hist {}))))))

    (testing "rolling-upgrade checker returns :unknown when binaries unconfigured and false on swap error"
      (let [unconf (mk-history
                    [{:process :nemesis :type :info :f :rolling-upgrade-wave
                      :value {:unconfigured? true}}])
            failed (mk-history
                    [{:process :nemesis :type :info :f :rolling-upgrade-wave
                      :value {:failed-nodes [{:node "n2" :error "exit 1"}] :completed? false}}])]
        (is (= :unknown (:valid? (checker/check upg-chk nil unconf {}))))
        (is (false? (:valid? (checker/check upg-chk nil failed {}))))))))
