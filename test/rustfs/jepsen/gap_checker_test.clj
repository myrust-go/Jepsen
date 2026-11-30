(ns rustfs.jepsen.gap-checker-test
  (:require [clojure.string :as str]
            [clojure.test :refer [deftest is]]
            [jepsen.checker :as checker]
            [jepsen.client :as client]
            [jepsen.control :as c]
            [jepsen.history :as h]
            [rustfs.jepsen.admin :as admin]
            [rustfs.jepsen.gap-checkers :as g]
            [rustfs.jepsen.db :as db]
            [rustfs.jepsen.gap-workloads :as gap]
            [rustfs.jepsen.s3 :as s3]
            [rustfs.jepsen.workloads :as workloads])
  (:import [java.time Instant]))

(defn- hist [ops]
  (h/history (map-indexed (fn [i op] (merge {:index i :time (* i 1000)} op)) ops)))

(defn- ok [f value]
  {:process 0 :type :ok :f f :value value})

(defn- verdict [chk ops]
  (checker/check chk nil (hist ops) {}))

(deftest presign-preserves-slashes-in-the-object-key
  (let [url (admin/presign-get-url {:endpoint "http://n1:9000"
                                    :bucket "jepsen"
                                    :key "pre/get"
                                    :access-key "rustfsadmin"
                                    :secret-key "rustfsadmin"
                                    :instant Instant/EPOCH})]
    (is (str/includes? url "/jepsen/pre/get?"))
    (is (not (str/includes? url "pre%2Fget")))))

(deftest gap-workloads-are-registered
  (is (= 20 (count workloads/gap-workloads)))
  (doseq [k (keys workloads/gap-workloads)]
    (is (contains? workloads/workloads k))))

(deftest ec0-fail-closed-requires-zero-parity-and-a-removed-shard
  (let [chk (g/ec0-fail-closed-checker)
        read-miss {:op :get :status 404 :found? false}
        range-miss {:op :range :status 404 :found? false}]
    (is (= :unknown (:valid? (verdict chk []))))
    (is (= :unknown (:valid? (verdict chk [(ok :ec0-probe {:parity 4 :shard-removed? true :reads [read-miss]})]))))
    (is (false? (:valid? (verdict chk [(ok :ec0-probe {:parity 0 :shard-removed? true
                                                     :reads [(assoc read-miss :status 206 :found? true) range-miss]})]))))
    (is (true? (:valid? (verdict chk [(ok :ec0-probe {:parity 0 :shard-removed? true :reads [read-miss range-miss]})]))))))

(deftest suspended-versioning-requires-a-final-read-on-each-node
  (let [chk (g/suspended-versioning-checker)
        test {:nodes ["n1" "n2"] :s3-port 9000}
        sample {:endpoint "http://n1:9000" :get-status 404
                :latest-is-delete-marker? true :single-latest? true}
        write (ok :suspended-versioning sample)
        final1 (ok :suspended-read sample)
        final2 (ok :suspended-read (assoc sample :endpoint "http://n2:9000"))
        check #(checker/check chk test (hist %) {})]
    (is (true? (:valid? (check [write final1 final2]))))
    (is (= :unknown (:valid? (check [write final1]))))
    (is (= :unknown (:valid? (check [final1 final2]))))
    (is (= :unknown (:valid? (check [write final1 (assoc-in final2 [:value :get-status] 503)]))))
    (is (= :suspended-delete-left-newer-version
           (-> (check [write final1 (assoc-in final2 [:value :get-status] 200)]) :errors first :type)))))

(deftest availability-fails-on-head-get-split-and-graceful-stall
  (let [chk (g/availability-checker)
        parts (mapv (fn [_] {:status 200 :latency-ms 20}) (range 6))
        graceful {:skipped? false :survives? true :attempts 8
                  :latencies [10 12 11 9 8 10 11 12] :lock-timeouts 0}
        base {:head-gets [{:key "a" :head-status 200 :get-status 200 :match? true}]
              :multipart parts
              :graceful graceful}
        split (assoc base :head-gets [{:key "a" :head-status 200 :get-status 503
                                       :match? false :get-code "SlowDownRead"}])
        stall (assoc base :graceful {:skipped? false :survives? true :attempts 8
                                     :latencies [5000 5100 4900 5000 5000 5000 5000 5000]
                                     :lock-timeouts 8})]
    (is (true? (:valid? (verdict chk [(ok :availability base)]))))
    (is (= :head-ok-get-503 (-> (verdict chk [(ok :availability split)]) :errors first :type)))
    (is (= :writes-stalled-during-graceful-stop
           (-> (verdict chk [(ok :availability stall)]) :errors first :type)))))

(deftest memory-and-list-and-presign-do-not-pass-without-evidence
  (is (= :unknown (:valid? (verdict (g/memory-bound-checker)
                                    [(ok :memory-bound {:samples [{:rss 1}]})]))))
  (is (false? (:valid? (verdict (g/memory-bound-checker)
                                [(ok :memory-bound {:baseline-rss 100000 :reclaim-rss 400000
                                                   :samples [{:rss 100000} {:rss 200000} {:rss 400000}]})]))))
  (is (false? (:valid? (verdict (g/list-pressure-checker)
                                [(ok :list-pressure {:requested 10 :listed 10 :status 503 :duplicate? false})]))))
  (let [small (verdict (g/list-pressure-checker)
                       [(ok :list-pressure {:requested 20 :listed 20 :status 200 :duplicate? false :keys-match? true})])]
    (is (true? (:valid? small)))
    (is (false? (:closes-9395? small))))
  (let [huge (verdict (g/list-pressure-checker)
                      [(ok :list-pressure {:requested 622000 :listed 622000 :status 200 :duplicate? false :keys-match? true})])]
    (is (true? (:closes-9395? huge))))
  (is (= :unknown (:valid? (verdict (g/presign-checker) []))))
  (is (true? (:valid? (verdict (g/presign-checker)
                               [(ok :presign {:get-ok? true :skewed-ok? true
                                              :garbage-rejected? true :put-ok? true})])))))

(deftest fixtures-stay-unknown-until-exercised
  (doseq [[chk f value] [[(g/rolling-binary-swap-checker) :rolling-binary-swap {:unconfigured? true}]
                         [(g/mixed-version-replication-checker) :mixed-replication {:unconfigured? true}]
                         [(g/oidc-minimal-discovery-checker) :oidc-minimal {:unconfigured? true}]
                         [(g/pool-hot-reload-checker) :hot-reload {:api-accepted? false :api-status 404}]
                         [(g/s3-tables-merge-checker) :s3-tables-merge {:unconfigured? true}]]]
    (is (= :unknown (:valid? (verdict chk [(ok f value)]))))))

(deftest known-open-bugs-stay-assertions
  (is (false? (:valid? (verdict (g/post-object-sts-checker)
                                [(ok :post-object-sts {:sts-available? true :form-token-only? true
                                                      :status 400 :body "invalid token1"
                                                      :body-matches? false})]))))
  (is (false? (:valid? (verdict (g/s3-tables-merge-checker)
                                [(ok :s3-tables-merge {:manifest-fixture-verified? true :unconfigured? false
                                                      :empty-overwrite-accepted? false
                                                      :nonempty-rejected-as-unchanged? true
                                                      :nonempty-body "overwrite snapshot operation requires changed files"})]))))
  (is (false? (:valid? (verdict (g/replication-guards-checker)
                                [(ok :replication-guards {:unconfigured? false :put-visible? true
                                                         :source-delete-done? true :target-delete-marker? true
                                                         :session-token-sent? true :credentials-echoed? false})]))))
  (is (true? (:valid? (verdict (g/conditional-get-checker)
                               [(ok :conditional-get {:exercised? true
                                                     :quoted-none-match-304 true
                                                     :unquoted-none-match-304 true
                                                     :unquoted-if-match-200 true
                                                     :wrong-if-match-412 true
                                                     :metadata-preserved? true})]))))
  (is (false? (:valid? (verdict (g/create-bucket-checker)
                                [(ok :create-bucket {:variants [{:name :plain :status 200}
                                                               {:name :location :status 501}
                                                               {:name :own :status 200}]})])))))

(deftest list-compares-seeded-keys-and-isolates-setup-failure
  (let [{:keys [client checker]} ((gap/gap-workloads :list-pressure) {:bucket "b"})
        invoke #(client/invoke! client {:list-object-count 2} {:f :list-pressure :process 0})]
    (with-redefs [s3/put-object! (constantly {})
                  s3/list-objects! (constantly [{:key "listp/k-0"} {:key "listp/stale"}])]
      (is (= :list-seeded-keys-mismatch (-> (verdict checker [(invoke)]) :errors first :type))))
    (with-redefs [s3/put-object! (fn [& _] (throw (ex-info "seed PUT failed" {:status 503})))
                  s3/list-objects! (fn [& _] (throw (AssertionError. "LIST called after seed failed")))]
      (is (= :unknown (:valid? (verdict checker [(invoke)])))))
    (let [incomplete (ok :list-pressure {:requested 622000 :status nil})]
      (is (= :unknown (:valid? (verdict checker [incomplete]))))
      (is (false? (:closes-9395? (verdict checker [incomplete])))))))

(deftest ec0-rss-and-hot-reload-require-measured-evidence
  (let [check-ec #(-> (verdict (g/ec0-fail-closed-checker)
                                [(ok :ec0-probe {:parity 0 :shard-removed? true :reads %})]) :valid?)
        read-miss {:op :get :status 404 :found? false}]
    (is (= :unknown (check-ec [read-miss])))
    (is (= :unknown (check-ec [read-miss {:op :range :status nil :found? false}]))))
  (is (= :unknown (:valid? (verdict (g/memory-bound-checker)
                                    [(ok :memory-bound {:baseline-rss 0 :reclaim-rss 0
                                                        :samples (repeat 3 {:rss 0})})]))))
  (let [check #(-> (verdict (g/pool-hot-reload-checker) [(ok :hot-reload %)]) :valid?)
        base {:api-status 200 :list-ok? true :pid-before "123" :pid-after "123"
              :reload {"reloaded" true "zeroDowntime" true "previousGeneration" 1
                       "newGeneration" 2 "previousPoolCount" 1 "newPoolCount" 2}}]
    (is (true? (check base)))
    (is (= :unknown (check (assoc base :reload {}))))
    (is (= :unknown (check (assoc-in base [:reload "newPoolCount"] 1))))
    (is (false? (check (assoc base :pid-after "124"))))
    (is (= :unknown (check (assoc base :pid-before "" :pid-after ""))))))

(deftest binary-swap-restores-the-original-after-failed-alternate-startup
  (let [{:keys [client checker]} ((gap/gap-workloads :rolling-binary-swap) {:bucket "b"})
        test {:nodes ["n1"] :alt-binary "/fixture/alternate"}
        events (atom [])
        readies (atom 0)]
    (with-redefs [s3/put-object! (constantly {})
                  c/on-nodes (fn [t [n] f] {n (f t n)})
                  c/upload (fn [& _] (swap! events conj :upload))
                  c/exec (fn [cmd & args]
                           (swap! events conj cmd)
                           (case cmd
                             :mktemp "/tmp/stage"
                             :sha256sum (str (first args) "  " (first args))
                             nil))
                  db/stop-node! (fn [& _] (swap! events conj :stop))
                  db/start-node! (fn [& _] (swap! events conj :start))
                  db/wait-ready! (fn [& _]
                                   (swap! events conj :ready)
                                   (when (= 1 (swap! readies inc))
                                     (throw (ex-info "startup failed" {}))))]
      (let [op (client/invoke! client test {:process 0 :f :rolling-binary-swap})]
        (is (= :info (:type op)))
        (is (= :unknown (:valid? (verdict checker [op]))))
        (is (= [:mktemp :upload :sha256sum :sha256sum :cp :stop :install :start :ready
                :stop :mv :start :ready :rm]
               @events))))))

(deftest iceberg-placeholder-responses-cannot-qualify-a-merge
  (let [chk (g/s3-tables-merge-checker)]
    (doseq [obs [{:empty-overwrite-accepted? true}
                 {:nonempty-rejected-as-unchanged? true}
                 {:nonempty-accepted? true :delete-succeeded? true :absent-after-delete? true}]]
      (is (= :unknown (:valid? (verdict chk [(ok :s3-tables-merge obs)])))))))
