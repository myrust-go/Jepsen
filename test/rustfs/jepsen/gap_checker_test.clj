(ns rustfs.jepsen.gap-checker-test
  (:require [clojure.string :as str]
            [clojure.test :refer [deftest is]]
            [jepsen.checker :as checker]
            [jepsen.history :as h]
            [rustfs.jepsen.admin :as admin]
            [rustfs.jepsen.gap-checkers :as g]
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

(deftest suspended-versioning-fails-when-a-newer-version-stays-current
  (let [chk (g/suspended-versioning-checker)
        good (ok :suspended-versioning {:endpoint "http://n1:9000" :get-found? false
                                        :latest-is-delete-marker? true :single-latest? true})
        bad (ok :suspended-versioning {:endpoint "http://n1:9000" :get-found? true
                                       :latest-is-delete-marker? false :single-latest? true
                                       :current-version-id "null"})]
    (is (true? (:valid? (verdict chk [good]))))
    (is (= :suspended-delete-left-newer-version
           (-> (verdict chk [bad]) :errors first :type)))))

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
                       [(ok :list-pressure {:requested 20 :listed 20 :status 200 :duplicate? false})])]
    (is (true? (:valid? small)))
    (is (false? (:closes-9395? small))))
  (let [huge (verdict (g/list-pressure-checker)
                      [(ok :list-pressure {:requested 622000 :listed 622000 :status 200 :duplicate? false})])]
    (is (true? (:closes-9395? huge))))
  (is (= :unknown (:valid? (verdict (g/presign-checker) []))))
  (is (true? (:valid? (verdict (g/presign-checker)
                               [(ok :presign {:get-ok? true :skewed-ok? true
                                              :garbage-rejected? true :put-ok? true})])))))

(deftest fixtures-stay-unknown-until-exercised
  (doseq [[chk f value] [[(g/rolling-upgrade-checker) :rolling-upgrade {:unconfigured? true}]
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
                                [(ok :s3-tables-merge {:unconfigured? false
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
