(ns rustfs.jepsen.enterprise-fixture-test
  (:require [clojure.test :refer :all]
            [jepsen.checker :as checker]
            [jepsen.client :as client]
            [rustfs.jepsen.admin :as admin]
            [rustfs.jepsen.enterprise-workloads :as ew]
            [rustfs.jepsen.s3 :as s3]))

(def opts {:nodes ["n1"] :s3-port 9000 :bucket "fixture"})

(deftest tier-removal-requires-a-transition-and-an-explicit-refusal
  (let [w (ew/tiering-workload opts)
        c (assoc (:client w) :conn :source :http :http :node "n1")
        op {:type :invoke :f :tier-check}
        response (atom nil)
        storage-class (atom "STANDARD")
        calls (atom [])
        valid? (fn [] (:valid? (checker/check (:checker w) opts
                                              [(client/invoke! c opts op)] {})))]
    (swap! (:state c) assoc :transition-tier "COLD" :tier-seed {:key "seed" :sha256 "digest"})
    (with-redefs [s3/head-object! (fn [& _] {:storage-class @storage-class})
                  s3/get-object! (fn [& _] {:sha256 "digest"})
                  admin/admin-request! (fn [r] (swap! calls conj (:path r)) @response)]
      (is (= :unknown (valid?)))
      (is (empty? @calls))
      (reset! storage-class "COLD")
      (reset! response {:status 403 :body "AccessDenied"})
      (is (= :unknown (valid?)))
      (reset! response {:status 409 :body "<Code>XMinioAdminTierBackendInUse</Code>"})
      (is (true? (valid?)))
      (reset! response {:status 204})
      (is (false? (valid?))))))

(deftest restore-check-needs-the-expiry-and-versioned-read
  (let [w (ew/tiered-restore-workload opts)
        c (assoc (:client w) :conn :source :node "n1")
        state (:state c)
        op {:type :invoke :f :restore-check}
        version-reads (atom [])
        valid? (fn [] (:valid? (checker/check (:checker w) opts
                                              [(client/invoke! c opts op)] {})))]
    (swap! state assoc :transition-tier "COLD" :tier-seed {:key "k" :version-id "old" :sha256 "one"}
           :newer-version {:version-id "new" :sha256 "two"})
    (with-redefs [s3/head-object! (fn [& _] {:storage-class "COLD"})
                  s3/get-object! (fn [_ _ _ & {:keys [version-id]}]
                                   (if version-id
                                     (do (swap! version-reads conj version-id) {:sha256 "one"})
                                     {:sha256 "two" :version-id "new"}))]
      (is (= :unknown (valid?)))
      (swap! state assoc :restore-expiry-ms Long/MAX_VALUE)
      (is (= :unknown (valid?)))
      (is (empty? @version-reads))
      (swap! state assoc :restore-expiry-ms 1)
      (is (true? (valid?)))
      (is (= ["old"] @version-reads))
      (swap! state assoc-in [:tier-seed :sha256] "different")
      (is (false? (valid?))))))

(deftest tier-registration-sends-the-top-level-name
  (with-redefs [admin/admin-request! identity]
    (let [r (admin/add-s3-tier! {:tier-name "COLD" :target-endpoint "http://cold:9000"
                                  :target-bucket "archive"})
          body (admin/response-json (assoc r :status 200))]
      (is (= "COLD" (get body "name")))
      (is (= "http://cold:9000" (get-in body ["s3" "endpoint"]))))))
