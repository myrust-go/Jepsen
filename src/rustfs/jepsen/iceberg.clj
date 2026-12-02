(ns rustfs.jepsen.iceberg
  "Iceberg snapshot appends on the controller and normalized catalog evidence."
  (:require [clojure.java.io :as io]
            [clojure.string :as str]
            [rustfs.jepsen.admin :as admin])
  (:import [java.io IOException]
           [java.util.concurrent TimeUnit]))

(defn- text? [value]
  (and (string? value) (not (str/blank? value))))

(defn- snapshot-id [value]
  (when (number? value)
    (try
      (.longValueExact (bigdec value))
      (catch ArithmeticException _ nil))))

(defn- parent-id [value]
  (if (nil? value) nil (or (snapshot-id value) :invalid)))

(defn acknowledgement
  "Accept only an SDK acknowledgement with an identity and an immutable manifest path."
  [doc]
  (let [id (snapshot-id (get doc "snapshot_id"))
        base-id (parent-id (get doc "base_snapshot_id"))
        table-uuid (get doc "table_uuid")
        base (get doc "base_token")
        location (get doc "metadata_location")
        operation (get doc "operation_id")
        manifest (get doc "manifest_list")]
    (when (and (= "ok" (get doc "outcome"))
               (some? id) (not= :invalid base-id) (not= id base-id)
               (text? table-uuid) (text? base) (text? location) (not= base location)
               (text? operation) (text? manifest))
      {:table-uuid table-uuid :base-token base :base-snapshot-id base-id
       :snapshot-id id :operation-id operation :manifest-list manifest
       :metadata-location location})))

(defn append!
  "Run the PyIceberg writer on the controller with a bounded deadline."
  [{:keys [endpoint warehouse namespace table access-key secret-key timeout-ms]}]
  (let [python (or (System/getenv "RUSTFS_JEPSEN_TABLES_PYTHON") "python3")
        script (slurp (io/resource "rustfs/jepsen/iceberg_append.py"))
        deadline (max 10000 timeout-ms)
        process-builder (ProcessBuilder. ^java.util.List
                                         [python "-c" script endpoint warehouse namespace table
                                          (str (/ deadline 1000.0))])
        env (.environment process-builder)]
    (.put env "RUSTFS_JEPSEN_ACCESS_KEY" access-key)
    (.put env "RUSTFS_JEPSEN_SECRET_KEY" secret-key)
    (.put env "AWS_EC2_METADATA_DISABLED" "true")
    (.redirectError process-builder java.lang.ProcessBuilder$Redirect/DISCARD)
    (try
      (let [process (.start process-builder)]
        (try
          (if (.waitFor process deadline TimeUnit/MILLISECONDS)
            (let [doc (with-open [output (.getInputStream process)]
                        (admin/response-json {:status 200 :body (slurp output)}))
                  ack (when (zero? (.exitValue process)) (acknowledgement doc))]
              (cond
                ack {:type :ok :value ack}

                (= "unavailable" (get doc "outcome"))
                {:type :fail :error :iceberg-sdk-unavailable}

                (= "rejected" (get doc "outcome"))
                {:type :fail :error [:iceberg-rejected (get doc "reason")]}

                :else {:type :info :error [:iceberg-append-unconfirmed (get doc "reason")]}))
            {:type :info :error :iceberg-append-timeout})
          (finally
            (when (.isAlive process)
              (.destroyForcibly process)))))
      (catch IOException _
        {:type :fail :error :iceberg-sdk-unavailable}))))

(defn table-evidence
  "Decode only fields which can be compared between independent LoadTable responses."
  [doc]
  (let [metadata (get doc "metadata")
        location (get doc "metadata-location")
        uuid (get metadata "table-uuid")
        current (parent-id (get metadata "current-snapshot-id"))
        snapshots (get metadata "snapshots" [])
        entries (when (vector? snapshots)
                  (mapv (fn [entry]
                          [(snapshot-id (get entry "snapshot-id"))
                           {:parent-snapshot-id (parent-id (get entry "parent-snapshot-id"))
                            :manifest-list (get entry "manifest-list")
                            :operation-id (get-in entry ["summary" "jepsen-operation"])}])
                        snapshots))]
    (when (and (text? location) (text? uuid) (not= :invalid current)
               (vector? snapshots)
               (= (count entries) (count (into {} entries)))
               (every? (fn [[id snapshot]]
                         (and (some? id) (not= :invalid (:parent-snapshot-id snapshot))
                              (text? (:manifest-list snapshot))))
                       entries))
      {:metadata-location location :table-uuid uuid
       :current-snapshot-id (when-not (= -1 current) current)
       :snapshots (into {} entries)})))
