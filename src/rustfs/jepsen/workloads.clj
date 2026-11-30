(ns rustfs.jepsen.workloads
  "Core Jepsen consistency workloads for RustFS plus registry of storage,
  enterprise, scanner, and composite suites:
    - :register  -> Knossos linearizable single-object PUT / GET / DELETE / CAS
    - :append    -> Elle strict-serializable list-append over S3 conditional writes
    - :versioned -> S3 bucket versioning durability, hard-delete & non-resurrection
    - :multipart -> All-or-nothing multipart upload atomicity, abort & out-of-order parts
    - :list      -> Read-after-write & cross-node ListObjectsV2 convergence"
  (:require [clojure.string :as str]
            [clojure.tools.logging :refer [info warn]]
            [jepsen.checker :as checker]
            [jepsen.client :as client]
            [jepsen.nemesis :as nemesis]
            [rustfs.jepsen.db :as rdb]
            [jepsen.generator :as gen]
            [rustfs.jepsen.checker :as rcheck]
            [rustfs.jepsen.composite-workloads :as cwork]
            [rustfs.jepsen.enterprise-workloads :as ework]
            [rustfs.jepsen.s3 :as s3]
            [rustfs.jepsen.scanner-all-in-one :as saio]
            [rustfs.jepsen.scanner-workloads :as swork]
            [rustfs.jepsen.storage-workloads :as stwork]
            [rustfs.jepsen.topology :as topo]))

(defn- make-node-client
  [test node]
  (s3/make-client {:endpoint (topo/endpoint-url node (:s3-port test))
                   :access-key (:access-key test)
                   :secret-key (:secret-key test)
                   :timeout-ms (:request-timeout-ms test 5000)}))

(defn- handle-write-err
  [op ^Throwable e]
  (let [{:keys [class message code status]} (s3/classify-exception e)]
    (if (#{:precondition :definite-fail} class)
      (assoc op :type :fail :error [class status code message])
      (assoc op :type :info :error [class status code message]))))

(defn- handle-read-err
  [op ^Throwable e]
  (let [{:keys [class message code status]} (s3/classify-exception e)]
    (assoc op :type :fail :error [class status code message])))

;; ---------------------------------------------------------------------------
;; 1. Linearizable Register + Conditional CAS Workload (Knossos)
;; ---------------------------------------------------------------------------

(defrecord RegisterClient [conn bucket key]
  client/Client
  (open! [this test node]
    (assoc this :conn (make-node-client test node)))

  (setup! [_ test]
    (let [c (make-node-client test (first (:nodes test)))]
      (try
        (s3/ensure-bucket! c bucket :versioned? false)
        (finally (s3/close-client! c)))))

  (invoke! [_ test op]
    (binding [s3/*sse* (s3/sse-spec test)]
      (let [key (get op :register-key key)]
        (case (:f op)
          :read
          ;; Keep HTTP GET separate from strict EDN parsing so HTTP 200 silent
          ;; corruption or 0-byte truncation is recorded as an `:ok` corrupt
          ;; sentinel (which Knossos immediately rejects) instead of being
          ;; swallowed into a `:fail` read or misread as 404 `nil`.
          (let [fetched (try
                          {:ok? true :resp (s3/get-object! conn bucket key)}
                          (catch Throwable e
                            {:ok? false :error e}))]
            (if (:ok? fetched)
              (let [{:keys [body sha256]} (:resp fetched)
                    parsed (s3/parse-strict-edn body)]
                (if (:ok? parsed)
                  (assoc op :type :ok :value (:value parsed))
                  (assoc op :type :ok :value (assoc parsed :sha256 sha256))))
              (let [e (:error fetched)
                    {:keys [class]} (s3/classify-exception e)]
                (if (= class :not-found)
                  (assoc op :type :ok :value nil)
                  (handle-read-err op e)))))

          :write
          (try
            (s3/put-object! conn bucket key (pr-str (:value op)))
            (assoc op :type :ok)
            (catch Throwable e
              (handle-write-err op e)))

          :delete
          (try
            (s3/delete-object! conn bucket key)
            (assoc op :type :ok)
            (catch Throwable e
              (handle-write-err op e)))

          :cas
          (let [[expected replacement] (:value op)]
            ;; Only the conditional PUT is a write. A failed read means the PUT was
            ;; never sent, so the CAS definitely did not happen. Recording that as
            ;; :info lets Knossos explain an illegal later read as "the CAS landed".
            (if (nil? expected)
              (try
                (s3/put-object! conn bucket key (pr-str replacement) :if-none-match "*")
                (assoc op :type :ok)
                (catch Throwable e
                  (handle-write-err op e)))
              (let [observed (try
                               (let [{:keys [body etag sha256]} (s3/get-object! conn bucket key)
                                     parsed (s3/parse-strict-edn body)]
                                 (if (:ok? parsed)
                                   {:value (:value parsed) :etag etag}
                                   {:corrupt? true :corrupt (assoc parsed :sha256 sha256)}))
                               (catch Throwable e
                                 (let [classified (s3/classify-exception e)]
                                   (if (= :not-found (:class classified))
                                     :absent
                                     {:read-failed? true :classified classified}))))]
                (cond
                  (:corrupt? observed)
                  ;; Surface HTTP 200 payload corruption explicitly so checkers fail closed!
                  (assoc op :type :ok :value (:corrupt observed))

                  (= observed :absent)
                  (assoc op :type :fail :error :not-found)

                  (:read-failed? observed)
                  (let [{:keys [class status code message]} (:classified observed)]
                    (assoc op :type :fail :error [:cas-read-not-attempted class status code message]))

                  (not= (:value observed) expected)
                  (assoc op :type :fail :error :cas-value-mismatch)

                  :else
                  (try
                    (s3/put-object! conn bucket key (pr-str replacement)
                                    :if-match (str "\"" (:etag observed) "\""))
                    (assoc op :type :ok)
                    (catch Throwable e
                      (handle-write-err op e)))))))))))

  (teardown! [_ _test])
  (close! [_ _test] (s3/close-client! conn)))

(defrecord RegisterGenerator [gen next-value observed]
  gen/Generator
  (op [this test ctx]
    (when-let [[op gen'] (gen/op gen test ctx)]
      (let [this' (assoc this :gen gen')
            n (inc next-value)]
        (case (:f op)
          :write [(assoc op :value n) (assoc this' :next-value n)]
          :cas [(assoc op :value [(get observed (:register-key op)) n])
                (assoc this' :next-value n)]
          [op this']))))

  (update [this test ctx {:keys [f type value register-key] :as event}]
    (let [this' (assoc this :gen (gen/update gen test ctx event))]
      (if (and (= :ok type) register-key (not (rcheck/corrupt-payload? value)))
        (assoc-in this' [:observed register-key]
                  (case f :delete nil :cas (second value) value))
        this'))))

(defn register-workload
  [opts]
  (let [first-key "jepsen-register"
        keys (cons first-key (map #(str first-key "-" %) (range 1 (:key-count opts 4))))
        choices (for [key keys f [:read :read :write :cas :delete]]
                  (fn [_ _] {:type :invoke :f f :register-key key}))]
    {:client (RegisterClient. nil (:bucket opts) first-key)
     :warmup-generator (gen/phases
                        (gen/once {:type :invoke :f :cas :register-key first-key :value [nil -1] :register-probe :create})
                        (gen/once {:type :invoke :f :cas :register-key first-key :value [nil -2] :register-probe :conflict})
                        (gen/once {:type :invoke :f :cas :register-key first-key :value [-1 -3] :register-probe :replace}))
     :generator (->RegisterGenerator (gen/mix choices) 0 {first-key -3})
     :checker (checker/compose
               {:linearizable (rcheck/linearizable-register-checker)
                :conditional-coverage (rcheck/register-conditional-coverage-checker)
                :conditional (rcheck/conditional-write-checker :cas)})}))

;; ---------------------------------------------------------------------------
;; 2. Elle List-Append Workload (Conditional S3 Append)
;; ---------------------------------------------------------------------------

(defrecord AppendClient [conn bucket]
  client/Client
  (open! [this test node]
    (assoc this :conn (make-node-client test node)))

  (setup! [_ test]
    (let [c (make-node-client test (first (:nodes test)))]
      (try
        (s3/ensure-bucket! c bucket :versioned? false)
        (finally (s3/close-client! c)))))

  (invoke! [_ test op]
    (binding [s3/*sse* (s3/sse-spec test)]
      (let [[[mop k v]] (:value op)
            obj-key (str "elle-k-" k)]
        (case mop
          :r
          (let [fetched (try
                          {:ok? true :resp (s3/get-object! conn bucket obj-key)}
                          (catch Throwable e
                            {:ok? false :error e}))]
            (if (:ok? fetched)
              (let [{:keys [body sha256]} (:resp fetched)
                    parsed (s3/parse-strict-edn body)]
                (if (and (:ok? parsed) (vector? (:value parsed)))
                  (assoc op :type :ok :value [[:r k (:value parsed)]])
                  (assoc op :type :ok :value [[:r k {:corrupt-body body
                                                     :reason (or (:reason parsed) :non-vector-list)
                                                     :sha256 sha256}]])))
              (let [e (:error fetched)
                    {:keys [class]} (s3/classify-exception e)]
                (if (= class :not-found)
                  (assoc op :type :ok :value [[:r k nil]])
                  (handle-read-err op e)))))

          :append
          (let [existing (try
                           (let [{:keys [body etag sha256]} (s3/get-object! conn bucket obj-key)
                                 parsed (s3/parse-strict-edn body)]
                             (if (and (:ok? parsed) (vector? (:value parsed)))
                               {:list (:value parsed) :etag etag}
                               {:corrupt? true :corrupt {:corrupt-body body
                                                         :reason (or (:reason parsed) :non-vector-list)
                                                         :sha256 sha256}}))
                           (catch Throwable e
                             (let [classified (s3/classify-exception e)]
                               (if (= :not-found (:class classified))
                                 :absent
                                 {:read-failed? true :classified classified}))))]
            (cond
              (:corrupt? existing)
              (assoc op :type :ok :value [[:r k (:corrupt existing)]])

              (:read-failed? existing)
              (let [{:keys [class status code message]} (:classified existing)]
                (assoc op :type :fail :error [:append-read-not-attempted class status code message]))

              :else
              (try
                (if (= existing :absent)
                  (s3/put-object! conn bucket obj-key (pr-str [v]) :if-none-match "*")
                  (let [updated (conj (vec (:list existing)) v)]
                    (s3/put-object! conn bucket obj-key (pr-str updated)
                                    :if-match (str "\"" (:etag existing) "\""))))
                (assoc op :type :ok :value [[:append k v]])
                (catch Throwable e
                  (handle-write-err op e)))))))))

  (teardown! [_ _test])
  (close! [_ _test] (s3/close-client! conn)))

(defn append-workload
  [opts]
  (let [key-count (:key-count opts 4)
        next-v (atom 0)
        r (fn [_ _] {:type :invoke :f :txn :value [[:r (rand-int key-count) nil]]})
        a (fn [_ _] {:type :invoke :f :txn :value [[:append (rand-int key-count) (swap! next-v inc)]]})]
    {:client (AppendClient. nil (:bucket opts))
     :generator (gen/mix [r a])
     :checker (checker/compose
               {:elle (rcheck/elle-append-checker)
                :coverage (rcheck/append-coverage-checker)
                :conditional (rcheck/conditional-write-checker :txn)})}))

;; ---------------------------------------------------------------------------
;; 3. S3 Bucket Versioning Durability & Hard-Delete Workload
;; ---------------------------------------------------------------------------

(defrecord VersionedClient [conn bucket recorded]
  client/Client
  (open! [this test node]
    (assoc this :conn (make-node-client test node)))

  (setup! [_ test]
    (let [c (make-node-client test (first (:nodes test)))]
      (try
        (s3/ensure-bucket! c bucket :versioned? true)
        (finally (s3/close-client! c)))))

  (invoke! [_ test op]
    (binding [s3/*sse* (s3/sse-spec test)]
      (case (:f op)
        :put-version
        (let [{:keys [key body]} (:value op)]
          (try
            (let [{:keys [version-id sha256]} (s3/put-object! conn bucket key body)]
              (when version-id
                (swap! recorded update :versions conj {:key key :version-id version-id :sha256 sha256}))
              (assoc op :type :ok :value {:key key :version-id version-id :sha256 sha256}))
            (catch Throwable e
              (handle-write-err op e))))

        :get-version
        (if-let [sample (when-let [items (seq (:versions @recorded))] (rand-nth items))]
          (try
            (let [{:keys [sha256]} (s3/get-object! conn bucket (:key sample)
                                                   :version-id (:version-id sample))]
              (assoc op :type :ok :value (assoc sample :found? true :sha256 sha256)))
            (catch Throwable e
              (let [{:keys [class]} (s3/classify-exception e)]
                (if (= class :not-found)
                  (assoc op :type :ok :value (assoc sample :found? false))
                  (handle-read-err op e)))))
          (assoc op :type :fail :error :no-recorded-versions-yet))

        :delete-marker
        (let [k (get-in op [:value :key])]
          ;; The key is chosen when the operation is invoked so an indeterminate
          ;; result still names the object. Otherwise a committed delete marker
          ;; whose response was lost looks like a lost current version.
          (if (str/blank? k)
            (assoc op :type :fail :error :no-recorded-versions-yet)
            (try
              (let [{:keys [version-id delete-marker?]}
                    (s3/delete-object! conn bucket k)]
                (when (and delete-marker? version-id)
                  (swap! recorded update :markers conj {:key k :version-id version-id}))
                (assoc op :type :ok
                       :value {:key k
                               :version-id version-id
                               :delete-marker? (boolean delete-marker?)}))
              (catch Throwable e
                (handle-write-err op e)))))

        :delete-version
        ;; Hard-delete either an older recorded version or a delete marker (testing
        ;; both permanent version removal non-resurrection and delete-marker removal).
        (let [k (get-in op [:value :key])
              vid (get-in op [:value :version-id])]
          (if (or (str/blank? k) (str/blank? vid))
            (assoc op :type :fail :error :no-recorded-versions-yet)
            (try
              (s3/delete-object! conn bucket k :version-id vid)
              (assoc op :type :ok :value {:key k :version-id vid})
              (catch Throwable e
                (handle-write-err op e)))))

        (:final-list-versions :final-get-current)
        (try
          (case (:f op)
            :final-list-versions
            (let [res (s3/list-versions! conn bucket :prefix "ver-")]
              (assoc op :type :ok :value res))

            :final-get-current
            (let [k (get-in op [:value :key])]
              (try
                (let [{:keys [sha256 version-id]} (s3/get-object! conn bucket k)]
                  (assoc op :type :ok :value {:key k :found? true :sha256 sha256
                                              :version-id version-id}))
                (catch Throwable e
                  (let [{:keys [class]} (s3/classify-exception e)]
                    (if (= class :not-found)
                      (assoc op :type :ok :value {:key k :found? false})
                      (handle-read-err op e)))))))
          (catch Throwable e
            (handle-read-err op e))))))

  (teardown! [_ _test])
  (close! [_ _test] (s3/close-client! conn)))

(defn versioned-workload
  [opts]
  (let [recorded (atom {:versions [] :markers []})
        seq-id (atom 0)
        key-count (:key-count opts 4)
        put-gen (fn [_ _]
                  (let [n (swap! seq-id inc)
                        k (str "ver-" (mod n key-count))]
                    {:type :invoke :f :put-version :value {:key k :body (str "rustfs-version-" n)}}))
        get-gen (fn [_ _] {:type :invoke :f :get-version})
        del-gen (fn [_ _]
                  (let [sample (when-let [items (seq (:versions @recorded))] (rand-nth items))]
                    {:type :invoke :f :delete-marker :value {:key (:key sample)}}))
        hard-del-gen (fn [_ _]
                       (let [{:keys [versions markers]} @recorded
                             pool (concat (when (> (count versions) 3) (butlast versions)) markers)
                             sample (when (seq pool) (rand-nth (vec pool)))]
                         {:type :invoke :f :delete-version
                          :value {:key (:key sample) :version-id (:version-id sample)}}))]
    {:client (VersionedClient. nil (:bucket opts) recorded)
     :generator (gen/mix [put-gen put-gen put-gen get-gen del-gen hard-del-gen])
     :final-generator (concat [(gen/each-node (gen/once {:type :invoke :f :final-list-versions}))]
                              (map (fn [i]
                                     (gen/each-node
                                      (gen/once {:type :invoke
                                                 :f :final-get-current
                                                 :value {:key (str "ver-" i)}})))
                                   (range key-count)))
     :checker (rcheck/versioned-checker)}))

;; ---------------------------------------------------------------------------
;; 4. Multipart Upload Atomicity, Explicit Abort & Out-of-Order Parts Workload
;; ---------------------------------------------------------------------------

(defn- upload-three-parts-parallel!
  "Upload `>= 3` parts out-of-order and in parallel via `future`s, optionally
  overwriting part 2 once before returning the canonical part receipts."
  [conn bucket key uid seed part1-size part2-size part3-size overwrite-part? sse]
  (let [parts-spec {1 (s3/multipart-part-bytes seed 1 part1-size)
                    2 (s3/multipart-part-bytes seed 2 part2-size)
                    3 (s3/multipart-part-bytes seed 3 part3-size)}
        shuffled-order (shuffle [3 1 2])
        futs (mapv (fn [pn]
                     (future
                       (when (and overwrite-part? (= pn 2))
                         (let [decoy (s3/multipart-part-bytes (+ (long seed) 1000000) 2 part2-size)]
                           (s3/upload-part! conn bucket key uid 2 decoy :sse sse)))
                       (s3/upload-part! conn bucket key uid pn (get parts-spec pn) :sse sse)))
                   shuffled-order)]
    (mapv deref futs)))

(defn- try-abort-or-track!
  [conn bucket key uid pending-aborts]
  (try
    (s3/abort-multipart! conn bucket key uid)
    (catch Throwable _
      (when pending-aborts
        (swap! pending-aborts conj [key uid])))))

(defn- invoke-multipart-op!
  [conn bucket pending-aborts sse op]
  (case (:f op)
    :complete-multipart
    (let [{:keys [key seed part1-size part2-size part3-size overwrite-part?]} (:value op)
          p2-sz (or part2-size part1-size)
          p3-sz (or part3-size 2048)
          upload-id (atom nil)
          complete-attempted? (atom false)]
      (try
        (let [uid (s3/create-multipart! conn bucket key :sse sse)
              _ (reset! upload-id uid)
              receipts (upload-three-parts-parallel!
                        conn bucket key uid seed part1-size p2-sz p3-sz (boolean overwrite-part?) sse)]
          (reset! complete-attempted? true)
          (let [res (s3/complete-multipart! conn bucket key uid receipts)]
            (assoc op :type :ok :value (merge (:value op) res {:upload-id uid}))))
        (catch Throwable e
          (let [e' (if (instance? java.util.concurrent.ExecutionException e)
                     (or (.getCause e) e)
                     e)
                classified (s3/classify-exception e')
                cls (:class classified)]
            ;; Abort only when CompleteMultipartUpload was not attempted, or
            ;; when it was definitely rejected.
            (when (and @upload-id
                       (or (not @complete-attempted?)
                           (#{:definite-fail :precondition :not-found} cls)))
              (try-abort-or-track! conn bucket key @upload-id pending-aborts))
            (if @complete-attempted?
              (handle-write-err op e')
              (assoc op :type :fail :error [:multipart-before-complete cls
                                            (:status classified) (:code classified)
                                            (:message classified)]))))))

    :abort-multipart
    (let [{:keys [key seed part1-size part2-size part3-size]} (:value op)
          upload-id (atom nil)]
      (try
        (let [uid (s3/create-multipart! conn bucket key :sse sse)]
          (reset! upload-id uid)
          (upload-three-parts-parallel! conn bucket key uid seed part1-size part2-size part3-size false sse)
          (s3/abort-multipart! conn bucket key uid)
          (assoc op :type :ok :value (assoc (:value op) :upload-id uid :aborted? true)))
        (catch Throwable e
          (when @upload-id (swap! pending-aborts conj [key @upload-id]))
          (handle-write-err op e))))

    :race-abort-complete
    (let [{:keys [key seed part1-size part2-size part3-size]} (:value op)
          p2-sz (or part2-size part1-size)
          p3-sz (or part3-size 2048)
          upload-id (atom nil)]
      (try
        (let [uid (s3/create-multipart! conn bucket key :sse sse)
              _ (reset! upload-id uid)
              receipts (upload-three-parts-parallel!
                        conn bucket key uid seed part1-size p2-sz p3-sz false sse)
              comp-fut (future
                         (try
                           {:ok? true :res (s3/complete-multipart! conn bucket key uid receipts)}
                           (catch Throwable e
                             {:ok? false :classified (s3/classify-exception e) :err e})))
              abort-fut (future
                          (try
                            (s3/abort-multipart! conn bucket key uid)
                            {:ok? true}
                            (catch Throwable e
                              {:ok? false :classified (s3/classify-exception e)})))
              comp-out @comp-fut
              abort-out @abort-fut]
          (cond
            (:ok? comp-out)
            (assoc op :type :ok :value (merge (:value op) (:res comp-out) {:outcome :completed :upload-id uid}))

            (and (#{:not-found :definite-fail :precondition} (get-in comp-out [:classified :class]))
                 (:ok? abort-out))
            (assoc op :type :ok :value (assoc (:value op) :outcome :aborted :upload-id uid))

            (#{:not-found :definite-fail :precondition} (get-in comp-out [:classified :class]))
            (do
              (try-abort-or-track! conn bucket key uid pending-aborts)
              (assoc op :type :fail :error :complete-rejected))

            :else
            (assoc op :type :info :value (assoc (:value op) :outcome :indeterminate-complete))))
        (catch Throwable e
          (let [e' (if (instance? java.util.concurrent.ExecutionException e)
                     (or (.getCause e) e)
                     e)
                classified (s3/classify-exception e')]
            (when @upload-id
              (try-abort-or-track! conn bucket key @upload-id pending-aborts))
            (assoc op :type :fail :error [:multipart-race-setup-failed
                                          (:class classified) (:status classified) (:code classified)])))))

    (:get-object :final-get)
    (let [k (get-in op [:value :key])]
      (try
        (let [{:keys [sha256]} (s3/get-object! conn bucket k :sse sse)]
          (assoc op :type :ok :value {:key k :found? true :sha256 sha256}))
        (catch Throwable e
          (let [{:keys [class]} (s3/classify-exception e)]
            (if (= class :not-found)
              (assoc op :type :ok :value {:key k :found? false})
              (handle-read-err op e))))))

    :final-list-uploads
    (try
      ;; Drain any pre-complete uploads whose mid-fault abort timed out while partitioned
      (when pending-aborts
        (doseq [[k uid] @pending-aborts]
          (try
            (s3/abort-multipart! conn bucket k uid)
            (swap! pending-aborts disj [k uid])
            (catch Exception e
              (when (= :not-found (:class (s3/classify-exception e)))
                (swap! pending-aborts disj [k uid]))))))
      (let [uploads (s3/list-multipart-uploads! conn bucket :prefix "mp-")]
        (assoc op :type :ok :value {:uploads uploads}))
      (catch Throwable e
        (handle-read-err op e)))))

(defrecord MultipartClient [conn bucket pending-aborts]
  client/Client
  (open! [this test node]
    (assoc this :conn (make-node-client test node)))

  (setup! [_ test]
    (let [c (make-node-client test (first (:nodes test)))]
      (try
        (s3/ensure-bucket! c bucket :versioned? false)
        (finally (s3/close-client! c)))))

  (invoke! [_ test op]
    (invoke-multipart-op! conn bucket pending-aborts (s3/sse-spec test) op))

  (teardown! [_ _test])
  (close! [_ _test] (s3/close-client! conn)))

(defn- mk-multipart-op-value
  [n key-count part1-size part2-size part3-size]
  (let [k (str "mp-" (mod n key-count))
        expected (s3/sha256-hex-chunks
                  [(s3/multipart-part-bytes n 1 part1-size)
                   (s3/multipart-part-bytes n 2 part2-size)
                   (s3/multipart-part-bytes n 3 part3-size)])]
    {:key k
     :seed n
     :part1-size part1-size
     :part2-size part2-size
     :part3-size part3-size
     :overwrite-part? (even? n)
     :expected-sha256 expected}))

(defn multipart-workload
  [opts]
  (let [key-count (:key-count opts 3)
        seq-id (atom 0)
        pending-aborts (atom #{})
        ;; S3 and RustFS require every non-final part (parts 1 and 2) to be >= 5 MiB.
        part1-size (max s3/s3-min-part-size (:multipart-part-bytes opts s3/s3-min-part-size))
        part2-size part1-size
        part3-size 2048
        mp-gen (fn [_ _]
                 (let [n (swap! seq-id inc)]
                   {:type :invoke
                    :f :complete-multipart
                    :value (mk-multipart-op-value n key-count part1-size part2-size part3-size)}))
        abort-gen (fn [_ _]
                    {:type :invoke :f :abort-multipart
                     :value (mk-multipart-op-value (swap! seq-id inc) key-count part1-size part2-size part3-size)})
        race-gen (fn [_ _]
                   (let [n (swap! seq-id inc)]
                     {:type :invoke
                      :f :race-abort-complete
                      :value (mk-multipart-op-value n key-count part1-size part2-size part3-size)}))
        get-gen (fn [_ _]
                  {:type :invoke
                   :f :get-object
                   :value {:key (str "mp-" (rand-int key-count))}})
        final-gen (concat
                   (map (fn [i] (gen/each-node (gen/once {:type :invoke :f :final-get :value {:key (str "mp-" i)}})))
                        (range key-count))
                   [{:type :invoke :f :final-list-uploads}])]
    {:client (MultipartClient. nil (:bucket opts) pending-aborts)
     :generator (gen/mix [mp-gen mp-gen abort-gen race-gen get-gen get-gen])
     :final-generator final-gen
     :checker (rcheck/multipart-checker {:require-list-uploads? true})}))

;; ---------------------------------------------------------------------------
;; 5. Read-After-Write & Cross-Node ListObjectsV2 Convergence Workload
;; ---------------------------------------------------------------------------

(defrecord ListClient [conn bucket]
  client/Client
  (open! [this test node]
    (assoc this :conn (make-node-client test node)))

  (setup! [_ test]
    (let [c (make-node-client test (first (:nodes test)))]
      (try
        (s3/ensure-bucket! c bucket :versioned? false)
        (finally (s3/close-client! c)))))

  (invoke! [_ test op]
    (binding [s3/*sse* (s3/sse-spec test)]
      (case (:f op)
        :put
        (let [{:keys [key body]} (:value op)]
          (try
            (let [{:keys [sha256 etag]} (s3/put-object! conn bucket key body)]
              (assoc op :type :ok :value {:key key :sha256 sha256 :etag etag}))
            (catch Throwable e
              (handle-write-err op e))))

        :delete
        (let [{:keys [key]} (:value op)]
          (try
            (s3/delete-object! conn bucket key)
            (assoc op :type :ok :value {:key key})
            (catch Throwable e
              (handle-write-err op e))))

        :mid-list
        (try
          (let [items (s3/list-objects! conn bucket :prefix "list-")]
            (assoc op :type :ok :value {:count (count items)}))
          (catch Throwable e
            (handle-read-err op e)))

        :final-list
        (try
          (let [items (s3/list-objects! conn bucket :prefix "list-")]
            (assoc op :type :ok :value items))
          (catch Throwable e
            (handle-read-err op e))))))

  (teardown! [_ _test])
  (close! [_ _test] (s3/close-client! conn)))

(defn list-workload
  [opts]
  (let [seq-id (atom 0)
        key-pool (max 16 (* 4 (:key-count opts 4)))
        ;; Exercise nested directory prefixes, key overwrites, and delete-then-recreate!
        key-for (fn [idx] (str "list-d" (mod idx 4) "/k-" idx))
        put-gen (fn [_ _]
                  (let [n (swap! seq-id inc)
                        ;; Mix fresh keys with overwrites / delete-recreates on bounded pool
                        idx (if (zero? (mod n 3)) (inc (rand-int key-pool)) n)
                        k (key-for idx)]
                    {:type :invoke :f :put :value {:key k :body (str "payload-" n)}}))
        del-gen (fn [_ _]
                  (let [max-n @seq-id
                        idx (if (pos? max-n) (inc (rand-int (min max-n key-pool))) 1)
                        k (key-for idx)]
                    {:type :invoke :f :delete :value {:key k}}))
        mid-list-gen (fn [_ _] {:type :invoke :f :mid-list})]
    {:client (ListClient. nil (:bucket opts))
     :generator (gen/mix [put-gen put-gen put-gen del-gen mid-list-gen])
     :final-generator (gen/each-node (gen/once {:type :invoke :f :final-list}))
     :checker (rcheck/list-consistency-checker)}))

(defn rolling-upgrade-nemesis
  "Performs sequential node-by-node rolling binary upgrades (`OLD -> NEW`) and
  live rollbacks (`NEW -> OLD`) across the active RustFS cluster."
  []
  (reify
    nemesis/Reflection
    (fs [_] #{:rolling-upgrade-wave :rolling-rollback-wave})

    nemesis/Nemesis
    (setup! [this _test] this)

    (invoke! [_ test op]
      (let [from-bin (some-> (:upgrade-from-binary test) str/trim not-empty)
            to-bin (some-> (:upgrade-to-binary test) str/trim not-empty)]
        (if-not (and from-bin to-bin)
          (assoc op :value {:unconfigured? true
                            :reason "pass --upgrade-from-binary and --upgrade-to-binary"})
          (let [forward? (= :rolling-upgrade-wave (:f op))
                [source target] (if forward? [from-bin to-bin] [to-bin from-bin])
                from (rdb/binary-sha256 source)
                to (rdb/binary-sha256 target)
                nodes (rdb/active-cluster-nodes test)]
            (if (= from to)
              (assoc op :value {:unconfigured? true :reason :identical-binaries})
              (loop [[node & more] nodes, upgraded []]
                (if node
                  (let [result (try (rdb/deploy-binary-and-restart! test node target from to)
                                    (catch Exception e {:node node :error (.getMessage e)}))]
                    (if (:error result)
                      (assoc op :value {:failed-nodes [result] :upgraded-nodes upgraded})
                      (recur more (conj upgraded node))))
                  (assoc op :value {:from from :to to :upgraded-nodes upgraded
                                    :completed? (boolean (seq upgraded))}))))))))

    (teardown! [_ _test])))

(defn rolling-upgrade-nemesis-package
  [opts]
  (let [interval (max 10 (long (:nemesis-interval opts 15)))]
    {:nemesis (rolling-upgrade-nemesis)
     :generator (->> (cycle [{:type :info :f :rolling-upgrade-wave}
                             {:type :info :f :rolling-rollback-wave}])
                     (gen/stagger interval))
     :perf #{{:name "rolling-upgrade"
              :start #{:rolling-upgrade-wave}
              :stop #{:rolling-rollback-wave}
              :color "#2563EB"}}}))

(defrecord RollingUpgradeClient [register multipart]
  client/Client
  (open! [this test node]
    (assoc this :register (client/open! register test node)
                :multipart (client/open! multipart test node)))
  (setup! [_ test] (client/setup! register test))
  (invoke! [_ test op]
    (client/invoke! (if (#{:read :write :delete :cas} (:f op)) register multipart) test op))
  (teardown! [_ test] (client/teardown! register test))
  (close! [_ test]
    (try (client/close! register test) (finally (client/close! multipart test)))))

(defn rolling-upgrade-workload [opts]
  (let [register (register-workload opts)
        multipart (multipart-workload opts)]
    {:client (->RollingUpgradeClient (:client register) (:client multipart))
     :warmup-generator (:warmup-generator register)
     :generator (gen/mix [(:generator register) (:generator multipart)])
     :final-generator (:final-generator multipart)
     :nemesis-package (rolling-upgrade-nemesis-package opts)
     :checker (checker/compose
               {:register (rcheck/filtered-register-checker (:checker register))
                :multipart (:checker multipart)
                :rolling-upgrade (rcheck/rolling-upgrade-checker)})}))

(def core-workloads
  {:register register-workload
   :append append-workload
   :versioned versioned-workload
   :multipart multipart-workload
   :list list-workload
   :rolling-upgrade rolling-upgrade-workload})

(def storage-workloads stwork/storage-workloads)

(def enterprise-workloads ework/enterprise-workloads)

(def scanner-workloads
  (merge swork/scanner-workloads saio/scanner-all-in-one-workloads))

(def scanner-full-workloads
  "Extended scanner regression suite covering all 9 scanner workloads (S1-S7,
  all-responsibilities, foreground-sla) plus scanner-coupled storage/enterprise checks."
  (merge scanner-workloads
         (select-keys storage-workloads [:bitrot-heal :hdd-slow-disk])
         (select-keys enterprise-workloads [:lifecycle-expiration :lifecycle-tag
                                            :lifecycle-transition :bucket-replication :worm])))

(def composite-workloads cwork/composite-workloads)

(def workloads
  (merge core-workloads storage-workloads enterprise-workloads scanner-workloads composite-workloads))
