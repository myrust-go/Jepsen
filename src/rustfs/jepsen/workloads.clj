(ns rustfs.jepsen.workloads
  "Six core Jepsen consistency & operational workloads for RustFS:
    - :register        -> Knossos linearizable single-object PUT / GET / DELETE / CAS
    - :append          -> Elle strict-serializable list-append over S3 keys
    - :versioned       -> S3 bucket versioning durability & non-resurrection
    - :multipart       -> Parallel out-of-order >=3-part uploads, part overwrite,
                          concurrent Abort vs Complete races & 0 leaked uploads
    - :list            -> Read-after-write & ListObjectsV2 convergence
    - :rolling-upgrade -> Live node-by-node OLD->NEW upgrade + NEW->OLD rollback
                          under concurrent Knossos register + multipart traffic

  All core workloads honor `--sse-mode {none,sse-s3,sse-c,sse-kms}`."
  (:require [clojure.edn :as edn]
            [clojure.string :as str]
            [clojure.tools.logging :refer [info warn]]
            [jepsen.checker :as checker]
            [jepsen.client :as client]
            [jepsen.generator :as gen]
            [jepsen.nemesis :as nemesis]
            [rustfs.jepsen.checker :as rcheck]
            [rustfs.jepsen.composite-workloads :as cwork]
            [rustfs.jepsen.db :as rdb]
            [rustfs.jepsen.enterprise-workloads :as ework]
            [rustfs.jepsen.s3 :as s3]
            [rustfs.jepsen.scanner-workloads :as swork]
            [rustfs.jepsen.topology :as topo])
  (:import [java.io PushbackReader StringReader]))

(defn parse-edn-body
  "Parse an HTTP 200 S3 object body as a single EDN value and validate against
  `valid-pred` (e.g., `integer?` for register, `vector?` for append).

  Returns `{:ok? true :value parsed}` when valid, or
  `{:ok? false :corrupt [:corrupt-body reason preview]}` when the body is
  empty/blank, malformed EDN, has trailing garbage, or violates `valid-pred`."
  [body valid-pred]
  (if (or (nil? body) (str/blank? (str body)))
    {:ok? false :corrupt [:corrupt-body :empty-body (pr-str body)]}
    (let [s (str body)]
      (try
        (with-open [r (PushbackReader. (StringReader. s))]
          (let [parsed (edn/read {:eof ::eof} r)
                extra (edn/read {:eof ::eof} r)]
            (cond
              (= parsed ::eof)
              {:ok? false :corrupt [:corrupt-body :empty-body (pr-str s)]}

              (not= extra ::eof)
              {:ok? false :corrupt [:corrupt-body :trailing-garbage (subs s 0 (min 64 (count s)))]}

              (not (valid-pred parsed))
              {:ok? false :corrupt [:corrupt-body :unexpected-type (pr-str parsed)]}

              :else
              {:ok? true :value parsed})))
        (catch Throwable e
          {:ok? false :corrupt [:corrupt-body :edn-parse-error
                                (str (.getMessage e) " | " (subs s 0 (min 64 (count s))))]})))))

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

(defn- invoke-register-op!
  "Shared Knossos register operation executor (`:read`, `:write`, `:delete`, `:cas`)
  honoring `sse` encryption."
  [conn bucket key sse op]
  (case (:f op)
    :read
    (let [fetched (try
                    {:ok? true :res (s3/get-object! conn bucket key :sse sse)}
                    (catch Throwable e
                      {:ok? false :err e}))]
      (if-not (:ok? fetched)
        (let [e (:err fetched)
              {:keys [class]} (s3/classify-exception e)]
          (if (= class :not-found)
            (assoc op :type :ok :value nil)
            (handle-read-err op e)))
        (let [{:keys [ok? value corrupt]} (parse-edn-body (get-in fetched [:res :body]) integer?)]
          (if ok?
            (assoc op :type :ok :value value)
            (assoc op :type :ok :value corrupt :corrupt-read corrupt)))))

    :write
    (try
      (s3/put-object! conn bucket key (pr-str (:value op)) :sse sse)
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
      ;; never sent, so the CAS definitely did not happen.
      (if (nil? expected)
        (try
          (s3/put-object! conn bucket key (pr-str replacement) :if-none-match "*" :sse sse)
          (assoc op :type :ok)
          (catch Throwable e
            (handle-write-err op e)))
        (let [observed (try
                         {:ok? true :res (s3/get-object! conn bucket key :sse sse)}
                         (catch Throwable e
                           (let [classified (s3/classify-exception e)]
                             (if (= :not-found (:class classified))
                               {:absent? true}
                               {:read-failed? true :classified classified}))))]
          (cond
            (:absent? observed)
            (assoc op :type :fail :error :not-found)

            (:read-failed? observed)
            (let [{:keys [class status code message]} (:classified observed)]
              (assoc op :type :fail :error [:cas-read-not-attempted class status code message]))

            :else
            (let [{:keys [body etag]} (:res observed)
                  {:keys [ok? value corrupt]} (parse-edn-body body integer?)]
              (cond
                (not ok?)
                (assoc op :type :ok :value corrupt :corrupt-read corrupt)

                (not= value expected)
                (assoc op :type :fail :error :cas-value-mismatch)

                :else
                (try
                  (s3/put-object! conn bucket key (pr-str replacement)
                                  :if-match (str "\"" etag "\"")
                                  :sse sse)
                  (assoc op :type :ok)
                  (catch Throwable e
                    (handle-write-err op e)))))))))))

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
    (invoke-register-op! conn bucket key (s3/sse-spec test) op))

  (teardown! [_ _test])
  (close! [_ _test] (s3/close-client! conn)))

(defn register-workload
  [opts]
  (let [next-val (atom 0)
        r (fn [_ _] {:type :invoke :f :read})
        w (fn [_ _] {:type :invoke :f :write :value (swap! next-val inc)})
        d (fn [_ _] {:type :invoke :f :delete})
        cas (fn [_ _]
              (let [cur @next-val
                    exp (if (or (zero? cur) (< (rand) 0.25))
                          nil
                          (let [lo (max 1 (- cur 2))]
                            (+ lo (rand-int (inc (- cur lo))))))
                    rep (swap! next-val inc)]
                {:type :invoke :f :cas :value [exp rep]}))]
    {:client (RegisterClient. nil (:bucket opts) "jepsen-register")
     :generator (gen/mix [r r w cas d])
     :checker (checker/compose
               {:linearizable (rcheck/linearizable-register-checker)
                :conditional (rcheck/conditional-write-checker :cas)
                :integrity (rcheck/payload-integrity-checker)})}))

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
    (let [sse (s3/sse-spec test)
          [[mop k v]] (:value op)
          obj-key (str "elle-k-" k)]
      (case mop
        :r
        (let [fetched (try
                        {:ok? true :res (s3/get-object! conn bucket obj-key :sse sse)}
                        (catch Throwable e
                          {:ok? false :err e}))]
          (if-not (:ok? fetched)
            (let [e (:err fetched)
                  {:keys [class]} (s3/classify-exception e)]
              (if (= class :not-found)
                (assoc op :type :ok :value [[:r k nil]])
                (handle-read-err op e)))
            (let [{:keys [ok? value corrupt]} (parse-edn-body (get-in fetched [:res :body]) vector?)]
              (if ok?
                (assoc op :type :ok :value [[:r k value]])
                (assoc op :type :ok :value [[:r k corrupt]] :corrupt-read corrupt)))))

        :append
        (let [existing (try
                         {:ok? true :res (s3/get-object! conn bucket obj-key :sse sse)}
                         (catch Throwable e
                           (let [classified (s3/classify-exception e)]
                             (if (= :not-found (:class classified))
                               {:absent? true}
                               {:read-failed? true :classified classified}))))]
          (cond
            (:read-failed? existing)
            (let [{:keys [class status code message]} (:classified existing)]
              (assoc op :type :fail :error [:append-read-not-attempted class status code message]))

            (:absent? existing)
            (try
              (s3/put-object! conn bucket obj-key (pr-str [v]) :if-none-match "*" :sse sse)
              (assoc op :type :ok :value [[:append k v]])
              (catch Throwable e
                (handle-write-err op e)))

            :else
            (let [{:keys [body etag]} (:res existing)
                  {:keys [ok? value corrupt]} (parse-edn-body body vector?)]
              (if-not ok?
                (assoc op :type :fail :error corrupt :corrupt-read corrupt)
                (try
                  (let [updated (conj (vec value) v)]
                    (s3/put-object! conn bucket obj-key (pr-str updated)
                                    :if-match (str "\"" etag "\"")
                                    :sse sse))
                  (assoc op :type :ok :value [[:append k v]])
                  (catch Throwable e
                    (handle-write-err op e))))))))))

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
                :conditional (rcheck/conditional-write-checker :txn)
                :integrity (rcheck/payload-integrity-checker)})}))

;; ---------------------------------------------------------------------------
;; 3. S3 Bucket Versioning Durability Workload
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
    (let [sse (s3/sse-spec test)]
      (case (:f op)
        :put-version
        (let [{:keys [key body]} (:value op)]
          (try
            (let [{:keys [version-id sha256]} (s3/put-object! conn bucket key body :sse sse)]
              (when version-id
                (swap! recorded conj {:key key :version-id version-id :sha256 sha256}))
              (assoc op :type :ok :value {:key key :version-id version-id :sha256 sha256}))
            (catch Throwable e
              (handle-write-err op e))))

        :get-version
        (if-let [sample (when-let [items (seq @recorded)] (rand-nth items))]
          (try
            (let [{:keys [sha256]} (s3/get-object! conn bucket (:key sample)
                                                   :version-id (:version-id sample)
                                                   :sse sse)]
              (assoc op :type :ok :value (assoc sample :found? true :sha256 sha256)))
            (catch Throwable e
              (let [{:keys [class]} (s3/classify-exception e)]
                (if (= class :not-found)
                  (assoc op :type :ok :value (assoc sample :found? false))
                  (handle-read-err op e)))))
          (assoc op :type :fail :error :no-recorded-versions-yet))

        :delete-marker
        (let [k (get-in op [:value :key])]
          (if (str/blank? k)
            (assoc op :type :fail :error :no-recorded-versions-yet)
            (try
              (let [{:keys [version-id delete-marker?]}
                    (s3/delete-object! conn bucket k)]
                (assoc op :type :ok
                       :value {:key k
                               :version-id version-id
                               :delete-marker? (boolean delete-marker?)}))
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
                (let [{:keys [sha256 version-id]} (s3/get-object! conn bucket k :sse sse)]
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
  (let [recorded (atom [])
        seq-id (atom 0)
        key-count (:key-count opts 4)
        put-gen (fn [_ _]
                  (let [n (swap! seq-id inc)
                        k (str "ver-" (mod n key-count))
                        body (str "rustfs-version-" n)]
                    {:type :invoke
                     :f :put-version
                     :value {:key k
                             :body body
                             :expected-sha (s3/sha256-hex body)}}))
        get-gen (fn [_ _] {:type :invoke :f :get-version})
        del-gen (fn [_ _]
                  (let [sample (when-let [items (seq @recorded)] (rand-nth items))]
                    {:type :invoke :f :delete-marker :value {:key (:key sample)}}))]
    {:client (VersionedClient. nil (:bucket opts) recorded)
     :generator (gen/mix [put-gen put-gen get-gen del-gen])
     :final-generator (concat [{:type :invoke :f :final-list-versions}]
                              (map (fn [i]
                                     {:type :invoke
                                      :f :final-get-current
                                      :value {:key (str "ver-" i)}})
                                   (range key-count)))
     :checker (rcheck/versioned-checker)}))

;; ---------------------------------------------------------------------------
;; 4. Hardened Multipart Upload Atomicity, Parallel Out-of-Order Parts,
;;    Part Overwrite, Concurrent Abort vs Complete Race & Leak-Free Workload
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
            (assoc op :type :ok :value (merge (:value op) res))))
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
            (assoc op :type :ok :value (merge (:value op) (:res comp-out) {:outcome :completed}))

            (and (#{:not-found :definite-fail :precondition} (get-in comp-out [:classified :class]))
                 (:ok? abort-out))
            (assoc op :type :ok :value (assoc (:value op) :outcome :aborted))

            (#{:not-found :definite-fail :precondition} (get-in comp-out [:classified :class]))
            (do
              (try-abort-or-track! conn bucket key uid pending-aborts)
              (assoc op :type :ok :value (assoc (:value op) :outcome :aborted)))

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
          (try (s3/abort-multipart! conn bucket k uid) (catch Throwable _)))
        (reset! pending-aborts #{}))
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
                   (map (fn [i] {:type :invoke :f :final-get :value {:key (str "mp-" i)}})
                        (range key-count))
                   [{:type :invoke :f :final-list-uploads}])]
    {:client (MultipartClient. nil (:bucket opts) pending-aborts)
     :generator (gen/mix [mp-gen mp-gen race-gen get-gen get-gen])
     :final-generator final-gen
     :checker (rcheck/multipart-checker {:require-list-uploads? true})}))

;; ---------------------------------------------------------------------------
;; 5. Read-After-Write & ListObjectsV2 Convergence Workload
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
    (let [sse (s3/sse-spec test)]
      (case (:f op)
        :put
        (let [{:keys [key body]} (:value op)]
          (try
            (let [{:keys [sha256 etag]} (s3/put-object! conn bucket key body :sse sse)]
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
        put-gen (fn [_ _]
                  (let [n (swap! seq-id inc)
                        k (str "list-k-" n)]
                    {:type :invoke :f :put :value {:key k :body (str "payload-" n)}}))
        del-gen (fn [_ _]
                  (let [max-n @seq-id
                        k (str "list-k-" (if (pos? max-n) (inc (rand-int max-n)) 1))]
                    {:type :invoke :f :delete :value {:key k}}))]
    {:client (ListClient. nil (:bucket opts))
     :generator (gen/mix [put-gen put-gen del-gen])
     :final-generator (gen/once {:type :invoke :f :final-list})
     :checker (rcheck/list-consistency-checker)}))

;; ---------------------------------------------------------------------------
;; 6. Rolling Binary Upgrade (`OLD -> NEW`) & Live Rollback (`NEW -> OLD`) Workload
;; ---------------------------------------------------------------------------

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
          (let [target-bin (if (= :rolling-upgrade-wave (:f op)) to-bin from-bin)
                label (if (= :rolling-upgrade-wave (:f op)) "OLD->NEW" "NEW->OLD")
                nodes (rdb/active-cluster-nodes test)
                upgraded (atom [])
                failed (atom [])]
            (info "Starting" label "rolling wave across" nodes)
            (doseq [node nodes]
              (try
                (rdb/deploy-binary-and-restart! test node target-bin label)
                (swap! upgraded conj node)
                (catch Throwable e
                  (warn e "Rolling binary swap failed on" node "during" label)
                  (swap! failed conj {:node node :error (.getMessage e)}))))
            (assoc op :value {:direction label
                              :binary target-bin
                              :upgraded-nodes @upgraded
                              :failed-nodes @failed
                              :completed? (and (empty? @failed)
                                               (= (count @upgraded) (count nodes)))})))))

    (teardown! [_ _test])))

(defn rolling-upgrade-nemesis-package
  [opts]
  (let [interval (max 10 (long (:nemesis-interval opts 15)))]
    {:nemesis (rolling-upgrade-nemesis)
     :generator (->> (cycle [{:type :info :f :rolling-upgrade-wave}
                             {:type :info :f :rolling-rollback-wave}])
                     (gen/stagger interval))
     :final-generator (gen/once {:type :info :f :rolling-upgrade-wave})
     :perf #{{:name "rolling-upgrade"
              :start #{:rolling-upgrade-wave}
              :stop #{:rolling-rollback-wave}
              :color "#2563EB"}}}))

(defrecord RollingUpgradeClient [conn bucket reg-key pending-aborts]
  client/Client
  (open! [this test node]
    (assoc this :conn (make-node-client test node)))

  (setup! [_ test]
    (let [c (make-node-client test (first (:nodes test)))]
      (try
        (s3/ensure-bucket! c bucket :versioned? false)
        (finally (s3/close-client! c)))))

  (invoke! [_ test op]
    (let [sse (s3/sse-spec test)]
      (if (#{:read :write :delete :cas} (:f op))
        (invoke-register-op! conn bucket reg-key sse op)
        (invoke-multipart-op! conn bucket pending-aborts sse op))))

  (teardown! [_ _test])
  (close! [_ _test] (s3/close-client! conn)))

(defn rolling-upgrade-workload
  [opts]
  (let [next-val (atom 0)
        mp-seq (atom 0)
        pending-aborts (atom #{})
        key-count (:key-count opts 2)
        part1-size (max s3/s3-min-part-size (:multipart-part-bytes opts s3/s3-min-part-size))
        part2-size part1-size
        part3-size 2048
        r-gen (fn [_ _] {:type :invoke :f :read})
        w-gen (fn [_ _] {:type :invoke :f :write :value (swap! next-val inc)})
        d-gen (fn [_ _] {:type :invoke :f :delete})
        cas-gen (fn [_ _]
                  (let [cur @next-val
                        exp (if (or (zero? cur) (< (rand) 0.25))
                              nil
                              (let [lo (max 1 (- cur 2))]
                                (+ lo (rand-int (inc (- cur lo))))))
                        rep (swap! next-val inc)]
                    {:type :invoke :f :cas :value [exp rep]}))
        mp-gen (fn [_ _]
                 (let [n (swap! mp-seq inc)]
                   {:type :invoke
                    :f :complete-multipart
                    :value (mk-multipart-op-value n key-count part1-size part2-size part3-size)}))
        mp-get-gen (fn [_ _]
                     {:type :invoke
                      :f :get-object
                      :value {:key (str "mp-" (rand-int key-count))}})
        final-gen (concat
                   (map (fn [i] {:type :invoke :f :final-get :value {:key (str "mp-" i)}})
                        (range key-count))
                   [{:type :invoke :f :final-list-uploads}])]
    {:client (RollingUpgradeClient. nil (:bucket opts) "jepsen-upgrade-register" pending-aborts)
     :nemesis-package (rolling-upgrade-nemesis-package opts)
     :generator (gen/mix [r-gen r-gen w-gen cas-gen d-gen mp-gen mp-get-gen])
     :final-generator final-gen
     :checker (checker/compose
               {:linearizable (rcheck/filtered-register-checker
                               (rcheck/linearizable-register-checker))
                :conditional (rcheck/conditional-write-checker :cas)
                :integrity (rcheck/payload-integrity-checker)
                :multipart (rcheck/multipart-checker {:require-list-uploads? true})
                :rolling-upgrade (rcheck/rolling-upgrade-checker)})}))

(def core-workloads
  {:register        register-workload
   :append          append-workload
   :versioned       versioned-workload
   :multipart       multipart-workload
   :list            list-workload
   :rolling-upgrade rolling-upgrade-workload})

(def enterprise-workloads ework/enterprise-workloads)

(def scanner-workloads swork/scanner-workloads)

(def composite-workloads cwork/composite-workloads)

(def workloads
  (merge core-workloads enterprise-workloads scanner-workloads composite-workloads))
