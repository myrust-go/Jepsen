(ns rustfs.jepsen.checker
  "Consistency, linearizability, serializability, versioning, multipart
  atomicity, listing convergence, and rolling-upgrade checkers for RustFS Jepsen runs.

  Reuses official Jepsen verification engines:
    - Knossos (`jepsen.checker/linearizable`) for single-object S3 register + CAS
    - Elle (`elle.list-append/check`) for transactional anomaly detection
      (G0, G1a, G1b, G1c, G-single, G2-item)"
  (:require [clojure.set :as set]
            [elle.list-append :as elle-list]
            [jepsen.checker :as checker]
            [jepsen.history :as h]
            [knossos.model :as model]
            [rustfs.jepsen.s3 :as s3])
  (:import [knossos.model Model]))

;; ---------------------------------------------------------------------------
;; 1. Knossos Linearizable S3 Register + Delete + Conditional CAS Model
;; ---------------------------------------------------------------------------

(defrecord S3Register [value]
  Model
  (step [this op]
    (case (:f op)
      :read
      (if (= (:value op) value)
        this
        (model/inconsistent
         (str "stale read: expected " (pr-str value) ", got " (pr-str (:value op)))))

      :write
      (S3Register. (:value op))

      :delete
      (S3Register. nil)

      :cas
      (let [[expected replacement] (:value op)]
        (if (= value expected)
          (S3Register. replacement)
          (model/inconsistent
           (str "CAS mismatch: register holds " (pr-str value)
                ", expected " (pr-str expected)))))

      this)))

(defn s3-register-model
  "Initial empty S3 object register (`nil` represents 404 NotFound)."
  []
  (S3Register. nil))

(defn linearizable-register-checker
  "Knossos linearizability checker over the S3 register + CAS + delete model."
  []
  (checker/linearizable {:model (s3-register-model)
                         :algorithm :linear}))

(defn filtered-register-checker
  "Wrap a register checker so mixed histories (such as `rolling-upgrade` running
  register + multipart operations concurrently) pass only register operations and
  nemesis events to Knossos."
  [inner]
  (let [reg-fs #{:read :write :delete :cas}]
    (reify checker/Checker
      (check [_ test history opts]
        (let [sub-hist (h/filter (fn [op]
                                   (or (= :nemesis (:process op))
                                       (contains? reg-fs (:f op))))
                                 history)]
          (checker/check inner test sub-hist opts))))))

(defn nemesis-exceptions-checker
  "Mark a campaign inconclusive when Jepsen records a fault or heal exception."
  []
  (reify checker/Checker
    (check [_ _test history _opts]
      (let [errors (filter #(and (= :nemesis (:process %))
                                 (= :info (:type %))
                                 (:exception %))
                           history)]
        {:valid? (if (seq errors) :unknown true)
         :error-count (count errors)
         :errors (mapv #(select-keys % [:index :f :error]) (take 8 errors))}))))

(defn- corrupt-body-marker?
  [x]
  (and (vector? x) (= :corrupt-body (first x))))

(defn- extract-corrupt-read
  [op]
  (cond
    (corrupt-body-marker? (:corrupt-read op))
    (:corrupt-read op)

    (corrupt-body-marker? (:value op))
    (:value op)

    (corrupt-body-marker? (:error op))
    (:error op)

    (sequential? (:value op))
    (some (fn [mop]
            (when (and (sequential? mop)
                       (= :r (first mop))
                       (corrupt-body-marker? (nth mop 2 nil)))
              (nth mop 2 nil)))
          (:value op))

    :else nil))

(defn payload-integrity-checker
  "Fails closed (`:valid? false`) whenever any client read observed an empty,
  truncated, malformed, or wrong-type HTTP 200 object body."
  []
  (reify checker/Checker
    (check [_ _test history _opts]
      (let [corrupt-reads
            (vec
             (for [op history
                   :let [corrupt (extract-corrupt-read op)]
                   :when corrupt]
               {:index (:index op)
                :process (:process op)
                :f (:f op)
                :type (:type op)
                :corrupt corrupt}))]
        {:valid? (empty? corrupt-reads)
         :corrupt-read-count (count corrupt-reads)
         :corrupt-reads (vec (take 16 corrupt-reads))}))))

;; ---------------------------------------------------------------------------
;; 2. Elle List-Append Consistency Checker
;; ---------------------------------------------------------------------------

(defn elle-append-checker
  "Wraps `elle.list-append/check` targeting strict serializability."
  ([] (elle-append-checker {}))
  ([elle-opts]
   (reify checker/Checker
     (check [_ _test history _opts]
       (elle-list/check
        (merge {:consistency-models [:strict-serializable]} elle-opts)
        history)))))

;; ---------------------------------------------------------------------------
;; 3. S3 Bucket Versioning Durability & Non-Resurrection Checker
;; ---------------------------------------------------------------------------

(defn- blank-version-id?
  [vid]
  (or (nil? vid) (= "" vid) (= "null" vid)))

(defn- mutation-intervals
  "Pair `:invoke` and completion events per `:process` for operations in `f-set`
  so concurrent mutations are ordered by their real-time `[start, end]` interval
  rather than completion order ([J-04]). Unmatched open `:invoke` operations are
  treated as indeterminate (`:info`) extending to `Long/MAX_VALUE`."
  [history f-set]
  (let [[completed open]
        (reduce (fn [[completed open] {:keys [f process type index value] :as op}]
                  (if-not (contains? f-set f)
                    [completed open]
                    (case type
                      :invoke
                      [completed (assoc open process (assoc op :start index))]

                      (:ok :info)
                      (let [inv (get open process)
                            k (or (:key value) (get-in inv [:value :key]))]
                        [(cond-> completed
                           (some? k)
                           (conj {:key k
                                  :f f
                                  :type type
                                  :start (:start inv index)
                                  :end index
                                  :value (merge (:value inv) value)}))
                         (dissoc open process)])

                      :fail
                      [completed (dissoc open process)]

                      [completed open])))
                [[] {}]
                history)
        dangling (for [inv (vals open)
                       :let [k (get-in inv [:value :key])]
                       :when (some? k)]
                   {:key k
                    :f (:f inv)
                    :type :info
                    :start (:start inv 0)
                    :end Long/MAX_VALUE
                    :value (:value inv)})]
    (group-by :key (concat completed dangling))))

(defn- terminal-candidates
  "Given all `:ok` and `:info` mutation intervals for one key, return
  `{:acked acked-intervals, :candidates terminal-intervals}` where any interval
  whose `:end` is `>=` the latest `:start` of all `:ok` mutations could legally
  have serialized last on the server (also handling synthetic point events where
  `:start == :end`)."
  [intervals]
  (let [acked (filterv #(= :ok (:type %)) intervals)
        cutoff (if (seq acked) (apply max (map :start acked)) -1)
        candidates (filterv #(>= (:end %) cutoff) intervals)]
    {:acked acked
     :candidates candidates}))

(defn- interval-put-sha
  [interval]
  (let [v (:value interval)]
    (or (:sha256 v)
        (:expected-sha v)
        (when (some? (:body v))
          (s3/sha256-hex (:body v))))))

(defn versioned-checker
  "Verifies S3 versioning guarantees across a Jepsen history:
    1. Every acknowledged PUT or delete marker has a unique, non-empty VersionId.
    2. Reading by an acknowledged VersionId never returns :not-found unless that
       exact [key VersionId] was explicitly deleted. A delete marker hides the
       current object and does not destroy older versions.
    3. Reading by VersionId always matches the exact SHA-256 recorded on PUT.
    4. Final ListObjectVersions includes every acknowledged version and delete marker
       without duplicates, and must succeed whenever mutations occurred.
    5. A final GetObject (no VersionId) agrees with the last completed current state
       (including SHA-256 verification over indeterminate PUT bodies and rejecting
       disappearing current objects when no delete marker exists in the listing)."
  []
  (reify checker/Checker
    (check [_ _test history _opts]
      (let [ok-ops (filter #(= :ok (:type %)) history)
            puts (filter #(= :put-version (:f %)) ok-ops)
            markers (filter #(= :delete-marker (:f %)) ok-ops)
            del-versions (->> ok-ops
                              (filter #(= :delete-version (:f %)))
                              (keep (fn [op]
                                      (let [{:keys [key version-id]} (:value op)]
                                        (when (and key version-id) [key version-id]))))
                              set)
            known-versions (reduce (fn [acc op]
                                     (let [{:keys [key version-id sha256]} (:value op)]
                                       (assoc acc [key version-id] sha256)))
                                   {}
                                   puts)
            known-markers (reduce (fn [acc op]
                                    (let [{:keys [key version-id]} (:value op)]
                                      (conj acc [key version-id])))
                                  #{}
                                  markers)
            vid-uses (reduce (fn [acc [vid entry]]
                               (update acc vid (fnil conj []) entry))
                             {}
                             (concat (map (fn [op]
                                            (let [{:keys [key version-id sha256]} (:value op)]
                                              [version-id {:kind :version :key key :sha256 sha256}]))
                                          puts)
                                     (map (fn [op]
                                            (let [{:keys [key version-id]} (:value op)]
                                              [version-id {:kind :delete-marker :key key}]))
                                          markers)))
            duplicate-vid-errors
            (for [[vid entries] vid-uses
                  :when (and (not (blank-version-id? vid)) (> (count entries) 1))]
              {:type :duplicate-version-id :version-id vid :uses entries})

            missing-vid-errors
            (concat
             (for [op puts
                   :let [vid (get-in op [:value :version-id])]
                   :when (blank-version-id? vid)]
               {:type :missing-version-id :key (get-in op [:value :key])})
             (for [op markers
                   :let [{:keys [key version-id delete-marker?]} (:value op)]
                   :when (or (blank-version-id? version-id) (not delete-marker?))]
               {:type :delete-did-not-create-marker
                :key key :version-id version-id :delete-marker? delete-marker?}))

            get-version-errors
            (for [op (filter #(= :get-version (:f %)) ok-ops)
                  :let [{:keys [key version-id sha256 found?]} (:value op)
                        expected-sha (get known-versions [key version-id])
                        deleted? (contains? del-versions [key version-id])]
                  :when expected-sha
                  :let [err (cond
                              (and (not found?) (not deleted?))
                              {:type :lost-acknowledged-version
                               :key key :version-id version-id}

                              (and found? (not= sha256 expected-sha))
                              {:type :version-payload-corruption
                               :key key :version-id version-id
                               :expected expected-sha :actual sha256})]]
              err)

            by-key-intervals (mutation-intervals history #{:put-version :delete-marker})
            final-lists (filter #(= :final-list-versions (:f %)) ok-ops)
            last-final-list (last final-lists)

            current-errors
            (for [op ok-ops
                  :when (= :final-get-current (:f op))
                  :let [{:keys [key found? sha256]} (:value op)
                        {:keys [acked candidates]} (terminal-candidates (get by-key-intervals key))
                        put-cands (filter #(= :put-version (:f %)) candidates)
                        valid-shas (set (keep interval-put-sha put-cands))
                        unknown-sha-put? (some #(nil? (interval-put-sha %)) put-cands)
                        can-be-absent? (or (empty? acked)
                                           (some #(= :delete-marker (:f %)) candidates))
                        key-listed-versions (when last-final-list
                                              (filter #(= key (:key %))
                                                      (get-in last-final-list [:value :versions])))
                        key-listed-markers (when last-final-list
                                             (filter #(= key (:key %))
                                                     (get-in last-final-list [:value :delete-markers])))
                        err (if found?
                              (cond
                                (empty? put-cands)
                                (if (seq acked)
                                  {:type :visible-after-delete-marker :key key :sha256 sha256}
                                  {:type :phantom-current-object :key key :sha256 sha256})

                                (and (not unknown-sha-put?) (not (contains? valid-shas sha256)))
                                {:type :current-payload-corruption
                                 :key key
                                 :expected valid-shas
                                 :actual sha256})
                              (cond
                                (not can-be-absent?)
                                {:type :lost-current-version
                                 :key key
                                 :candidates (mapv #(select-keys % [:f :type]) put-cands)}

                                (and last-final-list
                                     (seq key-listed-versions)
                                     (empty? key-listed-markers))
                                {:type :missing-current-without-delete-marker
                                 :key key
                                 :listed-versions (count key-listed-versions)}))]]
              err)

            final-list-errors
            (for [op final-lists
                  :let [raw-versions (get-in op [:value :versions])
                        raw-markers (get-in op [:value :delete-markers])
                        ver-pairs (map (juxt :key :version-id) raw-versions)
                        marker-pairs (map (juxt :key :version-id) raw-markers)
                        dup-listed-versions (for [[kv cnt] (frequencies ver-pairs) :when (> cnt 1)]
                                              {:type :duplicate-listed-version
                                               :key (first kv) :version-id (second kv) :count cnt})
                        dup-listed-markers (for [[kv cnt] (frequencies marker-pairs) :when (> cnt 1)]
                                             {:type :duplicate-listed-delete-marker
                                              :key (first kv) :version-id (second kv) :count cnt})
                        listed-versions (set ver-pairs)
                        listed-markers (set marker-pairs)
                        vid-collisions (for [[k vid] (set/intersection listed-versions listed-markers)
                                             :when (not (blank-version-id? vid))]
                                         {:type :listed-version-and-marker-id-collision
                                          :key k :version-id vid})]
                  err (concat
                       dup-listed-versions
                       dup-listed-markers
                       vid-collisions
                       (for [[[k vid] _] known-versions
                             :when (and (not (contains? del-versions [k vid]))
                                        (not (contains? listed-versions [k vid])))]
                         {:type :version-missing-from-final-listing
                          :key k :version-id vid})
                       (for [[k vid] known-markers
                             :when (and (not (blank-version-id? vid))
                                        (not (contains? listed-markers [k vid])))]
                         {:type :delete-marker-missing-from-final-listing
                          :key k :version-id vid}))]
              err)

            mutations? (or (seq known-versions) (seq known-markers) (seq by-key-intervals))
            final-get-attempts (filter #(= :final-get-current (:f %)) history)
            final-get-oks (filter #(= :final-get-current (:f %)) ok-ops)
            missing-final-errors
            (cond-> []
              (and mutations? (empty? final-lists))
              (conj {:type :missing-final-list-versions})

              (and mutations? (seq final-get-attempts) (empty? final-get-oks))
              (conj {:type :all-final-get-current-failed
                     :attempts (count final-get-attempts)}))

            errors (vec (concat duplicate-vid-errors
                                missing-vid-errors
                                (remove nil? get-version-errors)
                                (remove nil? current-errors)
                                final-list-errors
                                missing-final-errors))]
        {:valid? (empty? errors)
         :acknowledged-versions (count known-versions)
         :acknowledged-delete-markers (count known-markers)
         :errors errors}))))

(defn- local-only-conditional-fail?
  [err]
  (or (= err :cas-value-mismatch)
      (= err :not-found)
      (and (sequential? err)
           (contains? #{:cas-read-not-attempted :append-read-not-attempted :corrupt-body}
                      (first err)))))

(defn conditional-write-checker
  "Fails the run when a conditional write is rejected as NotImplemented, and
  marks the check `:unknown` when conditional writes were invoked but none ever
  reached the server (e.g., all short-circuited locally on value mismatch)."
  [f]
  (reify checker/Checker
    (check [_ _test history _opts]
      (let [completions (filter (fn [op]
                                  (and (= f (:f op))
                                       (#{:ok :info :fail} (:type op))
                                       (or (not= f :txn)
                                           (= :append (ffirst (:value op))))))
                                history)
            unsupported
            (for [op completions
                  :when (= :fail (:type op))
                  :let [err (:error op)]
                  :when (and (sequential? err)
                             (or (= 501 (second err))
                                 (= "NotImplemented" (nth err 2 nil))))]
              {:index (:index op)
               :f (:f op)
               :error err})
            attempted (count (remove #(and (= :fail (:type %))
                                           (local-only-conditional-fail? (:error %)))
                                     completions))]
        {:valid? (cond
                   (seq unsupported) false
                   (and (seq completions) (zero? attempted)) :unknown
                   :else true)
         :attempted-conditional-writes attempted
         :unsupported-conditional-writes (count unsupported)
         :errors (vec (take 8 unsupported))}))))

;; ---------------------------------------------------------------------------
;; 4. Multipart Upload All-or-Nothing Atomicity & Leak-Free Checker
;; ---------------------------------------------------------------------------

(defn- multipart-write-possible?
  [{:keys [f type value]}]
  (cond
    (= :complete-multipart f)
    (#{:ok :info} type)

    (= :race-abort-complete f)
    (or (= :info type)
        (and (= :ok type)
             (not= :aborted (:outcome value))))

    :else false))

(defn- multipart-write-acked?
  [{:keys [f type value]}]
  (or (and (= :complete-multipart f) (= :ok type))
      (and (= :race-abort-complete f)
           (= :ok type)
           (= :completed (:outcome value)))))

(defn- multipart-operations
  "Return successful reads and possible writes (`:complete-multipart` and
  `:race-abort-complete`) with their invocation indexes."
  [history]
  (let [[completed open]
        (reduce (fn [[completed open] {:keys [f process type index value] :as op}]
                  (if-not (#{:complete-multipart :race-abort-complete :get-object :final-get} f)
                    [completed open]
                    (case type
                      :invoke [completed (assoc open process (assoc op :start index))]
                      (:ok :info :fail)
                      (let [inv (get open process)
                            merged-val (if (map? value)
                                         (merge (:value inv) value)
                                         value)
                            op' (assoc op
                                       :start (:start inv index)
                                       :value merged-val)]
                        [(cond-> completed
                           (or (and (= :ok type) (#{:get-object :final-get} f))
                               (multipart-write-possible? op'))
                           (conj op'))
                         (dissoc open process)]))))
                [[] {}]
                history)]
    (into completed
          (filter #(#{:complete-multipart :race-abort-complete} (:f %)))
          (vals open))))

(defn multipart-checker
  "Verifies that reads expose only complete assemblies submitted for the same
  key, never expose aborted race assemblies or superseded assemblies, and when
  `:final-list-uploads` is executed (or `:require-list-uploads?` is true) that
  zero leaked in-progress multipart uploads remain after post-heal settlement."
  ([] (multipart-checker {}))
  ([{:keys [require-list-uploads?] :or {require-list-uploads? false}}]
   (reify checker/Checker
     (check [_ _test history _opts]
       (let [ops (multipart-operations history)
             completes (group-by :key (for [{:keys [f index start value] :as op} ops
                                            :when (#{:complete-multipart :race-abort-complete} f)]
                                        {:key (:key value)
                                         :sha256 (:expected-sha256 value)
                                         :start start
                                         :ack (when (multipart-write-acked? op) index)}))
             by-assembly (into {} (for [[key uploads] completes]
                                    [key (group-by :sha256 uploads)]))
             ack-bounds (into {} (for [[key uploads] completes
                                       :let [acked (filter :ack uploads)]
                                       :when (seq acked)]
                                   [key {:first-ack (apply min (map :ack acked))
                                         :last-start (apply max (map :start acked))}]))
             reads (filter #(#{:get-object :final-get} (:f %)) ops)
             final-gets (filter #(= :final-get (:f %)) reads)
             final-keys (set (map #(get-in % [:value :key]) final-gets))
             missing-keys (vec (sort (remove final-keys (keys ack-bounds))))
             list-upload-attempts (filter #(= :final-list-uploads (:f %)) history)
             list-upload-oks (filter #(and (= :ok (:type %)) (= :final-list-uploads (:f %))) history)
             leaked-errors
             (vec
              (concat
               (for [op list-upload-oks
                     :let [uploads (:uploads (:value op))]
                     :when (seq uploads)]
                 {:type :leaked-in-progress-multipart-uploads
                  :count (count uploads)
                  :uploads (vec (take 16 uploads))})
               (when (and (seq list-upload-attempts) (empty? list-upload-oks))
                 [{:type :final-list-uploads-failed
                   :attempts (count list-upload-attempts)}])))
             read-errors
             (vec (for [{:keys [f index value start]} reads
                        :let [{:keys [key found? sha256]} value
                              {:keys [first-ack last-start]} (get ack-bounds key)
                              prior-acked (filter #(and (:ack %) (< (:ack %) start))
                                                  (get completes key))
                              cutoff (if (= :final-get f)
                                       last-start
                                       (when (seq prior-acked)
                                         (apply max (map :start prior-acked))))
                              visible? (fn [{:keys [start ack]}]
                                         (and (< start index)
                                              (or (nil? cutoff) (nil? ack) (>= ack cutoff))))
                              error (cond
                                      (and first-ack (< first-ack start) (not found?))
                                      :lost-completed-multipart

                                      (and found? (not-any? visible? (get-in by-assembly [key sha256])))
                                      (cond
                                        (= :final-get f) :stale-or-corrupt-final-multipart
                                        (and cutoff (seq (get-in by-assembly [key sha256]))) :stale-multipart-read
                                        :else :partial-or-corrupt-multipart-read))]
                        :when error]
                    {:type error :key key :index index
                     :expected-sha256s (into #{} (comp (filter visible?) (map :sha256))
                                             (get completes key))
                     :actual-sha256 sha256}))
             errors (into read-errors leaked-errors)]
         {:valid? (cond
                    (seq errors) false
                    (and require-list-uploads? (empty? list-upload-oks)) :unknown
                    (or (empty? ack-bounds) (seq missing-keys)) :unknown
                    :else true)
          :completed-keys (count ack-bounds)
          :final-gets (count final-gets)
          :final-list-uploads-checks (count list-upload-oks)
          :missing-final-gets missing-keys
          :errors errors})))))

;; ---------------------------------------------------------------------------
;; 5. Read-After-Write & ListObjectsV2 Convergence Checker
;; ---------------------------------------------------------------------------

(defn list-consistency-checker
  "Verifies S3 ListObjectsV2 completeness and zero-phantom invariants:
    1. Every acknowledged live key (PUT and never deleted) MUST appear in the
       final post-heal ListObjectsV2 result.
    2. Every key returned in ListObjectsV2 MUST have been written (no phantom keys).
    3. Every key acknowledged deleted (and never re-PUT) MUST NOT appear in the
       final post-heal ListObjectsV2 result.
    4. Each listed key appears once across the final paginated response."
  []
  (reify checker/Checker
    (check [_ _test history _opts]
      (let [write-state
            (first
             (reduce (fn [[acc open] {:keys [f type process value]}]
                       (if-not (= :put f)
                         [acc open]
                         (let [k (or (:key value) (get open process))]
                           (if-not (some? k)
                             [acc open]
                             (let [acc' (update acc k
                                                (fn [cur]
                                                  (let [cur (or cur {:possible? false
                                                                     :inflight #{}
                                                                     :rejected? false})]
                                                    (case type
                                                      :invoke (update cur :inflight conj process)
                                                      (:ok :info) (-> cur
                                                                      (assoc :possible? true)
                                                                      (update :inflight disj process))
                                                      :fail (-> cur
                                                                (assoc :rejected? true)
                                                                (update :inflight disj process))
                                                      cur))))
                                   open' (case type
                                           :invoke (assoc open process k)
                                           (:ok :info :fail) (dissoc open process)
                                           open)]
                               [acc' open'])))))
                     [{} {}]
                     history))
            write-fate
            (into {}
                  (for [[k {:keys [possible? inflight rejected?]}] write-state]
                    [k (cond
                         possible? :possible
                         (seq inflight) :inflight
                         rejected? :rejected
                         :else :absent)]))
            by-key-intervals (mutation-intervals history #{:put :delete})
            final-lists (filter #(and (= :ok (:type %)) (= :final-list (:f %))) history)
            errors
            (vec
             (for [op final-lists
                   :let [listed-counts (frequencies (map :key (:value op)))
                         listed-keys (set (keys listed-counts))
                         duplicates (for [[k n] listed-counts :when (> n 1)]
                                      {:type :duplicate-listed-key :key k :count n})
                         missing (for [[k intervals] by-key-intervals
                                       :let [{:keys [acked candidates]} (terminal-candidates intervals)
                                             can-be-absent? (or (empty? acked)
                                                                (some #(= :delete (:f %)) candidates))]
                                       :when (and (not can-be-absent?)
                                                  (not (contains? listed-keys k)))]
                                   {:type :missing-committed-key :key k})
                         resurrected (for [k listed-keys
                                           :let [intervals (get by-key-intervals k)
                                                 {:keys [acked candidates]} (terminal-candidates intervals)
                                                 can-be-present? (some #(= :put (:f %)) candidates)]
                                           :when (and (seq acked) (not can-be-present?))]
                                       {:type :deleted-key-resurrected :key k})
                         phantoms (for [k listed-keys
                                        :let [fate (get write-fate k :absent)]
                                        :when (not (#{:possible :inflight} fate))]
                                    {:type (if (= fate :rejected)
                                             :definite-failed-write-visible
                                             :phantom-key)
                                     :key k})]
                   err (concat missing resurrected phantoms duplicates)]
               err))]
        {:valid? (cond
                   (seq errors) false
                   (empty? final-lists) :unknown
                   :else true)
         :tracked-keys (count by-key-intervals)
         :final-list-checks (count final-lists)
         :errors errors}))))

;; ---------------------------------------------------------------------------
;; 6. Rolling Binary Upgrade (`OLD -> NEW`) & Live Rollback (`NEW -> OLD`) Checker
;; ---------------------------------------------------------------------------

(defn rolling-upgrade-checker
  "Verifies that at least one complete node-by-node `OLD -> NEW` upgrade wave
  and at least one complete `NEW -> OLD` live rollback wave executed cleanly
  across every node in the cluster without binary-swap errors.
  Returns `:valid? :unknown` when `--upgrade-from-binary` / `--upgrade-to-binary`
  were not supplied."
  []
  (reify checker/Checker
    (check [_ _test history _opts]
      (let [nem-events (filter #(and (= :nemesis (:process %))
                                     (#{:rolling-upgrade-wave :rolling-rollback-wave} (:f %))
                                     (map? (:value %)))
                               history)
            unconfigured? (some #(true? (get-in % [:value :unconfigured?])) nem-events)
            wave-errors (vec
                         (for [op nem-events
                               :let [v (:value op)]
                               :when (or (seq (:failed-nodes v)) (:error v))]
                           {:type :rolling-binary-swap-failed
                            :f (:f op)
                            :failed-nodes (:failed-nodes v)
                            :error (:error v)}))
            completed-upgrades (count (filter #(and (= :rolling-upgrade-wave (:f %))
                                                    (true? (get-in % [:value :completed?])))
                                              nem-events))
            completed-rollbacks (count (filter #(and (= :rolling-rollback-wave (:f %))
                                                     (true? (get-in % [:value :completed?])))
                                               nem-events))]
        {:valid? (cond
                   (seq wave-errors) false
                   (or unconfigured?
                       (zero? completed-upgrades)
                       (zero? completed-rollbacks))
                   :unknown
                   :else true)
         :completed-upgrade-waves completed-upgrades
         :completed-rollback-waves completed-rollbacks
         :errors wave-errors}))))
