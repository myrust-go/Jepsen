(ns rustfs.jepsen.checker
  "Consistency, linearizability, serializability, versioning, multipart
  atomicity, and listing convergence checkers for RustFS Jepsen runs.

  Reuses official Jepsen verification engines:
    - Knossos for per-object S3 register + CAS linearizability
    - Elle (`elle.list-append/check`) for transactional anomaly detection
      (G0, G1a, G1b, G1c, G-single, G2-item)"
  (:require [elle.list-append :as elle-list]
            [jepsen.checker :as checker]
            [jepsen.history :as h]
            [knossos.linear :as linear]
            [knossos.model :as model]
            [knossos.search :as search])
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

(defn- analyze-register
  [history]
  (let [analysis (linear/start-analysis (s3-register-model) history)]
    (try
      (-> (search/run analysis {:time-limit 5000})
          (assoc :analyzer :linear)
          (update :final-paths #(vec (take 10 %)))
          (update :configs #(vec (take 10 %))))
      (finally
        (search/abort! analysis :analysis-finished)
        (search/results analysis 1000 nil)))))

(defn linearizable-register-checker
  "Checks each S3 key independently with bounded Knossos search time per key."
  []
  (reify checker/Checker
    (check [_ _test history _opts]
      (let [client-history (h/filter #(not= :nemesis (:process %)) history)
            keys (into #{} (map #(get % :register-key "jepsen-register")) client-history)
            results (into (sorted-map)
                          (map (fn [key]
                                 [key (analyze-register
                                       (h/filter #(= key (get % :register-key "jepsen-register"))
                                                 client-history))]))
                          keys)]
        {:valid? (if (seq results) (checker/merge-valid (map :valid? (vals results))) :unknown)
         :keys results}))))

(defn operation-stats-checker
  "Report missing successful operations as inconclusive coverage."
  []
  (let [stats (checker/stats)]
    (reify checker/Checker
      (check [_ test history opts]
        (let [result (checker/check stats test history opts)]
          (cond-> result
            (false? (:valid? result)) (assoc :valid? :unknown :cause :missing-successful-operations)))))))

(defn register-conditional-coverage-checker
  "Require successful If-None-Match and If-Match writes and an S3 conflict."
  []
  (reify checker/Checker
    (check [_ _test history _opts]
      (let [probes (into {} (for [op history
                                  :when (and (:register-probe op) (not= :invoke (:type op)))]
                              [(:register-probe op) op]))
            created? (= :ok (get-in probes [:create :type]))
            replaced? (= :ok (get-in probes [:replace :type]))
            conflict (:conflict probes)
            rejected? (and (= :fail (:type conflict))
                           (sequential? (:error conflict))
                           (= :precondition (first (:error conflict))))]
        {:valid? (cond
                   (and created? (= :ok (:type conflict))) false
                   (and created? rejected? replaced?) true
                   :else :unknown)
         :create-succeeded? created?
         :conflict-rejected? (boolean rejected?)
         :replacement-succeeded? replaced?}))))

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

(defn versioned-checker
  "Verifies S3 versioning guarantees across a Jepsen history:
    1. Every acknowledged PUT or delete marker has a unique, non-empty VersionId.
    2. Reading by an acknowledged VersionId never returns :not-found unless that
       exact [key VersionId] was explicitly deleted. A delete marker hides the
       current object and does not destroy older versions.
    3. Reading by VersionId always matches the exact SHA-256 recorded on PUT.
    4. Final ListObjectVersions includes every acknowledged version and delete marker.
    5. A final GetObject (no VersionId) agrees with the last completed current state:
       a delete marker yields NotFound, and a later acknowledged PUT is readable."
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

            current-errors
            (for [op ok-ops
                  :when (= :final-get-current (:f op))
                  :let [{:keys [key found? sha256]} (:value op)
                        {:keys [acked candidates]} (terminal-candidates (get by-key-intervals key))
                        put-cands (filter #(= :put-version (:f %)) candidates)
                        info-put? (some #(= :info (:type %)) put-cands)
                        valid-shas (set (keep #(get-in % [:value :sha256]) put-cands))
                        can-be-absent? (or (empty? acked)
                                           (some #(= :delete-marker (:f %)) candidates))
                        err (if found?
                              (cond
                                (empty? put-cands)
                                (if (seq acked)
                                  {:type :visible-after-delete-marker :key key :sha256 sha256}
                                  {:type :phantom-current-object :key key :sha256 sha256})

                                (and (not info-put?) (not (contains? valid-shas sha256)))
                                {:type :current-payload-corruption
                                 :key key
                                 :expected valid-shas
                                 :actual sha256})
                              (when-not can-be-absent?
                                {:type :lost-current-version
                                 :key key
                                 :candidates (mapv #(select-keys % [:f :type]) put-cands)}))]]
              err)

            final-lists (filter #(= :final-list-versions (:f %)) ok-ops)
            final-list-errors
            (for [op final-lists
                  :let [listed-versions (set (map (juxt :key :version-id)
                                                  (get-in op [:value :versions])))
                        listed-markers (set (map (juxt :key :version-id)
                                                 (get-in op [:value :delete-markers])))]
                  err (concat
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

            errors (vec (concat duplicate-vid-errors
                                missing-vid-errors
                                (remove nil? get-version-errors)
                                (remove nil? current-errors)
                                final-list-errors))
            needs-listing? (or (seq known-versions) (seq known-markers))]
        {:valid? (cond
                   (seq errors) false
                   (and needs-listing? (empty? final-lists)) :unknown
                   :else true)
         :acknowledged-versions (count known-versions)
         :acknowledged-delete-markers (count known-markers)
         :errors errors}))))

(defn conditional-write-checker
  "Fails the run when a conditional write is rejected as NotImplemented.

  Knossos and Elle ignore :fail operations. A server (or client) that rejects
  every If-Match / If-None-Match request would otherwise produce a vacuous pass
  on unconditional reads and writes."
  [f]
  (reify checker/Checker
    (check [_ _test history _opts]
      (let [unsupported
            (for [op history
                  :when (and (= f (:f op)) (= :fail (:type op)))
                  :let [err (:error op)]
                  :when (and (sequential? err)
                             (or (= 501 (second err))
                                 (= "NotImplemented" (nth err 2 nil))))]
              {:index (:index op)
               :f (:f op)
               :error err})]
        {:valid? (empty? unsupported)
         :unsupported-conditional-writes (count unsupported)
         :errors (vec (take 8 unsupported))}))))

;; ---------------------------------------------------------------------------
;; 4. Multipart Upload All-or-Nothing Atomicity Checker
;; ---------------------------------------------------------------------------

(defn- multipart-operations
  "Return successful reads and possible writes with their invocation indexes."
  [history]
  (let [[completed open]
        (reduce (fn [[completed open] {:keys [f process type index] :as op}]
                  (if-not (#{:complete-multipart :get-object :final-get} f)
                    [completed open]
                    (case type
                      :invoke [completed (assoc open process (assoc op :start index))]
                      (:ok :info :fail)
                      [(cond-> completed
                         (or (= :ok type) (and (= :info type) (= :complete-multipart f)))
                         (conj (assoc op :start (get-in open [process :start] index))))
                       (dissoc open process)])))
                [[] {}]
                history)]
    (into completed (filter #(= :complete-multipart (:f %))) (vals open))))

(defn multipart-checker
  "Verifies that reads expose only complete assemblies submitted for the same
  key. After healing, every key with an acknowledged complete must be read and
  show an assembly that could be current under the real-time order of writes."
  []
  (reify checker/Checker
    (check [_ _test history _opts]
      (let [ops (multipart-operations history)
            completes (group-by :key (for [{:keys [f type index start value]} ops
                                            :when (= :complete-multipart f)]
                                        {:key (:key value)
                                         :sha256 (:expected-sha256 value)
                                         :start start
                                         :ack (when (= :ok type) index)}))
            by-assembly (into {} (for [[key uploads] completes]
                                   [key (group-by :sha256 uploads)]))
            ;; Completions can arrive in a different order from the writes at
            ;; the server. An acknowledged write rules out earlier assemblies
            ;; only when it started after those writes finished.
            ack-bounds (into {} (for [[key uploads] completes
                                      :let [acked (filter :ack uploads)]
                                      :when (seq acked)]
                                  [key {:first-ack (apply min (map :ack acked))
                                        :last-start (apply max (map :start acked))}]))
            reads (filter #(#{:get-object :final-get} (:f %)) ops)
            final-gets (filter #(= :final-get (:f %)) reads)
            final-keys (set (map #(get-in % [:value :key]) final-gets))
            missing-keys (vec (sort (remove final-keys (keys ack-bounds))))
            errors
            (vec (for [{:keys [f index value start]} reads
                       :let [{:keys [key found? sha256]} value
                             {:keys [first-ack last-start]} (get ack-bounds key)
                             cutoff (when (= :final-get f) last-start)
                             visible? (fn [{:keys [start ack]}]
                                        (and (< start index)
                                             (or (nil? cutoff) (nil? ack) (>= ack cutoff))))
                             error (cond
                                     (and first-ack (< first-ack start) (not found?))
                                     :lost-completed-multipart

                                     (and found? (not-any? visible? (get-in by-assembly [key sha256])))
                                     (if cutoff
                                       :stale-or-corrupt-final-multipart
                                       :partial-or-corrupt-multipart-read))]
                       :when error]
                   {:type error :key key :index index
                    :expected-sha256s (into #{} (comp (filter visible?) (map :sha256))
                                            (get completes key))
                    :actual-sha256 sha256}))]
        {:valid? (cond
                   (seq errors) false
                   (or (empty? ack-bounds) (seq missing-keys)) :unknown
                   :else true)
         :completed-keys (count ack-bounds)
         :final-gets (count final-gets)
         :missing-final-gets missing-keys
         :errors errors}))))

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
      (let [;; :ok/:info puts may be visible. An unmatched :invoke may have
            ;; committed. A :fail put is a definite rejection and must not
            ;; become visible unless a different attempt of that key did.
            write-fate (reduce (fn [acc op]
                                 (if-not (and (= :put (:f op))
                                              (some? (get-in op [:value :key])))
                                   acc
                                   (let [k (get-in op [:value :key])
                                         st (get acc k :absent)]
                                     (case (:type op)
                                       :invoke (if (= st :possible) acc (assoc acc k :inflight))
                                       (:ok :info) (assoc acc k :possible)
                                       :fail (if (= st :possible) acc (assoc acc k :rejected))
                                       acc))))
                               {}
                               history)
            ;; Track per-key real-time concurrency intervals `[invoke, completion]`
            ;; so overlapping concurrent PUT + DELETE operations never produce
            ;; completion-order false positives ([J-04]).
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
