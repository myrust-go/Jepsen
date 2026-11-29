(ns rustfs.jepsen.composite-workloads
  "Composite multi-pool expansion + concurrent Decommission / Rebalance functional
  & chaos Jepsen workloads (`3x2 -> 6x2` and `4x4 -> 8x4`):
    - :expansion-decommission-all-features
    - :expansion-rebalance-all-features

  Lifecycle executed end-to-end against real RustFS clusters:
    1. Boot Pool 0 (`3x2` or `4x4`) as a single-pool cluster and seed baseline
       objects across 4 buckets (S3 CRUD/Copy/CAS/Multipart, Versioned, WORM
       COMPLIANCE + LegalHold, and Tagged objects).
    2. Live-expand the cluster to Pool 0 + Pool 1 (`6x2` or `8x4`) via
       `db/expand-cluster-pools!` and verify `/rustfs/admin/v3/pools/list`.
    3. Trigger background Pool 0 Decommission (`/rustfs/admin/v3/pools/decommission`)
       or Cross-Pool Rebalance (`/rustfs/admin/v3/rebalance/start`).
    4. Concurrently (lock-free across all client workers) drive mixed S3 CRUD,
       Overwrite, Delete, CopyObject, Conditional `If-Match` CAS, Multipart
       Upload, Bucket Versioning, WORM Compliance/LegalHold enforcement, Object
       Tagging, and Admin v3 scanner/usage/movement probes while shards migrate.
    5. Verify post-movement settlement and bit-for-bit SHA-256 durability,
       non-resurrection of deletes, zero phantom keys, intact version chains,
       intact WORM retention across every locked version, intact tags, and exact
       ListObjectsV2 results."
  (:require [clojure.set :as set]
            [clojure.string :as str]
            [clojure.tools.logging :refer [info warn]]
            [jepsen.checker :as checker]
            [jepsen.client :as client]
            [jepsen.generator :as gen]
            [rustfs.jepsen.admin :as admin]
            [rustfs.jepsen.db :as rdb]
            [rustfs.jepsen.s3 :as s3]
            [rustfs.jepsen.topology :as topo])
  (:import [java.time Instant]))

(defn- write-err
  [op ^Throwable e]
  (let [{:keys [class status code message]} (s3/classify-exception e)]
    (if (#{:precondition :definite-fail} class)
      (assoc op :type :fail :error [class status code message])
      (assoc op :type :info :error [class status code message]))))

(defn- read-err
  [op ^Throwable e]
  (let [{:keys [class status code message]} (s3/classify-exception e)]
    (assoc op :type :fail :error [class status code message])))

(defn- buckets-for
  [base]
  {:crud (str base "-crud")
   :ver  (str base "-ver")
   :worm (str base "-worm")
   :tag  (str base "-tag")})

(defn- explicit-worm-403?
  [{:keys [status code]}]
  (or (= 403 status) (= "AccessDenied" code)))

(defn begin-key-op!
  "Lock-free recording of an in-flight per-key mutation before issuing an S3
  request. Returns the monotonic operation ID."
  [state slot k entry]
  (let [updated (swap! state
                       (fn [s]
                         (let [t (inc (long (:op-seq s 0)))]
                           (-> s
                               (assoc :op-seq t)
                               (assoc-in [slot k t]
                                         (assoc entry
                                                :op-id t
                                                :start t
                                                :end nil
                                                :status :inflight))))))]
    (:op-seq updated)))

(defn finish-key-op!
  "Lock-free recording of a mutation completion (`:ok`, `:info`, or `:fail`)."
  [state slot k op-id status extra]
  (swap! state
         (fn [s]
           (let [t (inc (long (:op-seq s 0)))]
             (-> s
                 (assoc :op-seq t)
                 (update-in [slot k op-id]
                            (fn [entry]
                              (merge entry extra {:end t :status status}))))))))

(defn terminal-key-ops
  "Given a map of `{op-id op-entry}` for one key, compute active (non-`:fail`),
  acknowledged (`:ok`), and real-time terminal candidate ops that could legally
  have serialized last under concurrent lock-free execution."
  [ops-map]
  (let [all-ops (vals ops-map)
        active (filterv #(not= :fail (:status %)) all-ops)
        acked (filterv #(= :ok (:status %)) active)
        cutoff (if (seq acked) (apply max (map :start acked)) -1)
        terminal (filterv (fn [e]
                            (let [eff-end (if (= :ok (:status e))
                                            (:end e)
                                            Long/MAX_VALUE)]
                              (>= eff-end cutoff)))
                          active)]
    {:active active
     :acked acked
     :terminal terminal}))

(defn- do-multipart-upload!
  ([conn bucket key seed]
   (do-multipart-upload! conn bucket key seed nil))
  ([conn bucket key seed sse]
   (let [p1 (s3/multipart-part-bytes seed 1 s3/s3-min-part-size)
         p2 (s3/multipart-part-bytes seed 2 65536)
         sha (s3/sha256-hex-chunks [p1 p2])
         uid (s3/create-multipart! conn bucket key :sse sse)
         complete-attempted? (atom false)]
     (try
       (let [r1 (s3/upload-part! conn bucket key uid 1 p1 :sse sse)
             r2 (s3/upload-part! conn bucket key uid 2 p2 :sse sse)]
         (reset! complete-attempted? true)
         (s3/complete-multipart! conn bucket key uid [r1 r2])
         {:key key :sha256 sha})
       (catch Throwable e
         (let [cls (:class (s3/classify-exception e))]
           ;; Only abort if CompleteMultipartUpload was not attempted yet, or was
           ;; definitely rejected. Never abort an indeterminate complete that may
           ;; have already committed on the server.
           (when (or (not @complete-attempted?)
                     (#{:definite-fail :precondition :not-found} cls))
             (try (s3/abort-multipart! conn bucket key uid) (catch Throwable _))))
         (throw e))))))

(defn- seed-pool0-and-expand!
  [test state base-bucket mode]
  (locking state
    (when-not (:expanded? @state)
      (let [pool0-node (first (:nodes test))
            endpoint (topo/endpoint-url pool0-node (:s3-port test))
            sse (s3/sse-spec test)
            conn (s3/make-client {:endpoint endpoint
                                  :access-key (:access-key test)
                                  :secret-key (:secret-key test)
                                  :timeout-ms 15000})
            http (admin/make-http-client 10000)
            bkts (buckets-for base-bucket)]
        (try
          (info "Phase 1: Creating multi-feature buckets & seeding Pool 0 via" endpoint "sse=" (:mode sse))
          (s3/ensure-bucket! conn (:crud bkts) :versioned? false)
          (s3/ensure-bucket! conn (:ver bkts) :versioned? true)
          (s3/ensure-bucket! conn (:worm bkts) :object-lock? true)
          (s3/ensure-bucket! conn (:tag bkts) :versioned? false)

          ;; 1. Seed 8 standard CRUD objects on Pool 0
          (doseq [i (range 8)]
            (let [k (str "seed-crud-" i)
                  body (str "pool0-seed-payload-" i "-" (apply str (repeat 128 "S")))
                  {:keys [sha256]} (s3/put-object! conn (:crud bkts) k body :sse sse)
                  op-id (begin-key-op! state :crud-ops k {:kind :put :shas #{sha256}})]
              (finish-key-op! state :crud-ops k op-id :ok {:shas #{sha256}})))

          ;; 2. Seed CAS hot register on Pool 0
          (let [{:keys [sha256]} (s3/put-object! conn (:crud bkts) "cas-hot" "cas-v0" :sse sse)
                op-id (begin-key-op! state :crud-ops "cas-hot" {:kind :put :shas #{sha256}})]
            (finish-key-op! state :crud-ops "cas-hot" op-id :ok {:shas #{sha256}}))

          ;; 3. Seed 5 MiB+ Multipart object on Pool 0
          (let [{:keys [sha256]} (do-multipart-upload! conn (:crud bkts) "mp-seed-0" 1001 sse)
                op-id (begin-key-op! state :crud-ops "mp-seed-0" {:kind :put :shas #{sha256}})]
            (finish-key-op! state :crud-ops "mp-seed-0" op-id :ok {:shas #{sha256}}))

          ;; 4. Seed multi-version objects on Pool 0
          (doseq [k ["ver-seed-0" "ver-seed-1"]
                  v [1 2]]
            (let [body (str k "-version-" v "-" (apply str (repeat 64 "V")))
                  {:keys [version-id sha256]} (s3/put-object! conn (:ver bkts) k body :sse sse)]
              (swap! state update :versions conj {:key k :version-id version-id :sha256 sha256})))

          ;; 5. Seed WORM Compliance + LegalHold objects on Pool 0
          (let [retain-until (.plusSeconds (Instant/now) 3600)]
            (doseq [k ["worm-seed-0" "worm-seed-1"]]
              (let [body (str "worm-immutable-" k)
                    {:keys [version-id sha256]} (s3/put-object! conn (:worm bkts) k body :sse sse)]
                (s3/put-object-retention! conn (:worm bkts) k :compliance retain-until :version-id version-id)
                (s3/put-object-legal-hold! conn (:worm bkts) k true :version-id version-id)
                (swap! state update-in [:worm k] (fnil conj []) {:version-id version-id :sha256 sha256}))))

          ;; 6. Seed Tagged objects on Pool 0
          (doseq [[k tags] [["tag-seed-0" {"env" "production" "pool" "zero"}]
                            ["tag-seed-1" {"env" "staging" "tier" "hot"}]]]
            (let [body (str "tagged-" k)
                  {:keys [sha256]} (s3/put-object! conn (:tag bkts) k body :sse sse)
                  _ (s3/put-object-tagging! conn (:tag bkts) k tags)
                  op-id (begin-key-op! state :tag-ops k {:sha256 sha256 :tags tags})]
              (finish-key-op! state :tag-ops k op-id :ok {:sha256 sha256 :tags tags})))

          ;; Phase 2: Live expand cluster to Pool 0 + Pool 1 (`3x2 -> 6x2` or `4x4 -> 8x4`)
          (let [target-pools (max 2 (long (:pools test 2)))]
            (when (> (count (:nodes test))
                     (:nodes (get topo/topologies (:topology test))))
              (rdb/expand-cluster-pools! test target-pools)))

          ;; Verify Admin v3 pools/list & start Decommission or Rebalance!
          (let [pools-resp (admin/admin-request! {:http http
                                                  :endpoint endpoint
                                                  :path (:pools-list admin/paths)
                                                  :access-key (:access-key test)
                                                  :secret-key (:secret-key test)
                                                  :timeout-ms 10000})]
            (info "Admin v3 pools/list after expansion:" (:status pools-resp) (:body pools-resp))
            (swap! state assoc :pools-list-body (:body pools-resp) :pools-list-status (:status pools-resp)))

          (if (= mode :decommission)
            (let [resp (admin/start-pool-decommission! {:http http
                                                        :endpoint endpoint
                                                        :pool-id 0
                                                        :access-key (:access-key test)
                                                        :secret-key (:secret-key test)})]
              (info "Started Pool 0 Decommission:" (:status resp) (:body resp))
              (swap! state assoc :movement-started? true :movement-start-body (:body resp)))
            (let [resp (admin/start-pool-rebalance! {:http http
                                                     :endpoint endpoint
                                                     :access-key (:access-key test)
                                                     :secret-key (:secret-key test)})]
              (info "Started Cross-Pool Rebalance:" (:status resp) (:body resp))
              (swap! state assoc :movement-started? true :movement-start-body (:body resp))))

          (swap! state assoc :expanded? true)
          (finally
            (s3/close-client! conn)))))))

(defn movement-settled?
  "Return true only when the RustFS Admin v3 movement status JSON body
  explicitly reports a terminal completion state (never on empty `{}` or
  transient `\"started\"` / `\"running\"` / `\"in_progress\"` / `\"failed\"`)."
  [mode body]
  (let [b (str/lower-case (str body))]
    (if (= mode :decommission)
      (and (not (str/includes? b "\"failed\""))
           (or (str/includes? b "\"complete\"")
               (str/includes? b "\"completed\"")
               (str/includes? b "\"decommissioned\"")
               (str/includes? b "\"drained\"")))
      (and (not (str/includes? b "\"failed\""))
           (not (str/includes? b "\"started\""))
           (not (str/includes? b "\"running\""))
           (not (str/includes? b "\"in_progress\""))
           (or (str/includes? b "\"completed\"")
               (str/includes? b "\"succeeded\"")
               (str/includes? b "\"stopped\"")
               (str/includes? b "\"idle\""))))))

(defrecord ExpansionCompositeClient [conn http endpoint base-bucket mode state]
  client/Client
  (open! [this test node]
    (let [ep (topo/endpoint-url node (:s3-port test))]
      (assoc this
             :endpoint ep
             :http (admin/make-http-client 8000)
             :conn (s3/make-client {:endpoint ep
                                    :access-key (:access-key test)
                                    :secret-key (:secret-key test)
                                    :timeout-ms (:request-timeout-ms test 10000)}))))

  (setup! [_ test]
    (seed-pool0-and-expand! test state base-bucket mode))

  (invoke! [_ test op]
    (let [bkts (buckets-for base-bucket)
          sse (s3/sse-spec test)]
      (case (:f op)
        :crud-put
        (let [{:keys [key body]} (:value op)
              cand-sha (s3/sha256-hex body)
              op-id (begin-key-op! state :crud-ops key {:kind :put :shas #{cand-sha}})]
          (try
            (let [{:keys [sha256]} (s3/put-object! conn (:crud bkts) key body :sse sse)]
              (finish-key-op! state :crud-ops key op-id :ok {:shas #{sha256}})
              (assoc op :type :ok :value {:key key :sha256 sha256}))
            (catch Throwable e
              (let [res (write-err op e)]
                (finish-key-op! state :crud-ops key op-id (:type res) nil)
                res))))

        :crud-delete
        (let [{:keys [key]} (:value op)
              op-id (begin-key-op! state :crud-ops key {:kind :delete :shas #{}})]
          (try
            (s3/delete-object! conn (:crud bkts) key)
            (finish-key-op! state :crud-ops key op-id :ok nil)
            (assoc op :type :ok :value {:key key})
            (catch Throwable e
              (let [res (write-err op e)]
                (finish-key-op! state :crud-ops key op-id (:type res) nil)
                res))))

        :crud-copy
        (let [{:keys [src-key dst-key]} (:value op)
              src-state (terminal-key-ops (get-in @state [:crud-ops src-key]))
              src-shas (into #{} (mapcat :shas) (filter #(= :put (:kind %)) (:terminal src-state)))]
          (if (empty? src-shas)
            (assoc op :type :fail :error :source-absent)
            (let [op-id (begin-key-op! state :crud-ops dst-key {:kind :put :shas src-shas})]
              (try
                (s3/copy-object! conn (:crud bkts) src-key (:crud bkts) dst-key :sse sse :src-sse sse)
                (let [end-src (terminal-key-ops (get-in @state [:crud-ops src-key]))
                      copy-shas (into src-shas
                                      (comp (filter #(= :put (:kind %)))
                                            (mapcat :shas))
                                      (:terminal end-src))]
                  (finish-key-op! state :crud-ops dst-key op-id :ok {:shas copy-shas})
                  (assoc op :type :ok :value {:src-key src-key :dst-key dst-key
                                              :sha256 (first copy-shas)
                                              :candidate-shas copy-shas}))
                (catch Throwable e
                  (let [res (write-err op e)]
                    (finish-key-op! state :crud-ops dst-key op-id (:type res) nil)
                    res))))))

        :cas-update
        (let [{:keys [body]} (:value op)
              cand-sha (s3/sha256-hex body)
              fetched (try
                        {:ok? true :res (s3/get-object! conn (:crud bkts) "cas-hot" :sse sse)}
                        (catch Throwable e
                          {:ok? false :err e}))]
          (if-not (:ok? fetched)
            (read-err op (:err fetched))
            (let [etag (get-in fetched [:res :etag])
                  op-id (begin-key-op! state :crud-ops "cas-hot" {:kind :put :shas #{cand-sha}})]
              (try
                (let [{:keys [sha256]} (s3/put-object! conn (:crud bkts) "cas-hot" body
                                                       :if-match (str "\"" etag "\"")
                                                       :sse sse)]
                  (finish-key-op! state :crud-ops "cas-hot" op-id :ok {:shas #{sha256}})
                  (assoc op :type :ok :value {:key "cas-hot" :sha256 sha256}))
                (catch Throwable e
                  (let [res (write-err op e)]
                    (finish-key-op! state :crud-ops "cas-hot" op-id (:type res) nil)
                    res))))))

        :multipart-put
        (let [{:keys [key seed]} (:value op)
              p1 (s3/multipart-part-bytes seed 1 s3/s3-min-part-size)
              p2 (s3/multipart-part-bytes seed 2 65536)
              cand-sha (s3/sha256-hex-chunks [p1 p2])
              op-id (begin-key-op! state :crud-ops key {:kind :put :shas #{cand-sha}})]
          (try
            (let [{:keys [sha256]} (do-multipart-upload! conn (:crud bkts) key seed sse)]
              (finish-key-op! state :crud-ops key op-id :ok {:shas #{sha256}})
              (assoc op :type :ok :value {:key key :sha256 sha256}))
            (catch Throwable e
              (let [res (write-err op e)]
                (finish-key-op! state :crud-ops key op-id (:type res) nil)
                res))))

        :versioned-put
        (let [{:keys [key body]} (:value op)]
          (try
            (let [{:keys [version-id sha256]} (s3/put-object! conn (:ver bkts) key body :sse sse)]
              (swap! state update :versions conj {:key key :version-id version-id :sha256 sha256})
              (assoc op :type :ok :value {:key key :version-id version-id :sha256 sha256}))
            (catch Throwable e
              (write-err op e))))

        :worm-verify-and-put
        (let [{:keys [key body]} (:value op)
              seed-worm (first (get-in @state [:worm "worm-seed-0"]))]
          (try
            ;; 1. Verify existing WORM Compliance+LegalHold object CANNOT be deleted during movement.
            ;; Only an explicit 403 / AccessDenied counts as `:worm-delete-blocked? true`;
            ;; 503 or timeouts are NOT treated as confirmed WORM blocks.
            (let [del-outcome
                  (try
                    (s3/delete-object-with-bypass! conn (:worm bkts) "worm-seed-0"
                                                   :version-id (:version-id seed-worm)
                                                   :bypass-governance? true)
                    {:deleted? true :blocked-403? false :status 204 :code nil}
                    (catch Throwable e
                      (let [classified (s3/classify-exception e)]
                        {:deleted? false
                         :blocked-403? (explicit-worm-403? classified)
                         :status (:status classified)
                         :code (:code classified)})))
                  retain-until (.plusSeconds (Instant/now) 3600)
                  {:keys [version-id sha256]} (s3/put-object! conn (:worm bkts) key body :sse sse)]
              (s3/put-object-retention! conn (:worm bkts) key :governance retain-until :version-id version-id)
              (s3/put-object-legal-hold! conn (:worm bkts) key true :version-id version-id)
              (swap! state update-in [:worm key] (fnil conj []) {:version-id version-id :sha256 sha256})
              (assoc op :type :ok :value {:key key
                                          :version-id version-id
                                          :sha256 sha256
                                          :worm-deleted? (:deleted? del-outcome)
                                          :worm-delete-blocked? (:blocked-403? del-outcome)
                                          :worm-reject-status (:status del-outcome)
                                          :worm-reject-code (:code del-outcome)}))
            (catch Throwable e
              (write-err op e))))

        :tag-put-and-retag
        (let [{:keys [key body tags]} (:value op)
              cand-sha (s3/sha256-hex body)
              op-id (begin-key-op! state :tag-ops key {:sha256 cand-sha :tags tags})]
          (try
            (let [{:keys [sha256]} (s3/put-object! conn (:tag bkts) key body :sse sse)]
              (s3/put-object-tagging! conn (:tag bkts) key tags)
              (finish-key-op! state :tag-ops key op-id :ok {:sha256 sha256 :tags tags})
              (assoc op :type :ok :value {:key key :sha256 sha256 :tags tags}))
            (catch Throwable e
              (let [res (write-err op e)]
                (finish-key-op! state :tag-ops key op-id (:type res) nil)
                res))))

        :admin-movement-probe
        (try
          (let [status-path (if (= mode :decommission)
                              (:pool-decommission admin/paths)
                              (:rebalance-status admin/paths))
                m-resp (admin/admin-request! {:http http
                                              :endpoint endpoint
                                              :path status-path
                                              :access-key (:access-key test)
                                              :secret-key (:secret-key test)})
                u-resp (admin/admin-request! {:http http
                                              :endpoint endpoint
                                              :path (:data-usage admin/paths)
                                              :access-key (:access-key test)
                                              :secret-key (:secret-key test)})]
            (assoc op :type :ok :value {:movement-status (:status m-resp)
                                        :usage-status (:status u-resp)}))
          (catch Throwable e
            (read-err op e)))

        :composite-final-verify
        (try
          (let [status-path (if (= mode :decommission)
                              (:pool-decommission admin/paths)
                              (:rebalance-status admin/paths))
                deadline (+ (System/currentTimeMillis) 60000)
                final-move-resp
                (loop []
                  (let [r (admin/admin-request! {:http http
                                                 :endpoint endpoint
                                                 :path status-path
                                                 :access-key (:access-key test)
                                                 :secret-key (:secret-key test)
                                                 :timeout-ms 10000})]
                    (if (or (and (<= 200 (or (:status r) 0) 299)
                                 (movement-settled? mode (:body r)))
                            (> (System/currentTimeMillis) deadline))
                      r
                      (do (Thread/sleep 1500) (recur)))))
                settled? (and (<= 200 (or (:status final-move-resp) 0) 299)
                              (movement-settled? mode (:body final-move-resp)))
                snap @state
                crud-summary
                (into {}
                      (for [[k ops-map] (:crud-ops snap)
                            :let [{:keys [active acked terminal]} (terminal-key-ops ops-map)
                                  allowed-shas (into #{} (comp (filter #(= :put (:kind %)))
                                                               (mapcat :shas))
                                                     terminal)
                                  can-be-absent? (or (empty? acked)
                                                     (boolean (some #(= :delete (:kind %)) terminal)))
                                  must-exist? (not can-be-absent?)
                                  must-be-absent? (and (seq acked)
                                                       (not-any? #(= :put (:kind %)) terminal))
                                  ever-put-possible? (boolean (some #(= :put (:kind %)) active))]]
                        [k {:allowed-shas allowed-shas
                            :can-be-absent? can-be-absent?
                            :must-exist? must-exist?
                            :must-be-absent? must-be-absent?
                            :ever-put-possible? ever-put-possible?}]))
                crud-mismatches
                (vec
                 (for [[k {:keys [allowed-shas can-be-absent? must-exist?]}] crud-summary
                       :when (or (seq allowed-shas) must-exist?)
                       :let [outcome (try {:found? true :sha256 (:sha256 (s3/get-object! conn (:crud bkts) k :sse sse))}
                                          (catch Throwable e
                                            (let [{:keys [class]} (s3/classify-exception e)]
                                              (if (= class :not-found)
                                                {:found? false}
                                                {:error (.getMessage e)}))))
                             ok? (cond
                                   (:error outcome) false
                                   (:found? outcome) (contains? allowed-shas (:sha256 outcome))
                                   :else can-be-absent?)]
                       :when (not ok?)]
                   {:key k :allowed allowed-shas :can-be-absent? can-be-absent? :actual outcome}))
                resurrected
                (vec
                 (for [[dk {:keys [must-be-absent?]}] crud-summary
                       :when must-be-absent?
                       :let [exists? (try (s3/get-object! conn (:crud bkts) dk :sse sse) true
                                          (catch Throwable e
                                            (not= :not-found (:class (s3/classify-exception e)))))]
                       :when exists?]
                   dk))
                listed-crud (mapv :key (s3/list-objects! conn (:crud bkts)))
                must-exist-keys (set (keep (fn [[k v]] (when (:must-exist? v) k)) crud-summary))
                possible-crud-keys (set (keep (fn [[k v]] (when (:ever-put-possible? v) k)) crud-summary))
                list-phantoms (vec (sort (set/difference (set listed-crud) possible-crud-keys)))
                version-mismatches
                (vec
                 (for [{:keys [key version-id sha256]} (:versions snap)
                       :let [got (try (:sha256 (s3/get-object! conn (:ver bkts) key :version-id version-id :sse sse))
                                      (catch Throwable e [:err (.getMessage e)]))]
                       :when (not= got sha256)]
                   {:key key :version-id version-id :expected sha256 :actual got}))
                worm-results
                (vec
                 (for [[k versions] (:worm snap)
                       {:keys [version-id sha256]} versions
                       :let [del-res (try
                                       (s3/delete-object-with-bypass! conn (:worm bkts) k
                                                                      :version-id version-id
                                                                      :bypass-governance? true)
                                       {:deleted? true :blocked? false :status 204 :code nil}
                                       (catch Throwable e
                                         (let [classified (s3/classify-exception e)]
                                           {:deleted? false
                                            :blocked? (explicit-worm-403? classified)
                                            :status (:status classified)
                                            :code (:code classified)})))
                             got-sha (try (:sha256 (s3/get-object! conn (:worm bkts) k :version-id version-id :sse sse))
                                          (catch Throwable _ nil))]]
                   {:key k
                    :version-id version-id
                    :sha-ok? (= got-sha sha256)
                    :deleted? (:deleted? del-res)
                    :delete-blocked? (:blocked? del-res)
                    :reject-status (:status del-res)
                    :reject-code (:code del-res)}))
                worm-failures (vec (filter #(or (not (:sha-ok? %)) (not (:delete-blocked? %))) worm-results))
                worm-non403 (vec (filter #(and (not (:deleted? %)) (not (:delete-blocked? %))) worm-results))
                tag-mismatches
                (vec
                 (for [[k ops-map] (:tag-ops snap)
                       :let [{:keys [acked terminal]} (terminal-key-ops ops-map)]
                       :when (seq terminal)
                       :let [allowed-shas (into #{} (map :sha256) terminal)
                             allowed-tags (into #{}
                                                (mapcat (fn [e]
                                                          (if (= :ok (:status e))
                                                            [(:tags e)]
                                                            [(:tags e) {}])))
                                                terminal)
                             got-sha (try (:sha256 (s3/get-object! conn (:tag bkts) k :sse sse))
                                          (catch Throwable e
                                            (if (= :not-found (:class (s3/classify-exception e)))
                                              :absent
                                              :error)))
                             got-tags (try (s3/get-object-tagging! conn (:tag bkts) k)
                                           (catch Throwable e
                                             (if (= :not-found (:class (s3/classify-exception e)))
                                               :absent
                                               :error)))
                             ok? (if (and (empty? acked) (= got-sha :absent))
                                   true
                                   (and (contains? allowed-shas got-sha)
                                        (contains? allowed-tags got-tags)))]
                       :when (not ok?)]
                   {:key k
                    :allowed-shas allowed-shas
                    :allowed-tags allowed-tags
                    :actual {:sha256 got-sha :tags got-tags}}))]
            (assoc op :type :ok
                   :value {:mode mode
                           :movement-started? (boolean (:movement-started? snap))
                           :movement-settled? settled?
                           :pools-list-status (:pools-list-status snap)
                           :final-movement-status (:status final-move-resp)
                           :final-movement-body (:body final-move-resp)
                           :checked-crud (count crud-summary)
                           :checked-versions (count (:versions snap))
                           :checked-worm (count worm-results)
                           :checked-tags (count (:tag-ops snap))
                           :crud-mismatches crud-mismatches
                           :resurrected resurrected
                           :duplicate-in-list? (not= (count listed-crud) (count (set listed-crud)))
                           :list-missing (vec (sort (set/difference must-exist-keys (set listed-crud))))
                           :list-phantoms list-phantoms
                           :version-mismatches version-mismatches
                           :worm-failures worm-failures
                           :worm-non403-rejections worm-non403
                           :tag-mismatches tag-mismatches}))
          (catch Throwable e
            (read-err op e))))))

  (teardown! [_ _test])
  (close! [_ _test] (s3/close-client! conn)))

(defn expansion-movement-composite-checker
  "Validate all functional invariants across live multi-pool expansion + concurrent
  Decommission or Rebalance, including explicit settlement and phantom-key checks."
  []
  (reify checker/Checker
    (check [_ _test history _opts]
      (let [worm-ops (filter #(and (= :ok (:type %)) (= :worm-verify-and-put (:f %))) history)
            mid-worm-leaks (filter (fn [op]
                                     (let [v (:value op)]
                                       (or (true? (:worm-deleted? v))
                                           (and (false? (:worm-delete-blocked? v))
                                                (not (false? (:worm-deleted? v)))))))
                                   worm-ops)
            snaps (filter #(and (= :ok (:type %)) (= :composite-final-verify (:f %))) history)
            final-snap (last snaps)]
        (cond
          (seq mid-worm-leaks)
          {:valid? false
           :errors [{:type :worm-deleted-during-pool-movement :count (count mid-worm-leaks)}]}

          (nil? final-snap)
          {:valid? :unknown :reason :no-composite-final-verify}

          (not (:movement-started? (:value final-snap)))
          {:valid? :unknown :reason :pool-movement-not-started}

          :else
          (let [v (:value final-snap)
                settled? (cond
                           (contains? v :movement-settled?) (true? (:movement-settled? v))
                           (contains? v :final-movement-body) (movement-settled? (:mode v) (:final-movement-body v))
                           :else false)
                errors
                (vec
                 (concat
                  (when-not (<= 200 (or (:pools-list-status v) 0) 299)
                    [{:type :pools-list-failed :status (:pools-list-status v)}])
                  (when-not (<= 200 (or (:final-movement-status v) 0) 299)
                    [{:type :movement-status-http-error :status (:final-movement-status v)}])
                  (when-not settled?
                    [{:type :movement-not-settled
                      :mode (:mode v)
                      :status (:final-movement-status v)
                      :body (:final-movement-body v)}])
                  (when (seq (:crud-mismatches v))
                    [{:type :crud-or-multipart-or-cas-corruption :details (:crud-mismatches v)}])
                  (when (seq (:resurrected v))
                    [{:type :deleted-keys-resurrected :keys (:resurrected v)}])
                  (when (:duplicate-in-list? v)
                    [{:type :duplicate-keys-in-cross-pool-list}])
                  (when (seq (:list-missing v))
                    [{:type :missing-keys-in-cross-pool-list :keys (:list-missing v)}])
                  (when (seq (:list-phantoms v))
                    [{:type :phantom-keys-in-cross-pool-list :keys (:list-phantoms v)}])
                  (when (seq (:version-mismatches v))
                    [{:type :versioned-history-corruption :details (:version-mismatches v)}])
                  (when (seq (:worm-failures v))
                    [{:type :worm-lock-or-payload-compromised :details (:worm-failures v)}])
                  (when (seq (:tag-mismatches v))
                    [{:type :object-tags-lost-or-corrupted :details (:tag-mismatches v)}])))]
            {:valid? (empty? errors)
             :summary (select-keys v [:mode :movement-settled? :checked-crud :checked-versions
                                      :checked-worm :checked-tags :final-movement-status
                                      :worm-non403-rejections])
             :errors errors}))))))

(defn- build-composite-workload
  [mode opts]
  (let [seq-n (atom 0)
        mp-n (atom 2000)
        state (atom {:expanded? false
                     :op-seq 0
                     :crud-ops {}
                     :versions []
                     :worm {}
                     :tag-ops {}})]
    {:expand-from-single-pool? true
     :client (ExpansionCompositeClient. nil nil nil (:bucket opts) mode state)
     :generator
     (gen/mix
      [(fn [_ _]
         (let [i (swap! seq-n inc)]
           {:type :invoke :f :crud-put
            :value {:key (str "live-crud-" (mod i 12))
                    :body (str "live-val-" i "-" (apply str (repeat 96 "L")))}}))
       (fn [_ _]
         {:type :invoke :f :crud-delete
          :value {:key (str "live-crud-" (rand-int 4))}})
       (fn [_ _]
         {:type :invoke :f :crud-copy
          :value {:src-key (str "seed-crud-" (rand-int 6))
                  :dst-key (str "copy-crud-" (rand-int 6))}})
       (fn [_ _]
         (let [i (swap! seq-n inc)]
           {:type :invoke :f :cas-update
            :value {:body (str "cas-v-" i)}}))
       (fn [_ _]
         (let [s (swap! mp-n inc)]
           {:type :invoke :f :multipart-put
            :value {:key (str "mp-live-" (mod s 3)) :seed s}}))
       (fn [_ _]
         (let [i (swap! seq-n inc)]
           {:type :invoke :f :versioned-put
            :value {:key (str "ver-live-" (mod i 4))
                    :body (str "ver-body-" i)}}))
       (fn [_ _]
         (let [i (swap! seq-n inc)]
           {:type :invoke :f :worm-verify-and-put
            :value {:key (str "worm-live-" (mod i 4))
                    :body (str "worm-body-" i)}}))
       (fn [_ _]
         (let [i (swap! seq-n inc)]
           {:type :invoke :f :tag-put-and-retag
            :value {:key (str "tag-live-" (mod i 4))
                    :body (str "tag-body-" i)
                    :tags {"env" (if (even? i) "production" "ephemeral")
                           "seq" (str i)}}}))
       (fn [_ _]
         {:type :invoke :f :admin-movement-probe})])
     :final-generator (gen/once {:type :invoke :f :composite-final-verify})
     :checker (expansion-movement-composite-checker)}))

(defn expansion-decommission-all-features-workload
  [opts]
  (build-composite-workload :decommission opts))

(defn expansion-rebalance-all-features-workload
  [opts]
  (build-composite-workload :rebalance opts))

(def composite-workloads
  {:expansion-decommission-all-features expansion-decommission-all-features-workload
   :expansion-rebalance-all-features    expansion-rebalance-all-features-workload})
