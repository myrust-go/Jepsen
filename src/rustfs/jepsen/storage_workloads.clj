(ns rustfs.jepsen.storage-workloads
  "Six storage-engine chaos workloads targeting critical distributed object-store
  failure domains not covered by the original 5 core workloads:
    - :crash-recovery        -> full-cluster power-loss durability barrier (inline + non-inline EC objects)
    - :bitrot-heal           -> non-inline EC part.* bit-flip + 1-byte tail truncation + xl.meta corruption,
                                byte-Range parity reconstruction, and verified on-disk physical heal
    - :batch-delete          -> S3 DeleteObjects batch atomicity + mixed WORM-locked batch protection
    - :dlock-cache-coherence -> Head/Get/Range triple coherence, cross-node overwrite cache coherence,
                                and post-heal /rustfs/admin/v3/top/locks leak detection
    - :bucket-lifecycle      -> concurrent CreateBucket/DeleteBucket, BucketNotEmpty protection,
                                non-resurrection (#9647), and clean recreate without stale object ghosting
    - :hdd-slow-disk         -> single-drive degraded HDD gray-failure tail-latency, zero-loss durability,
                                and Scanner disk_io_budget backpressure & concurrency recovery"
  (:require [clojure.string :as str]
            [jepsen.client :as client]
            [jepsen.control :as c]
            [jepsen.generator :as gen]
            [rustfs.jepsen.admin :as admin]
            [rustfs.jepsen.checker :as rcheck]
            [rustfs.jepsen.nemesis :as rnem]
            [rustfs.jepsen.s3 :as s3]
            [rustfs.jepsen.topology :as topo])
  (:import [java.time Instant]
           [java.time.temporal ChronoUnit]))

(defn- node-client
  [test node]
  (s3/make-client {:endpoint (topo/endpoint-url node (:s3-port test 9000))
                   :access-key (:access-key test)
                   :secret-key (:secret-key test)
                   :timeout-ms (:request-timeout-ms test 5000)}))

(defn- write-err [op ^Throwable e]
  (let [{:keys [class status code message]} (s3/classify-exception e)]
    (if (#{:precondition :definite-fail} class)
      (assoc op :type :fail :error [class status code message])
      (assoc op :type :info :error [class status code message]))))

(defn- read-err [op ^Throwable e]
  (let [{:keys [class status code message]} (s3/classify-exception e)]
    (assoc op :type :fail :error [class status code message])))

(defn- observe-object [conn bucket key & {:keys [version-id]}]
  (try
    (let [{:keys [sha256 etag bytes]} (s3/get-object! conn bucket key :version-id version-id)]
      {:found? true :sha256 sha256 :etag etag :size (alength ^bytes bytes)})
    (catch Throwable e
      (if (= :not-found (:class (s3/classify-exception e)))
        {:found? false}
        (throw e)))))

;; ---------------------------------------------------------------------------
;; 1. Crash-Recovery / Power-Loss Durability Barrier Workload
;; ---------------------------------------------------------------------------

(defrecord CrashRecoveryClient [conn endpoint bucket state]
  client/Client
  (open! [this test node]
    (assoc this
           :conn (node-client test node)
           :endpoint (topo/endpoint-url node (:s3-port test 9000))))

  (setup! [_ test]
    (let [c (node-client test (first (:nodes test)))]
      (try
        (s3/ensure-bucket! c bucket :versioned? false)
        (finally (s3/close-client! c)))))

  (invoke! [_ _test op]
    (case (:f op)
      :durable-put
      (let [{:keys [key seed size]} (:value op)
            payload (s3/deterministic-payload-bytes seed size)
            expected-sha (s3/sha256-hex payload)]
        (swap! state update :keys conj key)
        (try
          (let [{:keys [sha256 etag]} (s3/put-object! conn bucket key payload)]
            (assoc op :type :ok :value {:key key :seed seed :size size
                                        :sha256 sha256 :etag etag}))
          (catch Throwable e
            (let [res (write-err op e)]
              (if (= :info (:type res))
                (assoc res :value {:key key :seed seed :size size :sha256 expected-sha})
                res)))))

      :durable-delete
      (let [{:keys [key]} (:value op)]
        (swap! state update :keys conj key)
        (try
          (s3/delete-object! conn bucket key)
          (assoc op :type :ok :value {:key key})
          (catch Throwable e
            (write-err op e))))

      :crash-final-verify
      (try
        (let [listed (mapv :key (s3/list-objects! conn bucket :prefix "crash-"))
              all-keys (into (set listed) (:keys @state))
              objects (into {}
                            (for [k all-keys]
                              [k (observe-object conn bucket k)]))]
          (assoc op :type :ok
                 :value {:endpoint endpoint
                         :listed-keys listed
                         :duplicate-in-list? (not= (count listed) (count (set listed)))
                         :objects objects}))
        (catch Throwable e
          (read-err op e)))))

  (teardown! [_ _test])
  (close! [_ _test] (s3/close-client! conn)))

(defn crash-recovery-workload
  "Writes a mix of inline objects and non-inline EC-striped objects across keys
  while tolerating full-cluster power-loss kills (`:crash-all` / `:kill`), then
  verifies 100% survival and cross-node bit-exact agreement post-heal."
  [opts]
  (let [topo-kw (:topology opts :4x4)
        non-inline-size (topo/non-inline-object-bytes topo-kw false)
        key-count (:key-count opts 8)
        seq-n (atom 0)
        state (atom {:keys #{}})
        put-gen (fn [_ _]
                  (let [i (swap! seq-n inc)
                        k (str "crash-k-" (mod i key-count))
                        ;; Alternate inline (4 KiB) and true non-inline EC-striped sizes
                        size (if (zero? (mod i 3)) non-inline-size 4096)]
                    {:type :invoke :f :durable-put :value {:key k :seed i :size size}}))
        del-gen (fn [_ _]
                  {:type :invoke :f :durable-delete :value {:key (str "crash-k-" (rand-int key-count))}})]
    {:client (CrashRecoveryClient. nil nil (:bucket opts) state)
     :generator (gen/mix [put-gen put-gen put-gen del-gen])
     :final-generator (gen/each-node (gen/once {:type :invoke :f :crash-final-verify}))
     :checker (rcheck/crash-recovery-checker)}))

;; ---------------------------------------------------------------------------
;; 2. Active Bitrot, Tail Truncation & Range-Read Parity Reconstruction Workload
;; ---------------------------------------------------------------------------

(defn- snapshot-shard-digests!
  "Collect `{path {:size n :sha256 h}}` for `part.*` and `xl.meta` files under
  `<data1>/<bucket>` on `node` via SSH."
  [test node bucket]
  (try
    (let [dir (str (topo/data-dir 1) "/" bucket)
          script (str "if [ -d \"" dir "\" ]; then "
                      "find \"" dir "\" -type f \\( -name 'part.*' -o -name 'xl.meta' \\) 2>/dev/null "
                      "| sort | while IFS= read -r f; do "
                      "  sz=$(stat -c '%s' \"$f\" 2>/dev/null || echo 0); "
                      "  sh=$(sha256sum \"$f\" 2>/dev/null | awk '{print $1}'); "
                      "  printf '%s|%s|%s\\n' \"$f\" \"$sz\" \"$sh\"; "
                      "done; fi")
          res (c/on-nodes test [node] (fn [_ _] (c/su (c/exec :bash :-c script))))
          raw (str (get res node ""))]
      (into {}
            (for [line (str/split-lines raw)
                  :when (not (str/blank? line))
                  :let [[path sz sh] (str/split line #"\|" 3)]
                  :when (and (seq path) (seq sh))]
              [path {:size (try (Long/parseLong sz) (catch Throwable _ 0)) :sha256 sh}])))
    (catch Throwable _
      {})))

(defrecord BitrotHealClient [conn http node bucket non-inline-size state]
  client/Client
  (open! [this test node]
    (assoc this
           :conn (node-client test node)
           :http (admin/make-http-client (:request-timeout-ms test 10000))
           :node node))

  (setup! [_ test]
    (let [c (node-client test (first (:nodes test)))]
      (try
        (s3/ensure-bucket! c bucket :versioned? true)
        (finally (s3/close-client! c)))))

  (invoke! [_ test op]
    (let [endpoint (topo/endpoint-url node (:s3-port test 9000))]
      (case (:f op)
        :ec-put
        (let [{:keys [key seed size]} (:value op)
              payload (s3/deterministic-payload-bytes seed size)
              expected-sha (s3/sha256-hex payload)]
          (try
            (let [{:keys [sha256 version-id]} (s3/put-object! conn bucket key payload)]
              (swap! state assoc-in [:objects key]
                     {:key key :seed seed :size size :sha256 sha256 :version-id version-id})
              (assoc op :type :ok :value {:key key :seed seed :size size
                                          :sha256 sha256 :version-id version-id}))
            (catch Throwable e
              (let [res (write-err op e)]
                (if (= :info (:type res))
                  (assoc res :value {:key key :seed seed :size size :sha256 expected-sha})
                  res)))))

        :ec-get
        (if-let [obj (when-let [objs (seq (vals (:objects @state)))] (rand-nth objs))]
          (try
            (let [{:keys [sha256]} (s3/get-object! conn bucket (:key obj) :version-id (:version-id obj))]
              (assoc op :type :ok :value (cond-> {:key (:key obj) :found? true :actual-sha256 sha256}
                                           (:version-id obj) (assoc :version-id (:version-id obj)))))
            (catch Throwable e
              (if (= :not-found (:class (s3/classify-exception e)))
                (assoc op :type :ok :value (cond-> {:key (:key obj) :found? false}
                                             (:version-id obj) (assoc :version-id (:version-id obj))))
                (read-err op e))))
          (assoc op :type :fail :error :no-objects-yet))

        :ec-range-get
        (if-let [obj (when-let [objs (seq (vals (:objects @state)))] (rand-nth objs))]
          (let [sz (long (:size obj))
                ;; Read across stripe boundaries (middle + tail bytes)
                start (max 0 (min (- sz 4096) (long (rand-int (max 1 (- sz 4096))))))
                end (min (dec sz) (+ start 8191))
                full (s3/deterministic-payload-bytes (:seed obj) sz)
                slice (java.util.Arrays/copyOfRange full (int start) (int (inc end)))
                expected-sha (s3/sha256-hex slice)]
            (try
              (let [{:keys [sha256]} (s3/get-object-range! conn bucket (:key obj) start end
                                                           :version-id (:version-id obj))]
                (assoc op :type :ok
                       :value {:key (:key obj) :start start :end end :found? true
                               :expected-sha256 expected-sha :actual-sha256 sha256}))
              (catch Throwable e
                (if (= :not-found (:class (s3/classify-exception e)))
                  (assoc op :type :ok :value {:key (:key obj) :start start :end end :found? false
                                              :expected-sha256 expected-sha})
                  (read-err op e)))))
          (assoc op :type :fail :error :no-objects-yet))

        :bitrot-final-verify
        (try
          (let [objs (vals (:objects @state))
                target-node (first (:nodes test))
                before (snapshot-shard-digests! test target-node bucket)
                corrupt-res (if (seq objs)
                              (rnem/inject-bitrot-on-node! test target-node 1 bucket)
                              {:injected? false})
                after-corrupt (when (:injected? corrupt-res)
                                (snapshot-shard-digests! test target-node bucket))
                mutated-paths (for [[p orig] before
                                    :let [cur (get after-corrupt p)]
                                    :when (and cur (not= orig cur))]
                                p)
                heal-resp (when (:injected? corrupt-res)
                            (admin/wait-bucket-heal! {:http http
                                                      :endpoint endpoint
                                                      :bucket bucket
                                                      :scan-mode 2
                                                      :recursive? true
                                                      :access-key (:access-key test)
                                                      :secret-key (:secret-key test)
                                                      :timeout-ms 30000
                                                      :wait-timeout-ms 45000}))
                heal-ok? (boolean (and heal-resp (<= 200 (:status heal-resp) 299)))
                ;; Read every object (full + tail range) to verify parity reconstruction + trigger read-repair
                payload-checks
                (for [{:keys [key seed size sha256 version-id]} objs]
                  (let [got (observe-object conn bucket key :version-id version-id)
                        full (s3/deterministic-payload-bytes seed size)
                        tail-start (max 0 (- size 4096))
                        tail-end (dec size)
                        exp-tail (s3/sha256-hex (java.util.Arrays/copyOfRange full (int tail-start) (int size)))
                        got-tail (try (:sha256 (s3/get-object-range! conn bucket key tail-start tail-end
                                                                     :version-id version-id))
                                      (catch Throwable _ nil))]
                    {:key key
                     :payload-ok? (and (:found? got) (= sha256 (:sha256 got)))
                     :range-ok? (= exp-tail got-tail)}))
                ;; Wait briefly if read-repair or MRF metadata rewrite was just triggered
                _ (when (:injected? corrupt-res) (Thread/sleep 2000))
                after-heal (when (:injected? corrupt-res)
                             (snapshot-shard-digests! test target-node bucket))
                unhealed (vec (for [p mutated-paths
                                    :let [expected (get before p)
                                          corrupted (get after-corrupt p)
                                          actual (get after-heal p)
                                          healed? (if (str/ends-with? p "/xl.meta")
                                                    (and (some? actual) (not= corrupted actual))
                                                    (= expected actual))]
                                    :when (not healed?)]
                                {:path p :expected expected :actual actual}))]
            (assoc op :type :ok
                   :value {:corruption-injected? (boolean (:injected? corrupt-res))
                           :corruption-details corrupt-res
                           :heal-status (:status heal-resp)
                           :heal-succeeded? heal-ok?
                           :mutated-file-count (count mutated-paths)
                           :physical-shards-healed? (when (seq mutated-paths) (empty? unhealed))
                           :unhealed-files unhealed
                           :payload-mismatches (count (remove :payload-ok? payload-checks))
                           :range-mismatches (count (remove :range-ok? payload-checks))}))
          (catch Throwable e
            (read-err op e))))))

  (teardown! [_ _test])
  (close! [_ _test]
    (s3/close-client! conn)
    (admin/close-http-client! http)))

(defn bitrot-heal-workload
  "Writes non-inline EC-striped objects guaranteed to exceed `inline_block`,
  verifies full and cross-stripe byte-Range reads under faults, injects real
  `part.*` bit-flip / 1-byte tail truncation / `xl.meta` corruption, triggers
  deep heal (`scanMode=2`), and verifies physical on-disk shard restoration."
  [opts]
  (let [topo-kw (:topology opts :4x4)
        ;; Versioned bucket: non-inline threshold is 16 KiB/shard -> ~256 KiB on 4x4
        non-inline-size (topo/non-inline-object-bytes topo-kw true)
        key-count (:key-count opts 4)
        seq-n (atom 0)
        state (atom {:objects {}})
        put-gen (fn [_ _]
                  (let [i (swap! seq-n inc)]
                    {:type :invoke :f :ec-put
                     :value {:key (str "ec-bitrot-" (mod i key-count))
                             :seed i
                             :size non-inline-size}}))
        get-gen (fn [_ _] {:type :invoke :f :ec-get})
        range-gen (fn [_ _] {:type :invoke :f :ec-range-get})]
    {:client (BitrotHealClient. nil nil nil (:bucket opts) non-inline-size state)
     :generator (gen/mix [put-gen get-gen range-gen])
     :final-generator (gen/once {:type :invoke :f :bitrot-final-verify})
     :checker (rcheck/bitrot-heal-checker)}))

;; ---------------------------------------------------------------------------
;; 3. Batch DeleteObjects Atomicity + Mixed WORM Protection Workload
;; ---------------------------------------------------------------------------

(defrecord BatchDeleteClient [conn endpoint bucket state]
  client/Client
  (open! [this test node]
    (assoc this
           :conn (node-client test node)
           :endpoint (topo/endpoint-url node (:s3-port test 9000))))

  (setup! [_ test]
    (let [c (node-client test (first (:nodes test)))]
      (try
        (s3/ensure-bucket! c bucket :object-lock? true)
        (finally (s3/close-client! c)))))

  (invoke! [_ _test op]
    (case (:f op)
      :batch-put
      (let [{:keys [key body]} (:value op)]
        (try
          (let [{:keys [sha256 version-id]} (s3/put-object! conn bucket key body)]
            (swap! state assoc-in [:plain key] {:key key :sha256 sha256 :version-id version-id})
            (assoc op :type :ok :value {:key key :sha256 sha256 :version-id version-id}))
          (catch Throwable e
            (write-err op e))))

      :batch-put-worm
      (let [{:keys [key body]} (:value op)
            until (.plus (Instant/now) 30 ChronoUnit/DAYS)]
        (try
          (let [{:keys [sha256 version-id]} (s3/put-object! conn bucket key body)]
            (s3/put-object-retention! conn bucket key :compliance until :version-id version-id)
            (s3/put-object-legal-hold! conn bucket key true :version-id version-id)
            (swap! state assoc-in [:worm key] {:key key :sha256 sha256 :version-id version-id})
            (assoc op :type :ok :value {:key key :sha256 sha256 :version-id version-id}))
          (catch Throwable e
            (write-err op e))))

      :batch-delete
      (let [plain-items (take 3 (shuffle (vals (:plain @state))))
            worm-items (take 1 (shuffle (vals (:worm @state))))
            targets (vec (concat (map #(select-keys % [:key]) plain-items)
                                 (map #(select-keys % [:key :version-id]) worm-items)))
            req-keys (mapv :key targets)]
        (if (empty? targets)
          (assoc op :type :fail :error :no-batch-targets-yet)
          (try
            (let [res (s3/delete-objects! conn bucket targets :bypass-governance? true)]
              (assoc op :type :ok
                     :value (assoc res :requested-keys req-keys)))
            (catch Throwable e
              (let [err-op (write-err op e)]
                (assoc-in err-op [:value :requested-keys] req-keys))))))

      :batch-final-verify
      (try
        (let [listed (mapv :key (s3/list-objects! conn bucket :prefix "batch-"))
              worm-checks (into {}
                                (for [[k {:keys [version-id]}] (:worm @state)]
                                  [k (observe-object conn bucket k :version-id version-id)]))]
          (assoc op :type :ok
                 :value {:endpoint endpoint
                         :listed-keys listed
                         :worm-checks worm-checks}))
        (catch Throwable e
          (read-err op e)))))

  (teardown! [_ _test])
  (close! [_ _test] (s3/close-client! conn)))

(defn batch-delete-workload
  "Exercises S3 batch `DeleteObjects` mixing unlocked objects and COMPLIANCE+LegalHold
  WORM objects under partitions and node kills."
  [opts]
  (let [seq-n (atom 0)
        state (atom {:plain {} :worm {}})
        put-plain (fn [_ _]
                    (let [i (swap! seq-n inc)]
                      {:type :invoke :f :batch-put
                       :value {:key (str "batch-plain-" i) :body (str "plain-body-" i)}}))
        put-worm (fn [_ _]
                   (let [i (swap! seq-n inc)]
                     {:type :invoke :f :batch-put-worm
                      :value {:key (str "batch-worm-" (mod i 3)) :body (str "worm-body-" i)}}))
        del-batch (fn [_ _] {:type :invoke :f :batch-delete})]
    {:client (BatchDeleteClient. nil nil (:bucket opts) state)
     :warmup-generator (gen/once {:type :invoke :f :batch-put-worm
                                  :value {:key "batch-worm-seed" :body "worm-seed-payload"}})
     :generator (gen/mix [put-plain put-plain put-worm del-batch])
     :final-generator (gen/each-node (gen/once {:type :invoke :f :batch-final-verify}))
     :checker (rcheck/batch-delete-checker)}))

;; ---------------------------------------------------------------------------
;; 4. Distributed Lock Hygiene & Object Data Cache Coherence Workload
;; ---------------------------------------------------------------------------

(def ^:private coherence-seed-payload
  "coh-seed-payload-0123456789abcdef")

(def ^:private coherence-seed-sha256
  (s3/sha256-hex coherence-seed-payload))

(defrecord DlockCacheCoherenceClient [conn http endpoint bucket state]
  client/Client
  (open! [this test node]
    (assoc this
           :conn (node-client test node)
           :http (admin/make-http-client (:request-timeout-ms test 5000))
           :endpoint (topo/endpoint-url node (:s3-port test 9000))))

  (setup! [_ test]
    (let [c (node-client test (first (:nodes test)))]
      (try
        (s3/ensure-bucket! c bucket :versioned? false)
        (s3/put-object! c bucket "coh-seed" coherence-seed-payload)
        (finally (s3/close-client! c)))))

  (invoke! [_ test op]
    (case (:f op)
      :coherence-put
      (let [{:keys [key body]} (:value op)
            expected-sha (s3/sha256-hex body)]
        (swap! state update :keys conj key)
        (try
          (let [{:keys [sha256 etag]} (s3/put-object! conn bucket key body)]
            (assoc op :type :ok :value {:key key :body body :sha256 sha256 :etag etag}))
          (catch Throwable e
            (let [res (write-err op e)]
              (if (= :info (:type res))
                (assoc res :value {:key key :body body :sha256 expected-sha})
                res)))))

      :coherence-copy
      (let [{:keys [src-key dst-key]} (:value op)
            base-val (cond-> {:key dst-key :src-key src-key}
                       (= src-key "coh-seed")
                       (assoc :sha256 coherence-seed-sha256))]
        (swap! state update :keys conj dst-key)
        (try
          (let [res (s3/copy-object! conn bucket src-key bucket dst-key)]
            (assoc op :type :ok :value (merge base-val res)))
          (catch Throwable e
            (if (= :not-found (:class (s3/classify-exception e)))
              (assoc op :type :fail :error :source-not-found)
              (let [res (write-err op e)]
                (if (= :info (:type res))
                  (assoc res :value base-val)
                  res))))))

      :coherence-delete
      (let [{:keys [key]} (:value op)]
        (swap! state update :keys conj key)
        (try
          (s3/delete-object! conn bucket key)
          (assoc op :type :ok :value {:key key})
          (catch Throwable e
            (write-err op e))))

      :coherence-read
      (let [{:keys [key]} (:value op)]
        (try
          (let [head (s3/head-object! conn bucket key)
                get-res (s3/get-object! conn bucket key)
                raw ^bytes (:bytes get-res)
                sz (alength raw)
                [range-etag range-ok?] (if (pos? sz)
                                         (let [end (min (dec sz) 63)
                                               r (s3/get-object-range! conn bucket key 0 end)
                                               expected (s3/sha256-hex (java.util.Arrays/copyOfRange raw 0 (inc end)))]
                                           [(:etag r) (= expected (:sha256 r))])
                                         [(:etag get-res) true])]
            (assoc op :type :ok
                   :value {:key key
                           :found? true
                           :head-etag (:etag head)
                           :get-etag (:etag get-res)
                           :range-etag range-etag
                           :head-len (:content-length head)
                           :get-len (long sz)
                           :sha256 (:sha256 get-res)
                           :range-ok? range-ok?}))
          (catch Throwable e
            (if (= :not-found (:class (s3/classify-exception e)))
              (assoc op :type :ok :value {:key key :found? false})
              (read-err op e)))))

      :coherence-warm-read
      (try
        (let [objects (into {}
                            (for [k (:keys @state)]
                              [k (observe-object conn bucket k)]))]
          (swap! state assoc-in [:observed endpoint] objects)
          (assoc op :type :ok :value {:endpoint endpoint :observed-keys (count objects)}))
        (catch Throwable e
          (read-err op e)))

      :coherence-final-verify
      (try
        (let [objects (into {}
                            (for [k (:keys @state)]
                              [k (observe-object conn bucket k)]))
              locks-resp (try
                           (admin/get-top-locks! {:http http
                                                  :endpoint endpoint
                                                  :access-key (:access-key test)
                                                  :secret-key (:secret-key test)})
                           (catch Throwable _ nil))
              locks-doc (when locks-resp (admin/response-json locks-resp))
              lock-list (cond
                          (vector? locks-doc) locks-doc
                          (vector? (get locks-doc "locks")) (get locks-doc "locks")
                          :else [])
              bucket-prefix (str bucket "/")
              leaked-locks (vec (filter (fn [entry]
                                          (let [res (str (get entry "resource" (get entry "path" "")))]
                                            (or (= res bucket)
                                                (str/starts-with? res bucket-prefix))))
                                        lock-list))
              cache-resp (try
                           (admin/get-object-data-cache-stats! {:http http
                                                                :endpoint endpoint
                                                                :access-key (:access-key test)
                                                                :secret-key (:secret-key test)})
                           (catch Throwable _ nil))]
          (assoc op :type :ok
                 :value {:endpoint endpoint
                         :objects objects
                         :leaked-locks leaked-locks
                         :top-locks-status (:status locks-resp)
                         :cache-stats-status (:status cache-resp)}))
        (catch Throwable e
          (read-err op e)))))

  (teardown! [_ _test])
  (close! [_ _test]
    (s3/close-client! conn)
    (admin/close-http-client! http)))

(defn dlock-cache-coherence-workload
  "Drives hot-key overwrites, CopyObject, deletes, and triple Head/Get/Range
  reads across nodes under partitions and crashes, then checks cross-node value
  coherence and zero orphaned locks in `/rustfs/admin/v3/top/locks`."
  [opts]
  (let [key-count (:key-count opts 4)
        seq-n (atom 0)
        state (atom {:keys #{}})
        put-gen (fn [_ _]
                  (let [i (swap! seq-n inc)]
                    {:type :invoke :f :coherence-put
                     :value {:key (str "coh-" (mod i key-count))
                             :body (str "coh-v-" i "-" (apply str (repeat 128 (char (+ 65 (mod i 26))))))}}))
        copy-gen (fn [_ _]
                   {:type :invoke :f :coherence-copy
                    :value {:src-key (str "coh-" (rand-int key-count))
                            :dst-key (str "coh-copy-" (rand-int 2))}})
        del-gen (fn [_ _]
                  {:type :invoke :f :coherence-delete
                   :value {:key (str "coh-" (rand-int key-count))}})
        read-gen (fn [_ _]
                   {:type :invoke :f :coherence-read
                    :value {:key (str "coh-" (rand-int key-count))}})]
    {:client (DlockCacheCoherenceClient. nil nil nil (:bucket opts) state)
     :generator (gen/mix [put-gen put-gen copy-gen del-gen read-gen read-gen])
     :final-generator (gen/phases
                       ;; Allow any SIGCONT-resumed in-flight PutObject / CopyObject
                       ;; server handlers to finish draining before post-heal copy & verify.
                       (gen/sleep 8)
                       (gen/each-node (gen/once {:type :invoke :f :coherence-warm-read}))
                       (gen/once {:type :invoke :f :coherence-copy
                                  :value {:src-key "coh-seed" :dst-key "coh-copy-post"}})
                       (gen/once {:type :invoke :f :coherence-read
                                  :value {:key "coh-copy-post"}})
                       (gen/sleep 2)
                       (gen/each-node (gen/once {:type :invoke :f :coherence-final-verify})))
     :checker (rcheck/dlock-cache-coherence-checker)}))

;; ---------------------------------------------------------------------------
;; 5. Concurrent Bucket Lifecycle & Non-Resurrection Workload (`#9647`)
;; ---------------------------------------------------------------------------

(defrecord BucketLifecycleClient [conn endpoint prefix state]
  client/Client
  (open! [this test node]
    (assoc this
           :conn (node-client test node)
           :endpoint (topo/endpoint-url node (:s3-port test 9000))))

  (setup! [_ _test] :ok)

  (invoke! [_ _test op]
    (case (:f op)
      :create-bucket
      (let [b (get-in op [:value :bucket])]
        (swap! state update :buckets conj b)
        (try
          (s3/ensure-bucket! conn b)
          (assoc op :type :ok :value {:bucket b :key b})
          (catch Throwable e
            (write-err op e))))

      :delete-non-empty-bucket
      (let [b (get-in op [:value :bucket])]
        (swap! state update :buckets conj b)
        (try
          (s3/ensure-bucket! conn b)
          (s3/put-object! conn b "guard-obj" "must-block-bucket-delete")
          (s3/delete-bucket! conn b)
          ;; Reaching here means a non-empty bucket was deleted (invariant breach!).
          (assoc op :type :ok :value {:bucket b :key b})
          (catch Throwable e
            (let [{:keys [class status code message]} (s3/classify-exception e)]
              (assoc op :type :fail :error [class status code message])))))

      :delete-bucket
      (let [b (get-in op [:value :bucket])]
        (swap! state update :buckets conj b)
        (try
          ;; Empty any objects first so delete-bucket tests clean bucket removal.
          (when (s3/head-bucket! conn b)
            (doseq [{:keys [key]} (s3/list-objects! conn b)]
              (s3/delete-object! conn b key))
            (s3/delete-bucket! conn b))
          (assoc op :type :ok :value {:bucket b :key b})
          (catch Throwable e
            (write-err op e))))

      :recreate-bucket
      (let [b (get-in op [:value :bucket])]
        (swap! state update :buckets conj b)
        (try
          (s3/ensure-bucket! conn b)
          (s3/put-object! conn b "pre-delete-ghost" "must-not-resurrect")
          (s3/delete-object! conn b "pre-delete-ghost")
          (s3/delete-bucket! conn b)
          (s3/ensure-bucket! conn b)
          (swap! state update :recreated conj b)
          (assoc op :type :ok :value {:bucket b :key b})
          (catch Throwable e
            (write-err op e))))

      :bucket-final-verify
      (try
        (let [all-listed (filter #(str/starts-with? % prefix) (s3/list-buckets! conn))
              stale (into {}
                          (for [b (:recreated @state)
                                :when (s3/head-bucket! conn b)]
                            [b (mapv :key (s3/list-objects! conn b :prefix "pre-delete-ghost"))]))]
          (assoc op :type :ok
                 :value {:endpoint endpoint
                         :buckets (vec (sort all-listed))
                         :stale-objects-in-recreated stale}))
        (catch Throwable e
          (read-err op e)))))

  (teardown! [_ test]
    (locking state
      (when-not (:teardown-done? @state)
        (swap! state assoc :teardown-done? true)
        (let [c (node-client test (first (:nodes test)))]
          (try
            (doseq [b (:buckets @state)]
              (try
                (when (s3/head-bucket! c b)
                  (doseq [{:keys [key]} (s3/list-objects! c b)]
                    (s3/delete-object! c b key))
                  (s3/delete-bucket! c b))
                (catch Throwable _)))
            (finally
              (s3/close-client! c)))))))

  (close! [_ _test] (s3/close-client! conn)))

(defn bucket-lifecycle-workload
  "Tests distributed bucket creation, non-empty bucket deletion protection,
  deleted-bucket non-resurrection (`#9647`), and clean recreate under chaos."
  [opts]
  (let [prefix (str (:bucket opts "jepsen") "-bkt-")
        bucket-count (max 3 (:key-count opts 4))
        seq-n (atom 0)
        state (atom {:buckets #{} :recreated #{}})
        mk-bkt (fn [idx] (str prefix idx))
        create-gen (fn [_ _]
                     (let [i (swap! seq-n inc)
                           b (mk-bkt (mod i bucket-count))]
                       {:type :invoke :f :create-bucket :value {:bucket b :key b}}))
        del-gen (fn [_ _]
                  (let [b (mk-bkt (rand-int bucket-count))]
                    {:type :invoke :f :delete-bucket :value {:bucket b :key b}}))
        non-empty-gen (fn [_ _]
                        (let [b (str prefix "guard-" (rand-int 2))]
                          {:type :invoke :f :delete-non-empty-bucket :value {:bucket b :key b}}))
        recreate-gen (fn [_ _]
                       (let [b (str prefix "recreate-" (rand-int 2))]
                         {:type :invoke :f :recreate-bucket :value {:bucket b :key b}}))]
    {:client (BucketLifecycleClient. nil nil prefix state)
     :generator (gen/mix [create-gen del-gen non-empty-gen recreate-gen])
     :final-generator (gen/each-node (gen/once {:type :invoke :f :bucket-final-verify}))
     :checker (rcheck/bucket-lifecycle-checker)}))

;; ---------------------------------------------------------------------------
;; 6. HDD Slow-Disk Gray-Failure, Tail-Latency & Scanner Backpressure Workload
;; ---------------------------------------------------------------------------

(defrecord HddSlowDiskClient [conn http endpoint bucket state]
  client/Client
  (open! [this test node]
    (assoc this
           :conn (node-client test node)
           :http (admin/make-http-client (:request-timeout-ms test 10000))
           :endpoint (topo/endpoint-url node (:s3-port test 9000))))

  (setup! [_ test]
    (let [c (node-client test (first (:nodes test)))]
      (try
        (s3/ensure-bucket! c bucket :versioned? false)
        (finally (s3/close-client! c)))))

  (invoke! [_ test op]
    (case (:f op)
      :hdd-put
      (let [{:keys [key seed size]} (:value op)
            payload (s3/deterministic-payload-bytes seed size)
            expected-sha (s3/sha256-hex payload)
            t0 (System/nanoTime)]
        (swap! state (fn [s]
                       (-> s
                           (update :keys conj key)
                           (update-in [:shas key] (fnil conj #{}) expected-sha))))
        (try
          (let [{:keys [sha256 etag]} (s3/put-object! conn bucket key payload)
                lat-ms (/ (- (System/nanoTime) t0) 1e6)]
            (assoc op :type :ok :value {:key key :seed seed :size size
                                        :sha256 sha256 :etag etag :latency-ms lat-ms}))
          (catch Throwable e
            (let [res (write-err op e)]
              (if (= :info (:type res))
                (assoc res :value {:key key :seed seed :size size :sha256 expected-sha})
                res)))))

      :hdd-get
      (let [k (get-in op [:value :key])
            pre-shas (or (get-in @state [:shas k]) #{})
            t0 (System/nanoTime)]
        (try
          (let [{:keys [sha256]} (s3/get-object! conn bucket k)
                lat-ms (/ (- (System/nanoTime) t0) 1e6)
                known-shas (into pre-shas (get-in @state [:shas k]))]
            (assoc op :type :ok :value {:key k :found? true :actual-sha256 sha256
                                        :valid-shas known-shas :latency-ms lat-ms}))
          (catch Throwable e
            (let [known-shas (into pre-shas (get-in @state [:shas k]))]
              (if (= :not-found (:class (s3/classify-exception e)))
                (assoc op :type :ok :value {:key k :found? false :valid-shas known-shas
                                            :latency-ms (/ (- (System/nanoTime) t0) 1e6)})
                (read-err op e))))))

      :hdd-scanner-probe
      (try
        (let [resp (admin/admin-request! {:http http
                                          :endpoint endpoint
                                          :path (:scanner-status admin/paths)
                                          :access-key (:access-key test)
                                          :secret-key (:secret-key test)
                                          :timeout-ms (:request-timeout-ms test 5000)})
              doc (admin/response-json resp)
              cur-c (get-in doc ["metrics" "current_set_scan_concurrency_limit"])
              last-c (get-in doc ["metrics" "last_cycle_set_scan_concurrency_limit"])
              conc (if (and (number? cur-c) (pos? (long cur-c))) cur-c (or last-c cur-c))]
          (if doc
            (assoc op :type :ok
                   :value {:disk-io-budget (get doc "disk_io_budget")
                           :concurrency-limit conc
                           :yield-events (get-in doc ["metrics" "current_cycle_yield_events"])
                           :throttle-sleeps (get-in doc ["metrics" "current_cycle_throttle_sleep_events"])
                           :budget-waits (get-in doc ["metrics" "current_cycle_disk_io_budget_wait_events"])})
            (assoc op :type :fail :error [:scanner-status-unavailable (:status resp)])))
        (catch Throwable e
          (read-err op e)))

      :hdd-final-verify
      (try
        (let [objects (into {}
                            (for [k (:keys @state)]
                              [k (observe-object conn bucket k)]))
              scan-resp (try
                          (admin/admin-request! {:http http
                                                 :endpoint endpoint
                                                 :path (:scanner-status admin/paths)
                                                 :access-key (:access-key test)
                                                 :secret-key (:secret-key test)
                                                 :timeout-ms 5000})
                          (catch Throwable _ nil))
              scan-doc (when scan-resp (admin/response-json scan-resp))
              pos-conc (fn [doc]
                         (let [cur-c (get-in doc ["metrics" "current_set_scan_concurrency_limit"])
                               last-c (get-in doc ["metrics" "last_cycle_set_scan_concurrency_limit"])]
                           (cond
                             (and (number? cur-c) (pos? (long cur-c))) (long cur-c)
                             (and (number? last-c) (pos? (long last-c))) (long last-c)
                             :else nil)))
              conc (or (pos-conc scan-doc)
                       (some (fn [n]
                               (try
                                 (pos-conc
                                  (admin/response-json
                                   (admin/admin-request! {:http http
                                                          :endpoint (topo/endpoint-url n (:s3-port test 9000))
                                                          :path (:scanner-status admin/paths)
                                                          :access-key (:access-key test)
                                                          :secret-key (:secret-key test)
                                                          :timeout-ms 4000})))
                                 (catch Throwable _ nil)))
                             (:nodes test))
                       (get-in scan-doc ["metrics" "last_cycle_set_scan_concurrency_limit"])
                       (get-in scan-doc ["metrics" "current_set_scan_concurrency_limit"]))]
          (assoc op :type :ok
                 :value {:endpoint endpoint
                         :objects objects
                         :disk-io-budget (get scan-doc "disk_io_budget")
                         :scanner-concurrency-limit conc}))
        (catch Throwable e
          (read-err op e)))))

  (teardown! [_ _test])
  (close! [_ _test]
    (s3/close-client! conn)
    (admin/close-http-client! http)))

(defn hdd-slow-disk-workload
  "Exercises mixed inline + non-inline EC-striped reads/writes alongside scanner
  `disk_io_budget` telemetry while `:slow-disk` throttles a single drive to
  degraded HDD throughput/IOPS."
  [opts]
  (let [topo-kw (:topology opts :4x4)
        non-inline-size (topo/non-inline-object-bytes topo-kw false)
        key-count (:key-count opts 6)
        seq-n (atom 0)
        state (atom {:keys #{} :shas {}})
        put-gen (fn [_ _]
                  (let [i (swap! seq-n inc)
                        k (str "hdd-k-" (mod i key-count))
                        size (if (zero? (mod i 3)) non-inline-size 32768)]
                    {:type :invoke :f :hdd-put :value {:key k :seed i :size size}}))
        get-gen (fn [_ _]
                  {:type :invoke :f :hdd-get :value {:key (str "hdd-k-" (rand-int key-count))}})
        probe-gen (fn [_ _] {:type :invoke :f :hdd-scanner-probe})]
    {:client (HddSlowDiskClient. nil nil nil (:bucket opts) state)
     :generator (gen/mix [put-gen put-gen get-gen get-gen probe-gen])
     :final-generator (gen/each-node (gen/once {:type :invoke :f :hdd-final-verify}))
     :checker (rcheck/hdd-slow-disk-checker)}))

(def storage-workloads
  {:crash-recovery        crash-recovery-workload
   :bitrot-heal           bitrot-heal-workload
   :batch-delete          batch-delete-workload
   :dlock-cache-coherence dlock-cache-coherence-workload
   :bucket-lifecycle      bucket-lifecycle-workload
   :hdd-slow-disk         hdd-slow-disk-workload})
