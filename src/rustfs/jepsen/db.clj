(ns rustfs.jepsen.db
  "Jepsen DB lifecycle for RustFS clusters.

  Supports:
    - Installing official RustFS GitHub release archives (pinned SHA-256 for
      1.0.7 linux x86_64/aarch64 musl & gnu zips)
    - Deploying a prebuilt local RustFS binary (`--local-binary`)
    - Starting/stopping `rustfs server` via `start-stop-daemon` (avoiding
      systemd `ProtectClock=true` and `Restart=always` which interfere with
      Jepsen clock & kill nemeses)
    - Implementing `db/DB`, `db/Kill`, `db/Pause`, and `db/LogFiles`"
  (:require [clojure.string :as str]
            [clojure.tools.logging :refer [info]]
            [jepsen.control :as c]
            [jepsen.control.util :as cu]
            [jepsen.db :as db]
            [rustfs.jepsen.s3 :as s3]
            [rustfs.jepsen.topology :as topo]))

(def binary-path "/usr/local/bin/rustfs")
(def daemon-user "rustfs-jepsen")
(def runtime-dir "/run/rustfs-jepsen")
(def pid-file (str runtime-dir "/rustfs.pid"))
(def access-key-file (str runtime-dir "/access-key"))
(def secret-key-file (str runtime-dir "/secret-key"))
(def log-file "/var/log/rustfs/rustfs.log")

(def default-sse-s3-master-key
  "32-byte Base64 master key enabling SSE-S3 (`AES256`) without external KMS."
  "MTIzNDU2Nzg5MDEyMzQ1Njc4OTAxMjM0NTY3ODkwMTI=")

(def release-assets
  "Pinned SHA-256 digests from the official RustFS 1.0.7 GitHub release."
  {"1.0.7"
   {"x86_64"
    {:url "https://github.com/rustfs/rustfs/releases/download/1.0.7/rustfs-linux-x86_64-musl-v1.0.7.zip"
     :sha256 "c90a40ba8cdc1468c71029a4d65fdd13449720183d3a8e00bc61ab09fcd448a5"}
    "aarch64"
    {:url "https://github.com/rustfs/rustfs/releases/download/1.0.7/rustfs-linux-aarch64-musl-v1.0.7.zip"
     :sha256 "e2c6d45105dd05df2f35547fbebfacf40dfba6ec4f8c31b86e30934faea79e76"}}})

(defn detect-arch!
  []
  (let [raw (str/trim (c/exec :uname :-m))]
    (case raw
      ("x86_64" "amd64") "x86_64"
      ("aarch64" "arm64") "aarch64"
      (throw (ex-info "Unsupported Linux CPU architecture for RustFS Jepsen node."
                      {:arch raw})))))

(defn install-release!
  [test]
  (if-let [local-bin (or (when (= :rolling-upgrade (:workload test)) (:upgrade-from-binary test))
                         (:local-binary test))]
    (do
      (info "Uploading local RustFS binary" local-bin)
      (c/upload local-bin binary-path)
      (c/exec :chmod :+x binary-path))
    (let [version (:version test)
          arch (detect-arch!)
          asset (or (get-in release-assets [version arch])
                    (throw (ex-info "No pinned RustFS release archive for version/arch."
                                    {:version version :arch arch})))
          zip (cu/cached-wget! (:url asset))
          actual-sha (-> (c/exec :sha256sum zip) (str/split #"\s+") first)]
      (when-not (= (:sha256 asset) actual-sha)
        (c/exec :rm :-f zip)
        (throw (ex-info "RustFS release archive SHA-256 mismatch."
                        {:url (:url asset)
                         :expected (:sha256 asset)
                         :actual actual-sha})))
      (let [tmp (cu/tmp-dir!)]
        (try
          (c/exec :unzip :-qo zip :-d tmp)
          (let [paths (cu/ls tmp {:recursive? true :full-path? true})
                bin (or (first (filter #(= "rustfs" (last (str/split % #"/"))) paths))
                        (throw (ex-info "Release archive does not contain rustfs binary."
                                        {:paths paths})))]
            (c/exec :install :-m "0755" bin binary-path))
          (finally
            (c/exec :rm :-rf tmp))))
      (info "Installed RustFS" version arch "to" binary-path))))

(defn prepare-drives!
  [test]
  (let [drives (:drives-per-node (get topo/topologies (:topology test)))]
    (c/exec :id :-u daemon-user (c/lit "||")
            :useradd :--system :--no-create-home :--shell "/usr/sbin/nologin" daemon-user)
    (c/exec :install :-d :-o daemon-user :-m "0755"
            "/var/log/rustfs" "/var/lib/rustfs" runtime-dir)
    (c/exec :rm :-f log-file)
    (doseq [i (range 1 (inc drives))]
      (let [dir (topo/data-dir i)]
        (c/exec :install :-d :-o daemon-user :-m "0755" dir)
        (c/exec :find dir :-mindepth 1 :-delete)))))

(defn write-credentials!
  [test]
  (doseq [[path credential] [[access-key-file (:access-key test)]
                             [secret-key-file (:secret-key test)]]]
    (c/sudo daemon-user
      (c/exec :install :-m "0600" "/dev/null" path)
      (cu/write-file! credential path))))

(def default-rpc-secret
  "Not `rustfsadmin`. RustFS refuses to derive an internode RPC token when
  either half of the credential pair is still the public default, and it also
  rejects an RPC secret equal to that default."
  "jepsen-rpc-secret")

(defn should-bypass-disk-check?
  "RustFS rejects multiple data directories on one physical device unless
  RUSTFS_UNSAFE_BYPASS_DISK_CHECK=true. Docker binds every dataN directory to
  one volume per node, so those device ids match. Distinct device ids (separate
  drives on a VM) keep the check enabled."
  [device-ids]
  (boolean (and (> (count device-ids) 1)
                (every? #(and (string? %) (not (str/blank? %))) device-ids)
                (apply = device-ids))))

(defn data-device-ids!
  "GNU `stat` device id (`st_dev`) for each topology data directory."
  [test]
  (let [drives (:drives-per-node (get topo/topologies (:topology test)))]
    (mapv (fn [i]
            (str/trim (str (c/exec :stat :-c "%d" (topo/data-dir i)))))
          (range 1 (inc drives)))))

(defn active-pool-count
  [test]
  (if-let [a (:active-pools-atom test)]
    @a
    (long (:pools test 1))))

(defn active-cluster-nodes
  [test]
  (if-let [spec (get topo/topologies (:topology test))]
    (let [cnt (* (:nodes spec) (active-pool-count test))]
      (vec (take cnt (:nodes test))))
    (vec (:nodes test))))

(defn node-in-active-pools?
  [test node]
  (if (and (:topology test) (seq (:nodes test)))
    (contains? (set (map topo/node-name (active-cluster-nodes test)))
               (topo/node-name node))
    true))

(defn- normalize-env-map
  "Normalize an environment map so keys are keywords and non-nil values are
  strings. Entries with `nil` values are preserved as `:remove` tombstones so
  higher-precedence layers can unset lower-precedence overrides."
  [m]
  (when (map? m)
    (reduce-kv (fn [acc k v]
                 (let [ek (if (keyword? k) k (keyword (str k)))]
                   (assoc acc ek (when (some? v) (str v)))))
               {}
               m)))

(defn- apply-env-layer
  [base layer]
  (reduce-kv (fn [acc k v]
               (if (nil? v)
                 (dissoc acc k)
                 (assoc acc k v)))
             base
             (or (normalize-env-map layer) {})))

(defn node-rpc-secret
  "Derive the internode `RUSTFS_RPC_SECRET` for `node`. In dual-site topologies
  (`:dual-3x2`), Site A and Site B run as independent clusters with distinct
  RPC secrets so they never cross-authenticate as one cluster."
  [test node]
  (let [rpc-secret (:rpc-secret test default-rpc-secret)]
    (when (or (str/blank? rpc-secret)
              (= "rustfsadmin" rpc-secret))
      (throw (ex-info "RUSTFS_RPC_SECRET must be non-empty and must not be the default rustfsadmin credential."
                      {:node node})))
    (if (topo/dual-site? (:topology test))
      (let [site (or (topo/node-site test node) :site-a)]
        (str rpc-secret "-" (name site)))
      rpc-secret)))

(defn build-node-env
  "Construct the complete environment map for `rustfs server` on `node`,
  layering in ascending precedence:
    1. Required cluster runtime env (`RUSTFS_VOLUMES`, credentials, address, etc.)
    2. `:workload-db-env` (workload defaults such as `RUSTFS_SCANNER_*`, `RUSTFS_HEAL_*`, `RUSTFS_ILM_*`)
    3. `@(:dynamic-env-atom test)` (phased runtime reconfigurations)
    4. `:rustfs-env` (explicit CLI `--rustfs-env K=V` overrides always take top precedence)"
  [test node volumes bypass?]
  (let [rpc-secret (node-rpc-secret test node)
        base-env (cond-> {:RUSTFS_ACCESS_KEY_FILE access-key-file
                          :RUSTFS_SECRET_KEY_FILE secret-key-file
                          :RUSTFS_RPC_SECRET rpc-secret
                          :RUSTFS_ADDRESS (str "0.0.0.0:" (:s3-port test))
                          :RUSTFS_VOLUMES volumes
                          :RUSTFS_CONSOLE_ENABLE "false"
                          :RUSTFS_REGION "us-east-1"
                          :RUST_LOG (:rust-log test "info")}
                   (= :sse-s3 (:sse-mode test))
                   (assoc :RUSTFS_SSE_S3_MASTER_KEY default-sse-s3-master-key)
                   bypass? (assoc :RUSTFS_UNSAFE_BYPASS_DISK_CHECK "true"))]
    (-> base-env
        (apply-env-layer (:workload-db-env test))
        (apply-env-layer (when-let [a (:dynamic-env-atom test)] @a))
        (apply-env-layer (:rustfs-env test)))))

(defn- start-node-with-volumes! [test node volumes]
  (let [bypass? (should-bypass-disk-check? (data-device-ids! test))
        final-env (build-node-env test node volumes bypass?)]
    (when bypass?
      (info node "data directories share one device; enabling RUSTFS_UNSAFE_BYPASS_DISK_CHECK for this local layout"))
    (info node "starting rustfs server"
          (when (topo/dual-site? (:topology test))
            (str "site=" (name (or (topo/node-site test node) :site-a))))
          "RUSTFS_VOLUMES=" volumes)
    (write-credentials! test)
    (c/sudo daemon-user
      (cu/start-daemon!
       {:env final-env
        :logfile log-file
        :pidfile pid-file
        :chdir "/var/lib/rustfs"
        :make-pidfile? true}
       binary-path
       "server"))))

(defn start-node!
  [test node]
  (let [pools (active-pool-count test)
        active-nodes (active-cluster-nodes test)
        volumes (topo/site-volumes-arg active-nodes (:topology test) (:s3-port test) node pools)]
    (start-node-with-volumes! test node volumes)))

(defn- signal-node!
  [& args]
  ;; Match the dedicated harness process and tolerate an already stopped node.
  ;; The service user owns the pidfile, so run the process check as that user.
  (c/sudo daemon-user
    (c/exec :start-stop-daemon :--stop :--oknodo :--pidfile pid-file
            :--exec binary-path args)))

(defn stop-node!
  [_test node]
  (info node "stopping rustfs server")
  ;; Jepsen calls teardown before the service user has necessarily been created.
  (when (cu/exists? pid-file)
    (signal-node! :--retry "KILL/5")
    (c/exec :rm :-f pid-file))
  ;; Guard against orphaned rustfs processes whose pidfile was removed or stale.
  (try
    (c/exec :pkill :-KILL :-u daemon-user :-x "rustfs" (c/lit "||") :true)
    (catch Throwable _)))

(defn wait-ready!
  ([test node]
   (wait-ready! test node (:ready-timeout-sec test 60)))
  ([test node timeout-sec]
   (let [endpoint (topo/endpoint-url node (:s3-port test))
         client (s3/make-client {:endpoint endpoint
                                 :access-key (:access-key test)
                                 :secret-key (:secret-key test)
                                 :timeout-ms 2000})
         deadline (+ (System/currentTimeMillis) (* 1000 (long timeout-sec)))]
     (try
       (loop []
         (let [ok? (s3/check-reachable! client (:bucket test))]
           (cond
             ok?
             (info node "RustFS S3 API ready at" endpoint)

             (> (System/currentTimeMillis) deadline)
             (throw (ex-info "Timed out waiting for RustFS S3 readiness."
                             {:node node :endpoint endpoint}))

             :else
             (do
               (Thread/sleep 500)
               (recur)))))
       (finally
         (s3/close-client! client))))))

(defn binary-sha256 [path]
  (let [md (java.security.MessageDigest/getInstance "SHA-256")]
    (with-open [in (java.io.BufferedInputStream. (java.io.FileInputStream. (str path)))]
      (let [buf (byte-array 65536)]
        (loop []
          (let [n (.read in buf)]
            (when (pos? n) (.update md buf 0 n) (recur))))))
    (apply str (map #(format "%02x" (bit-and 255 %)) (.digest md)))))

(defn deploy-binary-and-restart! [test node local-bin old-sha target-sha]
  (c/on-nodes test [node]
    (fn [t n]
      (c/su
       (let [staged (str binary-path ".jepsen-next")
             digest (fn [path] (first (str/split (c/exec :sha256sum path) #"\s+")))]
         (when-not (= old-sha (digest binary-path))
           (throw (ex-info "Unexpected binary before roll" {:node n :expected old-sha})))
         (try
           (c/upload local-bin staged)
           (when-not (= target-sha (digest staged))
             (throw (ex-info "Staged binary checksum mismatch" {:node n})))
           (c/exec :chmod "0755" staged)
           (stop-node! t n)
           (c/exec :mv :-f staged binary-path)
           (start-node! t n)
           (finally (c/exec :rm :-f staged)))))))
  (wait-ready! test node)
  {:node node :from old-sha :to target-sha})

(defn reconfigure-and-restart-cluster!
  "Update `:dynamic-env-atom` with `env-updates` (merging by default, or
  replacing when `:replace? true`), cleanly restart active RustFS nodes without
  touching data directories or format.json UUIDs, and wait for S3 readiness
  across every restarted node.

  Used by multi-phase tests such as `:scanner-foreground-sla` to transition
  in-place from Phase 1 (Scanner Off) to Phase 2 (Scanner Active All-6)."
  ([test env-updates]
   (reconfigure-and-restart-cluster! test env-updates {}))
  ([test env-updates {:keys [replace? nodes]}]
   (let [normalized (or (normalize-env-map env-updates) {})
         env-atom (or (:dynamic-env-atom test) (atom {}))
         _ (if replace?
             (reset! env-atom normalized)
             (swap! env-atom merge normalized))
         test' (assoc test :dynamic-env-atom env-atom)
         target-nodes (vec (or (seq nodes) (active-cluster-nodes test')))]
     (info "Reconfiguring RustFS cluster env=" @env-atom "and restarting nodes" target-nodes)
     (c/on-nodes test' target-nodes
                 (fn [t n]
                   (c/su (stop-node! t n))))
     (c/on-nodes test' target-nodes
                 (fn [t n]
                   (c/su (start-node! t n))))
     (c/on-nodes test' target-nodes
                 (fn [t n]
                   (wait-ready! t n)))
     {:reconfigured? true
      :nodes target-nodes
      :env @env-atom})))

(defn expand-cluster-pools!
  "Live-expand a running single-pool RustFS cluster (`Pool 0`) to `target-pools`
  (`Pool 0 + Pool 1 ...`) by updating `:active-pools-atom`, restarting Pool 0
  nodes alongside newly added pool nodes with multi-pool `RUSTFS_VOLUMES`, and
  waiting for S3 readiness across every node."
  [test target-pools]
  (when-let [a (:active-pools-atom test)]
    (reset! a (long target-pools)))
  (let [target-nodes (active-cluster-nodes test)]
    (info "Expanding RustFS cluster to" target-pools "pools across nodes" target-nodes)
    (c/on-nodes test target-nodes
                (fn [t n]
                  (c/su
                   (stop-node! t n)
                   (start-node! t n))))
    (c/on-nodes test target-nodes
                (fn [t n]
                  (wait-ready! t n)))
    :expanded))

(defn- auxiliary-clusters [test]
  (let [port (:s3-port test)
        peers (:peer-nodes test)
        tier (:tier-node test)
        secret (:rpc-secret test default-rpc-secret)]
    (concat
     (when (seq peers)
       [{:nodes peers :volumes (topo/volumes-arg peers (:topology test) port 1)
         :rpc-secret (str secret "-peer")}])
     (when (seq tier)
       [{:nodes [tier] :volumes (topo/data-dir 1) :rpc-secret (str secret "-tier")}]))))

(defn- auxiliary-lifecycle! [test start?]
  (doseq [{:keys [nodes volumes rpc-secret]} (auxiliary-clusters test)]
    ;; Jepsen maintains cached control sessions only for primary test nodes.
    ;; These dedicated fixture hosts are outside the client and fault scheduler.
    (doseq [n nodes]
      (c/on n
        (c/su
         (if start?
           (let [t (assoc test :rpc-secret rpc-secret)]
             (install-release! t)
             (prepare-drives! t)
             (start-node-with-volumes! t n volumes))
           (stop-node! test n)))))
    (when start?
      (doseq [n nodes] (wait-ready! test n)))))

(defn db
  "Construct the Jepsen DB implementation for RustFS."
  []
  (reify
    db/DB
    (setup! [_ test node]
      (c/su
       (install-release! test)
       (prepare-drives! test)
       (when (node-in-active-pools? test node)
         (start-node! test node)))
      (when (node-in-active-pools? test node)
        (wait-ready! test node))
      (when (= node (first (:nodes test))) (auxiliary-lifecycle! test true)))

    (teardown! [_ test node]
      (when (= node (first (:nodes test))) (auxiliary-lifecycle! test false))
      (c/su
       (stop-node! test node)
       (let [drives (:drives-per-node (get topo/topologies (:topology test)))]
         (doseq [i (range 1 (inc drives))]
           (let [dir (topo/data-dir i)]
             (try (c/exec :chmod "0755" dir) (catch Throwable _))
             (try (c/exec :rm :-f (str dir "/.jepsen-enospc-balloon")) (catch Throwable _))
             (try (c/exec :rm :-f (str dir "/.jepsen-slow-disk-load") (str dir "/.jepsen-slow-disk.pid")) (catch Throwable _))
             (try (c/exec :find dir :-mindepth 1 :-delete) (catch Throwable _)))))))

    db/LogFiles
    (log-files [_ _test _node]
      {log-file "rustfs.log"})

    db/Kill
    (start! [_ test node]
      ;; The nemesis worker must remain free to heal overlapping faults.
      ;; Setup and the post-heal readiness barrier verify the S3 API.
      ;; Never start inactive Pool 1 nodes before live pool expansion.
      (if (node-in-active-pools? test node)
        (do
          (c/su (start-node! test node))
          :started)
        :inactive-pool-node))

    (kill! [_ test node]
      (if (node-in-active-pools? test node)
        (do
          (c/su (stop-node! test node))
          :killed)
        :inactive-pool-node))

    db/Pause
    (pause! [_ test node]
      (if (node-in-active-pools? test node)
        (do
          (c/su
           (when (cu/exists? pid-file)
             (signal-node! :--signal :STOP)))
          :paused)
        :inactive-pool-node))

    (resume! [_ test node]
      (if (node-in-active-pools? test node)
        (do
          (c/su
           (when (cu/exists? pid-file)
             (signal-node! :--signal :CONT)))
          :resumed)
        :inactive-pool-node))))
