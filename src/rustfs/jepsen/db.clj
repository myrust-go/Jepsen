(ns rustfs.jepsen.db
  "Jepsen DB lifecycle for RustFS clusters.

  Supports:
    - Installing official RustFS GitHub release archives (pinned SHA-256 for
      1.0.7 linux x86_64/aarch64 musl & gnu zips)
    - Deploying a prebuilt local RustFS binary (`--local-binary` or
      `--upgrade-from-binary` / `--upgrade-to-binary` for live rolling upgrades)
    - Bootstrapping auxiliary peer (`--peer-nodes`) and cold-tier (`--tier-node`)
      RustFS clusters on the `2site` multi-cluster Docker/VM topology
    - Starting/stopping `rustfs server` via `start-stop-daemon` (avoiding
      systemd `ProtectClock=true` and `Restart=always` which interfere with
      Jepsen clock & kill nemeses)
    - Implementing `db/DB`, `db/Kill`, `db/Pause`, and `db/LogFiles`"
  (:require [clojure.string :as str]
            [clojure.tools.logging :refer [info warn]]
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
  (if-let [local-bin (or (:upgrade-from-binary test) (:local-binary test))]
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
  (let [per-pool (:nodes (get topo/topologies (:topology test)))
        cnt (* per-pool (active-pool-count test))]
    (vec (take cnt (:nodes test)))))

(defn node-in-active-pools?
  [test node]
  (contains? (set (map topo/node-name (active-cluster-nodes test)))
             (topo/node-name node)))

(defn start-node-with-volumes!
  "Launch `rustfs server` on `node` with an explicit `volumes` layout string."
  [test node volumes rpc-secret]
  (let [bypass? (should-bypass-disk-check? (data-device-ids! test))
        sse-master (:sse-s3-master-key test default-sse-s3-master-key)]
    (when (or (str/blank? rpc-secret)
              (= "rustfsadmin" rpc-secret))
      (throw (ex-info "RUSTFS_RPC_SECRET must be non-empty and must not be the default rustfsadmin credential."
                      {:node node})))
    (when bypass?
      (info node "data directories share one device; enabling RUSTFS_UNSAFE_BYPASS_DISK_CHECK for this local layout"))
    (info node "starting rustfs server with RUSTFS_VOLUMES=" volumes)
    (write-credentials! test)
    (c/sudo daemon-user
      (cu/start-daemon!
       {:env (cond-> {:RUSTFS_ACCESS_KEY_FILE access-key-file
                      :RUSTFS_SECRET_KEY_FILE secret-key-file
                      :RUSTFS_RPC_SECRET rpc-secret
                      :RUSTFS_SSE_S3_MASTER_KEY sse-master
                      :RUSTFS_REPLICATION_ALLOW_LOOPBACK_TARGET "true"
                      :RUSTFS_ADDRESS (str "0.0.0.0:" (:s3-port test))
                      :RUSTFS_VOLUMES volumes
                      :RUSTFS_CONSOLE_ENABLE "false"
                      :RUSTFS_REGION "us-east-1"
                      :RUST_LOG (:rust-log test "info")}
               bypass? (assoc :RUSTFS_UNSAFE_BYPASS_DISK_CHECK "true"))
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
        volumes (topo/volumes-arg active-nodes (:topology test) (:s3-port test) pools)
        rpc-secret (:rpc-secret test default-rpc-secret)]
    (start-node-with-volumes! test node volumes rpc-secret)))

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
    (c/exec :rm :-f pid-file)))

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

(defn deploy-binary-and-restart!
  "Rolling-upgrade / live-rollback primitive: stop `rustfs` on `node`, install
  `local-bin` to `/usr/local/bin/rustfs`, start `rustfs`, and wait for S3 readiness."
  [test node local-bin label]
  (info node "rolling" label "binary swap ->" local-bin)
  (c/on-nodes test [node]
              (fn [t n]
                (c/su
                 (stop-node! t n)
                 (c/upload local-bin binary-path)
                 (c/exec :chmod "0755" binary-path)
                 (let [sha (-> (c/exec :sha256sum binary-path) (str/split #"\s+") first)]
                   (start-node! t n)
                   sha))))
  (wait-ready! test node (:ready-timeout-sec test 60))
  {:node node :label label :binary local-bin})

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

(defn setup-auxiliary-clusters!
  "Bootstrap optional `2site` peer cluster (`--peer-nodes`) and remote cold-tier
  node (`--tier-node`) once from coordinator setup."
  [test]
  (when-let [peer-nodes (seq (:peer-nodes test))]
    (let [peer-vec (vec peer-nodes)
          peer-vols (topo/volumes-arg peer-vec (:topology test) (:s3-port test) 1)
          peer-rpc (str (:rpc-secret test default-rpc-secret) "-peer")]
      (info "Bootstrapping auxiliary peer cluster across" peer-vec "volumes=" peer-vols)
      (c/on-nodes (assoc test :nodes peer-vec) peer-vec
                  (fn [t n]
                    (c/su
                     (install-release! t)
                     (prepare-drives! t)
                     (start-node-with-volumes! t n peer-vols peer-rpc))))
      (doseq [pn peer-vec]
        (wait-ready! test pn))))
  (when-let [tier-node (some-> (:tier-node test) str/trim not-empty)]
    (let [drives (:drives-per-node (get topo/topologies (:topology test)))
          tier-vols (format "/var/lib/rustfs/data{1...%d}" drives)
          tier-rpc (str (:rpc-secret test default-rpc-secret) "-tier")]
      (info "Bootstrapping auxiliary cold-tier node" tier-node "volumes=" tier-vols)
      (c/on-nodes (assoc test :nodes [tier-node]) [tier-node]
                  (fn [t n]
                    (c/su
                     (install-release! t)
                     (prepare-drives! t)
                     (start-node-with-volumes! t n tier-vols tier-rpc))))
      (wait-ready! test tier-node))))

(defn teardown-auxiliary-clusters!
  [test]
  (let [aux-nodes (vec (concat (:peer-nodes test)
                               (when-let [tn (some-> (:tier-node test) str/trim not-empty)]
                                 [tn])))]
    (when (seq aux-nodes)
      (c/on-nodes (assoc test :nodes aux-nodes) aux-nodes
                  (fn [t n]
                    (c/su
                     (stop-node! t n)
                     (let [drives (:drives-per-node (get topo/topologies (:topology test)))]
                       (doseq [i (range 1 (inc drives))]
                         (let [dir (topo/data-dir i)]
                           (try (c/exec :chmod "0755" dir) (catch Throwable _))
                           (try (c/exec :find dir :-mindepth 1 :-delete) (catch Throwable _)))))))))))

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
      (when (= (topo/node-name node) (topo/node-name (first (:nodes test))))
        (setup-auxiliary-clusters! test)))

    (teardown! [_ test node]
      (when (= (topo/node-name node) (topo/node-name (first (:nodes test))))
        (try (teardown-auxiliary-clusters! test) (catch Throwable e (warn e "Auxiliary cluster teardown warning"))))
      (c/su
       (stop-node! test node)
       (let [drives (:drives-per-node (get topo/topologies (:topology test)))]
         (doseq [i (range 1 (inc drives))]
           (let [dir (topo/data-dir i)]
             (try (c/exec :chmod "0755" dir) (catch Throwable _))
             (try (c/exec :find dir :-mindepth 1 :-delete) (catch Throwable _)))))))

    db/LogFiles
    (log-files [_ _test _node]
      {log-file "rustfs.log"})

    db/Kill
    (start! [_ test node]
      (c/su
       (start-node! test node)
       (try
         (c/exec :pgrep :-u daemon-user :-x "rustfs")
         (catch Throwable e
           (warn e node "rustfs daemon not yet visible via pgrep right after start"))))
      ;; Cap readiness wait at 5s non-fatally so an active partition never blocks
      ;; the nemesis thread for 60s.
      (try
        (wait-ready! test node 5)
        (catch Throwable e
          (warn e node "restarted (process launched) but readiness probe timed out during active fault")))
      :started)

    (kill! [_ test node]
      (c/su (stop-node! test node))
      :killed)

    db/Pause
    (pause! [_ _test node]
      (signal-node! :--signal :STOP)
      :paused)

    (resume! [_ _test node]
      (signal-node! :--signal :CONT)
      :resumed)))
