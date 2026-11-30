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
            [jepsen.util :as util]
            [rustfs.jepsen.admin :as admin]
            [rustfs.jepsen.s3 :as s3]
            [rustfs.jepsen.topology :as topo]))

(def binary-path "/usr/local/bin/rustfs")
(def daemon-user "rustfs-jepsen")
(def runtime-dir "/run/rustfs-jepsen")
(def pid-file (str runtime-dir "/rustfs.pid"))
(def env-config-file (str runtime-dir "/rustfs.env"))
(def access-key-file (str runtime-dir "/access-key"))
(def secret-key-file (str runtime-dir "/secret-key"))
(def log-file "/var/log/rustfs/rustfs.log")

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
  (if-let [local-bin (:local-binary test)]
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

(defn- active-pool-state [test]
  (if-let [a (:active-pools-atom test)] @a (:pools test 1)))

(defn active-pool-count [test]
  (let [state (active-pool-state test)]
    (if (map? state) (:count state) state)))

(defn active-cluster-nodes [test]
  (let [state (active-pool-state test)]
    (if (map? state)
      (:nodes state)
      (if-let [spec (get topo/topologies (:topology test))]
        (vec (take (* (:nodes spec) state) (:nodes test)))
        (vec (:nodes test))))))

(defn node-in-active-pools?
  [test node]
  (if (and (:topology test) (seq (:nodes test)))
    (contains? (set (map topo/node-name (active-cluster-nodes test)))
               (topo/node-name node))
    true))

(defn write-env-config!
  "Atomically write `RUSTFS_VOLUMES` to `env-config-file` so
  RustFS maintenance mode (`flock` + SHA-256 drift detection) and live hot-reload
  can inspect and reload it without restarting the daemon."
  [volumes]
  (let [content (str "RUSTFS_VOLUMES=\"" volumes "\"\n")
        tmp-file (str env-config-file ".tmp")]
    (c/sudo daemon-user
      (cu/write-file! content tmp-file)
      (c/exec :mv :-f tmp-file env-config-file))))

(defn node-pid!
  "Return the currently running RustFS daemon PID on the active SSH node, or nil
  if no live process matches `pid-file`."
  []
  (when (cu/exists? pid-file)
    (let [raw (str/trim (str (c/exec :cat pid-file)))]
      (when (re-matches #"\d+" raw)
        (let [pid (Long/parseLong raw)
              alive? (try
                       (c/exec :kill :-0 raw)
                       true
                       (catch Throwable _ false))]
          (when alive? pid))))))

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
                   (#{:hot-reload-expand-all-features :hot-reload-decommission-all-features} (:workload test))
                   (assoc :RUSTFS_CONFIG_FILE env-config-file :RUSTFS_POOL_JOIN_WAIT_TIMEOUT_SECS "1800")
                   bypass? (assoc :RUSTFS_UNSAFE_BYPASS_DISK_CHECK "true"))]
    (-> base-env
        (apply-env-layer (:workload-db-env test))
        (apply-env-layer (when-let [a (:dynamic-env-atom test)] @a))
        (apply-env-layer (:rustfs-env test)))))

(defn start-node!
  [test node]
  (let [pools (active-pool-count test)
        active-nodes (active-cluster-nodes test)
        volumes (topo/site-volumes-arg active-nodes (:topology test) (:s3-port test) node pools)
        bypass? (should-bypass-disk-check? (data-device-ids! test))
        final-env (build-node-env test node volumes bypass?)]
    (when bypass?
      (info node "data directories share one device; enabling RUSTFS_UNSAFE_BYPASS_DISK_CHECK for this local layout"))
    (info node "starting rustfs server with pools=" pools
          (when (topo/dual-site? (:topology test))
            (str "site=" (name (or (topo/node-site test node) :site-a))))
          "RUSTFS_VOLUMES=" volumes)
    (write-credentials! test)
    (when (= env-config-file (:RUSTFS_CONFIG_FILE final-env))
      (write-env-config! (:RUSTFS_VOLUMES final-env)))
    (c/sudo daemon-user
      (cu/start-daemon!
       {:env final-env
        :logfile log-file
        :pidfile pid-file
        :chdir "/var/lib/rustfs"
        :make-pidfile? true}
       binary-path
       "server"))))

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
  [test node]
  (let [endpoint (topo/endpoint-url node (:s3-port test))
        client (s3/make-client {:endpoint endpoint
                                :access-key (:access-key test)
                                :secret-key (:secret-key test)
                                :timeout-ms 2000})
        deadline (+ (System/currentTimeMillis) (* 1000 (:ready-timeout-sec test 60)))]
    (try
      (loop []
        (let [ok? (try
                    (s3/list-objects! client (:bucket test))
                    true
                    (catch Throwable e
                      (let [cls (:class (s3/classify-exception e))]
                        ;; 404 NoSuchBucket means S3 API is up and answering!
                        (= cls :not-found))))]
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
        (s3/close-client! client)))))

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

(defn wait-http-listening!
  "Wait until a newly started standby node accepts HTTP connections on :s3-port."
  [test node]
  (let [http (admin/make-http-client 3000)
        endpoint (topo/endpoint-url node (:s3-port test))
        deadline (+ (System/currentTimeMillis) (* 1000 (:ready-timeout-sec test 60)))]
    (try
      (loop []
        (let [up? (try
                    (let [{:keys [status]} (admin/admin-request! {:http http
                                                                  :endpoint endpoint
                                                                  :method "GET"
                                                                  :path "/health/ready"
                                                                  :timeout-ms 3000})]
                      (boolean (and (number? status) (#{200 400 403 404 503} status))))
                    (catch Throwable _ false))]
          (cond
            up? (info node "RustFS standby HTTP server listening at" endpoint)
            (> (System/currentTimeMillis) deadline)
            (throw (ex-info "Timed out waiting for standby RustFS HTTP listener."
                            {:node node :endpoint endpoint}))
            :else (do (Thread/sleep 500) (recur)))))
      (finally
        (admin/close-http-client! http)))))

(defn collect-node-pids!
  "Return a map of {node-name pid} for every node in `nodes`."
  [test nodes]
  (let [pids (atom {})]
    (c/on-nodes test nodes
                (fn [_t n]
                  (swap! pids assoc (topo/node-name n) (c/su (node-pid!)))))
    @pids))

(defn hot-reload-expand-cluster-pools!
  "Execute the 4-phase zero-downtime pool expansion hot-reload workflow from
  `current-pools` to `target-pools` WITHOUT stopping or restarting any existing
  node. Captures before/after MainPIDs and exercises negative maintenance guards
  when `verify-guards?` is true."
  [test target-pools & {:keys [verify-guards?] :or {verify-guards? false}}]
  (let [existing-nodes (active-cluster-nodes test)
        per-pool (:nodes (get topo/topologies (:topology test)))
        all-target-nodes (vec (take (* (long target-pools) per-pool) (:nodes test)))
        new-nodes (vec (drop (count existing-nodes) all-target-nodes))
        new-volumes (topo/volumes-arg all-target-nodes (:topology test) (:s3-port test) target-pools)
        standby-test (assoc test :active-pools-atom (atom (long target-pools)))
        pids-before (collect-node-pids! test existing-nodes)
        coord-ep (topo/endpoint-url (first existing-nodes) (:s3-port test))
        http (admin/make-http-client 15000)
        base-req {:http http
                  :endpoint coord-ep
                  :access-key (:access-key test)
                  :secret-key (:secret-key test)}]
    (try
      ;; Phase 1: Enter Expand Maintenance Mode
      (let [enter-resp (admin/enter-pool-maintenance!
                        (assoc base-req
                               :mode "expand"
                               :reason (str "Jepsen zero-downtime expand to " target-pools " pools")
                               :config-file-path env-config-file))]
        (when-not (and (= 200 (:status enter-resp)) (true? (get-in enter-resp [:json "active"])))
          (throw (ex-info "Failed to enter expand maintenance mode." enter-resp))))

      ;; Optional negative guards: 409 rebalance block, invalid syntax rejection, clean apply=false abort
      (let [guards
            (when verify-guards?
              (let [reb-resp (admin/admin-json-request!
                              (assoc base-req :method "POST" :path (:rebalance-start admin/paths)))
                    bad-chk (admin/check-pool-config!
                             (assoc base-req :mode "expand" :volumes-spec "\"unclosed-quote"))
                    abort-resp (admin/exit-pool-maintenance! (assoc base-req :apply? false))
                    reenter (admin/enter-pool-maintenance!
                             (assoc base-req
                                    :mode "expand"
                                    :reason (str "Jepsen re-enter expand to " target-pools " pools")
                                    :config-file-path env-config-file))]
                {:rebalance-409-blocked? (= 409 (:status reb-resp))
                 :bad-syntax-rejected? (and (= 200 (:status bad-chk))
                                            (false? (get-in bad-chk [:json "valid"])))
                 :abort-clean? (and (= 200 (:status abort-resp))
                                    (true? (get-in abort-resp [:json "aborted"]))
                                    (false? (get-in abort-resp [:json "reloaded"])))
                 :reentered? (and (= 200 (:status reenter))
                                  (true? (get-in reenter [:json "active"])))}))
            entered-at (util/relative-time-nanos)]

        ;; Phase 2: Start brand-new pool nodes in standby & stage env file on existing nodes (NO restart!)
        (c/on-nodes standby-test new-nodes
                    (fn [t n]
                      (c/su (start-node! t n))
                      (wait-http-listening! t n)))
        (c/on-nodes test existing-nodes
                    (fn [_t _n]
                      (c/su (write-env-config! new-volumes))))

        (let [ms-resp (admin/pool-maintenance-status! base-req)
              drift-ok? (and (= 200 (:status ms-resp))
                             (true? (get-in ms-resp [:json "configFileChanged"]))
                             (true? (get-in ms-resp [:json "configFileLocked"])))
              ;; Phase 3: Config check + live preflight (retry briefly for standby formatsReady)
              cc-resp (admin/check-pool-config! base-req)
              pf-deadline (+ (System/currentTimeMillis) 30000)
              pf-resp (loop []
                        (let [r (admin/preflight-pool-reload! base-req)]
                          (if (or (and (= 200 (:status r))
                                       (true? (get-in r [:json "readyForHotReload"])))
                                  (> (System/currentTimeMillis) pf-deadline))
                            r
                            (do (Thread/sleep 1000) (recur)))))]
          (when-not (and (= 200 (:status cc-resp))
                         (true? (get-in cc-resp [:json "valid"]))
                         (true? (get-in cc-resp [:json "canExitMaintenance"])))
            (throw (ex-info "Expand config/check failed." cc-resp)))
          (when-not (and (= 200 (:status pf-resp))
                         (true? (get-in pf-resp [:json "readyForHotReload"])))
            (throw (ex-info "Expand preflight failed." pf-resp)))

          ;; Phase 4: Exit Maintenance Mode & Hot-Reload (apply=true)
          (let [exit-resp (admin/exit-pool-maintenance! (assoc base-req :apply? true))
                outcome (admin/hot-reload-outcome (:json exit-resp))
                exited-at (util/relative-time-nanos)]
            (when-not (and (= 200 (:status exit-resp)) (:reloaded? outcome) (:zero-downtime? outcome)
                           (:maintenance-exited? outcome) (= [] (:failed-peers outcome)))
              (throw (ex-info "Zero-downtime expand hot-reload failed." {:resp exit-resp :outcome outcome})))
            (when-let [a (:active-pools-atom test)]
              (reset! a (long target-pools)))
            (c/on-nodes test new-nodes (fn [t n] (wait-ready! t n)))
            (let [pids-after (collect-node-pids! test existing-nodes)
                  pids-preserved? (and (= pids-before pids-after)
                                       (every? some? (vals pids-after)))]
              {:target-pools target-pools
               :maintenance-window [entered-at exited-at]
               :pids-before pids-before
               :pids-after pids-after
               :pids-preserved? pids-preserved?
               :config-drift-locked? drift-ok?
               :guards guards
               :outcome outcome}))))
      (finally
        (admin/close-http-client! http)))))

(defn hot-reload-decommission-remove-pool0!
  "Execute the 4-phase zero-downtime decommission removal workflow for Pool 0
  from a surviving coordinator node WITHOUT restarting surviving nodes, then
  physically stop retired Pool 0 daemons and verify surviving MainPIDs."
  [test]
  (let [per-pool (:nodes (get topo/topologies (:topology test)))
        all-nodes (active-cluster-nodes test)
        retiring-nodes (vec (take per-pool all-nodes))
        surviving-nodes (vec (drop per-pool all-nodes))
        surviving-pools (dec (active-pool-count test))
        surviving-volumes (topo/volumes-arg surviving-nodes (:topology test) (:s3-port test) surviving-pools)
        pids-before (collect-node-pids! test surviving-nodes)
        coord-ep (topo/endpoint-url (first surviving-nodes) (:s3-port test))
        http (admin/make-http-client 15000)
        base-req {:http http
                  :endpoint coord-ep
                  :access-key (:access-key test)
                  :secret-key (:secret-key test)}]
    (try
      ;; Phase 1: Enter Decommission Maintenance Mode first, then verify undrained removal guard
      (let [enter-resp (admin/enter-pool-maintenance!
                        (assoc base-req
                               :mode "decommission"
                               :reason "Jepsen zero-downtime pool 0 retirement"
                               :config-file-path env-config-file))]
        (when-not (and (= 200 (:status enter-resp)) (true? (get-in enter-resp [:json "active"])))
          (throw (ex-info "Failed to enter decommission maintenance mode." enter-resp)))

        (let [entered-at (util/relative-time-nanos)
              undrained-chk (admin/check-pool-config!
                             (assoc base-req
                                    :mode "decommission"
                                    :volumes-spec surviving-volumes))
              undrained-rejected? (and (= 200 (:status undrained-chk))
                                       (false? (get-in undrained-chk [:json "valid"])))]

          ;; Trigger real Pool 0 decommission drain and wait for completion
          (admin/start-pool-decommission! (assoc base-req :pool-id 0))
          (let [drain-deadline (+ (System/currentTimeMillis) (:decommission-timeout-ms test 240000))]
            (loop []
              (let [r (admin/admin-json-request!
                       (assoc base-req :method "GET" :path (str (:pool-decommission admin/paths) "?pool=0&by-id=true")))
                    info-doc (or (get-in r [:json "decommissionInfo"]) (:json r))]
                (cond
                  (and (= 200 (:status r)) (true? (get info-doc "complete")))
                  :drained
                  (and (= 200 (:status r)) (true? (get info-doc "failed")))
                  (throw (ex-info "Pool 0 decommission failed during drain." r))
                  (> (System/currentTimeMillis) drain-deadline)
                  (throw (ex-info "Timed out waiting for Pool 0 decommission drain." r))
                  :else (do (Thread/sleep 1000) (recur))))))

          ;; Phase 2: Stage surviving volumes on surviving nodes (NO restart!)
          (c/on-nodes test surviving-nodes
                      (fn [_t _n]
                        (c/su (write-env-config! surviving-volumes))))

          ;; Phase 3: Config check + live preflight
          (let [cc-resp (admin/check-pool-config! base-req)
                pf-resp (admin/preflight-pool-reload! base-req)]
            (when-not (and (= 200 (:status cc-resp))
                           (true? (get-in cc-resp [:json "valid"]))
                           (true? (get-in cc-resp [:json "canExitMaintenance"])))
              (throw (ex-info "Decommission config/check failed." cc-resp)))
            (when-not (and (= 200 (:status pf-resp))
                           (true? (get-in pf-resp [:json "readyForHotReload"])))
              (throw (ex-info "Decommission preflight failed." pf-resp)))

            ;; Phase 4: Zero-downtime hot-reload removal & stop retired Pool 0 daemons
            (let [exit-resp (admin/exit-pool-maintenance! (assoc base-req :apply? true))
                  outcome (admin/hot-reload-outcome (:json exit-resp))
                  exited-at (util/relative-time-nanos)]
              (when-not (and (= 200 (:status exit-resp)) (:reloaded? outcome) (:zero-downtime? outcome)
                             (:maintenance-exited? outcome) (= [] (:failed-peers outcome)))
                (throw (ex-info "Zero-downtime decommission hot-reload failed." {:resp exit-resp :outcome outcome})))
              (when-let [a (:active-pools-atom test)]
                (reset! a {:count surviving-pools :nodes surviving-nodes}))
              (c/on-nodes test retiring-nodes (fn [t n] (c/su (stop-node! t n))))
              (let [pids-after (collect-node-pids! test surviving-nodes)
                    pids-preserved? (and (= pids-before pids-after)
                                         (every? some? (vals pids-after)))]
                {:surviving-pools surviving-pools
                 :maintenance-window [entered-at exited-at]
                 :surviving-nodes surviving-nodes
                 :retiring-nodes retiring-nodes
                 :undrained-rejected? undrained-rejected?
                 :pids-before pids-before
                 :pids-after pids-after
                 :pids-preserved? pids-preserved?
                 :outcome outcome})))))
      (finally
        (admin/close-http-client! http)))))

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
        (wait-ready! test node)))

    (teardown! [_ test node]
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
