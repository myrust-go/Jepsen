(ns rustfs.jepsen.nemesis
  "Fault-injection nemesis composition for RustFS Jepsen runs.

  Composes standard packages from `jepsen.nemesis.combined`:
    - :partition            -> symmetric network splits (halves, majorities-ring, random node)
    - :kill                 -> SIGKILL + restart of rustfs server processes
    - :pause                -> SIGSTOP / SIGCONT process stalls (GC/IO pause simulation)
    - :packet               -> tc netem delay, loss, reorder, duplicate, and corruption
    - :clock                -> clock skew bumps (VM / bare-metal nodes only)

  Plus 8 RustFS-specific storage & network chaos nemeses:
    - :drive                -> deny drive traversal (`chmod 0000`) and restore original mode
    - :drive-ro             -> read-only drive (`chmod 0555`) inducing write-asymmetry & stale reads
    - :slow-disk            -> HDD / gray-failure single-drive throttle (`cgroup v2 io.max` or direct-IO queue saturation)
    - :bitrot               -> silent on-disk shard bit-flip, 1-byte tail truncation, & xl.meta corruption
    - :disk-full            -> bounded ENOSPC balloon exhaustion on a single drive + cleanup
    - :crash-all            -> simultaneous full-cluster SIGKILL power-loss simulation + restart
    - :asymmetric-partition -> one-way TCP drops & non-transitive bridge partitions on S3/RPC port
    - :clock-jump           -> large forward wall-clock jump (+45d default, VMs only) targeting WORM & ILM compliance"
  (:require [clojure.set :as set]
            [clojure.string :as str]
            [clojure.tools.logging :refer [info warn]]
            [jepsen.control :as c]
            [jepsen.db :as db]
            [jepsen.generator :as gen]
            [jepsen.nemesis :as nemesis]
            [jepsen.nemesis.combined :as nc]
            [rustfs.jepsen.admin :as admin]
            [rustfs.jepsen.db :as rdb]
            [rustfs.jepsen.topology :as topo]))

(def supported-faults
  #{:partition
    :kill
    :pause
    :packet
    :drive
    :drive-ro
    :slow-disk
    :bitrot
    :disk-full
    :crash-all
    :asymmetric-partition
    :clock
    :clock-jump})

(def ^:private asym-chain "JEPSEN_ASYM")
(def ^:private enospc-balloon-name ".jepsen-enospc-balloon")
(def ^:private slow-disk-load-name ".jepsen-slow-disk-load")
(def ^:private slow-disk-pid-name ".jepsen-slow-disk.pid")
(def ^:private slow-disk-cgroup "/sys/fs/cgroup/rustfs-jepsen-slow")

(defn- target-active-nodes
  [test]
  (let [active (rdb/active-cluster-nodes test)]
    (if (seq active) active (vec (:nodes test)))))

;; ---------------------------------------------------------------------------
;; 1. Drive Access-Denied Fault (`:drive` -> chmod 0000)
;; ---------------------------------------------------------------------------

(defn- restore-drives!
  [test faulted]
  (let [targets @faulted]
    (doseq [[[node dir :as target] mode] targets]
      (c/on-nodes test [node] (fn [_ _] (c/su (c/exec :chmod mode dir))))
      (swap! faulted dissoc target))
    (vec (keys targets))))

(defn drive-fault-nemesis
  "Denies the RustFS service user access to one drive directory."
  []
  (let [faulted (atom {})]
    (reify
      nemesis/Reflection
      (fs [_] #{:fail-drive :restore-drive})

      nemesis/Nemesis
      (setup! [this _test] this)

      (invoke! [_ test op]
        (case (:f op)
          :fail-drive
          (let [node (rand-nth (target-active-nodes test))
                drives (:drives-per-node (get topo/topologies (:topology test)))
                idx (inc (rand-int drives))
                dir (topo/data-dir idx)]
            (c/on-nodes test [node]
                        (fn [_ _]
                          (c/su
                           (let [mode (str/trim (str (c/exec :stat :-c "%a" dir)))]
                             ;; Track the original mode even if chmod succeeds
                             ;; remotely and its SSH response is lost.
                             (swap! faulted update [node dir] #(or % mode))
                             (c/exec :chmod "0000" dir)))
                          (c/sudo rdb/daemon-user (c/exec :test :! :-x dir))))
            (info "Faulted drive" node dir)
            (assoc op :value {:node node :dir dir}))

          :restore-drive
          (let [targets (restore-drives! test faulted)]
            (info "Restored faulted drives" targets)
            (assoc op :value targets))))

      (teardown! [_ test]
        (restore-drives! test faulted)))))

(defn drive-fault-package
  [{:keys [faults interval]}]
  (when (contains? faults :drive)
    {:nemesis (drive-fault-nemesis)
     :generator (->> (cycle [{:type :info :f :fail-drive}
                             {:type :info :f :restore-drive}])
                     (gen/stagger interval))
     :final-generator (gen/once {:type :info :f :restore-drive})
     :perf #{{:name "drive"
              :start #{:fail-drive}
              :stop #{:restore-drive}
              :color "#D97706"}}}))

;; ---------------------------------------------------------------------------
;; 2. Read-Only Drive / Write-Asymmetry Fault (`:drive-ro` -> chmod 0555)
;; ---------------------------------------------------------------------------

(defn readonly-drive-fault-nemesis
  "Switches one drive directory to read-only (`0555`) so RustFS continues reading
  potentially stale shards from that drive while all writes fail with EACCES."
  []
  (let [faulted (atom {})]
    (reify
      nemesis/Reflection
      (fs [_] #{:readonly-drive :restore-readonly-drive})

      nemesis/Nemesis
      (setup! [this _test] this)

      (invoke! [_ test op]
        (case (:f op)
          :readonly-drive
          (let [node (rand-nth (target-active-nodes test))
                drives (:drives-per-node (get topo/topologies (:topology test)))
                idx (inc (rand-int drives))
                dir (topo/data-dir idx)]
            (c/on-nodes test [node]
                        (fn [_ _]
                          (c/su
                           (let [mode (str/trim (str (c/exec :stat :-c "%a" dir)))]
                             (swap! faulted update [node dir] #(or % mode))
                             (c/exec :chmod "0555" dir)))
                          (c/sudo rdb/daemon-user (c/exec :test :-x dir))
                          (c/sudo rdb/daemon-user (c/exec :test :! :-w dir))))
            (info "Set drive read-only" node dir)
            (assoc op :value {:node node :dir dir}))

          :restore-readonly-drive
          (let [targets (restore-drives! test faulted)]
            (info "Restored read-only drives" targets)
            (assoc op :value targets))))

      (teardown! [_ test]
        (restore-drives! test faulted)))))

(defn readonly-drive-fault-package
  [{:keys [faults interval]}]
  (when (contains? faults :drive-ro)
    {:nemesis (readonly-drive-fault-nemesis)
     :generator (->> (cycle [{:type :info :f :readonly-drive}
                             {:type :info :f :restore-readonly-drive}])
                     (gen/stagger interval))
     :final-generator (gen/once {:type :info :f :restore-readonly-drive})
     :perf #{{:name "drive-ro"
              :start #{:readonly-drive}
              :stop #{:restore-readonly-drive}
              :color "#B45309"}}}))

;; ---------------------------------------------------------------------------
;; 3. Silent On-Disk Bitrot, Tail Truncation & xl.meta Corruption (`:bitrot`)
;; ---------------------------------------------------------------------------

(defn inject-bitrot-on-node!
  "Corrupt up to 2 object shard files (`part.*`) and 1 `xl.meta` inside `bucket`
  on a single drive of `node` (never touching `.rustfs.sys` or `format.json`).
  Returns `{:node :dir :part-flipped :part-truncated :xl-meta-corrupted :injected?}`."
  [test node drive-idx bucket]
  (let [dir (str (topo/data-dir drive-idx) "/" bucket)
        script (str "set -e; "
                    "if [ ! -d \"" dir "\" ]; then echo '0 0 0'; exit 0; fi; "
                    "parts=($(find \"" dir "\" -type f -name 'part.*' 2>/dev/null | sort | head -n 2)); "
                    "metas=($(find \"" dir "\" -type f -name 'xl.meta' 2>/dev/null | sort | head -n 1)); "
                    "pf=0; pt=0; mc=0; "
                    "if [ ${#parts[@]} -ge 1 ]; then "
                    "  printf '\\xff' | dd of=\"${parts[0]}\" bs=1 count=1 conv=notrunc status=none; pf=1; "
                    "fi; "
                    "if [ ${#parts[@]} -ge 2 ]; then "
                    "  sz=$(stat -c '%s' \"${parts[1]}\"); "
                    "  if [ \"$sz\" -gt 1 ]; then truncate -s $((sz - 1)) \"${parts[1]}\"; pt=1; fi; "
                    "fi; "
                    "if [ ${#metas[@]} -ge 1 ]; then "
                    "  msz=$(stat -c '%s' \"${metas[0]}\"); "
                    "  if [ \"$msz\" -gt 8 ]; then "
                    "    printf '\\xde\\xad\\xbe\\xef' | dd of=\"${metas[0]}\" bs=1 seek=$((msz / 2)) count=4 conv=notrunc status=none; mc=1; "
                    "  fi; "
                    "fi; "
                    "echo \"$pf $pt $mc\"")
        res (c/on-nodes test [node]
                        (fn [_ _]
                          (c/su (c/exec :bash :-c script))))
        raw (str/trim (str (get res node "0 0 0")))
        [pf pt mc] (mapv #(try (Long/parseLong %) (catch Throwable _ 0))
                         (str/split raw #"\s+"))]
    {:node node
     :dir dir
     :part-flipped (or pf 0)
     :part-truncated (or pt 0)
     :xl-meta-corrupted (or mc 0)
     :injected? (pos? (+ (or pf 0) (or pt 0) (or mc 0)))}))

(defn trigger-deep-heal!
  "Trigger RustFS deep bitrot heal (`POST /rustfs/admin/v3/heal/{bucket}`, `scanMode: 2`)."
  [test]
  (let [node (first (target-active-nodes test))
        endpoint (topo/endpoint-url node (:s3-port test 9000))
        http (admin/make-http-client (:request-timeout-ms test 10000))]
    (try
      (let [resp (admin/trigger-bucket-heal! {:http http
                                              :endpoint endpoint
                                              :bucket (:bucket test "jepsen")
                                              :scan-mode 2
                                              :recursive? true
                                              :access-key (:access-key test)
                                              :secret-key (:secret-key test)
                                              :timeout-ms 30000})]
        {:node node :status (:status resp) :healed? (<= 200 (:status resp) 299)})
      (catch Throwable e
        {:node node :status 0 :healed? false :error (.getMessage e)})
      (finally
        (admin/close-http-client! http)))))

(defn bitrot-fault-nemesis
  "Injects bounded on-disk bit-flips, 1-byte tail truncation, and `xl.meta`
  corruption on one drive (within EC parity tolerance), then triggers deep heal."
  []
  (reify
    nemesis/Reflection
    (fs [_] #{:corrupt-shard :heal-bitrot})

    nemesis/Nemesis
    (setup! [this _test] this)

    (invoke! [_ test op]
      (case (:f op)
        :corrupt-shard
        (let [node (rand-nth (target-active-nodes test))
              drives (:drives-per-node (get topo/topologies (:topology test)))
              idx (inc (rand-int drives))
              result (inject-bitrot-on-node! test node idx (:bucket test "jepsen"))]
          (info "Bitrot injection result" result)
          (assoc op :value result))

        :heal-bitrot
        (let [result (trigger-deep-heal! test)]
          (info "Triggered deep bitrot heal" result)
          (assoc op :value result))))

    (teardown! [_ _test])))

(defn bitrot-fault-package
  [{:keys [faults interval]}]
  (when (contains? faults :bitrot)
    {:nemesis (bitrot-fault-nemesis)
     :generator (->> (cycle [{:type :info :f :corrupt-shard}
                             {:type :info :f :heal-bitrot}])
                     (gen/stagger interval))
     :final-generator (gen/once {:type :info :f :heal-bitrot})
     :perf #{{:name "bitrot"
              :start #{:corrupt-shard}
              :stop #{:heal-bitrot}
              :color "#DC2626"}}}))

;; ---------------------------------------------------------------------------
;; 4. Bounded Disk-Full (`:disk-full` / ENOSPC) Nemesis
;; ---------------------------------------------------------------------------

(defn- clear-balloons!
  [test balloons]
  (let [targets @balloons]
    (doseq [[node path :as target] targets]
      (c/on-nodes test [node] (fn [_ _] (c/su (c/exec :rm :-f path))))
      (swap! balloons disj target))
    (vec targets)))

(defn disk-full-fault-nemesis
  "Exhausts free space on a single dedicated drive mount (or up to `--enospc-max-mb`)
  with a removable balloon file to exercise RustFS `DiskError::DiskFull` and
  ENOSPC `DeleteObject` recovery (`#9461`), then reclaims space cleanly."
  []
  (let [balloons (atom #{})]
    (reify
      nemesis/Reflection
      (fs [_] #{:fill-disk :clear-disk-full})

      nemesis/Nemesis
      (setup! [this _test] this)

      (invoke! [_ test op]
        (case (:f op)
          :fill-disk
          (let [node (rand-nth (target-active-nodes test))
                drives (:drives-per-node (get topo/topologies (:topology test)))
                idx (inc (rand-int drives))
                dir (topo/data-dir idx)
                balloon (str dir "/" enospc-balloon-name)
                max-mb (long (:enospc-max-mb test 6144))
                ;; Safety: only fill to true ENOSPC when the drive is a dedicated
                ;; mount (st_dev != '/') or its free space is <= max-mb so we never
                ;; exhaust a shared host root filesystem.
                script (str "set -e; "
                            "root_dev=$(stat -c '%d' /); "
                            "dir_dev=$(stat -c '%d' \"" dir "\"); "
                            "avail_kb=$(df -Pk \"" dir "\" | awk 'NR==2 {print $4}'); "
                            "max_kb=" (* max-mb 1024) "; "
                            "if [ \"$dir_dev\" = \"$root_dev\" ] && [ \"$avail_kb\" -gt \"$max_kb\" ]; then "
                            "  echo \"skipped-shared-root $avail_kb\"; exit 0; "
                            "fi; "
                            "fill_kb=$avail_kb; "
                            "if [ \"$fill_kb\" -gt \"$max_kb\" ]; then fill_kb=$max_kb; fi; "
                            "(fallocate -l $((fill_kb * 1024)) \"" balloon "\" 2>/dev/null "
                            " || dd if=/dev/zero of=\"" balloon "\" bs=1M count=$(( (fill_kb / 1024) + 2 )) status=none 2>/dev/null "
                            " || true); "
                            "echo \"filled $fill_kb\"")]
            (swap! balloons conj [node balloon])
            (let [res (c/on-nodes test [node] (fn [_ _] (c/su (c/exec :bash :-c script))))
                  out (str/trim (str (get res node "")))]
              (info "Disk-full fault result" node dir out)
              (assoc op :value {:node node :dir dir :balloon balloon :status out})))

          :clear-disk-full
          (let [cleared (clear-balloons! test balloons)]
            (info "Cleared disk-full balloons" cleared)
            (assoc op :value cleared))))

      (teardown! [_ test]
        (clear-balloons! test balloons)))))

(defn disk-full-fault-package
  [{:keys [faults interval]}]
  (when (contains? faults :disk-full)
    {:nemesis (disk-full-fault-nemesis)
     :generator (->> (cycle [{:type :info :f :fill-disk}
                             {:type :info :f :clear-disk-full}])
                     (gen/stagger interval))
     :final-generator (gen/once {:type :info :f :clear-disk-full})
     :perf #{{:name "disk-full"
              :start #{:fill-disk}
              :stop #{:clear-disk-full}
              :color "#7C3AED"}}}))

;; ---------------------------------------------------------------------------
;; 5. Simultaneous Full-Cluster Crash / Power-Loss Nemesis (`:crash-all`)
;; ---------------------------------------------------------------------------

(defn crash-all-nemesis
  "Simultaneously SIGKILLs every active RustFS node in parallel to simulate total
  datacenter power loss, then restarts all active nodes to test fsync durability
  barriers, atomic `xl.meta` recovery, and post-reboot distributed lock recovery."
  []
  (reify
    nemesis/Reflection
    (fs [_] #{:crash-all :restart-all})

    nemesis/Nemesis
    (setup! [this _test] this)

    (invoke! [_ test op]
      (let [nodes (target-active-nodes test)]
        (case (:f op)
          :crash-all
          (let [res (c/on-nodes test nodes (fn [t n] (db/kill! (:db t) t n)))]
            (info "Simultaneously killed all active nodes" nodes)
            (assoc op :value res))

          :restart-all
          (let [res (c/on-nodes test nodes (fn [t n] (db/start! (:db t) t n)))]
            (info "Restarted all active nodes after power loss" nodes)
            (assoc op :value res)))))

    (teardown! [_ test]
      (try
        (let [nodes (target-active-nodes test)]
          (c/on-nodes test nodes (fn [t n] (db/start! (:db t) t n))))
        (catch Throwable e
          (warn e "Best-effort restart during crash-all teardown failed"))))))

(defn crash-all-package
  [{:keys [faults interval]}]
  (when (contains? faults :crash-all)
    {:nemesis (crash-all-nemesis)
     :generator (->> (cycle [{:type :info :f :crash-all}
                             {:type :info :f :restart-all}])
                     (gen/stagger interval))
     :final-generator (gen/once {:type :info :f :restart-all})
     :perf #{{:name "crash-all"
              :start #{:crash-all}
              :stop #{:restart-all}
              :color "#991B1B"}}}))

;; ---------------------------------------------------------------------------
;; 6. Asymmetric One-Way & Non-Transitive Bridge Partition (`:asymmetric-partition`)
;; ---------------------------------------------------------------------------

(defn- clear-asymmetric-rules!
  [test touched-nodes]
  (let [nodes (vec @touched-nodes)]
    (when (seq nodes)
      (c/on-nodes test nodes
                  (fn [_ _]
                    (c/su
                     (c/exec :bash :-c
                             (str "iptables -D INPUT -j " asym-chain " 2>/dev/null || true; "
                                  "iptables -F " asym-chain " 2>/dev/null || true; "
                                  "iptables -X " asym-chain " 2>/dev/null || true")))))
      (reset! touched-nodes #{}))
    nodes))

(defn asymmetric-partition-plan
  "Compute an asymmetric iptables drop plan over `nodes`:
    - `:one-way`: drop traffic from `src` -> `dst` on `port` only (`dst` -> `src` stays open)
    - `:bridge`:  cut `first` <-> `last` on `port` while intermediate bridge node(s) talk to both."
  [nodes mode port]
  (let [ns (vec nodes)]
    (when (>= (count ns) 2)
      (case mode
        :one-way
        {:mode :one-way
         :drops [{:on (second ns) :from (first ns) :port port}]}

        :bridge
        (if (>= (count ns) 3)
          {:mode :bridge
           :bridge (second ns)
           :drops [{:on (first ns) :from (last ns) :port port}
                   {:on (last ns) :from (first ns) :port port}]}
          {:mode :one-way
           :drops [{:on (second ns) :from (first ns) :port port}]})))))

(defn asymmetric-partition-nemesis
  "Injects one-way TCP drops and non-transitive bridge partitions on the RustFS
  S3/RPC port using a dedicated `JEPSEN_ASYM` iptables chain (never touching SSH)."
  []
  (let [touched (atom #{})
        toggle (atom 0)]
    (reify
      nemesis/Reflection
      (fs [_] #{:start-asymmetric-partition :stop-asymmetric-partition})

      nemesis/Nemesis
      (setup! [this _test] this)

      (invoke! [_ test op]
        (case (:f op)
          :start-asymmetric-partition
          (let [nodes (shuffle (target-active-nodes test))
                mode (if (even? (swap! toggle inc)) :one-way :bridge)
                port (:s3-port test 9000)
                plan (asymmetric-partition-plan nodes mode port)]
            (clear-asymmetric-rules! test touched)
            (doseq [{:keys [on from]} (:drops plan)]
              (swap! touched conj on)
              (c/on-nodes test [on]
                          (fn [_ _]
                            (c/su
                             (c/exec :bash :-c
                                     (str "iptables -N " asym-chain " 2>/dev/null || true; "
                                          "iptables -C INPUT -j " asym-chain " 2>/dev/null || iptables -I INPUT 1 -j " asym-chain "; "
                                          "iptables -A " asym-chain " -s " (topo/node-name from)
                                          " -p tcp --dport " port " -j DROP"))))))
            (info "Applied asymmetric partition" plan)
            (assoc op :value plan))

          :stop-asymmetric-partition
          (let [healed (clear-asymmetric-rules! test touched)]
            (info "Cleared asymmetric partition on nodes" healed)
            (assoc op :value healed))))

      (teardown! [_ test]
        (clear-asymmetric-rules! test touched)))))

(defn asymmetric-partition-package
  [{:keys [faults interval]}]
  (when (contains? faults :asymmetric-partition)
    {:nemesis (asymmetric-partition-nemesis)
     :generator (->> (cycle [{:type :info :f :start-asymmetric-partition}
                             {:type :info :f :stop-asymmetric-partition}])
                     (gen/stagger interval))
     :final-generator (gen/once {:type :info :f :stop-asymmetric-partition})
     :perf #{{:name "asym-partition"
              :start #{:start-asymmetric-partition}
              :stop #{:stop-asymmetric-partition}
              :color "#0891B2"}}}))

;; ---------------------------------------------------------------------------
;; 7. HDD Slow-Disk / Gray-Failure Fault (`:slow-disk`)
;; ---------------------------------------------------------------------------

(defn- clear-slow-disks!
  [test active]
  (let [entries @active]
    (doseq [[target info-map] entries]
      (let [[node dir] target
            maj-min (:maj-min info-map)
            script (str "set -e; "
                        (when (and maj-min (not (str/blank? maj-min)))
                          (str "if [ -w \"" slow-disk-cgroup "/io.max\" ]; then "
                               "  echo \"" maj-min " rbps=max wbps=max riops=max wiops=max\" > \"" slow-disk-cgroup "/io.max\" 2>/dev/null || true; "
                               "fi; "))
                        "if [ -f \"" dir "/" slow-disk-pid-name "\" ]; then "
                        "  kill -9 $(cat \"" dir "/" slow-disk-pid-name "\") 2>/dev/null || true; "
                        "  rm -f \"" dir "/" slow-disk-pid-name "\"; "
                        "fi; "
                        "rm -f \"" dir "/" slow-disk-load-name "\"")]
        (c/on-nodes test [node] (fn [_ _] (c/su (c/exec :bash :-c script)))))
      (swap! active dissoc target))
    (vec (keys entries))))

(defn slow-disk-fault-nemesis
  "Simulates a degraded/sub-healthy HDD (gray failure) on a single drive without
  taking the drive offline:
    1. Prefers Linux cgroup v2 `io.max` throttling on the drive's block device
       (`MAJ:MIN`) so ONLY the targeted drive drops to HDD throughput/IOPS while
       sibling drives on the same node stay at full speed.
    2. Falls back cleanly to bounded direct-I/O + fsync queue saturation inside
       the target drive directory when cgroup v2 `io` controller is unavailable."
  []
  (let [active (atom {})]
    (reify
      nemesis/Reflection
      (fs [_] #{:slow-disk :restore-slow-disk})

      nemesis/Nemesis
      (setup! [this _test] this)

      (invoke! [_ test op]
        (case (:f op)
          :slow-disk
          (let [node (rand-nth (target-active-nodes test))
                drives (:drives-per-node (get topo/topologies (:topology test)))
                idx (inc (rand-int drives))
                dir (topo/data-dir idx)
                mbps (max 1 (long (:slow-disk-mbps test 4)))
                iops (max 5 (long (:slow-disk-iops test 40)))
                rbps (* mbps 1024 1024)
                wbps (max 1048576 (quot rbps 2))
                wiops (max 5 (quot iops 2))
                script (str "set -e; "
                            "src=$(findmnt -no SOURCE --target \"" dir "\" 2>/dev/null || true); "
                            "mm=$( [ -n \"$src\" ] && lsblk -no MAJ:MIN \"$src\" 2>/dev/null | head -n 1 || true ); "
                            "if [ -n \"$mm\" ] && [ -f /sys/fs/cgroup/cgroup.controllers ] && grep -qw io /sys/fs/cgroup/cgroup.controllers; then "
                            "  echo '+io' > /sys/fs/cgroup/cgroup.subtree_control 2>/dev/null || true; "
                            "  mkdir -p \"" slow-disk-cgroup "\" 2>/dev/null || true; "
                            "  if [ -w \"" slow-disk-cgroup "/io.max\" ] && [ -f \"" rdb/pid-file "\" ]; then "
                            "    pid=$(cat \"" rdb/pid-file "\" 2>/dev/null || true); "
                            "    if [ -n \"$pid\" ]; then echo \"$pid\" > \"" slow-disk-cgroup "/cgroup.procs\" 2>/dev/null || true; fi; "
                            "    echo \"$mm rbps=" rbps " wbps=" wbps " riops=" iops " wiops=" wiops "\" > \"" slow-disk-cgroup "/io.max\" 2>/dev/null && "
                            "      { echo \"cgroup-v2 $mm\"; exit 0; }; "
                            "  fi; "
                            "fi; "
                            ;; Fallback: bounded direct-IO + fsync loop saturating only this drive
                            "nohup bash -c 'while true; do dd if=/dev/zero of=\"" dir "/" slow-disk-load-name "\" bs=64k count=64 conv=fdatasync status=none 2>/dev/null || sleep 0.2; done' >/dev/null 2>&1 & "
                            "echo $! > \"" dir "/" slow-disk-pid-name "\"; "
                            "echo \"io-stress none\"")
                res (c/on-nodes test [node] (fn [_ _] (c/su (c/exec :bash :-c script))))
                raw (str/trim (str (get res node "io-stress none")))
                [mode mm] (str/split raw #"\s+" 2)
                maj-min (when (and mm (not= "none" mm)) mm)
                rec {:node node :dir dir :mode mode :maj-min maj-min
                     :rbps rbps :wbps wbps :riops iops :wiops wiops}]
            (swap! active assoc [node dir] rec)
            (info "Injected HDD slow-disk gray failure" rec)
            (assoc op :value rec))

          :restore-slow-disk
          (let [restored (clear-slow-disks! test active)]
            (info "Restored slow-disk drives" restored)
            (assoc op :value restored))))

      (teardown! [_ test]
        (clear-slow-disks! test active)))))

(defn slow-disk-fault-package
  [{:keys [faults interval]}]
  (when (contains? faults :slow-disk)
    {:nemesis (slow-disk-fault-nemesis)
     :generator (->> (cycle [{:type :info :f :slow-disk}
                             {:type :info :f :restore-slow-disk}])
                     (gen/stagger interval))
     :final-generator (gen/once {:type :info :f :restore-slow-disk})
     :perf #{{:name "slow-disk"
              :start #{:slow-disk}
              :stop #{:restore-slow-disk}
              :color "#EA580C"}}}))

;; ---------------------------------------------------------------------------
;; 8. Compliance Clock-Jump Attack Nemesis (`:clock-jump`, Independent VMs Only)
;; ---------------------------------------------------------------------------

(defn- restore-clock-jumps!
  [test jumped]
  (let [entries @jumped]
    (doseq [[node days] entries]
      (c/on-nodes test [node]
                  (fn [_ _]
                    (c/su
                     (c/exec :bash :-c
                             (str "date -s \"-" days " days\" >/dev/null 2>&1 || true; "
                                  "(command -v chronyc >/dev/null && chronyc -a makestep >/dev/null 2>&1) || true")))))
      (swap! jumped dissoc node))
    (vec (keys entries))))

(defn clock-jump-nemesis
  "Jumps a single independent VM node's wall clock forward by `--clock-jump-days`
  (default 45 days, exceeding 30-day WORM COMPLIANCE retention and ILM expiry
  windows) and restores the clock afterward. Only enable on independent VMs."
  []
  (let [jumped (atom {})]
    (reify
      nemesis/Reflection
      (fs [_] #{:jump-clock :restore-clock-jump})

      nemesis/Nemesis
      (setup! [this _test] this)

      (invoke! [_ test op]
        (case (:f op)
          :jump-clock
          (let [node (rand-nth (target-active-nodes test))
                days (max 1 (long (:clock-jump-days test 45)))]
            (when-not (contains? @jumped node)
              (swap! jumped assoc node days)
              (c/on-nodes test [node]
                          (fn [_ _]
                            (c/su (c/exec :date :-s (str "+" days " days"))))))
            (info "Jumped wall clock forward on" node "by +" days "days")
            (assoc op :value {:node node :days days}))

          :restore-clock-jump
          (let [restored (restore-clock-jumps! test jumped)]
            (info "Restored jumped clocks on" restored)
            (assoc op :value restored))))

      (teardown! [_ test]
        (restore-clock-jumps! test jumped)))))

(defn clock-jump-package
  [{:keys [faults interval]}]
  (when (contains? faults :clock-jump)
    {:nemesis (clock-jump-nemesis)
     :generator (->> (cycle [{:type :info :f :jump-clock}
                             {:type :info :f :restore-clock-jump}])
                     (gen/stagger interval))
     :final-generator (gen/once {:type :info :f :restore-clock-jump})
     :perf #{{:name "clock-jump"
              :start #{:jump-clock}
              :stop #{:restore-clock-jump}
              :color "#BE185D"}}}))

;; ---------------------------------------------------------------------------
;; Post-Heal Readiness Barrier & Package Composition
;; ---------------------------------------------------------------------------

(defn readiness-barrier-nemesis
  "Waits for every active cluster node's S3 API to answer after all faults heal ([J-06])."
  []
  (reify
    nemesis/Reflection
    (fs [_] #{:wait-cluster-ready})

    nemesis/Nemesis
    (setup! [this _test] this)
    (invoke! [_ test op]
      (doseq [node (target-active-nodes test)]
        (rdb/wait-ready! test node))
      (assoc op :value :all-nodes-ready))
    (teardown! [_ _test])))

(defn build-nemesis-package
  "Compose only requested nemeses so disabled faults have no lifecycle hooks."
  [opts]
  (let [faults (set (:faults opts))
        unknown (set/difference faults supported-faults)
        kill-targets (vec (or (:kill-targets opts) [:one]))
        config {:db (:db opts)
                :faults faults
                :partition {:targets [:one :majority :majorities-ring]}
                :kill {:targets kill-targets}
                :pause {:targets [:one]}
                :packet {:targets [:one]
                         :behaviors [{:delay {:time :100ms :jitter :40ms}}
                                     {:loss {:percent :15%}}
                                     {:delay {:time :50ms :jitter :20ms}
                                      :reorder {:percent :20% :correlation :50%}}
                                     {:duplicate {:percent :5%}}
                                     {:corrupt {:percent :2%}}]}
                :clock {:targets [:one]}
                :interval (:nemesis-interval opts 12)}]
    (when (seq unknown)
      (throw (ex-info "Unknown RustFS nemesis faults." {:faults unknown})))
    (nc/compose-packages
     (cond-> []
       (:partition faults) (conj (nc/partition-package config))
       (:packet faults) (conj (nc/packet-package config))
       (:drive faults) (conj (drive-fault-package config))
       (:drive-ro faults) (conj (readonly-drive-fault-package config))
       (:slow-disk faults) (conj (slow-disk-fault-package config))
       (:bitrot faults) (conj (bitrot-fault-package config))
       (:disk-full faults) (conj (disk-full-fault-package config))
       (:crash-all faults) (conj (crash-all-package config))
       (:asymmetric-partition faults) (conj (asymmetric-partition-package config))
       (:clock faults) (conj (nc/clock-package config))
       (:clock-jump faults) (conj (clock-jump-package config))
       (some faults [:kill :pause]) (conj (nc/db-package config))))))
