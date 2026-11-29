(ns rustfs.jepsen.nemesis
  "Fault-injection nemesis composition for RustFS Jepsen runs.

  Composes the selected packages from `jepsen.nemesis.combined`:
    - :partition    -> network splits (halves, majorities-ring, random node)
    - :kill         -> SIGKILL + restart of rustfs server processes
    - :pause        -> SIGSTOP / SIGCONT process stalls (GC/IO pause simulation)
    - :packet       -> tc netem packet delay, loss, reorder, and corruption
    - :drive        -> chmod 000 drive access denial + restoration
    - :slow-drive   -> kernel `dm-delay` gray-failure I/O latency on Linux block
                       devices (with cleanly guarded `tc netem` fallback)
    - :flakey-drive -> kernel `dm-flakey` intermittent `EIO` read/write error
                       injection on Linux loop/block devices with safe teardown
    - :clock        -> clock skew bumps (VM / bare-metal nodes only)"
  (:require [clojure.set :as set]
            [clojure.string :as str]
            [clojure.tools.logging :refer [info warn]]
            [jepsen.control :as c]
            [jepsen.generator :as gen]
            [jepsen.nemesis :as nemesis]
            [jepsen.nemesis.combined :as nc]
            [rustfs.jepsen.db :as rdb]
            [rustfs.jepsen.topology :as topo]))

(def supported-faults
  #{:partition :kill :pause :packet :drive :slow-drive :flakey-drive :clock})

(defn- restore-drives!
  [test faulted]
  (let [targets @faulted
        restored (atom [])
        failures (atom [])]
    (doseq [[[node dir :as target] mode] targets]
      (try
        (c/on-nodes test [node] (fn [_ _] (c/su (c/exec :chmod mode dir))))
        (swap! faulted dissoc target)
        (swap! restored conj target)
        (catch Throwable e
          (warn e "Failed to restore faulted drive" node dir "to mode" mode)
          (swap! failures conj {:node node :dir dir :mode mode :error e}))))
    (when-let [errs (seq @failures)]
      (throw (ex-info (str "Failed to restore " (count errs) " faulted drive(s).")
                      {:restored @restored
                       :failures (mapv #(dissoc % :error) errs)}
                      (:error (first errs)))))
    @restored))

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
          (let [node (rand-nth (:nodes test))
                drives (:drives-per-node (get topo/topologies (:topology test)))
                idx (inc (rand-int drives))
                dir (topo/data-dir idx)]
            (c/on-nodes test [node]
                        (fn [_ _]
                          (c/su
                           (let [mode (c/exec :stat :-c "%a" dir)]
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
;; Kernel Block-Device Gray-Failure Nemeses (:slow-drive & :flakey-drive)
;; ---------------------------------------------------------------------------

(defn- detect-dm-backing-source!
  "Inspect `dir` on the current SSH node as root. When `dmsetup` is installed,
  `dm-mod` / `mod-name` loads cleanly, and `dir` is mounted on a `/dev/...`
  block device (excluding already-wrapped `/dev/mapper/jepsen-*`), return the
  backing block device path; otherwise nil."
  [dir mod-name]
  (let [raw (str/trim
             (str
              (c/exec :bash :-c
                      (str "if command -v dmsetup >/dev/null 2>&1 && modprobe " mod-name " >/dev/null 2>&1; then "
                           "src=$(findmnt -n -o SOURCE " dir " 2>/dev/null || true); "
                           "case \"$src\" in /dev/mapper/jepsen-*) echo \"\" ;; /dev/*) echo \"$src\" ;; *) echo \"\" ;; esac; "
                           "else echo \"\"; fi"))))]
    (when-not (str/blank? raw)
      raw)))

(defn- restore-dm-targets!
  "Safely tear down active `dm-delay` or `dm-flakey` device-mapper mounts (or
  fallback `tc` qdiscs) recorded in `state-atom`, continuing across node errors."
  [test state-atom label]
  (let [entries @state-atom
        restored (atom [])
        failures (atom [])]
    (doseq [[[node dir :as target] {:keys [mechanism dm-name backing-dev]}] entries]
      (try
        (c/on-nodes test [node]
                    (fn [t n]
                      (c/su
                       (case mechanism
                         (:dm-delay :dm-flakey)
                         (do
                           (rdb/stop-node! t n)
                           (c/exec :bash :-c
                                   (str "if mountpoint -q " dir "; then umount -f " dir " || umount -l " dir "; fi; "
                                        "if dmsetup info " dm-name " >/dev/null 2>&1; then dmsetup remove --retry " dm-name "; fi; "
                                        "if ! mountpoint -q " dir "; then mount -o noatime " backing-dev " " dir "; fi; "
                                        "chown " rdb/daemon-user ":" rdb/daemon-user " " dir))
                           (rdb/start-node! t n))

                         :tc-fallback
                         (c/exec :bash :-c "tc qdisc del dev eth0 root >/dev/null 2>&1 || true")

                         nil))))
        (swap! state-atom dissoc target)
        (swap! restored conj target)
        (catch Throwable e
          (warn e "Failed to restore" label "target" node dir)
          (swap! failures conj {:node node :dir dir :mechanism mechanism :error e}))))
    (when-let [errs (seq @failures)]
      (throw (ex-info (str "Failed to restore " (count errs) " " label " target(s).")
                      {:restored @restored
                       :failures (mapv #(dissoc % :error) errs)}
                      (:error (first errs)))))
    @restored))

(defn slow-drive-nemesis
  "Injects gray-failure disk I/O latency via Linux `dm-delay` when `dmsetup` and
  a loop/block mountpoint exist on the target node, falling back cleanly to
  controlled `tc netem` node delay in unprivileged container environments."
  []
  (let [active (atom {})]
    (reify
      nemesis/Reflection
      (fs [_] #{:start-slow-drive :stop-slow-drive})

      nemesis/Nemesis
      (setup! [this _test] this)

      (invoke! [_ test op]
        (case (:f op)
          :start-slow-drive
          (let [node (rand-nth (:nodes test))
                drives (:drives-per-node (get topo/topologies (:topology test)))
                idx (inc (rand-int drives))
                dir (topo/data-dir idx)
                dm-name (str "jepsen-slow-d" idx)
                delay-ms (long (:slow-drive-ms test 150))
                outcome (atom nil)]
            (c/on-nodes test [node]
                        (fn [t n]
                          (c/su
                           (if-let [src (detect-dm-backing-source! dir "dm_delay")]
                             (do
                               (swap! active assoc [node dir]
                                      {:mechanism :dm-delay
                                       :dm-name dm-name
                                       :backing-dev src
                                       :dir dir})
                               (rdb/stop-node! t n)
                               (c/exec :bash :-c
                                       (str "set -e; umount " dir "; "
                                            "sectors=$(blockdev --getsz " src "); "
                                            "dmsetup create " dm-name " --table \"0 ${sectors} delay " src " 0 " delay-ms " " src " 0 " delay-ms "\"; "
                                            "mount -o noatime /dev/mapper/" dm-name " " dir "; "
                                            "chown " rdb/daemon-user ":" rdb/daemon-user " " dir))
                               (rdb/start-node! t n)
                               (reset! outcome {:node node :dir dir :mechanism :dm-delay :delay-ms delay-ms}))
                             (do
                               (swap! active assoc [node dir]
                                      {:mechanism :tc-fallback :dir dir})
                               (c/exec :bash :-c
                                       (str "tc qdisc replace dev eth0 root netem delay " delay-ms "ms 40ms >/dev/null 2>&1 || true"))
                               (reset! outcome {:node node :dir dir :mechanism :tc-fallback :delay-ms delay-ms}))))))
            (info "Activated slow-drive gray fault:" @outcome)
            (assoc op :value @outcome))

          :stop-slow-drive
          (let [restored (restore-dm-targets! test active "slow-drive")]
            (info "Restored slow-drive targets:" restored)
            (assoc op :value restored))))

      (teardown! [_ test]
        (restore-dm-targets! test active "slow-drive")))))

(defn slow-drive-package
  [{:keys [faults interval]}]
  (when (contains? faults :slow-drive)
    {:nemesis (slow-drive-nemesis)
     :generator (->> (cycle [{:type :info :f :start-slow-drive}
                             {:type :info :f :stop-slow-drive}])
                     (gen/stagger interval))
     :final-generator (gen/once {:type :info :f :stop-slow-drive})
     :perf #{{:name "slow-drive"
              :start #{:start-slow-drive}
              :stop #{:stop-slow-drive}
              :color "#F59E0B"}}}))

(defn flakey-drive-nemesis
  "Injects kernel block-layer `EIO` errors via `dm-flakey` (`error_writes`) on
  Linux VMs backed by loop/raw block devices, cleanly guarding non-VM container
  mounts and guaranteeing safe remount restoration in `teardown!`."
  []
  (let [active (atom {})]
    (reify
      nemesis/Reflection
      (fs [_] #{:start-flakey-drive :stop-flakey-drive})

      nemesis/Nemesis
      (setup! [this _test] this)

      (invoke! [_ test op]
        (case (:f op)
          :start-flakey-drive
          (let [node (rand-nth (:nodes test))
                drives (:drives-per-node (get topo/topologies (:topology test)))
                idx (inc (rand-int drives))
                dir (topo/data-dir idx)
                dm-name (str "jepsen-flakey-d" idx)
                up-sec (long (:flakey-up-sec test 2))
                down-sec (long (:flakey-down-sec test 3))
                outcome (atom nil)]
            (c/on-nodes test [node]
                        (fn [t n]
                          (c/su
                           (if-let [src (detect-dm-backing-source! dir "dm_flakey")]
                             (do
                               (swap! active assoc [node dir]
                                      {:mechanism :dm-flakey
                                       :dm-name dm-name
                                       :backing-dev src
                                       :dir dir})
                               (rdb/stop-node! t n)
                               (c/exec :bash :-c
                                       (str "set -e; umount " dir "; "
                                            "sectors=$(blockdev --getsz " src "); "
                                            "dmsetup create " dm-name " --table \"0 ${sectors} flakey " src " 0 " up-sec " " down-sec " 1 error_writes\"; "
                                            "mount -o noatime /dev/mapper/" dm-name " " dir "; "
                                            "chown " rdb/daemon-user ":" rdb/daemon-user " " dir))
                               (rdb/start-node! t n)
                               (reset! outcome {:node node :dir dir :mechanism :dm-flakey
                                                :up-sec up-sec :down-sec down-sec}))
                             (reset! outcome {:node node :dir dir :mechanism :skipped-no-block-device})))))
            (info "Activated flakey-drive fault:" @outcome)
            (assoc op :value @outcome))

          :stop-flakey-drive
          (let [restored (restore-dm-targets! test active "flakey-drive")]
            (info "Restored flakey-drive targets:" restored)
            (assoc op :value restored))))

      (teardown! [_ test]
        (restore-dm-targets! test active "flakey-drive")))))

(defn flakey-drive-package
  [{:keys [faults interval]}]
  (when (contains? faults :flakey-drive)
    {:nemesis (flakey-drive-nemesis)
     :generator (->> (cycle [{:type :info :f :start-flakey-drive}
                             {:type :info :f :stop-flakey-drive}])
                     (gen/stagger interval))
     :final-generator (gen/once {:type :info :f :stop-flakey-drive})
     :perf #{{:name "flakey-drive"
              :start #{:start-flakey-drive}
              :stop #{:stop-flakey-drive}
              :color "#EF4444"}}}))

(defn readiness-barrier-nemesis
  "Waits for every cluster node's S3 API to answer after all partitions/kills heal ([J-06])."
  []
  (reify
    nemesis/Reflection
    (fs [_] #{:wait-cluster-ready})

    nemesis/Nemesis
    (setup! [this _test] this)
    (invoke! [_ test op]
      (doseq [node (:nodes test)]
        (rdb/wait-ready! test node))
      (assoc op :value :all-nodes-ready))
    (teardown! [_ _test])))

(defn- wrap-halves-partition-nemesis
  "Wrap Jepsen's combined partition nemesis so `:halves` resolves to an explicit
  random-halves grudge map (Jepsen 0.3.16's `nc/grudge` does not implement a
  `:halves` branch directly)."
  [inner]
  (reify
    nemesis/Reflection
    (fs [_] (nemesis/fs inner))

    nemesis/Nemesis
    (setup! [_ test]
      (wrap-halves-partition-nemesis (nemesis/setup! inner test)))

    (invoke! [_ test op]
      (let [op' (if (and (= :start-partition (:f op))
                         (= :halves (:value op)))
                  (assoc op :value (nemesis/complete-grudge
                                    (nemesis/bisect (shuffle (:nodes test)))))
                  op)]
        (nemesis/invoke! inner test op')))

    (teardown! [_ test]
      (nemesis/teardown! inner test))))

(defn nemesis-config
  "Build the normalized nemesis package configuration map for `opts`."
  [opts]
  (let [faults (set (:faults opts))]
    {:db (:db opts)
     :faults faults
     :partition {:targets [:one :halves :majority :majorities-ring]}
     :kill {:targets [:one :minority]}
     :pause {:targets [:one]}
     :packet {:targets [:one]
              :behaviors [{:delay {:time :100ms :jitter :40ms}}
                          {:loss {:percent :15%}}
                          {:duplicate {:percent :5%}}
                          {:corrupt {:percent :1%}}
                          {:reorder {:percent :10%}}]}
     :clock {:targets [:one]}
     :interval (:nemesis-interval opts 12)}))

(defn build-nemesis-package
  "Compose only requested nemeses so disabled faults have no lifecycle hooks."
  [opts]
  (let [faults (set (:faults opts))
        unknown (set/difference faults supported-faults)
        config (nemesis-config opts)]
    (when (seq unknown)
      (throw (ex-info "Unknown RustFS nemesis faults." {:faults unknown})))
    (nc/compose-packages
     (cond-> []
       (:partition faults) (conj (update (nc/partition-package config)
                                         :nemesis wrap-halves-partition-nemesis))
       (:packet faults) (conj (nc/packet-package config))
       (:drive faults) (conj (drive-fault-package config))
       (:slow-drive faults) (conj (slow-drive-package config))
       (:flakey-drive faults) (conj (flakey-drive-package config))
       (:clock faults) (conj (nc/clock-package config))
       (some faults [:kill :pause]) (conj (nc/db-package config))))))
