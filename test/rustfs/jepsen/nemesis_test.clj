(ns rustfs.jepsen.nemesis-test
  (:require [clojure.test :refer [deftest is testing]]
            [jepsen.control :as c]
            [jepsen.control.util :as cu]
            [jepsen.db :as db]
            [jepsen.generator :as gen]
            [jepsen.generator.test :as gtest]
            [jepsen.nemesis :as nemesis]
            [rustfs.jepsen.core :as core]
            [rustfs.jepsen.db :as rdb]
            [rustfs.jepsen.nemesis :as rnem]
            [rustfs.jepsen.workloads :as workloads]))

(deftest only-requested-faults-are-installed
  (let [opts {:db (rdb/db) :nodes ["n1" "n2" "n3"]}]
    (testing "none has no nemesis operations or cleanup"
      (let [pkg (rnem/build-nemesis-package (assoc opts :faults #{}))]
        (is (= #{} (nemesis/fs (:nemesis pkg))))
        (is (nil? (:generator pkg)))
        (is (nil? (:final-generator pkg)))))
    (testing "only enabled nemeses get composed"
      (let [pkg (rnem/build-nemesis-package (assoc opts :faults #{:drive :partition :packet}))]
        (is (= #{:fail-drive :restore-drive :start-partition :stop-partition
                 :start-packet :stop-packet}
               (set (nemesis/fs (:nemesis pkg)))))))
    (testing "misspelled faults are rejected"
      (is (thrown-with-msg? clojure.lang.ExceptionInfo #"Unknown RustFS nemesis faults"
                            (rnem/build-nemesis-package (assoc opts :faults #{:partiton})))))))

(deftest readiness-barrier-dispatches-with-each-single-fault
  (let [opts {:workload :register :topology :3x2 :host-template "n%d" :pools 1
              :nodes ["n1" "n2" "n3"] :rate 10 :time-limit 1}]
    (doseq [fault (sort rnem/supported-faults)]
      (testing (name fault)
        (let [nodes (atom [])
              test (core/rustfs-test (assoc opts :faults #{fault}))]
          (with-redefs [rdb/wait-ready! (fn [_ node] (swap! nodes conj node))]
            (is (= :all-nodes-ready (:value (nemesis/invoke! (:nemesis test) test {:f :wait-cluster-ready}))))
            (is (= (:nodes test) @nodes))))))))

(deftest in-fault-restart-does-not-wait-for-quorum
  (let [started (atom [])]
    (with-redefs [rdb/start-node! (fn [_ node] (swap! started conj node))
                  rdb/wait-ready! (fn [& _] (throw (ex-info "active partition has quorum blocked" {})))]
      (is (= :started (db/start! (rdb/db) {} "n2")))
      (is (= ["n2"] @started)))))

(deftest a-late-fault-does-not-end-the-client-window-early
  (let [opts {:workload :register :topology :3x2 :host-template "n%d" :pools 1
              :nodes ["n1" "n2" "n3"] :rate 20 :time-limit 5 :faults #{:partition}}
        faults [{:type :info :f :start-partition}
                {:type :info :f :late-partition :time 30000000000}]
        clients (gen/repeat {:type :invoke :f :read})
        complete (fn [_ op]
                   (if (= :nemesis (:process op))
                     (update op :time inc)
                     (-> op (assoc :type :ok) (update :time + 1000000000))))]
    (with-redefs [rnem/build-nemesis-package (constantly {:generator faults})
                  workloads/workloads {:register (constantly {:generator clients})}]
      (let [test (core/rustfs-test opts)
            events (gtest/simulate test gtest/default-context (:generator test) complete)
            reads (gtest/invocations events)]
        (is (not-any? #(= :late-partition (:f %)) events))
        (is (< 2 (count reads)))
        (is (some #(< 3000000000 (:time %) 5000000000) reads))))))

(deftest drive-fault-checks-daemon-access-and-restores-original-mode
  (let [test {:nodes ["n1"] :topology :3x2}
        dir "/var/lib/rustfs/data1"
        commands (atom [])
        drive (rnem/drive-fault-nemesis)]
    (with-redefs [rand-int (constantly 0)
                  c/on-nodes (fn [test [node] f] (f test node))
                  c/exec (fn [& args]
                           (swap! commands conj [c/*sudo* (vec args)])
                           (when (= :stat (first args)) "750"))]
      (is (= {:node "n1" :dir dir}
             (:value (nemesis/invoke! drive test {:f :fail-drive}))))
      (is (= [["n1" dir]]
             (:value (nemesis/invoke! drive test {:f :restore-drive}))))
      (nemesis/teardown! drive test)
      (is (= [["root" [:stat :-c "%a" dir]]
              ["root" [:chmod "0000" dir]]
              [rdb/daemon-user [:test :! :-x dir]]
              ["root" [:chmod "750" dir]]]
             @commands)))))

(deftest drive-mode-is-tracked-before-a-remote-change
  (let [test {:nodes ["n1"] :topology :3x2}
        dir "/var/lib/rustfs/data1"
        modes (atom [])
        drive (rnem/drive-fault-nemesis)]
    (with-redefs [rand-int (constantly 0)
                  c/on-nodes (fn [test [node] f] (f test node))
                  c/exec (fn [& [command mode]]
                           (case command
                             :stat "751"
                             :chmod (do (swap! modes conj mode)
                                        (when (= "0000" mode)
                                          (throw (ex-info "SSH response lost" {}))))))]
      (is (thrown-with-msg? clojure.lang.ExceptionInfo #"SSH response lost"
                            (nemesis/invoke! drive test {:f :fail-drive})))
      (is (= [["n1" dir]] (nemesis/teardown! drive test)))
      (is (= ["0000" "751"] @modes)))))

(deftest daemon-runs-as-drive-fault-probe-user
  (let [test {:nodes ["n1" "n2" "n3"] :topology :3x2 :s3-port 9000}
        launch (atom nil)]
    (with-redefs [rdb/write-credentials! (constantly nil)
                  rdb/data-device-ids! (constantly ["1" "2"])
                  cu/start-daemon! (fn [opts & _] (reset! launch [c/*sudo* opts]))]
      (c/su (rdb/start-node! test "n1"))
      (is (= rdb/daemon-user (first @launch)))
      (is (= rdb/pid-file (get-in @launch [1 :pidfile]))))))

(deftest new-storage-and-network-chaos-nemeses-test
  (testing "supported-faults includes all configured fault injectors"
    (is (= #{:partition :kill :pause :packet :drive :drive-ro :slow-disk :slow-drive :flakey-drive :bitrot :silent-bitrot
             :disk-full :crash-all :asymmetric-partition :site-wan-partition :site-wan-clog
             :clock :clock-jump}
           rnem/supported-faults)))

  (testing "readonly-drive nemesis sets chmod 0555, verifies read-only, and restores original mode"
    (let [test {:nodes ["n1"] :topology :3x2}
          dir "/var/lib/rustfs/data1"
          commands (atom [])
          ro (rnem/readonly-drive-fault-nemesis)]
      (with-redefs [rand-int (constantly 0)
                    c/on-nodes (fn [t [node] f] (f t node))
                    c/exec (fn [& args]
                             (swap! commands conj [c/*sudo* (vec args)])
                             (when (= :stat (first args)) "755"))]
        (is (= {:node "n1" :dir dir}
               (:value (nemesis/invoke! ro test {:f :readonly-drive}))))
        (is (= [["n1" dir]]
               (:value (nemesis/invoke! ro test {:f :restore-readonly-drive}))))
        (is (= [["root" [:stat :-c "%a" dir]]
                ["root" [:chmod "0555" dir]]
                [rdb/daemon-user [:test :-x dir]]
                [rdb/daemon-user [:test :! :-w dir]]
                ["root" [:chmod "755" dir]]]
               @commands)))))

  (testing "crash-all nemesis kills and restarts all active cluster nodes simultaneously"
    (let [events (atom [])
          fake-db (reify db/Kill
                    (kill! [_ _ node] (swap! events conj [:kill node]) :killed)
                    (start! [_ _ node] (swap! events conj [:start node]) :started))
          test {:nodes ["n1" "n2" "n3" "n4" "n5" "n6"]
                :topology :3x2
                :pools 2
                :active-pools-atom (atom 1)
                :db fake-db}
          crash (rnem/crash-all-nemesis)]
      (with-redefs [c/on-nodes (fn [t nodes f] (into {} (map (fn [n] [n (f t n)]) nodes)))]
        (nemesis/invoke! crash test {:f :crash-all})
        (nemesis/invoke! crash test {:f :restart-all})
        ;; Only Pool 0 active nodes (n1..n3) are targeted before expansion!
        (is (= [[:kill "n1"] [:kill "n2"] [:kill "n3"]
                [:start "n1"] [:start "n2"] [:start "n3"]]
               @events)))))

  (testing "db/Kill and db/Pause skip inactive Pool 1 nodes prior to live expansion"
    (let [test {:nodes ["n1" "n2" "n3" "n4" "n5" "n6"]
                :topology :3x2
                :pools 2
                :active-pools-atom (atom 1)}
          d (rdb/db)]
      (is (= :inactive-pool-node (db/start! d test "n4")))
      (is (= :inactive-pool-node (db/kill! d test "n5")))
      (is (= :inactive-pool-node (db/pause! d test "n6")))
      (is (= :inactive-pool-node (db/resume! d test "n6")))))

  (testing "asymmetric-partition-plan builds valid one-way and bridge cuts"
    (let [one-way (rnem/asymmetric-partition-plan ["n1" "n2" "n3"] :one-way 9000)
          bridge (rnem/asymmetric-partition-plan ["n1" "n2" "n3"] :bridge 9000)]
      (is (= :one-way (:mode one-way)))
      (is (= [{:on "n2" :from "n1" :port 9000}] (:drops one-way)))
      (is (= :bridge (:mode bridge)))
      (is (= "n2" (:bridge bridge)))
      (is (= [{:on "n1" :from "n3" :port 9000}
              {:on "n3" :from "n1" :port 9000}]
             (:drops bridge)))))

  (testing "disk-full nemesis creates and cleans up balloon files"
    (let [test {:nodes ["n1"] :topology :3x2 :enospc-max-mb 1024}
          removed (atom [])
          df (rnem/disk-full-fault-nemesis)]
      (with-redefs [rand-int (constantly 0)
                    c/on-nodes (fn [t [node] f] {node (f t node)})
                    c/exec (fn [& args]
                             (if (= :rm (first args))
                               (do (swap! removed conj (last args)) "")
                               "filled 1024"))]
        (let [res (nemesis/invoke! df test {:f :fill-disk})]
          (is (= "filled 1024" (get-in res [:value :status]))))
        (nemesis/invoke! df test {:f :clear-disk-full})
        (is (= ["/var/lib/rustfs/data1/.jepsen-enospc-balloon"] @removed)))))

  (testing "slow-disk HDD nemesis throttles via cgroup-v2 or io-stress and restores cleanly"
    (let [test {:nodes ["n1"] :topology :3x2 :slow-disk-mbps 4 :slow-disk-iops 40}
          scripts (atom [])
          sd (rnem/slow-disk-fault-nemesis)]
      (with-redefs [rand-int (constantly 0)
                    c/on-nodes (fn [t [node] f] {node (f t node)})
                    c/exec (fn [_ _ script]
                             (swap! scripts conj script)
                             (if (= 1 (count @scripts)) "cgroup-v2 7:0" ""))]
        (let [res (nemesis/invoke! sd test {:f :slow-disk})]
          (is (= "cgroup-v2" (get-in res [:value :mode])))
          (is (= "7:0" (get-in res [:value :maj-min]))))
        (is (= [["n1" "/var/lib/rustfs/data1"]]
               (:value (nemesis/invoke! sd test {:f :restore-slow-disk}))))
        (is (clojure.string/includes? (second @scripts) "7:0 rbps=max wbps=max riops=max wiops=max")))))

  (testing "clock-jump nemesis jumps one VM forward by +N days and restores cleanly"
    (let [test {:nodes ["n1"] :topology :3x2 :clock-jump-days 45}
          cmds (atom [])
          cj (rnem/clock-jump-nemesis)]
      (with-redefs [c/on-nodes (fn [t [node] f] {node (f t node)})
                    c/exec (fn [& args] (swap! cmds conj (vec args)) "")]
        (is (= {:node "n1" :days 45}
               (:value (nemesis/invoke! cj test {:f :jump-clock}))))
        (is (= ["n1"] (:value (nemesis/invoke! cj test {:f :restore-clock-jump}))))
        (is (= [:date :-s "+45 days"] (first @cmds)))
        (is (clojure.string/includes? (last (second @cmds)) "-45 days")))))

  (testing "clock-jump nemesis supports :clock-jump-scope :cluster across all active nodes"
    (let [test {:nodes ["n1" "n2" "n3"] :topology :3x2 :clock-jump-days 30 :clock-jump-scope :cluster}
          jumped-nodes (atom [])
          cj (rnem/clock-jump-nemesis)]
      (with-redefs [c/on-nodes (fn [t [node] f] (swap! jumped-nodes conj node) {node (f t node)})
                    c/exec (fn [& _] "")]
        (let [res (nemesis/invoke! cj test {:f :jump-clock})]
          (is (= :cluster (get-in res [:value :scope])))
          (is (= ["n1" "n2" "n3"] (get-in res [:value :nodes])))
          (is (= ["n1" "n2" "n3"] @jumped-nodes)))
        (is (= #{"n1" "n2" "n3"} (set (:value (nemesis/invoke! cj test {:f :restore-clock-jump}))))))))

  (testing "silent-bitrot nemesis corrupts shards without calling manual heal API"
    (let [test {:nodes ["n1"] :topology :3x2 :silent-bitrot-buckets ["bkt-bitrot-heal"]}
          heal-called? (atom false)
          sb (rnem/silent-bitrot-fault-nemesis)]
      (with-redefs [rand-int (constantly 0)
                    rnem/trigger-deep-heal! (fn [_] (reset! heal-called? true))
                    rnem/snapshot-drive-files! (fn [_ _ _ _]
                                                 {"/var/lib/rustfs/data1/bkt-bitrot-heal/obj/part.1"
                                                  {:size 100 :sha256 "aaa"}})
                    rnem/inject-bitrot-on-node! (fn [_ node idx bkt]
                                                  {:node node :dir (str "/var/lib/rustfs/data" idx "/" bkt)
                                                   :part-flipped 1 :part-truncated 0 :xl-meta-corrupted 0
                                                   :injected? true})]
        (let [res (nemesis/invoke! sb test {:f :inject-silent-bitrot})]
          (is (true? (get-in res [:value :injected?])))
          (is (false? (get-in res [:value :manual-heal-called?])))
          (is (false? @heal-called?))))))

  (testing "site-wan-partition-plan isolates Site A from Site B on :dual-3x2 and skips single-site"
    (let [dual-test {:topology :dual-3x2
                     :nodes ["a1" "a2" "a3" "b1" "b2" "b3"]
                     :s3-port 9000}
          plan (rnem/site-wan-partition-plan dual-test)]
      (is (= ["a1" "a2" "a3"] (:site-a plan)))
      (is (= ["b1" "b2" "b3"] (:site-b plan)))
      (is (= 18 (count (:drops plan))))
      (is (nil? (rnem/site-wan-partition-plan {:topology :3x2 :nodes ["n1" "n2" "n3"] :s3-port 9000})))))

  (testing "silent-bitrot nemesis restricts targets to Site A on :dual-3x2 and caps corrupted drives below parity"
    (let [dual-test {:topology :dual-3x2
                     :nodes ["a1" "a2" "a3" "b1" "b2" "b3"]
                     :silent-bitrot-buckets ["bkt-bitrot-heal"]}
          targeted (atom [])
          sb (rnem/silent-bitrot-fault-nemesis)]
      ;; On :dual-3x2, parity = 3 -> max concurrent corrupted drives per bucket = 2
      (with-redefs [rand-int (constantly 0)
                    rnem/snapshot-drive-files! (constantly {})
                    rnem/inject-bitrot-on-node! (fn [_ node idx bkt]
                                                  (swap! targeted conj [node idx])
                                                  {:node node
                                                   :dir (str "/var/lib/rustfs/data" idx "/" bkt)
                                                   :part-flipped 1 :part-truncated 0 :xl-meta-corrupted 0
                                                   :injected? true})]
        (let [r1 (nemesis/invoke! sb dual-test {:f :inject-silent-bitrot})
              r2 (nemesis/invoke! sb dual-test {:f :inject-silent-bitrot})
              r3 (nemesis/invoke! sb dual-test {:f :inject-silent-bitrot})]
          (is (true? (get-in r1 [:value :injected?])))
          (is (true? (get-in r2 [:value :injected?])))
          (is (false? (get-in r3 [:value :injected?])))
          (is (true? (get-in r3 [:value :skipped?])))
          (is (= :parity-cap-reached (get-in r3 [:value :reason])))
          (is (= 2 (count @targeted)))
          (is (every? #(clojure.string/starts-with? (first %) "a") @targeted))))))

  (testing "site-wan-partition-nemesis blocks both --dport and --sport on INPUT and OUTPUT chains"
    (let [dual-test {:topology :dual-3x2
                     :nodes ["a1" "a2" "a3" "b1" "b2" "b3"]
                     :s3-port 9000}
          scripts (atom [])
          wan-p (rnem/site-wan-partition-nemesis)]
      (with-redefs [c/on-nodes (fn [t ns f] (into {} (map (fn [n] [n (f t n)]) ns)))
                    c/exec (fn [_ _ script] (swap! scripts conj script) "")]
        (nemesis/invoke! wan-p dual-test {:f :start-site-wan-partition})
        (is (some #(and (clojure.string/includes? % "JEPSEN_SITE_WAN")
                        (clojure.string/includes? % "JEPSEN_WAN_OUT")
                        (clojure.string/includes? % "--dport 9000")
                        (clojure.string/includes? % "--sport 9000"))
                  @scripts))
        (reset! scripts [])
        (nemesis/invoke! wan-p dual-test {:f :stop-site-wan-partition})
        (is (every? #(and (clojure.string/includes? % "iptables -D INPUT -j JEPSEN_SITE_WAN")
                          (clojure.string/includes? % "iptables -D OUTPUT -j JEPSEN_WAN_OUT"))
                    @scripts)))))

  (testing "site-wan-clog-nemesis uses dedicated 77: handle, verifies filters, and cleans only its own qdisc"
    (let [dual-test {:topology :dual-3x2
                     :nodes ["a1" "a2" "a3" "b1" "b2" "b3"]}
          scripts (atom [])
          clog (rnem/site-wan-clog-nemesis)]
      (with-redefs [c/on-nodes (fn [t ns f] (into {} (map (fn [n] [n (f t n)]) ns)))
                    c/exec (fn [_ _ script] (swap! scripts conj script) "")]
        (nemesis/invoke! clog dual-test {:f :start-site-wan-clog})
        (is (every? #(and (clojure.string/includes? % "handle 77: prio")
                          (clojure.string/includes? % "handle 773: netem")
                          (clojure.string/includes? % "prio 49152")
                          (not (clojure.string/includes? % "2>/dev/null || true;\n")))
                    @scripts))
        (reset! scripts [])
        (nemesis/invoke! clog dual-test {:f :stop-site-wan-clog})
        (is (every? #(and (clojure.string/includes? % "qdisc prio 77:")
                          (clojure.string/includes? % "root handle 77:"))
                    @scripts)))))

  (testing "clock-jump nemesis does not shift clock backward on restore when forward date -s fails"
    (let [test {:nodes ["n1"] :topology :3x2 :clock-jump-days 45}
          restore-called? (atom false)
          cj (rnem/clock-jump-nemesis)]
      (with-redefs [c/on-nodes (fn [t [node] f] {node (f t node)})
                    c/exec (fn [& args]
                             (if (= :date (first args))
                               (throw (ex-info "date -s Operation not permitted" {}))
                               (do (reset! restore-called? true) "")))]
        (is (thrown-with-msg? clojure.lang.ExceptionInfo #"Operation not permitted"
                              (nemesis/invoke! cj test {:f :jump-clock})))
        (is (= [] (:value (nemesis/invoke! cj test {:f :restore-clock-jump}))))
        (is (false? @restore-called?))))))

(deftest restore-drives-continues-across-ssh-errors
  (let [test {:nodes ["n1" "n2"] :topology :3x2}
        node-seq (atom ["n1" "n2"])
        restored-nodes (atom [])
        drive (rnem/drive-fault-nemesis)]
    (with-redefs [rand-nth (fn [_]
                             (let [n (first @node-seq)]
                               (swap! node-seq rest)
                               n))
                  rand-int (constantly 0)
                  c/on-nodes (fn [t [node] f]
                               (when (and (= "n1" node) (= :restore-phase (:phase t)))
                                 (throw (ex-info "n1 ssh unreachable" {})))
                               (f t node))
                  c/exec (fn [& args]
                           (case (first args)
                             :stat "755"
                             :chmod (do
                                      (when (= "755" (second args))
                                        (swap! restored-nodes conj :restored))
                                      nil)
                             :test nil))]
      (nemesis/invoke! drive test {:f :fail-drive})
      (nemesis/invoke! drive test {:f :fail-drive})
      (is (thrown-with-msg? clojure.lang.ExceptionInfo #"Failed to restore 1 faulted drive"
                            (nemesis/invoke! drive (assoc test :phase :restore-phase) {:f :restore-drive})))
      ;; Even though n1 threw during restore, n2 was still restored!
      (is (= 1 (count @restored-nodes))))))

(deftest slow-drive-and-flakey-drive-gray-failure-nemeses-test
  (testing "slow-drive uses dm-delay when loop/block device exists and restores cleanly"
    (let [test {:nodes ["n1"] :topology :3x2 :slow-drive-ms 180}
          dir "/var/lib/rustfs/data1"
          exec-calls (atom [])
          slow (rnem/slow-drive-nemesis)]
      (with-redefs [rand-int (constantly 0)
                    c/on-nodes (fn [t [node] f] (f t node))
                    rdb/stop-node! (fn [_ _] (swap! exec-calls conj :stop-node))
                    rdb/start-node! (fn [_ _] (swap! exec-calls conj :start-node))
                    c/exec (fn [& args]
                             (swap! exec-calls conj (vec args))
                             (if (and (= :bash (first args))
                                      (re-find #"findmnt" (str (nth args 2 ""))))
                               "/dev/loop0\n"
                               ""))]
        (let [started (nemesis/invoke! slow test {:f :start-slow-drive})]
          (is (= {:node "n1" :dir dir :mechanism :dm-delay :delay-ms 180}
                 (:value started))))
        (let [stopped (nemesis/invoke! slow test {:f :stop-slow-drive})]
          (is (= [["n1" dir]] (:value stopped))))
        (nemesis/teardown! slow test))))

  (testing "no block mount fails closed without altering packet fault state"
    (let [slow (rnem/slow-drive-nemesis)
          calls (atom [])
          test {:nodes ["n1"] :topology :3x2}]
      (with-redefs [c/on-nodes (fn [t [n] f] (f t n))
                    c/exec (fn [& args] (swap! calls conj args) "")]
        (is (thrown? clojure.lang.ExceptionInfo (nemesis/invoke! slow test {:f :start-slow-drive})))
        (is (empty? (nemesis/teardown! slow test)))
        (is (not-any? #(re-find #"qdisc" (str %)) @calls)))))

  (testing "flakey-drive injects dm-flakey EIO table on VM block device and skips cleanly in containers"
    (let [test {:nodes ["n1"] :topology :3x2}
          dir "/var/lib/rustfs/data1"
          flakey (rnem/flakey-drive-nemesis)]
      (with-redefs [rand-int (constantly 0)
                    c/on-nodes (fn [t [node] f] (f t node))
                    rdb/stop-node! (constantly nil)
                    rdb/start-node! (constantly nil)
                    c/exec (fn [& args]
                             (if (re-find #"findmnt" (str (nth args 2 "")))
                               "/dev/loop1\n"
                               ""))]
        (is (= :dm-flakey
               (get-in (nemesis/invoke! flakey test {:f :start-flakey-drive}) [:value :mechanism])))
        (is (= [["n1" dir]] (nemesis/teardown! flakey test))))
      (with-redefs [rand-int (constantly 0)
                    c/on-nodes (fn [t [node] f] (f t node))
                    c/exec (constantly "")]
        (is (thrown? clojure.lang.ExceptionInfo (nemesis/invoke! flakey test {:f :start-flakey-drive})))
        (is (= [] (nemesis/teardown! flakey test)))))))

(deftest docker-layout-aliases-select-their-actual-hosts
  (let [opts {:workload :register :nodes ["n1" "n2" "n3" "n4" "n5"] :rate 10
              :host-template "n%d" :s3-port 9000 :time-limit 1 :faults #{}}
        pools (core/rustfs-test (assoc opts :topology :6x2))
        sites (core/rustfs-test (assoc opts :topology :2site))]
    (is (= ["n1" "n2" "n3" "n4" "n5" "n6"] (:nodes pools)))
    (is (= 2 (:pools pools)))
    (is (= ["n1" "n2" "n3"] (:nodes sites)))
    (is (= ["site-b-n1" "site-b-n2" "site-b-n3"] (:peer-nodes sites)))
    (is (= "http://site-b-n1:9000" (:peer-endpoint sites)))
    (is (= "cold-tier" (:tier-node sites)))
    (is (thrown? clojure.lang.ExceptionInfo
                 (core/rustfs-test (assoc opts :topology :2site :tier-node "n1"))))))
