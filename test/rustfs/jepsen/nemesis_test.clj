(ns rustfs.jepsen.nemesis-test
  (:require [clojure.test :refer [deftest is testing]]
            [jepsen.control :as c]
            [jepsen.control.util :as cu]
            [jepsen.nemesis :as nemesis]
            [jepsen.net :as net]
            [rustfs.jepsen.db :as rdb]
            [rustfs.jepsen.nemesis :as rnem]))

(deftest only-requested-faults-are-installed
  (let [opts {:db (rdb/db) :nodes ["n1" "n2" "n3"]}]
    (testing "none has no nemesis operations or cleanup"
      (let [pkg (rnem/build-nemesis-package (assoc opts :faults #{}))]
        (is (= #{} (nemesis/fs (:nemesis pkg))))
        (is (nil? (:generator pkg)))
        (is (nil? (:final-generator pkg)))))
      (testing "only enabled nemeses get composed"
      (let [pkg (rnem/build-nemesis-package (assoc opts :faults #{:drive :slow-drive :flakey-drive :partition :packet}))]
        (is (= #{:fail-drive :restore-drive
                 :start-slow-drive :stop-slow-drive
                 :start-flakey-drive :stop-flakey-drive
                 :start-partition :stop-partition
                 :start-packet :stop-packet}
               (set (nemesis/fs (:nemesis pkg)))))))
    (testing "misspelled faults are rejected"
      (is (thrown-with-msg? clojure.lang.ExceptionInfo #"Unknown RustFS nemesis faults"
                            (rnem/build-nemesis-package (assoc opts :faults #{:partiton})))))))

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

(deftest nemesis-config-and-halves-partition-test
  (testing "nemesis-config includes :halves partition, :minority kill, and full tc netem packet behaviors"
    (let [cfg (rnem/nemesis-config {:db (rdb/db) :faults #{:partition :kill :packet}})]
      (is (some #{:halves} (get-in cfg [:partition :targets])))
      (is (some #{:minority} (get-in cfg [:kill :targets])))
      (is (= #{:delay :loss :duplicate :corrupt :reorder}
             (into #{} (mapcat keys) (get-in cfg [:packet :behaviors]))))))

  (testing "partition nemesis resolves :halves into an explicit grudge map"
    (let [pkg (rnem/build-nemesis-package {:db (rdb/db) :faults #{:partition}})
          applied (atom nil)]
      (with-redefs [net/drop-all! (fn [_test grudge] (reset! applied grudge))]
        (nemesis/invoke! (:nemesis pkg)
                         {:nodes ["n1" "n2" "n3" "n4"]}
                         {:type :info :f :start-partition :value :halves})
        (is (map? @applied))
        (is (= #{"n1" "n2" "n3" "n4"} (set (keys @applied))))
        (is (every? #(= 2 (count %)) (vals @applied)))))))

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

  (testing "slow-drive falls back to tc netem when dmsetup/block device is absent"
    (let [test {:nodes ["n1"] :topology :3x2}
          dir "/var/lib/rustfs/data1"
          slow (rnem/slow-drive-nemesis)]
      (with-redefs [rand-int (constantly 0)
                    c/on-nodes (fn [t [node] f] (f t node))
                    c/exec (fn [& _] "")]
        (is (= :tc-fallback
               (get-in (nemesis/invoke! slow test {:f :start-slow-drive}) [:value :mechanism])))
        (is (= [["n1" dir]] (nemesis/teardown! slow test))))))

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
        (is (= :skipped-no-block-device
               (get-in (nemesis/invoke! flakey test {:f :start-flakey-drive}) [:value :mechanism])))
        (is (= [] (nemesis/teardown! flakey test)))))))
