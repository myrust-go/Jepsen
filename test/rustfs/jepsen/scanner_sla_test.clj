(ns rustfs.jepsen.scanner-sla-test
  "Unit tests for Prometheus exposition parsing, cluster telemetry delta
  computation, 4-phase foreground SLA gating (pass, p99 breach, throughput
  collapse, vacuous idle scanner rejection, I/O budget compliance, recovery),
  all-8-invariant Data Scanner checker (INV-1..INV-8), dual-3x2 topology, and
  db/admin environment helpers."
  (:require [clojure.test :refer [deftest is testing]]
            [jepsen.checker :as checker]
            [jepsen.history :as h]
            [rustfs.jepsen.admin :as admin]
            [rustfs.jepsen.core :as core]
            [rustfs.jepsen.db :as rdb]
            [rustfs.jepsen.metrics :as metrics]
            [rustfs.jepsen.scanner-all-in-one :as saio]
            [rustfs.jepsen.sla-checker :as sla]
            [rustfs.jepsen.topology :as topo]
            [rustfs.jepsen.workloads :as workloads]))

(defn- mk-history [ops]
  (h/history (map-indexed (fn [i op] (merge {:index i :time (* i 1000000)} op)) ops)))

;; ---------------------------------------------------------------------------
;; 1. Prometheus Text Exposition Parser Tests
;; ---------------------------------------------------------------------------

(deftest prometheus-exposition-parser-test
  (let [sample-text (str "# HELP rustfs_scanner_objects_scanned_total Total objects scanned\n"
                         "# TYPE rustfs_scanner_objects_scanned_total counter\n"
                         "rustfs_scanner_objects_scanned_total{node=\"n1\",bucket=\"bkt,1\"} 142 1700000000000\n"
                         "rustfs_scanner_objects_scanned_total{node=\"n2\",bucket=\"bkt\\\"2\\\\x\"} 58\n"
                         "# TYPE rustfs_scanner_disk_io_budget_wait_seconds histogram\n"
                         "rustfs_scanner_disk_io_budget_wait_seconds_bucket{disk=\"data1\",le=\"0.1\"} 12\n"
                         "rustfs_scanner_disk_io_budget_wait_seconds_bucket{disk=\"data1\",le=\"+Inf\"} 15\n"
                         "# TYPE process_resident_memory_bytes gauge\n"
                         "process_resident_memory_bytes 268435456\n"
                         "rustfs_edge_nan NaN\n"
                         "rustfs_edge_pos_inf +Inf\n"
                         "rustfs_edge_neg_inf -Inf\n")
        samples (metrics/parse-prometheus-text sample-text)]
    (testing "parses counters, gauges, histograms, escaped labels, and timestamps"
      (is (= 8 (count samples)))
      (is (= 142.0 (metrics/metric-value samples "rustfs_scanner_objects_scanned_total" {:node "n1"})))
      (is (= "bkt,1" (get-in (first samples) [:labels "bucket"])))
      (is (= 1700000000000 (:timestamp (first samples))))
      (is (= :counter (:type (first samples))))
      (is (= "bkt\"2\\x" (get-in (second samples) [:labels "bucket"])))
      (is (= 200.0 (metrics/metric-sum samples "rustfs_scanner_objects_scanned_total")))
      (is (= 15.0 (metrics/metric-value samples "rustfs_scanner_disk_io_budget_wait_seconds_bucket"
                                        {:disk "data1" :le "+Inf"})))
      (is (= :histogram (:type (nth samples 2))))
      (is (= 268435456.0 (metrics/metric-value samples "process_resident_memory_bytes"))))

    (testing "handles NaN, +Inf, and -Inf cleanly"
      (is (Double/isNaN (double (metrics/metric-value samples "rustfs_edge_nan"))))
      (is (= Double/POSITIVE_INFINITY (metrics/metric-value samples "rustfs_edge_pos_inf")))
      (is (= Double/NEGATIVE_INFINITY (metrics/metric-value samples "rustfs_edge_neg_inf")))
      (is (= 0.0 (metrics/metric-sum samples "rustfs_edge_nan")))
      (is (nil? (metrics/metric-value samples "nonexistent_metric"))))))

;; ---------------------------------------------------------------------------
;; 2. Scanner Status Extraction & Telemetry Delta Summary Tests
;; ---------------------------------------------------------------------------

(defn- mk-scanner-status-doc
  [{:keys [scanned usage lifecycle bucket-repl site-repl heal bitrot
           throttle-events budget-waits yield-events charged-ops charged-bytes
           iops-limit bps-limit concurrency]
    :or {scanned 100 usage 10 lifecycle 5 bucket-repl 4 site-repl 3 heal 2 bitrot 2
         throttle-events 2 budget-waits 3 yield-events 1
         charged-ops 50 charged-bytes 409600
         iops-limit 100 bps-limit 1048576 concurrency 4}}]
  {"enabled" true
   "metrics" {"current_cycle" 3
              "last_cycle_end_unix_secs" 1700000100
              "last_cycle_result" "completed"
              "current_set_scan_concurrency_limit" concurrency
              "leader_lock_held_by_this_process" true
              "life_time_ops" {"scan_object" scanned
                               "throttle_sleep" throttle-events
                               "yield" yield-events}
              "usage_freshness" {"dirty_pending_buckets" 0
                                 "disk_io_budget_wait_events" budget-waits
                                 "disk_io_budget_wait_millis" (* budget-waits 100)}
              "source_work" [{"source" "usage" "checked" usage "queued" 0 "executed" usage "failed" 0 "skipped" 0 "missed" 0}
                             {"source" "lifecycle" "checked" lifecycle "queued" lifecycle "executed" lifecycle "failed" 0 "skipped" 0 "missed" 0}
                             {"source" "bucket_replication" "checked" bucket-repl "queued" bucket-repl "executed" bucket-repl "failed" 0 "skipped" 0 "missed" 0}
                             {"source" "site_replication" "checked" site-repl "queued" site-repl "executed" site-repl "failed" 0 "skipped" 0 "missed" 0}
                             {"source" "heal" "checked" heal "queued" heal "executed" heal "failed" 0 "skipped" 0 "missed" 0}
                             {"source" "bitrot" "checked" bitrot "queued" bitrot "executed" bitrot "failed" 0 "skipped" 0 "missed" 0}]
              "pacing_pressure" {"primary_pressure" "disk_io_budget"
                                 "last_cycle_pause_observed" true
                                 "last_cycle_disk_io_budget_wait_ratio" 0.15}}
   "disk_io_budget" [{"disk" "/var/lib/rustfs/data1"
                      "media" "rotational"
                      "iops" iops-limit
                      "bytes_per_sec" bps-limit
                      "charged_ops" charged-ops
                      "charged_bytes" charged-bytes
                      "wait_events" budget-waits
                      "wait_seconds" (* 0.1 budget-waits)}]})

(defn- mk-cluster-snap
  [ts-ms phase status-opts & {:keys [rss cpu] :or {rss 1.0e8 cpu 10.0}}]
  (let [sc (metrics/extract-scanner-status (mk-scanner-status-doc status-opts))
        nodes {"n1" {:timestamp-ms ts-ms
                     :node "n1"
                     :scanner sc
                     :prometheus {:ok? true
                                  :summary {:process-rss-bytes rss
                                            :process-cpu-seconds cpu}}}}]
    {:timestamp-ms ts-ms
     :phase phase
     :nodes nodes
     :aggregate (metrics/aggregate-node-snapshots nodes)}))

(deftest telemetry-delta-summary-test
  (let [s1 (mk-cluster-snap 1000 :scanner-active
                            {:scanned 100 :usage 10 :lifecycle 2 :bucket-repl 2
                             :site-repl 2 :heal 1 :bitrot 1
                             :throttle-events 1 :budget-waits 1 :yield-events 1
                             :charged-ops 50 :charged-bytes 100000
                             :iops-limit 100 :bps-limit 1000000 :concurrency 4}
                            :rss 100000000.0 :cpu 10.0)
        s2 (mk-cluster-snap 11000 :scanner-active
                            {:scanned 350 :usage 60 :lifecycle 12 :bucket-repl 10
                             :site-repl 8 :heal 6 :bitrot 5
                             :throttle-events 6 :budget-waits 9 :yield-events 4
                             :charged-ops 350 :charged-bytes 2100000
                             :iops-limit 100 :bps-limit 1000000 :concurrency 4}
                            :rss 110000000.0 :cpu 12.5)
        delta (metrics/telemetry-delta-summary [s1 s2])]
    (testing "computes exact deltas across all 6 ScannerWorkSources, pacing, budget, and resources"
      (is (= 2 (:sample-count delta)))
      (is (= 10000 (:duration-ms delta)))
      (is (= 250 (:objects-scanned-delta delta)))
      (is (= 50 (get-in delta [:work-sources-delta :usage :checked])))
      (is (= 10 (get-in delta [:work-sources-delta :lifecycle :executed])))
      (is (= 8 (get-in delta [:work-sources-delta :bucket-replication :queued])))
      (is (= 6 (get-in delta [:work-sources-delta :site-replication :checked])))
      (is (= 5 (get-in delta [:work-sources-delta :heal :executed])))
      (is (= 4 (get-in delta [:work-sources-delta :bitrot :checked])))
      (is (= 5 (get-in delta [:pacing-delta :throttle-sleep-events])))
      (is (= 8 (get-in delta [:pacing-delta :disk-io-budget-wait-events])))
      (is (= 3 (get-in delta [:pacing-delta :yield-events])))
      (is (= 16 (get-in delta [:pacing-delta :total-pacing-events])))
      (is (true? (get-in delta [:disk-io-budget :within-budget?])))
      (is (= 4 (get-in delta [:concurrency-limit :last])))
      (is (= 10000000.0 (get-in delta [:resource :rss-delta-bytes])))
      (is (= 2.5 (get-in delta [:resource :cpu-seconds-delta])))))

  (testing "flags per-disk I/O budget violation when charged rate exceeds limit * tolerance"
    (let [s1 (mk-cluster-snap 0 :scanner-active {:charged-ops 0 :iops-limit 20})
          s2 (mk-cluster-snap 10000 :scanner-active {:charged-ops 500 :iops-limit 20})
          delta (metrics/telemetry-delta-summary [s1 s2] {:budget-burst-tolerance 1.25})]
      (is (false? (get-in delta [:disk-io-budget :within-budget?])))
      (is (= 1 (count (get-in delta [:disk-io-budget :violations])))))))

;; ---------------------------------------------------------------------------
;; 3. Foreground SLA Checker Tests (Pass, P99 Breach, Tput Collapse, Anti-Vacuity, Budget)
;; ---------------------------------------------------------------------------

(defn- mk-phase-ops
  "Generate paired `:invoke`/`:ok` (and optional `:fail`) ops for `phase` over
  `duration-s` seconds with given `latency-ms`."
  [phase start-ns count-ok duration-s latency-ms & {:keys [fail-count] :or {fail-count 0}}]
  (let [total (+ count-ok fail-count)
        step-ns (long (/ (* (double duration-s) 1e9) (max 1 total)))
        lat-ns (long (* (double latency-ms) 1e6))]
    (vec
     (mapcat (fn [i]
               (let [t0 (+ start-ns (* i step-ns))
                     t1 (+ t0 lat-ns)
                     proc (mod i 4)
                     f (nth [:get :put :head :list :delete] (mod i 5))
                     ok? (< i count-ok)]
                 [{:process proc :type :invoke :f f :phase phase :time t0}
                  {:process proc :type (if ok? :ok :fail) :f f :phase phase
                   :time t1 :latency-ns lat-ns}]))
             (range total)))))

(defn- healthy-active-telemetry
  []
  {:sample-count 10
   :duration-ms 60000
   :duration-s 60.0
   :objects-scanned-delta 1200
   :work-sources-delta {:usage {:checked 200 :queued 0 :executed 20 :failed 0 :skipped 0 :missed 0}
                        :lifecycle {:checked 100 :queued 15 :executed 15 :failed 0 :skipped 0 :missed 0}
                        :bucket-replication {:checked 80 :queued 12 :executed 12 :failed 0 :skipped 0 :missed 0}
                        :site-replication {:checked 60 :queued 10 :executed 10 :failed 0 :skipped 0 :missed 0}
                        :heal {:checked 40 :queued 5 :executed 5 :failed 0 :skipped 0 :missed 0}
                        :bitrot {:checked 30 :queued 4 :executed 4 :failed 0 :skipped 0 :missed 0}}
   :pacing-delta {:throttle-sleep-events 12
                  :disk-io-budget-wait-events 24
                  :yield-events 8
                  :total-pacing-events 44}
   :disk-io-budget {:disks [{:node "n1" :disk "data1" :within-budget? true}]
                    :within-budget? true
                    :violations []}
   :concurrency-limit {:min 4 :max 4 :last 4}})

(deftest foreground-sla-checker-test
  (let [chk (sla/foreground-sla-checker {:sla-p99-ratio 1.20
                                         :sla-p99-ms 50.0
                                         :sla-min-tput-ratio 0.92})
        base-ops (mk-phase-ops :baseline 0 100 10.0 10.0)
        act-ops (mk-phase-ops :scanner-active 20000000000 96 10.0 11.0)
        rec-ops (mk-phase-ops :recovery 40000000000 100 10.0 10.5)
        rec-tel (assoc (healthy-active-telemetry) :concurrency-limit {:min 4 :max 4 :last 4})]
    (testing "passes when all 6 sources are active, latency/throughput stay within SLA, and budget/pacing hold"
      (let [hist (mk-history (concat base-ops act-ops rec-ops
                                     [{:process 0 :type :ok :f :telemetry-summary
                                       :value {:phases {:scanner-active (healthy-active-telemetry)
                                                        :recovery rec-tel}}}]))
            res (checker/check chk {} hist {})]
        (is (true? (:valid? res)))
        (is (= :sla-passed (:reason res)))
        (is (empty? (:errors res)))
        (is (<= (get-in res [:ratios :p99-ratio]) 1.20))
        (is (>= (get-in res [:ratios :tput-ratio]) 0.92))))

    (testing "fails with :p99-ratio-breach and :p99-absolute-breach when tail latency regresses"
      (let [slow-act (mk-phase-ops :scanner-active 20000000000 96 10.0 60.0)
            hist (mk-history (concat base-ops slow-act
                                     [{:process 0 :type :ok :f :telemetry-summary
                                       :value {:phases {:scanner-active (healthy-active-telemetry)}}}]))
            res (checker/check chk {} hist {})
            types (set (map :type (:errors res)))]
        (is (false? (:valid? res)))
        (is (contains? types :p99-ratio-breach))
        (is (contains? types :p99-absolute-breach))))

    (testing "fails with :throughput-collapse when active throughput drops below sla-min-tput-ratio"
      (let [low-tput-act (mk-phase-ops :scanner-active 20000000000 50 10.0 10.5)
            hist (mk-history (concat base-ops low-tput-act
                                     [{:process 0 :type :ok :f :telemetry-summary
                                       :value {:phases {:scanner-active (healthy-active-telemetry)}}}]))
            res (checker/check chk {} hist {})]
        (is (false? (:valid? res)))
        (is (some #(= :throughput-collapse (:type %)) (:errors res)))))

    (testing "Anti-Vacuity: rejects idle scanner (objects-scanned == 0 or any of 6 work sources idle)"
      (let [idle-zero-scan (assoc (healthy-active-telemetry) :objects-scanned-delta 0)
            hist-zero (mk-history (concat base-ops act-ops
                                          [{:process 0 :type :ok :f :telemetry-summary
                                            :value {:phases {:scanner-active idle-zero-scan}}}]))
            res-zero (checker/check chk {} hist-zero {})
            idle-bitrot (assoc-in (healthy-active-telemetry)
                                  [:work-sources-delta :bitrot]
                                  {:checked 0 :queued 0 :executed 0 :failed 0 :skipped 0 :missed 0})
            hist-bitrot (mk-history (concat base-ops act-ops
                                            [{:process 0 :type :ok :f :telemetry-summary
                                              :value {:phases {:scanner-active idle-bitrot}}}]))
            res-bitrot (checker/check chk {} hist-bitrot {})
            checked-only (assoc-in (healthy-active-telemetry)
                                   [:work-sources-delta :heal]
                                   {:checked 40 :queued 0 :executed 0 :failed 0 :skipped 0 :missed 0})
            hist-checked-only (mk-history (concat base-ops act-ops
                                                  [{:process 0 :type :ok :f :telemetry-summary
                                                    :value {:phases {:scanner-active checked-only}}}]))
            res-checked-only (checker/check chk {} hist-checked-only {})]
        (is (false? (:valid? res-zero)))
        (is (= :vacuous-idle-scanner (:reason res-zero)))
        (is (false? (:valid? res-bitrot)))
        (is (= :vacuous-idle-scanner (:reason res-bitrot)))
        (is (false? (:valid? res-checked-only)))
        (is (= :vacuous-idle-scanner (:reason res-checked-only)))))

    (testing "rejects disk I/O budget violation, disengaged pacing, and pinned recovery concurrency"
      (let [bad-budget (-> (healthy-active-telemetry)
                           (assoc :disk-io-budget {:disks [{:disk "data1" :within-budget? false}]
                                                   :within-budget? false
                                                   :violations [{:disk "data1"}]})
                           (assoc :pacing-delta {:throttle-sleep-events 0
                                                 :disk-io-budget-wait-events 0
                                                 :yield-events 0
                                                 :total-pacing-events 0}))
            pinned-rec (assoc rec-tel :concurrency-limit {:min 1 :max 1 :last 1})
            hist (mk-history (concat base-ops act-ops rec-ops
                                     [{:process 0 :type :ok :f :telemetry-summary
                                       :value {:phases {:scanner-active bad-budget
                                                        :recovery pinned-rec}}}]))
            res (checker/check chk {} hist {})
            types (set (map :type (:errors res)))]
        (is (false? (:valid? res)))
        (is (contains? types :disk-io-budget-exceeded))
        (is (contains? types :scanner-pacing-not-engaged))
        (is (contains? types :scanner-concurrency-not-recovered))))

    (testing "returns :unknown on missing history or telemetry"
      (is (= :unknown (:valid? (checker/check chk {} (mk-history []) {})))))))

;; ---------------------------------------------------------------------------
;; 4. All-in-One 8-Invariant Checker Tests (INV-1 through INV-8)
;; ---------------------------------------------------------------------------

(deftest scanner-all-responsibilities-checker-test
  (let [chk (saio/scanner-all-responsibilities-checker)
        good-ws (:work-sources-delta (healthy-active-telemetry))
        good-evidence {:inv1-propagated-checked 5
                       :inv1-corrupt-propagated 0
                       :inv2-deleted-checked 4
                       :inv2-resurrected-keys 0
                       :inv3-worm-checked 2
                       :inv3-worm-violations 0
                       :inv4-repl-stalled-count 0
                       :inv4-missing-delete-markers 0
                       :inv4-repl-loop-detected? false
                       :inv5-all-buckets-certified? true
                       :inv5-usage-mismatches 0
                       :inv5-site-repl-size-inflated? false
                       :inv6-objects-scanned-delta 400
                       :inv6-work-sources-delta good-ws
                       :inv6-checkpoint-stalled? false
                       :inv6-status-lock-timeouts 0
                       :inv7-scanner-wedged? false
                       :inv7-mrf-retry-storm? false
                       :inv7-healthy-duties-blocked? false
                       :inv8-post-recovery-errors 0
                       :inv8-disk-io-budget-ok? true
                       :inv8-pacing-engaged? true
                       :inv8-concurrency-recovered? true}]
    (testing "passes when all 8 invariants (INV-1..INV-8) hold"
      (let [res (checker/check chk {} (mk-history [{:process 0 :type :ok :f :all-in-one-verify :value good-evidence}]) {})]
        (is (true? (:valid? res)))
        (is (empty? (:errors res)))
        (is (every? true? (vals (:invariants res))))))

    (testing "returns :unknown when verification op is absent or incomplete"
      (is (= :unknown (:valid? (checker/check chk {} (mk-history []) {}))))
      (is (= :unknown (:valid? (checker/check chk {}
                                              (mk-history [{:process 0 :type :ok :f :all-in-one-verify
                                                            :value (dissoc good-evidence :inv5-all-buckets-certified?)}])
                                              {})))))

    (testing "detects violations of every single invariant INV-1 through INV-8"
      (doseq [[inv-key mutated expected-err]
              [[:inv1 (assoc good-evidence :inv1-corrupt-propagated 1) :inv1-corrupt-block-propagated]
               [:inv2 (assoc good-evidence :inv2-resurrected-keys 1) :inv2-tombstone-resurrected]
               [:inv3 (assoc good-evidence :inv3-worm-violations 1) :inv3-worm-violated]
               [:inv4 (assoc good-evidence :inv4-repl-loop-detected? true) :inv4-ilm-repl-divergence]
               [:inv5 (assoc good-evidence :inv5-all-buckets-certified? false) :inv5-usage-not-converged]
               [:inv6 (assoc good-evidence :inv6-objects-scanned-delta 0) :vacuous-idle-scanner]
               [:inv6 (assoc-in good-evidence [:inv6-work-sources-delta :site-replication :checked] 0) :inv6-work-source-starved]
               [:inv6 (assoc-in good-evidence [:inv6-work-sources-delta :heal]
                                {:checked 25 :queued 0 :executed 0 :failed 0 :skipped 0 :missed 0}) :inv6-work-source-starved]
               [:inv7 (assoc good-evidence :inv7-mrf-retry-storm? true) :inv7-unrecoverable-bitrot-not-contained]
               [:inv8 (assoc good-evidence :inv8-disk-io-budget-ok? false) :inv8-foreground-isolation-breach]]]
        (let [res (checker/check chk {} (mk-history [{:process 0 :type :ok :f :all-in-one-verify :value mutated}]) {})]
          (is (false? (:valid? res)) (str "expected false for " inv-key))
          (is (false? (get-in res [:invariants inv-key])) (str "expected invariant flag false for " inv-key))
          (is (some #(= expected-err (:type %)) (:errors res)) (str "expected " expected-err)))))))

;; ---------------------------------------------------------------------------
;; 5. Dual-3x2 Topology, DB Env Precedence, Admin Scrape & Suite Wiring Tests
;; ---------------------------------------------------------------------------

(deftest dual-3x2-db-env-and-suite-wiring-test
  (testing "dual-3x2 topology helpers split sites and generate isolated site RUSTFS_VOLUMES"
    (let [nodes (topo/resolve-nodes topo/default-jepsen-nodes :dual-3x2 "n%d")]
      (is (true? (topo/dual-site? :dual-3x2)))
      (is (false? (topo/dual-site? :4x4)))
      (is (= ["a1" "a2" "a3" "b1" "b2" "b3"] nodes))
      (is (= ["a1" "a2" "a3"] (topo/site-a-nodes nodes)))
      (is (= ["b1" "b2" "b3"] (topo/site-b-nodes nodes)))
      (is (= :site-a (topo/node-site "a2")))
      (is (= :site-b (topo/node-site "b3")))
      (is (nil? (topo/node-site "n1")))
      (is (= "http://a{1...3}:9000/var/lib/rustfs/data{1...2}"
             (topo/site-volumes-arg nodes :dual-3x2 9000 "a1")))
      (is (= "http://b{1...3}:9000/var/lib/rustfs/data{1...2}"
             (topo/site-volumes-arg nodes :dual-3x2 9000 "b2")))))

  (testing "db/build-node-env layers workload, CLI --rustfs-env, dynamic atom, and per-site RPC secret"
    (let [dyn (atom {:RUSTFS_SCANNER_SPEED "slow" :RUSTFS_CUSTOM "dyn"})
          test {:topology :dual-3x2
                :nodes ["a1" "a2" "a3" "b1" "b2" "b3"]
                :s3-port 9000
                :rpc-secret "my-secret"
                :workload-db-env {:RUSTFS_SCANNER_ENABLED "true"
                                  :RUSTFS_SCANNER_SPEED "default"}
                :rustfs-env {:RUSTFS_SCANNER_CYCLE "10"
                             :RUSTFS_SCANNER_SPEED "fast"}
                :dynamic-env-atom dyn}
          env-a (rdb/build-node-env test "a1" "http://a{1...3}:9000/var/lib/rustfs/data{1...2}" false)
          env-b (rdb/build-node-env test "b1" "http://b{1...3}:9000/var/lib/rustfs/data{1...2}" false)]
      (is (= "true" (:RUSTFS_SCANNER_ENABLED env-a)))
      (is (= "10" (:RUSTFS_SCANNER_CYCLE env-a)))
      (is (= "slow" (:RUSTFS_SCANNER_SPEED env-a)))
      (is (= "dyn" (:RUSTFS_CUSTOM env-a)))
      (is (= "my-secret-site-a" (:RUSTFS_RPC_SECRET env-a)))
      (is (= "my-secret-site-b" (:RUSTFS_RPC_SECRET env-b)))))

  (testing "CLI parse-env-kv and scanner-full suite registration"
    (is (= ["RUSTFS_SCANNER_SPEED" "default"] (core/parse-env-kv "RUSTFS_SCANNER_SPEED=default")))
    (is (nil? (core/parse-env-kv "INVALID_NO_EQUALS")))
    (is (contains? workloads/scanner-workloads :scanner-all-responsibilities))
    (is (contains? workloads/scanner-workloads :scanner-foreground-sla))
    (is (contains? workloads/scanner-full-workloads :scanner-all-responsibilities))
    (is (contains? workloads/scanner-full-workloads :scanner-foreground-sla))
    (is (= "/rustfs/admin/v3/site-replication/add" (:site-repl-add admin/paths)))
    (is (= "/rustfs/admin/v3/site-replication/remove" (:site-repl-remove admin/paths)))
    (is (= "/rustfs/admin/v3/site-replication/resync" (:site-repl-resync admin/paths)))))
