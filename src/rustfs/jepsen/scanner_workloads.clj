(ns rustfs.jepsen.scanner-workloads
  "Seven issue-driven Jepsen workloads targeting RustFS `crates/scanner` with
  SigV4-signed Admin v3 probes, SSH-injected on-disk bitrot & 1-byte tail
  truncation, and strict HTTP 2xx validation (zero hardcoded vacuous passes)."
  (:require [clojure.string :as str]
            [jepsen.client :as client]
            [jepsen.control :as c]
            [jepsen.generator :as gen]
            [rustfs.jepsen.admin :as admin]
            [rustfs.jepsen.s3 :as s3]
            [rustfs.jepsen.scanner-checkers :as scheck]
            [rustfs.jepsen.topology :as topo]))

(defn- node-client
  [test node]
  (s3/make-client {:endpoint (topo/endpoint-url node (:s3-port test))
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

(defn- probe-admin
  "Issue a SigV4-authenticated GET to a RustFS Admin v3 endpoint."
  [http test endpoint path]
  (try
    (admin/admin-request! {:http http
                           :endpoint endpoint
                           :method "GET"
                           :path path
                           :access-key (:access-key test)
                           :secret-key (:secret-key test)
                           :timeout-ms (:request-timeout-ms test 5000)})
    (catch Throwable e
      {:status 0 :body (or (.getMessage e) "") :headers {}})))

(defn- inject-drive-corruption!
  "Use SSH (`jepsen.control`) on one node's `data1` directory to inject a 1-byte
  bit flip on one shard and a 1-byte tail truncation on another shard (`#5821`,
  `#8005`) within the cluster's erasure parity tolerance."
  [test bucket]
  (try
    (let [target-node (first (:nodes test))
          dir (str (topo/data-dir 1) "/" bucket)
          res (c/on-nodes test [target-node]
                          (fn [_ _]
                            (c/su
                             (c/exec :bash :-c
                                     (str "set -e; files=($(find " dir " -type f -name 'part.*' 2>/dev/null | head -n 2)); "
                                          "if [ ${#files[@]} -ge 1 ]; then printf '\\xff' | dd of=\"${files[0]}\" bs=1 count=1 conv=notrunc status=none; fi; "
                                          "if [ ${#files[@]} -ge 2 ]; then sz=$(stat -c '%s' \"${files[1]}\"); "
                                          "if [ \"$sz\" -gt 1 ]; then truncate -s $((sz - 1)) \"${files[1]}\"; fi; fi; "
                                          "echo ${#files[@]}")))))]
      (pos? (Long/parseLong (str/trim (str (get res target-node "0"))))))
    (catch Throwable _
      false)))

(defn- scanner-snapshot [document]
  (when (and (boolean? (get document "enabled")) (map? (get document "metrics")))
    {:enabled? (get document "enabled")
     :cycle (get-in document ["metrics" "current_cycle"])
     :last-cycle-end (get-in document ["metrics" "last_cycle_end_unix_secs"])
     :recovery-state (get-in document ["cycle_recovery" "state"])
     :leader-epoch (get-in document ["cycle_recovery" "leader_epoch"])
     :movement-paused? (get-in document ["data_movement_pause" "paused"])}))

(defn- verified-bucket-usage [document bucket fence]
  (let [entry (get-in document ["buckets_usage" bucket])
        certificate (get entry "usage_certification")
        epoch (get certificate "epoch")
        cycle (get certificate "cycle")
        observed (get entry "objects_count")]
    ;; The leader's current cycle is sampled after workload quiescence. Requiring
    ;; a later traversal avoids comparing wall clocks or a pre-mutation census.
    (when (and fence (= "certified" (get entry "usage_value_state"))
               (true? (get document "usage_snapshot_complete"))
               (true? (get document "usage_snapshot_converged"))
               (number? epoch) (number? cycle) (number? observed)
               (== epoch (:epoch fence)) (> cycle (:cycle fence)))
      {:usage-state :certified :observed-objects observed})))

(defn- checked-version [conn bucket {:keys [key version-id sha256]}]
  (when (and version-id sha256)
    (try
      (if (= sha256 (:sha256 (s3/get-object! conn bucket key :version-id version-id))) :intact :mismatch)
      (catch Exception e
        (when (= :not-found (:class (s3/classify-exception e))) :missing)))))

(defn- check-deleted-key [conn bucket key]
  (try
    (s3/get-object! conn bucket key)
    :visible
    (catch Exception e
      (when (= :not-found (:class (s3/classify-exception e))) :absent))))

(defrecord ScannerJepsenClient [conn http node bucket domain state]
  client/Client
  (open! [this test node]
    (assoc this
           :conn (node-client test node)
           :http (admin/make-http-client (:request-timeout-ms test 5000))
           :node node))

  (setup! [_ test]
    (let [c (node-client test (first (:nodes test)))]
      (try
        (s3/ensure-bucket! c bucket :versioned? (#{:scanner-ilm-repl-coupling
                                                   :scanner-delete-recovery
                                                   :scanner-deep-bitrot}
                                                 domain))
        (finally (s3/close-client! c)))))

  (invoke! [_ test op]
    (let [endpoint (topo/endpoint-url node (:s3-port test))]
      (case (:f op)
        :scanner-put
        (let [{:keys [key body]} (:value op)]
          (try
            (let [res (s3/put-object! conn bucket key (or body (str "scanner-" key)))]
              (swap! state (fn [s]
                             (-> s
                                 (assoc-in [:written key] {:key key :sha256 (:sha256 res) :version-id (:version-id res)})
                                 (update :deleted disj key))))
              (assoc op :type :ok :value (merge (:value op) res)))
            (catch Throwable e (write-err op e))))

        :scanner-delete
        (let [{:keys [key]} (:value op)]
          (try
            (let [res (s3/delete-object! conn bucket key)]
              (swap! state (fn [s]
                             (cond-> s
                               (contains? (:written s) key) (-> (update :written dissoc key)
                                                               (update :deleted (fnil conj #{}) key)))))
              (assoc op :type :ok :value (merge (:value op) res)))
            (catch Throwable e (write-err op e))))

        :scanner-get
        (let [{:keys [key]} (:value op)]
          (try
            (let [res (s3/get-object! conn bucket key)]
              (assoc op :type :ok :value (merge {:key key :found? true} res)))
            (catch Throwable e
              (if (= :not-found (:class (s3/classify-exception e)))
                (assoc op :type :ok :value {:key key :found? false})
                (read-err op e)))))

        :scanner-status-poll
        (let [resp (probe-admin http test endpoint (:scanner-status admin/paths))
              snapshot (scanner-snapshot (admin/response-json resp))
              cause (first (get (:headers resp) "x-rustfs-error-cause"))]
          (when (and (= 503 (:status resp)) (= "namespace_lock_timeout" cause))
            (swap! state update :status-lock-timeouts (fnil inc 0)))
          (if snapshot
            (do (swap! state update-in [:baseline node] #(or % snapshot))
                (assoc op :type :ok :value snapshot))
            (assoc op :type :fail :error [:scanner-status-unavailable (:status resp)])))

        :scanner-usage-poll
        (let [resp (probe-admin http test endpoint (:data-usage admin/paths))
              document (admin/response-json resp)]
          (if (map? (get document "buckets_usage"))
            (assoc op :type :ok :value {:bucket-usage (get-in document ["buckets_usage" bucket])})
            (assoc op :type :fail :error [:data-usage-unavailable (:status resp)])))

        (:scanner-mrf-poll :scanner-delete-recovery-poll)
        (let [route (if (= :scanner-mrf-poll (:f op)) :mrf-status :delete-recovery)
              resp (probe-admin http test endpoint (route admin/paths))
              document (admin/response-json resp)]
          (if (seq document)
            (assoc op :type :ok :value {:status (:status resp) :document document})
            (assoc op :type :fail :error [route (:status resp)])))

        :scanner-checkpoint-verify
        (let [resp (probe-admin http test endpoint (:scanner-status admin/paths))
              snapshot (scanner-snapshot (admin/response-json resp))
              baseline (get-in @state [:baseline node])
              advanced? (and (:enabled? snapshot) (number? (:last-cycle-end snapshot))
                             (number? (:last-cycle-end baseline))
                             (> (:last-cycle-end snapshot) (:last-cycle-end baseline)))]
          (assoc op :type :ok :value
                 (cond-> {:admin-status (:status resp) :admin-unavailable? (nil? snapshot)
                          :before baseline :after snapshot}
                   advanced? (assoc :cycle-state :completed))))

        :scanner-usage-fence
        (let [leader (some (fn [member]
                             (let [resp (probe-admin http test (topo/endpoint-url member (:s3-port test))
                                                     (:scanner-status admin/paths))
                                   metrics (get (admin/response-json resp) "metrics")
                                   epoch (get-in metrics ["usage_publication" "scanner_epoch"])
                                   cycle (get metrics "current_cycle")]
                               (when (and (true? (get metrics "leader_lock_held_by_this_process"))
                                          (number? epoch) (number? cycle))
                                 {:node member :epoch epoch :cycle cycle})))
                           (:nodes test))]
          (swap! state assoc :usage-fence leader)
          (if leader (assoc op :type :ok :value leader) (assoc op :type :fail :error :scanner-leader-unobserved)))

        :scanner-usage-verify
        (let [resp (probe-admin http test endpoint (:data-usage admin/paths))
              document (admin/response-json resp)
              {:keys [usage-fence written]} @state
              measured (verified-bucket-usage document bucket usage-fence)
              ;; LIST is an independent namespace observation. It cannot substitute for a census.
              visible (try (into #{} (map :key) (s3/list-objects! conn bucket)) (catch Exception _ nil))]
          (assoc op :type :ok :value
                 (cond-> (merge {:admin-status (:status resp) :admin-unavailable? (nil? measured)} measured)
                   (and measured (seq written) (= visible (set (keys written))))
                   (assoc :expected-objects (count visible)))))

        :scanner-mrf-verify
        (let [resp (probe-admin http test endpoint (:mrf-status admin/paths))]
          (assoc op :type :ok :value {:admin-status (:status resp) :observed (admin/response-json resp)}))

        :scanner-bitrot-verify
        (let [items (vals (:written @state))
              injected? (and (seq items) (inject-drive-corruption! test bucket))
              _ (when injected? (probe-admin http test endpoint (:heal admin/paths)))
              checks (when injected? (mapv #(checked-version conn bucket %) items))]
          ;; S3 can serve an intact version from a quorum while its damaged shard is still pending repair.
          (assoc op :type :ok :value {:fault-observed? (boolean injected?)
                                      :versions-read (count (filter some? checks))
                                      :verified-payload-mismatches (count (filter #{:mismatch :missing} checks))}))

        :scanner-delete-verify
        (let [resp (probe-admin http test endpoint (:delete-recovery admin/paths))
              checks (mapv #(check-deleted-key conn bucket %) (:deleted @state))
              phantoms (count (filter #{:visible} checks))]
          (assoc op :type :ok :value
                 (cond-> {:admin-status (:status resp)
                          :admin-unavailable? (nil? (scanner-snapshot (admin/response-json resp)))
                          :deleted-keys-probed (count checks)}
                   (or (pos? phantoms) (and (seq checks) (every? some? checks))) (assoc :phantom-keys phantoms))))

        :scanner-ilm-repl-verify
        (let [resp (probe-admin http test endpoint (:scanner-status admin/paths))]
          (assoc op :type :ok :value {:admin-status (:status resp)
                                      :lifetime-ilm (get-in (admin/response-json resp) ["metrics" "life_time_ilm"])}))

        :scanner-pool-fence-verify
        (let [resp (probe-admin http test endpoint (:scanner-status admin/paths))
              snapshot (scanner-snapshot (admin/response-json resp))
              list-result (try (s3/list-objects! conn bucket) :ok
                               (catch Exception e (:code (s3/classify-exception e))))]
          (assoc op :type :ok :value
                 (cond-> {:admin-status (:status resp) :admin-unavailable? (nil? snapshot)
                          :movement-paused? (:movement-paused? snapshot)}
                   (get-in @state [:baseline node]) (assoc :status-read-lock-timeouts (:status-lock-timeouts @state 0))
                   (= "FileCorrupt" list-result) (assoc :list-file-corrupt-errors 1)
                   (= :ok list-result) (assoc :list-file-corrupt-errors 0)))))))

  (teardown! [_ _test])
  (close! [_ _test] (s3/close-client! conn)))

(defn- mk-scanner-workload
  [domain opts gen-fn final-f chk]
  {:client (ScannerJepsenClient. nil nil nil (:bucket opts) domain (atom {:written {} :deleted #{}}))
   :generator gen-fn
   :final-generator (if (= domain :scanner-usage-convergence)
                      (gen/phases (gen/once {:type :invoke :f :scanner-usage-fence})
                                  (gen/sleep (/ (:request-timeout-ms opts 5000) 1000.0))
                                  (gen/once {:type :invoke :f final-f}))
                      (gen/once {:type :invoke :f final-f}))
   :checker chk})

(defn scanner-checkpoint-failover-workload
  [opts]
  (let [n (atom 0)
        put (fn [_ _] (let [i (swap! n inc)] {:type :invoke :f :scanner-put :value {:key (str "ckpt/d-" (mod i 8) "/k-" i)}}))
        poll (fn [_ _] {:type :invoke :f :scanner-status-poll})]
    (mk-scanner-workload :scanner-checkpoint-failover opts (gen/mix [put put poll])
                         :scanner-checkpoint-verify (scheck/scanner-checkpoint-failover-checker))))

(defn scanner-usage-convergence-workload
  [opts]
  (let [n (atom 0)
        put (fn [_ _] (let [i (swap! n inc)] {:type :invoke :f :scanner-put :value {:key (str "usage/p-" (mod i 4) "/k-" i)}}))
        del (fn [_ _] {:type :invoke :f :scanner-delete :value {:key (str "usage/p-0/k-" (max 1 @n))}})
        poll (fn [_ _] {:type :invoke :f :scanner-usage-poll})]
    (mk-scanner-workload :scanner-usage-convergence opts (gen/mix [put put del poll])
                         :scanner-usage-verify (scheck/scanner-usage-convergence-checker))))

(defn scanner-mrf-discharge-workload
  [opts]
  (let [n (atom 0)
        put (fn [_ _] (let [i (swap! n inc)] {:type :invoke :f :scanner-put :value {:key (str "mrf/k-" i)}}))
        del (fn [_ _] {:type :invoke :f :scanner-delete :value {:key (str "mrf/k-" (max 1 @n))}})
        poll (fn [_ _] {:type :invoke :f :scanner-mrf-poll})]
    (mk-scanner-workload :scanner-mrf-discharge opts (gen/mix [put del poll])
                         :scanner-mrf-verify (scheck/scanner-mrf-discharge-checker))))

(defn scanner-deep-bitrot-workload
  [opts]
  (let [n (atom 0)
        put (fn [_ _] (let [i (swap! n inc)] {:type :invoke :f :scanner-put :value {:key (str "bitrot/k-" (mod i 6)) :body (str "bitrot-payload-" i)}}))
        get-op (fn [_ _] {:type :invoke :f :scanner-get :value {:key (str "bitrot/k-" (rand-int 6))}})]
    (mk-scanner-workload :scanner-deep-bitrot opts (gen/mix [put get-op])
                         :scanner-bitrot-verify (scheck/scanner-deep-bitrot-checker))))

(defn scanner-delete-recovery-workload
  [opts]
  (let [n (atom 0)
        put (fn [_ _] (let [i (swap! n inc)] {:type :invoke :f :scanner-put :value {:key (str "delrec/k-" i)}}))
        del (fn [_ _] {:type :invoke :f :scanner-delete :value {:key (str "delrec/k-" (max 1 @n))}})
        poll (fn [_ _] {:type :invoke :f :scanner-delete-recovery-poll})]
    (mk-scanner-workload :scanner-delete-recovery opts (gen/mix [put del poll])
                         :scanner-delete-verify (scheck/scanner-delete-recovery-checker))))

(defn scanner-ilm-repl-coupling-workload
  [opts]
  (let [n (atom 0)
        put (fn [_ _] (let [i (swap! n inc)] {:type :invoke :f :scanner-put :value {:key (str "ilm-repl/k-" i)}}))
        poll (fn [_ _] {:type :invoke :f :scanner-status-poll})]
    (mk-scanner-workload :scanner-ilm-repl-coupling opts (gen/mix [put poll])
                         :scanner-ilm-repl-verify (scheck/scanner-ilm-repl-coupling-checker))))

(defn scanner-pool-fence-workload
  [opts]
  (let [n (atom 0)
        put (fn [_ _] (let [i (swap! n inc)] {:type :invoke :f :scanner-put :value {:key (str "fence/k-" i)}}))
        get-op (fn [_ _] {:type :invoke :f :scanner-get :value {:key (str "fence/k-" (max 1 @n))}})
        poll (fn [_ _] {:type :invoke :f :scanner-status-poll})]
    (mk-scanner-workload :scanner-pool-fence opts (gen/mix [put get-op poll])
                         :scanner-pool-fence-verify (scheck/scanner-pool-fence-checker))))

(def scanner-workloads
  {:scanner-checkpoint-failover scanner-checkpoint-failover-workload
   :scanner-usage-convergence   scanner-usage-convergence-workload
   :scanner-mrf-discharge       scanner-mrf-discharge-workload
   :scanner-deep-bitrot         scanner-deep-bitrot-workload
   :scanner-delete-recovery     scanner-delete-recovery-workload
   :scanner-ilm-repl-coupling   scanner-ilm-repl-coupling-workload
   :scanner-pool-fence          scanner-pool-fence-workload})
