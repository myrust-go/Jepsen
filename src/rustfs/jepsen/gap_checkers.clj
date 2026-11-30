(ns rustfs.jepsen.gap-checkers
  "Checkers for the gap workloads that the core/storage/enterprise suites did
  not close. A missing observation is `:unknown`. A violated invariant is
  false. Nothing here turns a missing fault or a missing fixture into a pass."
  (:require [jepsen.checker :as checker]
            [rustfs.jepsen.topology :as topo]))

(defn- ok-values
  [history f]
  (keep #(when (and (= :ok (:type %)) (= f (:f %))) (:value %)) history))

(defn- percentile
  [xs p]
  (when (seq xs)
    (let [s (vec (sort xs))
          idx (min (dec (count s)) (max 0 (int (Math/floor (* p (dec (count s)))))))]
      (nth s idx))))

(defn- concluded
  [errors samples]
  {:valid? (cond
             (seq errors) false
             (empty? samples) :unknown
             :else true)
   :errors (vec errors)})

(defn ec0-fail-closed-checker
  "Parity 0 (1x1 / EC:0): after the only data shard is removed, GET and Range
  GET must not return 200 or 206 (#9764)."
  []
  (reify checker/Checker
    (check [_ _ history _]
      (let [samples (ok-values history :ec0-probe)]
        (if (empty? samples)
          {:valid? :unknown :reason :ec0-not-run}
          (let [sample (last samples)
                parity (:parity sample)]
            (cond
              (not (and (number? parity) (zero? parity)))
              {:valid? :unknown :reason :ec0-requires-zero-parity-topology :parity parity}

              (not (:shard-removed? sample))
              {:valid? :unknown :reason :data-shard-not-removed :parity parity}

              :else
              (let [reads (or (:reads sample) [])
                    bad (for [r reads
                              :when (or (:found? r) (#{200 206} (:status r)))]
                          {:type :ec0-read-succeeded-without-shard
                           :op (:op r) :status (:status r)})]
                {:valid? (cond
                           (seq bad) false
                           (not= #{:get :range}
                                 (set (for [{:keys [op status]} reads
                                            :when (and (integer? status) (<= 400 status 599))]
                                        op))) :unknown
                           :else true)
                 :parity parity
                 :reads (count reads)
                 :errors (vec bad)}))))))))

(defn post-object-checker
  "Browser POST policy: success_action_status 204 returns 204 and the bytes
  round-trip; a bad signature is 403; success_action_redirect is honored."
  []
  (reify checker/Checker
    (check [_ _ history _]
      (let [samples (mapcat (fn [v]
                              (if (and (sequential? v) (not (map? v))) v [v]))
                            (ok-values history :post-object))]
        (if (empty? samples)
          {:valid? :unknown :reason :post-object-not-run}
          (let [by-kind (into {} (map (juxt :kind identity) samples))
                need [:success-204 :bad-signature :redirect]
                missing (remove #(contains? by-kind %) need)
                errors (concat
                        (when-let [s (:success-204 by-kind)]
                          (when-not (and (= 204 (:status s)) (:body-matches? s))
                            [{:type :post-object-success-action-status-failed
                              :status (:status s) :body-matches? (:body-matches? s)}]))
                        (when-let [s (:bad-signature by-kind)]
                          (when-not (= 403 (:status s))
                            [{:type :post-object-bad-signature-not-rejected :status (:status s)}]))
                        (when-let [s (:redirect by-kind)]
                          (when-not (#{301 302 303} (:status s))
                            [{:type :success-action-redirect-ignored :status (:status s)}])))]
            {:valid? (cond
                       (seq errors) false
                       (seq missing) :unknown
                       :else true)
             :missing (vec missing)
             :errors (vec errors)}))))))

(defn post-object-sts-checker
  "Form-only x-amz-security-token must be accepted (#9730). Without a real
  AssumeRole credential the result stays `:unknown`."
  []
  (reify checker/Checker
    (check [_ _ history _]
      (let [sample (last (ok-values history :post-object-sts))]
        (cond
          (nil? sample) {:valid? :unknown :reason :post-object-sts-not-run}
          (not (:sts-available? sample)) {:valid? :unknown :reason :assume-role-unavailable
                                          :status (:assume-status sample)}
          (and (= 204 (:status sample)) (:body-matches? sample) (:form-token-only? sample))
          {:valid? true :status 204}

          :else
          {:valid? false
           :errors [{:type :form-security-token-rejected
                     :status (:status sample)
                     :body (:body sample)}]})))))

(defn suspended-versioning-checker
  "After a suspended-versioning DELETE that follows a newer null version and
  an older null delete marker, the delete marker is the only latest and the
  default GET is absent (#9713)."
  []
  (reify checker/Checker
    (check [_ test history _]
      (let [writes (ok-values history :suspended-versioning)
            finals (ok-values history :suspended-read)
            samples (concat writes finals)
            expected (set (map #(topo/endpoint-url % (:s3-port test 9000)) (:nodes test)))
            observed (set (keep :endpoint finals))
            missing (remove observed expected)
            errors (for [s samples
                         :let [type (cond
                                      (#{200 206} (:get-status s)) :suspended-delete-left-newer-version
                                      (false? (:latest-is-delete-marker? s)) :suspended-latest-is-not-delete-marker
                                      (false? (:single-latest? s)) :suspended-multiple-latest)]
                         :when type]
                     {:type type :endpoint (:endpoint s) :version-id (:current-version-id s)})]
        {:valid? (cond
                   (empty? writes) :unknown
                   (seq errors) false
                   (or (empty? finals) (seq missing)
                       (not-every? #(and (= 404 (:get-status %))
                                         (:single-latest? %) (:latest-is-delete-marker? %))
                                   samples)) :unknown
                   :else true)
         :observations (count samples)
         :missing-endpoints (vec missing)
         :errors (vec errors)}))))

(defn memory-bound-checker
  "RSS after multipart create/complete/abort/delete must come back near the
  baseline. A short window that never reclaimed is `:unknown`, not a pass."
  []
  (reify checker/Checker
    (check [_ _ history _]
      (let [sample (last (ok-values history :memory-bound))]
        (cond
          (or (nil? sample)
              (not (pos-int? (:baseline-rss sample)))
              (not (pos-int? (:reclaim-rss sample))))
          {:valid? :unknown :reason :rss-samples-missing}

          (< (count (filter #(pos-int? (:rss %)) (:samples sample))) 3)
          {:valid? :unknown :reason :rss-window-too-short :samples (count (:samples sample))}

          :else
          (let [baseline (:baseline-rss sample)
                reclaim (:reclaim-rss sample)
                cap (+ baseline (max (long (* baseline 0.5)) (* 128 1024)))
                climbed? (> reclaim cap)]
            {:valid? (if climbed? false true)
             :baseline-rss baseline
             :reclaim-rss reclaim
             :peak-rss (:peak-rss sample)
             :window-ms (:window-ms sample)
             :errors (when climbed?
                       [{:type :multipart-rss-unbounded
                         :baseline baseline :after-reclaim reclaim :cap cap}])}))))))

(defn availability-checker
  "Head/GET split (#9518), multipart session latency when the volume is
  healthy (#8822), and PUT latency while one node is in SIGTERM but write
  quorum still holds (#9586)."
  []
  (reify checker/Checker
    (check [_ _ history _]
      (let [sample (last (ok-values history :availability))]
        (if (nil? sample)
          {:valid? :unknown :reason :availability-not-run}
          (let [pairs (or (:head-gets sample) [])
                parts (or (:multipart sample) [])
                graceful (:graceful sample)
                head-errors (for [p pairs
                                  :when (and (= 200 (:head-status p))
                                             (or (= 503 (:get-status p))
                                                 (not (:match? p))))]
                              {:type (if (= 503 (:get-status p))
                                       :head-ok-get-503
                                       :head-get-bytes-mismatch)
                               :key (:key p)
                               :get-status (:get-status p)
                               :get-code (:get-code p)})
                part-lats (keep :latency-ms parts)
                part-errors (cond
                              (< (count parts) 4)
                              [{:type :multipart-session-not-measured :samples (count parts)}]

                              (or (some #(= 503 (:status %)) parts)
                                  (and (percentile part-lats 0.50)
                                       (>= (percentile part-lats 0.50) 4000)))
                              [{:type :multipart-session-stall
                                :p50 (percentile part-lats 0.50)
                                :statuses (mapv :status parts)}]

                              :else [])
                graceful-errors (cond
                                  (or (nil? graceful) (:skipped? graceful) (not (:survives? graceful)))
                                  [{:type :graceful-stop-not-applicable
                                    :reason (:reason graceful :topology-loses-write-quorum)}]

                                  (< (or (:attempts graceful) 0) 4)
                                  [{:type :graceful-stop-not-measured}]

                                  (let [lats (or (:latencies graceful) [])
                                        p99 (percentile lats 0.99)
                                        timeouts (or (:lock-timeouts graceful) 0)
                                        attempts (:attempts graceful)]
                                    (or (and p99 (>= p99 4000))
                                        (>= timeouts (quot attempts 2))))
                                  [{:type :writes-stalled-during-graceful-stop
                                    :p99 (percentile (:latencies graceful) 0.99)
                                    :lock-timeouts (:lock-timeouts graceful)
                                    :attempts (:attempts graceful)}]

                                  :else [])
                hard (concat head-errors
                             (remove #(= :multipart-session-not-measured (:type %)) part-errors)
                             (remove #(#{:graceful-stop-not-applicable :graceful-stop-not-measured}
                                       (:type %))
                                     graceful-errors))
                incomplete (concat (filter #(= :multipart-session-not-measured (:type %)) part-errors)
                                   (filter #(#{:graceful-stop-not-applicable :graceful-stop-not-measured}
                                             (:type %))
                                           graceful-errors))]
            {:valid? (cond
                       (seq hard) false
                       (or (empty? pairs) (seq incomplete)) :unknown
                       :else true)
             :head-gets (count pairs)
             :multipart-p50 (percentile part-lats 0.50)
             :graceful-p99 (percentile (:latencies graceful) 0.99)
             :errors (vec (concat hard incomplete))}))))))

(defn bootstrap-checker
  "Interrupted first format, node rebuild, and a hostname that resolves off-box
  must not come up ready with zero local drives (#9270 #9509 #9511 #9627)."
  []
  (reify checker/Checker
    (check [_ _ history _]
      (let [sample (last (ok-values history :bootstrap))]
        (if (nil? sample)
          {:valid? :unknown :reason :bootstrap-not-run}
          (let [sections [:rebuild :dns-spoof :format-interrupt]
                missing (remove #(get-in sample [% :exercised?]) sections)
                errors (for [k sections
                             :let [s (get sample k)]
                             :when (:exercised? s)
                             :let [err (cond
                                         (:ready-with-zero-drives? s)
                                         {:type :ready-with-zero-drives :phase k}

                                         (and (= k :rebuild) (not (:marker-readable? s)))
                                         {:type :rebuilt-node-lost-cluster-metadata :phase k}

                                         (and (= k :format-interrupt) (:poisoned? s))
                                         {:type :interrupted-format-poisoned-cluster :phase k}

                                         (and (= k :dns-spoof) (not (:restored-io? s)))
                                         {:type :dns-spoof-did-not-recover :phase k})]
                             :when err]
                         err)]
            {:valid? (cond
                       (seq errors) false
                       (seq missing) :unknown
                       :else true)
             :missing (vec missing)
             :errors (vec errors)}))))))

(defn idle-drive-checker
  "An idle node must not mark a drive faulty (#9365)."
  []
  (reify checker/Checker
    (check [_ _ history _]
      (let [sample (last (ok-values history :idle-drive))]
        (cond
          (or (nil? sample) (not (:has-disk-field? sample)))
          {:valid? :unknown :reason :disk-health-not-reported}

          (pos? (or (:offline-disks sample) 0))
          {:valid? false
           :errors [{:type :idle-drive-marked-faulty :offline (:offline-disks sample)}]}

          :else {:valid? true :offline-disks 0 :waited-ms (:waited-ms sample)})))))

(defn ec1-heal-checker
  "On an EC:1 set, deleting one data shard must remain readable and heal must
  restore the shard (#8953). Other geometries are `:unknown`."
  []
  (reify checker/Checker
    (check [_ _ history _]
      (let [sample (last (ok-values history :ec1-heal))]
        (cond
          (nil? sample) {:valid? :unknown :reason :ec1-not-run}
          (not= 1 (:parity sample)) {:valid? :unknown :reason :requires-ec1-topology :parity (:parity sample)}
          (not (:shard-removed? sample)) {:valid? :unknown :reason :shard-not-removed}
          (not (:readable? sample))
          {:valid? false :errors [{:type :ec1-unreadable-after-shard-delete}]}

          (not (:healed? sample))
          {:valid? false :errors [{:type :ec1-heal-did-not-restore-shard}]}

          :else {:valid? true})))))

(defn list-pressure-checker
  "ListObjectsV2 must return every seeded key without 503. The default seed is
  not the 622k-object case; `:closes-9395?` is true only at that scale."
  []
  (reify checker/Checker
    (check [_ _ history _]
      (let [sample (last (ok-values history :list-pressure))]
        (if (nil? sample)
          {:valid? :unknown :reason :list-pressure-not-run}
          (let [{:keys [requested listed status duplicate? keys-match?]} sample
                errors (cond-> []
                         (and (integer? status) (not= 200 status))
                         (conj {:type (if (= 503 status) :list-objects-503 :list-objects-rejected)
                                :status status})

                         duplicate?
                         (conj {:type :list-duplicate-keys})

                         (false? keys-match?)
                         (conj {:type :list-seeded-keys-mismatch})

                         (and (integer? listed) (integer? requested) (not= listed requested))
                         (conj {:type :list-key-count-mismatch :requested requested :listed listed}))
                valid? (cond
                         (seq errors) false
                         (and (= 200 status) (pos-int? requested) (= requested listed)
                              (false? duplicate?) (true? keys-match?)) true
                         :else :unknown)]
            {:valid? valid?
             :requested requested :listed listed :latency-ms (:latency-ms sample)
             :closes-9395? (boolean (and (true? valid?) (>= requested 622000)))
             :errors errors}))))))

(defn rolling-binary-swap-checker
  []
  (reify checker/Checker
    (check [_ _ history _]
      (let [sample (last (ok-values history :rolling-binary-swap))]
        (cond
          (or (nil? sample) (:unconfigured? sample))
          {:valid? :unknown :reason (or (:reason sample) :alt-binary-required)}

          (not (:upgraded? sample))
          {:valid? :unknown :reason :binary-was-not-replaced}

          (nil? (:readable? sample))
          {:valid? :unknown :reason :marker-not-observed}

          (not (:readable? sample))
          {:valid? false :errors [{:type :rolling-binary-swap-lost-or-corrupt-object}]}

          :else {:valid? true :node (:node sample)})))))

(defn mixed-version-replication-checker
  "A delete on the source must become a delete marker on the other version
  (#9670). Without a second binary this stays `:unknown`."
  []
  (reify checker/Checker
    (check [_ _ history _]
      (let [sample (last (ok-values history :mixed-replication))]
        (cond
          (or (nil? sample) (:unconfigured? sample))
          {:valid? :unknown :reason (or (:reason sample) :alt-binary-required)}

          (not (:delete-converged? sample))
          {:valid? false
           :errors [{:type :cross-version-delete-replication-hung
                     :target-state (:target-state sample)}]}

          :else {:valid? true})))))

(defn s3-tables-merge-checker
  "Legal Iceberg overwrite/delete must succeed. An empty overwrite must be
  rejected. A 400 that is not the known empty-overwrite rejection, on a commit
  that carried a changed file, is the #9631 bug when the body says so;
  any other rejection of our payload stays `:unknown`."
  []
  (reify checker/Checker
    (check [_ _ history _]
      (let [sample (last (ok-values history :s3-tables-merge))]
        (cond
          (or (nil? sample) (:unconfigured? sample))
          {:valid? :unknown :reason (or (:reason sample) :catalog-unavailable)}

          (not (true? (:manifest-fixture-verified? sample)))
          {:valid? :unknown :reason :iceberg-manifest-fixture-required}

          (:empty-overwrite-accepted? sample)
          {:valid? false :errors [{:type :empty-overwrite-accepted}]}

          (:nonempty-rejected-as-unchanged? sample)
          {:valid? false :errors [{:type :merge-rejected-despite-changed-files
                                   :body (:nonempty-body sample)}]}

          (not (:nonempty-accepted? sample))
          {:valid? :unknown :reason :overwrite-payload-not-accepted
           :status (:nonempty-status sample) :body (:nonempty-body sample)}

          (not (:delete-succeeded? sample))
          {:valid? false :errors [{:type :table-delete-failed :status (:delete-status sample)}]}

          (not (:absent-after-delete? sample))
          {:valid? false :errors [{:type :table-visible-after-delete}]}

          :else {:valid? true :version-token (:version-token sample)})))))

(defn replication-guards-checker
  "Delete-marker replication disabled must not delete the target (#5442).
  A session token sent to the target admin API must still be there when the
  API echoes credentials (#6826)."
  []
  (reify checker/Checker
    (check [_ _ history _]
      (let [sample (last (ok-values history :replication-guards))]
        (cond
          (or (nil? sample) (:unconfigured? sample))
          {:valid? :unknown :reason (or (:reason sample) :replication-not-configured)}

          (:target-delete-marker? sample)
          {:valid? false :errors [{:type :delete-replicated-while-disabled}]}

          (and (:session-token-sent? sample)
               (:credentials-echoed? sample)
               (not (:session-token-echoed? sample)))
          {:valid? false :errors [{:type :replication-target-dropped-session-token}]}

          (not (:put-visible? sample))
          {:valid? :unknown :reason :replica-put-not-observed}

          (not (:source-delete-done? sample))
          {:valid? :unknown :reason :source-delete-not-observed}

          :else {:valid? true :token-observed? (:session-token-echoed? sample)})))))

(defn oidc-minimal-discovery-checker
  "A workload-identity provider that publishes issuer + JWKS (and the signing
  alg) and is hidden from the console must still AssumeRoleWithWebIdentity.
  A wrong audience must fail (#7330)."
  []
  (reify checker/Checker
    (check [_ _ history _]
      (let [sample (last (ok-values history :oidc-minimal))]
        (cond
          (or (nil? sample) (:unconfigured? sample))
          {:valid? :unknown :reason (or (:reason sample) :oidc-provider-not-configured)}

          (:discovery-rejected? sample)
          {:valid? false :errors [{:type :minimal-discovery-rejected :body (:discovery-body sample)}]}

          (not (:good-accepted? sample))
          {:valid? false :errors [{:type :minimal-discovery-assume-role-denied
                                   :status (:good-status sample)}]}

          (:bad-aud-accepted? sample)
          {:valid? false :errors [{:type :wrong-audience-accepted}]}

          :else {:valid? true})))))

(defn pool-hot-reload-checker
  "Qualify an externally staged pool expansion only when the reload response
  records an actual change and the endpoint keeps its PID and object listing."
  []
  (reify checker/Checker
    (check [_ _ history _]
      (let [sample (last (ok-values history :hot-reload))
            status (:api-status sample)
            reload (:reload sample)
            before (get reload "previousPoolCount")
            after (get reload "newPoolCount")
            old-gen (get reload "previousGeneration")
            new-gen (get reload "newGeneration")
            pids [(:pid-before sample) (:pid-after sample)]]
        (cond
          (not (and (integer? status) (<= 200 status 299)
                    (true? (get reload "reloaded"))))
          {:valid? :unknown :reason :pool-reload-not-observed :status status}

          (not (and (integer? before) (integer? after) (< 0 before after)
                    (integer? old-gen) (integer? new-gen) (< old-gen new-gen)))
          {:valid? :unknown :reason :pool-expansion-not-observed}

          (false? (get reload "zeroDowntime"))
          {:valid? false :errors [{:type :reload-reported-downtime}]}

          (false? (:list-ok? sample))
          {:valid? false :errors [{:type :hot-reload-list-diverged}]}

          (not-every? #(re-matches #"[1-9][0-9]*" (str %)) pids)
          {:valid? :unknown :reason :pid-not-observed}

          (not= (first pids) (last pids))
          {:valid? false :errors [{:type :hot-reload-restarted-main-pid :pids pids}]}

          (and (true? (get reload "zeroDowntime")) (true? (:list-ok? sample)))
          {:valid? true :pid (:pid-after sample)}

          :else {:valid? :unknown :reason :incomplete-reload-evidence})))))

(defn copy-object-checker
  []
  (reify checker/Checker
    (check [_ _ history _]
      (let [sample (last (ok-values history :copy-object))]
        (if (nil? sample)
          {:valid? :unknown :reason :copy-object-not-run}
          (let [errors (cond-> []
                         (not (:sha-matches? sample))
                         (conj {:type :copy-payload-mismatch})

                         (not (:metadata-matches? sample))
                         (conj {:type :copy-metadata-dropped :metadata (:metadata sample)})

                         (not (:conflict-rejected? sample))
                         (conj {:type :conditional-copy-ignored-if-match})

                         (not (:part-copy-visible? sample))
                         (conj {:type :upload-part-copy-not-visible})

                         (and (number? (:select-status sample))
                              (<= 200 (:select-status sample) 299)
                              (not (:select-matched? sample)))
                         (conj {:type :select-object-mismatch :status (:select-status sample)}))]
            {:valid? (if (seq errors) false true)
             :select-not-implemented? (:select-not-implemented? sample)
             :errors errors}))))))

(defn conditional-get-checker
  "Quoted and unquoted ETags, If-None-Match, and conditional GET metadata
  (#1458 #9136)."
  []
  (reify checker/Checker
    (check [_ _ history _]
      (let [sample (last (ok-values history :conditional-get))]
        (if (or (nil? sample) (not (:exercised? sample)))
          {:valid? :unknown :reason :conditional-get-not-run}
          (let [need [:quoted-none-match-304 :unquoted-none-match-304
                      :unquoted-if-match-200 :wrong-if-match-412
                      :metadata-preserved?]
                missing (remove #(true? (get sample %)) need)]
            {:valid? (if (seq missing) false true)
             :errors (when (seq missing)
                       [{:type :conditional-request-mismatch :failed (vec missing)}])}))))))

(defn create-bucket-checker
  "CreateBucket forms used by AWS SDK and Terraform must not return 501 (#2079)."
  []
  (reify checker/Checker
    (check [_ _ history _]
      (let [sample (last (ok-values history :create-bucket))]
        (if (nil? sample)
          {:valid? :unknown :reason :create-bucket-not-run}
          (let [variants (or (:variants sample) [])
                errors (for [v variants
                             :when (or (= 501 (:status v))
                                       (not (#{200 409} (:status v))))]
                         {:type (if (= 501 (:status v)) :create-bucket-not-implemented :create-bucket-rejected)
                          :name (:name v) :status (:status v) :body (:body v)})]
            {:valid? (cond
                       (seq errors) false
                       (< (count variants) 3) :unknown
                       :else true)
             :errors (vec errors)}))))))

(defn presign-checker
  "A correctly formatted presigned GET/PUT must succeed, including a small
  x-amz-date skew inside the signature lifetime (#9336)."
  []
  (reify checker/Checker
    (check [_ _ history _]
      (let [sample (last (ok-values history :presign))]
        (if (nil? sample)
          {:valid? :unknown :reason :presign-not-run}
          (let [errors (cond-> []
                         (not (:get-ok? sample))
                         (conj {:type :presigned-get-rejected :status (:get-status sample)})

                         (not (:skewed-ok? sample))
                         (conj {:type :presigned-date-skew-rejected :status (:skewed-status sample)})

                         (not (:garbage-rejected? sample))
                         (conj {:type :presigned-garbage-date-accepted :status (:garbage-status sample)})

                         (not (:put-ok? sample))
                         (conj {:type :presigned-put-rejected :status (:put-status sample)}))]
            {:valid? (if (seq errors) false true)
             :errors errors}))))))
