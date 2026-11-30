(ns rustfs.jepsen.core
  "CLI entry point for the official RustFS Jepsen verification suite."
  (:gen-class)
  (:require [clojure.string :as str]
            [jepsen.checker :as checker]
            [jepsen.checker.timeline :as timeline]
            [jepsen.cli :as cli]
            [jepsen.generator :as gen]
            [jepsen.nemesis :as nemesis]
            [jepsen.nemesis.combined :as nc]
            [rustfs.jepsen.s3 :as s3]
            [jepsen.os :as os]
            [jepsen.os.debian :as debian]
            [jepsen.tests :as tests]
            [rustfs.jepsen.checker :as rcheck]
            [rustfs.jepsen.db :as rdb]
            [rustfs.jepsen.nemesis :as rnem]
            [rustfs.jepsen.topology :as topo]
            [rustfs.jepsen.workloads :as rwork])
  (:import [java.net URI]))

(defn parse-csv-keywords
  [s]
  (if (or (nil? s) (str/blank? s) (= "none" (str/lower-case (str/trim s))))
    #{}
    (->> (str/split s #",")
         (map str/trim)
         (remove str/blank?)
         (map keyword)
         set)))

(defn- s3-endpoint? [endpoint]
  (try
    (let [uri (URI/create endpoint)]
      (and (#{"http" "https"} (.getScheme uri)) (.getHost uri)
           (#{"" "/"} (.getPath uri))
           (not-any? some? [(.getUserInfo uri) (.getQuery uri) (.getFragment uri)])))
    (catch IllegalArgumentException _ false)))

(defn parse-env-kv
  "Parse a `KEY=VALUE` string into `[key value]`, returning `nil` if malformed."
  [s]
  (when (string? s)
    (let [idx (str/index-of s "=")]
      (when (and idx (pos? idx))
        (let [k (str/trim (subs s 0 idx))
              v (subs s (inc idx))]
          (when-not (str/blank? k)
            [k v]))))))

(def ^:private expand-from-single-pool-workloads
  #{:expansion-decommission-all-features
    :expansion-rebalance-all-features})

(defn parse-csv-hosts
  [s]
  (if (or (nil? s) (str/blank? s))
    []
    (->> (str/split s #",")
         (map str/trim)
         (remove str/blank?)
         vec)))

(def cli-opts
  [[nil "--topology TOPO" "RustFS cluster topology (4x4, 3x2, 4x2, dual-3x2, 6x2, 2site)."
    :default :4x4
    :parse-fn keyword
    :validate [(into #{:6x2 :2site} (keys topo/topologies)) "Unknown RustFS topology."]]

   ["-w" "--workload NAME" "Workload to execute (6 core + 6 storage + 19 enterprise + 9 scanner + 2 composite = 42 workloads)."
    :default :register
    :parse-fn keyword
    :validate [rwork/workloads (str "Must be one of: " (str/join ", " (sort (map name (keys rwork/workloads)))))]]

   [nil "--pools COUNT" "Number of erasure pools in the cluster (e.g. 2 for 3x2->6x2 or 4x4->8x4 expansion)."
    :default 1
    :parse-fn #(Long/parseLong %)
    :validate [pos? "Must be at least 1."]]

   [nil "--suite SUITE" "Workload suite for test-all (core, storage, enterprise, scanner, scanner-full, composite, all)."
    :default :core
    :parse-fn keyword
    :validate [#{:core :storage :enterprise :scanner :scanner-full :composite :all}
               "Must be one of: core, storage, enterprise, scanner, scanner-full, composite, all."]]

   [nil "--faults LIST" (str "Comma-separated nemesis faults ("
                             (str/join "," (sort (map name rnem/supported-faults)))
                             ",none).")
    :default #{:partition :kill :pause :packet}
    :parse-fn parse-csv-keywords
    :validate [#(every? rnem/supported-faults %)
               (str "Use " (str/join "," (sort (map name rnem/supported-faults))) " or none.")]]

   [nil "--kill-targets LIST" "Comma-separated targets for :kill nemesis (one,minority,majority,all)."
    :default [:one]
    :parse-fn #(vec (parse-csv-keywords %))
    :validate [#(and (seq %) (every? #{:one :minority :majority :all :primaries :random} %))
               "Use one, minority, majority, all, primaries, or random."]]

   [nil "--enospc-max-mb MB" "Safety cap in MiB for the :disk-full ENOSPC balloon file."
    :default 6144
    :parse-fn #(Long/parseLong %)
    :validate [pos? "Must be positive."]]

   [nil "--slow-disk-mbps MBPS" "Target read bandwidth (MiB/s) for :slow-disk HDD gray-failure throttling (write capped at half)."
    :default 4
    :parse-fn #(Long/parseLong %)
    :validate [pos? "Must be positive."]]

   [nil "--slow-disk-iops IOPS" "Target read IOPS limit for :slow-disk HDD gray-failure throttling (write capped at half)."
    :default 40
    :parse-fn #(Long/parseLong %)
    :validate [pos? "Must be positive."]]

   [nil "--clock-jump-days DAYS" "Forward wall-clock jump in days for :clock-jump WORM/ILM compliance attacks (independent VMs only)."
    :default 45
    :parse-fn #(Long/parseLong %)
    :validate [pos? "Must be positive."]]

   [nil "--clock-jump-scope SCOPE" "Scope for :clock-jump nemesis (single or cluster)."
    :default :single
    :parse-fn keyword
    :validate [#{:single :cluster} "Must be one of: single, cluster."]]

   [nil "--rustfs-env K=V" "Extra RustFS server environment variable (repeatable, e.g. --rustfs-env RUSTFS_SCANNER_SPEED=default)."
    :default {}
    :parse-fn parse-env-kv
    :validate [some? "Use KEY=VALUE format (e.g. RUSTFS_SCANNER_SPEED=default)."]
    :assoc-fn (fn [m k [ek ev]] (update m k (fnil assoc {}) (keyword ek) ev))]

   [nil "--baseline-secs SEC" "Baseline phase duration in seconds for phased SLA workloads (e.g. :scanner-foreground-sla)."
    :default 60
    :parse-fn #(Long/parseLong %)
    :validate [pos? "Must be positive."]]

   [nil "--sla-p99-ratio RATIO" "Max allowed P99 latency inflation ratio (active / baseline) for foreground SLA checks."
    :default 1.20
    :parse-fn #(Double/parseDouble %)
    :validate [pos? "Must be positive."]]

   [nil "--sla-p99-ms MS" "Optional absolute ceiling in milliseconds on active-phase P99 foreground latency."
    :default nil
    :parse-fn #(Double/parseDouble %)
    :validate [pos? "Must be positive."]]

   [nil "--sla-min-tput-ratio RATIO" "Minimum allowed foreground throughput retention ratio (active / baseline, in (0, 1])."
    :default 0.92
    :parse-fn #(Double/parseDouble %)
    :validate [#(and (pos? %) (<= % 1.0)) "Must be in (0, 1]."]]

   [nil "--metrics-path PATH" "HTTP path for scraping Prometheus metrics from RustFS nodes."
    :default "/metrics"
    :validate [#(and (string? %) (str/starts-with? % "/")) "Must start with '/'."]]

   [nil "--webhook-advertise-host HOST" "Hostname or IP that RustFS nodes use to reach Jepsen's embedded notification webhook sink."
    :default "control"]

   [nil "--replication-target-endpoint URL" "Optional external S3 endpoint for bucket-replication target bucket (defaults to cluster node 1)."
    :validate [s3-endpoint? "Use an HTTP or HTTPS endpoint without credentials, query parameters or a path."]]

   [nil "--replication-target-bucket NAME" "Optional pre-named target bucket for bucket-replication (defaults to <bucket>-replica)."]

   [nil "--knossos-time-limit-ms MS" "Per-key Knossos linearizability search budget in milliseconds."
    :default 30000
    :parse-fn #(Long/parseLong %)
    :validate [pos? "Must be positive."]]

   [nil "--multipart-part-bytes BYTES" "Minimum non-final part size for multipart uploads (at least 5 MiB)."
    :default 5242880
    :parse-fn #(Long/parseLong %)
    :validate [#(>= % 5242880) "S3/RustFS requires non-final multipart parts >= 5242880 bytes (5 MiB)."]]

   [nil "--sse-mode MODE" "Server-side encryption mode for core & composite workloads (none, sse-s3, sse-c, sse-kms)."
    :default :none
    :parse-fn #(keyword (str/lower-case (str/trim %)))
    :validate [s3/supported-sse-modes
               "Must be one of: none, sse-s3, sse-c, sse-kms."]]

   [nil "--kms-key-id KEY_ID" "Optional KMS key ID or ARN (enables sse-kms when set)."
    :default nil]

   [nil "--upgrade-from-binary PATH" "Baseline (OLD) Linux rustfs binary path for the rolling-upgrade workload."
    :default nil]

   [nil "--upgrade-to-binary PATH" "Target (NEW) Linux rustfs binary path for the rolling-upgrade workload."
    :default nil]

   [nil "--peer-endpoint URL" "Peer cluster S3/Admin endpoint (e.g. http://site-b-n1:9000) for site/bucket replication."
    :default nil]

   [nil "--peer-nodes LIST" "Optional comma-separated SSH hosts to auto-bootstrap as peer cluster on 2site topology."
    :default []
    :parse-fn parse-csv-hosts]

   [nil "--tier-endpoint URL" "Remote S3 cold-tier endpoint (e.g. http://cold-tier:9000) for tiering & restore workloads."
    :default nil]

   [nil "--tier-node HOST" "Optional SSH host to auto-bootstrap as remote S3 cold-tier node on 2site topology."
    :default nil]

   [nil "--version VER" "RustFS release version to install (when --local-binary is not set)."
    :default "1.0.7"]

   [nil "--local-binary PATH" "Path to a locally built Linux rustfs binary to deploy instead of downloading a release."
    :default nil]

   [nil "--host-template FMT" "Hostname template for auto-populated topology nodes."
    :default "n%d"]

   [nil "--s3-port PORT" "RustFS S3 HTTP port."
    :default 9000
    :parse-fn #(Long/parseLong %)]

   [nil "--access-key KEY" "RustFS root access key."
    :default "rustfsadmin"]

   [nil "--secret-key SECRET" "RustFS root secret key."
    :default "rustfsadmin"]

   [nil "--rpc-secret SECRET" "Shared RUSTFS_RPC_SECRET for internode auth. RustFS cannot derive one from the default rustfsadmin credential pair."
    :default "jepsen-rpc-secret"
    :validate [#(and (string? %) (not (str/blank? %)) (not= "rustfsadmin" %))
               "Must be non-empty and must not be rustfsadmin."]]

   [nil "--bucket NAME" "Target S3 bucket name for this test."
    :default "jepsen"]

   [nil "--site-peer-endpoint URL" "S3 endpoint of a preconfigured site-replication peer, using the test credentials."
    :validate [s3-endpoint? "Use an HTTP or HTTPS endpoint without credentials, query parameters or a path."]]

   [nil "--site-peer-bucket NAME" "Preconfigured bucket on the site-replication peer."]

   [nil "--migration-fixture-key KEY" "Known source-only object key in a preconfigured migration bucket."]

   [nil "--migration-fixture-sha256 HEX" "Expected SHA-256 of the source-only migration fixture."
    :validate [#(re-matches #"[0-9a-f]{64}" %) "Must be a lowercase SHA-256 digest."]]

   [nil "--transition-storage-class CLASS" "Expected storage class of a preconfigured lifecycle transition."]

   ["-r" "--rate HZ" "Target client request rate in operations per second."
    :default 10
    :parse-fn read-string
    :validate [#(and (number? %) (pos? %)) "Must be a positive number."]]

   [nil "--nemesis-interval SEC" "Seconds between nemesis fault injections."
    :default 12
    :parse-fn #(Long/parseLong %)
    :validate [pos? "Must be positive."]]

   [nil "--key-count N" "Number of distinct object keys for multi-key workloads."
    :default 4
    :parse-fn #(Long/parseLong %)
    :validate [pos? "Must be positive."]]

   [nil "--request-timeout-ms MS" "Per-request S3 HTTP/socket timeout in milliseconds."
    :default 5000
    :parse-fn #(Long/parseLong %)
    :validate [pos? "Must be positive."]]

   [nil "--skip-os-setup" "Use jepsen.os/noop when target VMs/containers are already provisioned."
    :default false]])

(defn rustfs-test
  "Construct a complete Jepsen test map for RustFS (invoking the workload
  constructor exactly once)."
  [opts]
  (let [layout (:topology opts)
        opts (case layout
               :6x2 (assoc opts :topology :3x2 :pools 2)
               :2site (let [peers (or (seq (:peer-nodes opts)) ["site-b-n1" "site-b-n2" "site-b-n3"])
                            tier (or (:tier-node opts) "cold-tier")
                            port (:s3-port opts 9000)]
                        (assoc opts :topology :3x2 :pools 1
                               :peer-nodes (vec peers) :tier-node tier
                               :peer-endpoint (or (:peer-endpoint opts) (topo/endpoint-url (first peers) port))
                               :tier-endpoint (or (:tier-endpoint opts) (topo/endpoint-url tier port))))
               opts)
        expand-single? (contains? expand-from-single-pool-workloads (:workload opts))
        pools (if expand-single?
                (max 2 (long (:pools opts 2)))
                (long (:pools opts 1)))
        active-pools-atom (atom (if expand-single? 1 pools))
        dynamic-env-atom (atom {})
        nodes (topo/resolve-nodes (:nodes opts) (:topology opts) (:host-template opts) pools)
        aux (cond-> (vec (:peer-nodes opts)) (:tier-node opts) (conj (:tier-node opts)))
        _ (when-not (= (count (into nodes aux)) (count (set (into nodes aux))))
            (throw (ex-info "Primary nodes, peer nodes and tier host must be distinct." {:nodes nodes :aux aux})))
        db-impl (rdb/db)
        opts' (assoc opts
                     :pools pools
                     :active-pools-atom active-pools-atom
                     :dynamic-env-atom dynamic-env-atom
                     :nodes nodes
                     :db db-impl)
        workload ((get rwork/workloads (:workload opts')) opts')
        base-pkg (rnem/build-nemesis-package opts')
        nem-pkg (if-let [pkg (:nemesis-package workload)]
                  (nc/compose-packages [base-pkg pkg])
                  base-pkg)
        full-nemesis (if (:final-generator nem-pkg)
                       (nemesis/compose
                        {(set (nemesis/fs (:nemesis nem-pkg))) (:nemesis nem-pkg)
                         #{:wait-cluster-ready} (rnem/readiness-barrier-nemesis)})
                       (:nemesis nem-pkg))
        client-gen (->> (:generator workload)
                        (gen/stagger (/ 1.0 (:rate opts')))
                        (gen/time-limit (:time-limit opts')))
        ;; A distant scheduled fault must not end the client phase while all
        ;; client threads are waiting for their current requests to complete.
        during-gen (if-let [nem-gen (:generator nem-pkg)]
                     (gen/nemesis (gen/time-limit (:time-limit opts') nem-gen) client-gen)
                     client-gen)
        recovery-gen (gen/phases
                      (gen/log "Healing all nemesis faults")
                      (when-let [final-nem (:final-generator nem-pkg)]
                        (gen/phases
                         (gen/nemesis final-nem)
                         (gen/sleep 5)
                         (gen/log "Verifying post-heal S3 readiness across all cluster nodes")
                         (gen/nemesis {:type :info :f :wait-cluster-ready}))))
        warmup (gen/clients (:warmup-generator workload))
        full-gen (if-let [phased-fn (:phased-generator-fn workload)]
                   (phased-fn opts' nem-pkg recovery-gen)
                   (if-let [fg (:final-generator workload)]
                     (gen/phases warmup during-gen
                                 recovery-gen
                                 (gen/log "Running final post-heal verification")
                                 (gen/clients fg))
                     (gen/phases warmup during-gen recovery-gen)))]
    (merge tests/noop-test
           opts'
           (cond-> {:name (str "rustfs-" (name layout) "-" (name (:workload opts')))
                    :os (if (:skip-os-setup opts') os/noop debian/os)
                    :db db-impl
                    :client (:client workload)
                    :nemesis full-nemesis
                    :pure-generators true
                    :plot {:nemeses (:perf nem-pkg)}
                    :checker (checker/compose
                              {:perf (checker/perf {:nemeses (:perf nem-pkg)})
                               :stats (rcheck/operation-stats-checker)
                               :exceptions (checker/unhandled-exceptions)
                               :nemesis-exceptions (rcheck/nemesis-exceptions-checker)
                               :timeline (timeline/html)
                               :workload (:checker workload)})
                    :generator full-gen}
             (:db-env workload) (assoc :workload-db-env (:db-env workload))
             (:silent-bitrot-buckets workload) (assoc :silent-bitrot-buckets (:silent-bitrot-buckets workload))))))

(defn all-tests
  "Matrix of workloads for `lein run test-all` selected by `--suite`."
  [opts]
  (let [selected (case (:suite opts :core)
                   :core (keys rwork/core-workloads)
                   :storage (sort (keys rwork/storage-workloads))
                   :enterprise (sort (keys rwork/enterprise-workloads))
                   :scanner (sort (keys rwork/scanner-workloads))
                   :scanner-full (sort (keys rwork/scanner-full-workloads))
                   :composite (sort (keys rwork/composite-workloads))
                   :all (sort (keys rwork/workloads)))]
    (for [w selected]
      (rustfs-test (assoc opts :workload w)))))

(defn -main
  [& args]
  (cli/run!
   (merge (cli/single-test-cmd {:test-fn rustfs-test :opt-spec cli-opts})
          (cli/test-all-cmd {:tests-fn all-tests :opt-spec cli-opts})
          (cli/serve-cmd))
   args))
