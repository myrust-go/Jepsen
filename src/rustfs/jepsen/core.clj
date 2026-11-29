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
            [jepsen.os :as os]
            [jepsen.os.debian :as debian]
            [jepsen.tests :as tests]
            [rustfs.jepsen.checker :as rcheck]
            [rustfs.jepsen.db :as rdb]
            [rustfs.jepsen.nemesis :as rnem]
            [rustfs.jepsen.s3 :as s3]
            [rustfs.jepsen.topology :as topo]
            [rustfs.jepsen.workloads :as rwork]))

(defn parse-csv-keywords
  [s]
  (if (or (nil? s) (str/blank? s) (= "none" (str/lower-case (str/trim s))))
    #{}
    (->> (str/split s #",")
         (map str/trim)
         (remove str/blank?)
         (map keyword)
         set)))

(defn parse-csv-hosts
  [s]
  (if (or (nil? s) (str/blank? s))
    []
    (->> (str/split s #",")
         (map str/trim)
         (remove str/blank?)
         vec)))

(def cli-opts
  [[nil "--topology TOPO" "RustFS cluster topology (4x4, 3x2, 4x2)."
    :default :4x4
    :parse-fn keyword
    :validate [topo/topologies (str "Must be one of: " (str/join ", " (map name (keys topo/topologies))))]]

   ["-w" "--workload NAME" "Workload to execute (6 core + 19 enterprise + 7 scanner + 2 composite workloads)."
    :default :register
    :parse-fn keyword
    :validate [rwork/workloads (str "Must be one of: " (str/join ", " (sort (map name (keys rwork/workloads)))))]]

   [nil "--pools COUNT" "Number of erasure pools in the cluster (e.g. 2 for 3x2->6x2 or 4x4->8x4 expansion)."
    :default 1
    :parse-fn #(Long/parseLong %)
    :validate [pos? "Must be at least 1."]]

   [nil "--suite SUITE" "Workload suite for test-all (core, enterprise, scanner, composite, all)."
    :default :core
    :parse-fn keyword
    :validate [#{:core :enterprise :scanner :composite :all}
               "Must be one of: core, enterprise, scanner, composite, all."]]

   [nil "--faults LIST" "Comma-separated nemesis faults (partition,kill,pause,packet,drive,slow-drive,flakey-drive,clock,none)."
    :default #{:partition :kill :pause :packet :drive}
    :parse-fn parse-csv-keywords
    :validate [#(every? rnem/supported-faults %)
               "Use partition,kill,pause,packet,drive,slow-drive,flakey-drive,clock or none."]]

   [nil "--sse-mode MODE" "Server-side encryption mode for core & composite workloads (none, sse-s3, sse-c, sse-kms)."
    :default :none
    :parse-fn #(keyword (str/lower-case (str/trim %)))
    :validate [s3/supported-sse-modes
               "Must be one of: none, sse-s3, sse-c, sse-kms."]]

   [nil "--kms-key-id KEY_ID" "Optional KMS key ID or ARN (enables sse-kms when set)."
    :default nil]

   [nil "--version VER" "RustFS release version to install (when --local-binary is not set)."
    :default "1.0.7"]

   [nil "--local-binary PATH" "Path to a locally built Linux rustfs binary to deploy instead of downloading a release."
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
  "Construct a complete Jepsen test map for RustFS."
  [opts]
  (let [prelim-w ((get rwork/workloads (:workload opts)) opts)
        pools (if (:expand-from-single-pool? prelim-w)
                (max 2 (long (:pools opts 2)))
                (long (:pools opts 1)))
        active-pools-atom (atom (if (:expand-from-single-pool? prelim-w) 1 pools))
        nodes (topo/resolve-nodes (:nodes opts) (:topology opts) (:host-template opts) pools)
        db-impl (rdb/db)
        opts' (assoc opts
                     :pools pools
                     :active-pools-atom active-pools-atom
                     :nodes nodes
                     :db db-impl)
        workload ((get rwork/workloads (:workload opts')) opts')
        base-nem-pkg (rnem/build-nemesis-package opts')
        nem-pkg (if-let [w-nem (:nemesis-package workload)]
                  (nc/compose-packages [base-nem-pkg w-nem])
                  base-nem-pkg)
        full-nemesis (if (:final-generator nem-pkg)
                       (nemesis/compose
                        {(nemesis/fs (:nemesis nem-pkg)) (:nemesis nem-pkg)
                         #{:wait-cluster-ready} (rnem/readiness-barrier-nemesis)})
                       (:nemesis nem-pkg))
        client-gen (->> (:generator workload)
                        (gen/stagger (/ 1.0 (:rate opts'))))
        during-gen (->> (if-let [nem-gen (:generator nem-pkg)]
                          (gen/nemesis nem-gen client-gen)
                          client-gen)
                        (gen/time-limit (:time-limit opts')))
        recovery-gen (gen/phases
                      (gen/log "Healing all nemesis faults")
                      (when-let [final-nem (:final-generator nem-pkg)]
                        (gen/phases
                         (gen/nemesis final-nem)
                         (gen/sleep 5)
                         (gen/log "Verifying post-heal S3 readiness across all cluster nodes")
                         (gen/nemesis {:type :info :f :wait-cluster-ready}))))
        full-gen (if-let [fg (:final-generator workload)]
                   (gen/phases during-gen
                               recovery-gen
                               (gen/log "Running final post-heal verification")
                               (gen/clients fg))
                   (gen/phases during-gen recovery-gen))]
    (merge tests/noop-test
           opts'
           {:name (str "rustfs-" (name (:topology opts')) "-" (name (:workload opts')))
            :os (if (:skip-os-setup opts') os/noop debian/os)
            :db db-impl
            :client (:client workload)
            :nemesis full-nemesis
            :pure-generators true
            :plot {:nemeses (:perf nem-pkg)}
            :checker (checker/compose
                      {:perf (checker/perf {:nemeses (:perf nem-pkg)})
                       :stats (checker/stats)
                       :exceptions (checker/unhandled-exceptions)
                       :nemesis-exceptions (rcheck/nemesis-exceptions-checker)
                       :timeline (timeline/html)
                       :workload (:checker workload)})
            :generator full-gen})))

(defn all-tests
  "Matrix of workloads for `lein run test-all` selected by `--suite`."
  [opts]
  (let [selected (case (:suite opts :core)
                   :core (sort (keys rwork/core-workloads))
                   :enterprise (sort (keys rwork/enterprise-workloads))
                   :scanner (sort (keys rwork/scanner-workloads))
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
