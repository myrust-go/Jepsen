(ns rustfs.jepsen.core
  "CLI entry point for the official RustFS Jepsen verification suite."
  (:gen-class)
  (:require [clojure.string :as str]
            [jepsen.checker :as checker]
            [jepsen.checker.timeline :as timeline]
            [jepsen.cli :as cli]
            [jepsen.generator :as gen]
            [jepsen.nemesis :as nemesis]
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

(def cli-opts
  [[nil "--topology TOPO" "RustFS cluster topology (4x4, 3x2, 4x2)."
    :default :4x4
    :parse-fn keyword
    :validate [topo/topologies (str "Must be one of: " (str/join ", " (map name (keys topo/topologies))))]]

   ["-w" "--workload NAME" "Workload to execute (5 core + 19 enterprise + 7 scanner + 2 composite workloads)."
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

   [nil "--faults LIST" "Comma-separated nemesis faults (partition,kill,pause,packet,drive,clock,none)."
    :default #{:partition :kill :pause :packet}
    :parse-fn parse-csv-keywords
    :validate [#(every? rnem/supported-faults %)
               "Use partition,kill,pause,packet,drive,clock or none."]]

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
        nem-pkg (rnem/build-nemesis-package opts')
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
        full-gen (if-let [fg (:final-generator workload)]
                   (gen/phases warmup during-gen
                               recovery-gen
                               (gen/log "Running final post-heal verification")
                               (gen/clients fg))
                   (gen/phases warmup during-gen recovery-gen))]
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
                       :stats (rcheck/operation-stats-checker)
                       :exceptions (checker/unhandled-exceptions)
                       :nemesis-exceptions (rcheck/nemesis-exceptions-checker)
                       :timeline (timeline/html)
                       :workload (:checker workload)})
            :generator full-gen})))

(defn all-tests
  "Matrix of workloads for `lein run test-all` selected by `--suite`."
  [opts]
  (let [selected (case (:suite opts :core)
                   :core (keys rwork/core-workloads)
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
