(ns rustfs.jepsen.topology
  "Official RustFS distributed erasure-coding topologies, quorum formulas, and
  RUSTFS_VOLUMES ellipsis expansion.

  Matches rustfs/rustfs crates/ecstore:
    - default_parity_count: 1->0, 2..3->1, 4..5->2, 6..7->3, >=8->4
    - read_quorum:  drives - parity
    - write_quorum: data + 1 if data == parity else data

  Supported topologies:
    - :4x4      -> 4 nodes x 4 drives = 16 drives (EC:4, data=12, R=12, W=12)
    - :3x2      -> 3 nodes x 2 drives =  6 drives (EC:3, data=3,  R=3,  W=4)
    - :4x2      -> 4 nodes x 2 drives =  8 drives (EC:4, data=4,  R=4,  W=5)
    - :3x1      -> 3 nodes x 1 drive  =  3 drives (EC:1, data=2,  R=2,  W=2)
    - :4x1      -> 4 nodes x 1 drive  =  4 drives (EC:2, data=2,  R=2,  W=3)
    - :dual-3x2 -> 2 independent 3x2 sites (Site A a1..a3 x 2 + Site B b1..b3 x 2,
                   EC:3 per site, R=3, W=4) for self-contained site & bucket replication"
  (:require [clojure.string :as str]))

(def default-jepsen-nodes
  "Default 5-node list injected by Jepsen CLI when -n is omitted."
  ["n1" "n2" "n3" "n4" "n5"])

(def default-inline-block-bytes
  "Default RustFS per-shard inline data budget (`crates/ecstore/src/config/storageclass.rs`).
  Unversioned objects inline up to `128 KiB * data_shards`; versioned objects inline
  up to `(128 KiB / 8) * data_shards` = `16 KiB * data_shards` inside `xl.meta`
  without writing `part.*` shard files on disk."
  (* 128 1024))

(defn default-parity-count
  "Exact RustFS default parity shard count for an erasure set of `drive-count` drives."
  [drive-count]
  (cond
    (<= drive-count 1) 0
    (<= drive-count 3) 1
    (<= drive-count 5) 2
    (<= drive-count 7) 3
    :else 4))

(defn topology-spec
  "Compute a complete topology map from node count and drives per node."
  [kw nodes drives-per-node summary]
  (let [total (* nodes drives-per-node)
        parity (default-parity-count total)
        data (- total parity)
        read-q data
        write-q (if (= data parity) (inc data) data)]
    {:id kw
     :nodes nodes
     :drives-per-node drives-per-node
     :drives total
     :set-size total
     :parity parity
     :data-shards data
     :read-quorum read-q
     :write-quorum write-q
     :lock-quorum (inc (quot nodes 2))
     :max-tolerable-drive-faults parity
     :max-tolerable-node-faults (quot (- total write-q) drives-per-node)
     :survives-one-node-loss? (>= (- total drives-per-node) write-q)
     :summary summary}))

(def topologies
  {:4x4 (topology-spec :4x4 4 4
                       "4x4 (16 drives, EC:4, R=12, W=12): tolerates 1 full node loss; 2-2 split halts writes safely.")
   :3x2 (topology-spec :3x2 3 2
                       "3x2 (6 drives, EC:3, R=3, W=4): 2-node majority (4 drives) retains R/W quorum; isolated node cannot read or write.")
   :4x2 (topology-spec :4x2 4 2
                       "4x2 (8 drives, EC:4, R=4, W=5): tolerates 1 full node loss (6 drives >= W=5); 2-2 split (4 drives) rejects writes.")
   :3x1 (topology-spec :3x1 3 1
                       "3x1 (3 drives, EC:1, data=2, R=2, W=2): minimal 3-node single-drive erasure cluster; tolerates 1 node/drive loss.")
   :4x1 (topology-spec :4x1 4 1
                       "4x1 (4 drives, EC:2, data=2, R=2, W=3): 4-node single-drive cluster; tolerates 1 node loss (3 >= W=3) and halts writes on 2-2 split.")
   :dual-3x2 (assoc (topology-spec :dual-3x2 3 2
                                   "dual-3x2 (Site A a1..a3 x 2 + Site B b1..b3 x 2, EC:3 per site, R=3, W=4): self-contained dual-site cluster topology.")
                    :nodes 6
                    :nodes-per-site 3
                    :sites 2
                    :dual-site? true
                    :total-drives 12)})

(defn expected-min-set-concurrency
  "Minimum healthy scanner erasure-set concurrency for `test`. Single-pool
  clusters (`:3x2`, `:4x2`, `:4x4`, `:dual-3x2` with `:pools` = 1) have 1
  erasure set per site, so `scanner_max_concurrent_set_scans(1)` is 1; multi-pool
  clusters and synthetic checker fixtures without `:topology` require `>= 2`."
  [test]
  (if (and (map? test) (contains? topologies (:topology test)))
    (if (>= (long (:pools test 1)) 2) 2 1)
    2))

(defn dual-site?
  "True when `topo-or-test` represents a dual-site topology (such as `:dual-3x2`)."
  [topo-or-test]
  (let [spec (cond
               (keyword? topo-or-test) (get topologies topo-or-test)
               (and (map? topo-or-test) (contains? topo-or-test :dual-site?)) topo-or-test
               (map? topo-or-test) (get topologies (:topology topo-or-test))
               :else nil)]
    (boolean (:dual-site? spec))))

(defn node-name
  [node]
  (cond
    (keyword? node) (name node)
    (symbol? node) (name node)
    :else (str node)))

(defn node-site
  "Identify which site (`:site-a` or `:site-b`) owns `node`.
  Matches `a<digits>...` -> `:site-a` and `b<digits>...` -> `:site-b`.
  With 2 arguments `[nodes-or-test node]`, falls back to positional half-split
  when a dual-site topology uses non-`a`/`b` hostnames."
  ([node]
   (let [s (node-name node)]
     (cond
       (re-matches #"^a\d+.*" s) :site-a
       (re-matches #"^b\d+.*" s) :site-b
       :else nil)))
  ([nodes-or-test node]
   (or (node-site node)
       (let [ns (mapv node-name (if (map? nodes-or-test) (:nodes nodes-or-test) nodes-or-test))
             target (node-name node)
             idx (.indexOf ^java.util.List ns target)
             half (quot (count ns) 2)]
         (when (and (>= idx 0) (pos? half)
                    (or (not (map? nodes-or-test)) (dual-site? nodes-or-test)))
           (if (< idx half) :site-a :site-b))))))

(defn site-a-nodes
  "Return the vector of Site A nodes from a node sequence or test map.
  For single-site topologies returns all nodes."
  [nodes-or-test]
  (let [dual? (and (map? nodes-or-test) (dual-site? nodes-or-test))
        ns (mapv node-name (if (map? nodes-or-test) (:nodes nodes-or-test) nodes-or-test))
        by-prefix (vec (filter #(= :site-a (node-site %)) ns))]
    (cond
      (seq by-prefix) by-prefix
      (or dual? (some #(= :site-b (node-site %)) ns))
      (vec (take (quot (count ns) 2) ns))
      :else ns)))

(defn site-b-nodes
  "Return the vector of Site B nodes from a node sequence or test map.
  For single-site topologies returns an empty vector."
  [nodes-or-test]
  (let [dual? (and (map? nodes-or-test) (dual-site? nodes-or-test))
        ns (mapv node-name (if (map? nodes-or-test) (:nodes nodes-or-test) nodes-or-test))
        by-prefix (vec (filter #(= :site-b (node-site %)) ns))]
    (cond
      (seq by-prefix) by-prefix
      dual? (vec (drop (quot (count ns) 2) ns))
      :else [])))

(defn site-a-peer-for-node
  "Deterministically map any Site B (`b*`) node to a corresponding Site A (`a*`)
  node on dual-site topologies (`:dual-3x2`), while returning `node` unchanged
  when `node` is already in Site A or the topology is single-site."
  [nodes-or-test node]
  (let [target (node-name node)
        dual? (if (map? nodes-or-test)
                (dual-site? nodes-or-test)
                (boolean (some #(= :site-b (node-site %)) (map node-name nodes-or-test))))]
    (if-not dual?
      target
      (let [site-a (site-a-nodes nodes-or-test)
            site-b (site-b-nodes nodes-or-test)]
        (if (or (empty? site-a) (= :site-a (node-site nodes-or-test target)))
          target
          (let [b-idx (.indexOf ^java.util.List site-b target)
                idx (if (>= b-idx 0) b-idx (Math/abs (long (hash target))))]
            (nth site-a (mod idx (count site-a)))))))))

(defn non-inline-object-bytes
  "Minimum object payload size (in bytes) guaranteed to bypass RustFS `xl.meta`
  inline storage and produce physical Reed-Solomon `part.*` shard files on disk
  for `topology` and `versioned?`.

  Matches `StorageClassConfig::should_inline` in `crates/ecstore/src/config/storageclass.rs`."
  ([topology]
   (non-inline-object-bytes topology false))
  ([topology versioned?]
   (let [spec (or (get topologies topology)
                  (throw (ex-info "Unknown RustFS topology."
                                  {:topology topology :known (keys topologies)})))
         per-shard (if versioned?
                     (quot default-inline-block-bytes 8)
                     default-inline-block-bytes)]
     (+ (* (:data-shards spec) per-shard) (* 64 1024)))))

(defn data-dir
  "On-node drive mount directory for 1-based drive index `i`."
  [i]
  (str "/var/lib/rustfs/data" i))

(defn parse-numbered-host
  "Split a numbered hostname such as `n1.jepsen.local` into {:prefix :number :suffix}."
  [host]
  (let [s (node-name host)]
    (if-let [[_ prefix digits suffix] (re-matches #"^(.*?)(\d+)([^\d]*)$" s)]
      {:host s
       :prefix prefix
       :number (Long/parseLong digits)
       :suffix suffix}
      (throw (ex-info "Host must contain a numeric index so RUSTFS_VOLUMES can use {start...end}."
                      {:host s})))))

(defn- host-template-suffix
  [host-template]
  (if-let [[_ suffix] (re-matches #".*?%d(.*)$" (str host-template))]
    suffix
    ""))

(defn default-nodes
  ([topology host-template]
   (default-nodes topology host-template 1))
  ([topology host-template pools]
   (let [spec (get topologies topology)
         pools (max 1 (long (or pools 1)))]
     (when-not spec
       (throw (ex-info "Unknown RustFS topology." {:topology topology :known (keys topologies)})))
     (if (:dual-site? spec)
       (let [per-site (* (:nodes-per-site spec) pools)
             suffix (host-template-suffix host-template)]
         (into (mapv #(str "a" % suffix) (range 1 (inc per-site)))
               (mapv #(str "b" % suffix) (range 1 (inc per-site)))))
       (let [total-nodes (* (:nodes spec 0) pools)]
         (mapv #(format host-template %) (range 1 (inc total-nodes))))))))

(defn resolve-nodes
  "Use explicit `-n` nodes when they match `topology * pools`; replace Jepsen's
  untouched default 5-node list with the canonical hostnames."
  ([requested topology host-template]
   (resolve-nodes requested topology host-template 1))
  ([requested topology host-template pools]
   (let [spec (get topologies topology)
         pools (max 1 (long (or pools 1)))
         expected (* (:nodes spec 0) pools)
         names (mapv node-name requested)]
     (when-not spec
       (throw (ex-info "Unknown RustFS topology." {:topology topology :known (keys topologies)})))
     (cond
       (= names default-jepsen-nodes)
       (default-nodes topology host-template pools)

       (= (count names) expected)
       names

       :else
       (throw (ex-info "Requested node count does not match topology * pools."
                       {:topology topology
                        :pools pools
                        :expected expected
                        :actual (count names)
                        :nodes names}))))))

(defn- single-pool-ellipsis
  [pool-nodes spec port]
  (let [expected-nodes (:nodes-per-site spec (:nodes spec))
        parsed (sort-by :number (map parse-numbered-host pool-nodes))
        first-h (first parsed)
        last-h (last parsed)
        prefixes (set (map :prefix parsed))
        suffixes (set (map :suffix parsed))
        nums (map :number parsed)
        contiguous? (= nums (range (:number first-h) (inc (:number last-h))))]
    (when-not (= (count pool-nodes) expected-nodes)
      (throw (ex-info "Node count mismatch when building RUSTFS_VOLUMES."
                      {:topology (:id spec) :expected expected-nodes :actual (count pool-nodes)})))
    (when-not (and (= 1 (count prefixes)) (= 1 (count suffixes)) contiguous?)
      (throw (ex-info "Nodes must form a contiguous numbered range for RustFS ellipsis expansion."
                      {:nodes pool-nodes})))
    (let [drives (:drives-per-node spec)
          drive-seg (if (= 1 drives)
                      "data1"
                      (format "data{1...%d}" drives))]
      (format "http://%s{%d...%d}%s:%d/var/lib/rustfs/%s"
              (:prefix first-h)
              (:number first-h)
              (:number last-h)
              (:suffix first-h)
              port
              drive-seg))))

(defn volumes-arg
  "Build single-pool or multi-pool space-separated RustFS ellipsis volume arguments, e.g.:
  - 1 pool (4x4): `http://n{1...4}:9000/var/lib/rustfs/data{1...4}`
  - 2 pools (3x2): `http://n{1...3}:9000/var/lib/rustfs/data{1...2} http://n{4...6}:9000/var/lib/rustfs/data{1...2}`"
  ([nodes topology port]
   (volumes-arg nodes topology port 1))
  ([nodes topology port pools]
   (let [spec (get topologies topology)
         pools (max 1 (long (or pools 1)))
         per-pool (:nodes-per-site spec (:nodes spec 0))
         expected (* per-pool pools)]
     (when-not spec
       (throw (ex-info "Unknown RustFS topology." {:topology topology})))
     (when-not (= (count nodes) expected)
       (throw (ex-info "Node count mismatch when building RUSTFS_VOLUMES."
                       {:topology topology :pools pools :expected expected :actual (count nodes)})))
     (->> (partition per-pool nodes)
          (map #(single-pool-ellipsis % spec port))
          (str/join " ")))))

(defn site-volumes-arg
  "Build `RUSTFS_VOLUMES` for `node-or-site` (`:site-a`, `:site-b`, or a node name).
  For dual-site topologies (`:dual-3x2`), Site A nodes receive only Site A's
  `RUSTFS_VOLUMES` and Site B nodes receive only Site B's `RUSTFS_VOLUMES`.
  For single-site topologies, delegates directly to `volumes-arg`."
  ([nodes topology port node-or-site]
   (site-volumes-arg nodes topology port node-or-site 1))
  ([nodes topology port node-or-site pools]
   (if (dual-site? topology)
     (let [site (cond
                  (#{:site-a :site-b} node-or-site) node-or-site
                  :else (or (node-site nodes node-or-site)
                            (throw (ex-info "Cannot determine site for node in dual-site topology."
                                            {:topology topology :node node-or-site :nodes nodes}))))
           site-nodes (if (= site :site-b)
                        (site-b-nodes {:topology topology :nodes nodes})
                        (site-a-nodes {:topology topology :nodes nodes}))]
       (volumes-arg site-nodes topology port pools))
     (volumes-arg nodes topology port pools))))

(defn endpoint-url
  [node port]
  (str "http://" (node-name node) ":" port))
