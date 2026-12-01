(ns rustfs.jepsen.topology-test
  (:require [clojure.test :refer [deftest is testing]]
            [rustfs.jepsen.db :as rdb]
            [rustfs.jepsen.topology :as topo]))

(deftest official-quorum-math-test
  (testing "4x4 topology matches RustFS 16-drive EC:4 quorums"
    (let [s (:4x4 topo/topologies)]
      (is (= 4 (:nodes s)))
      (is (= 4 (:drives-per-node s)))
      (is (= 16 (:drives s)))
      (is (= 4 (:parity s)))
      (is (= 12 (:read-quorum s)))
      (is (= 12 (:write-quorum s)))
      (is (true? (:survives-one-node-loss? s)))))

  (testing "3x2 topology matches RustFS 6-drive EC:3 quorums (W=4 prevents split-brain)"
    (let [s (:3x2 topo/topologies)]
      (is (= 3 (:nodes s)))
      (is (= 2 (:drives-per-node s)))
      (is (= 6 (:drives s)))
      (is (= 3 (:parity s)))
      (is (= 3 (:read-quorum s)))
      (is (= 4 (:write-quorum s)))
      (is (true? (:survives-one-node-loss? s)))))

  (testing "4x2 topology matches RustFS 8-drive EC:4 quorums (W=5 prevents 2-2 split-brain)"
    (let [s (:4x2 topo/topologies)]
      (is (= 8 (:drives s)))
      (is (= 4 (:parity s)))
      (is (= 4 (:read-quorum s)))
      (is (= 5 (:write-quorum s)))))

  (testing "3x1 topology matches RustFS 3-drive EC:1 quorums (data=2, R=2, W=2)"
    (let [s (:3x1 topo/topologies)]
      (is (= 3 (:nodes s)))
      (is (= 1 (:drives-per-node s)))
      (is (= 3 (:drives s)))
      (is (= 1 (:parity s)))
      (is (= 2 (:data-shards s)))
      (is (= 2 (:read-quorum s)))
      (is (= 2 (:write-quorum s)))
      (is (true? (:survives-one-node-loss? s)))))

  (testing "4x1 topology matches RustFS 4-drive EC:2 quorums (data=2, R=2, W=3)"
    (let [s (:4x1 topo/topologies)]
      (is (= 4 (:nodes s)))
      (is (= 1 (:drives-per-node s)))
      (is (= 4 (:drives s)))
      (is (= 2 (:parity s)))
      (is (= 2 (:data-shards s)))
      (is (= 2 (:read-quorum s)))
      (is (= 3 (:write-quorum s)))
      (is (true? (:survives-one-node-loss? s))))))

(deftest volumes-ellipsis-expansion-test
  (is (= "http://n{1...4}:9000/var/lib/rustfs/data{1...4}"
         (topo/volumes-arg ["n1" "n2" "n3" "n4"] :4x4 9000)))
  (is (= "http://n{1...3}.jepsen.local:9000/var/lib/rustfs/data{1...2}"
         (topo/volumes-arg ["n1.jepsen.local" "n2.jepsen.local" "n3.jepsen.local"] :3x2 9000)))
  (is (= "http://n{1...3}:9000/var/lib/rustfs/data1"
         (topo/volumes-arg ["n1" "n2" "n3"] :3x1 9000)))
  (is (= "http://n{1...4}:9000/var/lib/rustfs/data1"
         (topo/volumes-arg ["n1" "n2" "n3" "n4"] :4x1 9000)))
  (is (= ["n1" "n2" "n3"]
         (topo/resolve-nodes topo/default-jepsen-nodes :3x1 "n%d")))
  (is (= ["n1" "n2" "n3" "n4"]
         (topo/resolve-nodes topo/default-jepsen-nodes :4x1 "n%d")))
  (is (= ["n1" "n2" "n3"]
         (topo/resolve-nodes topo/default-jepsen-nodes :3x2 "n%d")))
  (is (thrown? clojure.lang.ExceptionInfo
               (topo/volumes-arg ["n1" "n2" "n4" "n5"] :4x4 9000))))

(deftest same-device-bypass-test
  (testing "one shared device matches the Docker data-directory layout"
    (is (true? (rdb/should-bypass-disk-check? ["2049" "2049" "2049" "2049"]))))
  (testing "distinct devices keep RustFS physical-disk independence check"
    (is (false? (rdb/should-bypass-disk-check? ["2049" "2050"])))
    (is (false? (rdb/should-bypass-disk-check? ["2049"])))
    (is (false? (rdb/should-bypass-disk-check? [])))))

(deftest non-inline-object-threshold-matches-ecstore-storageclass-test
  ;; Matches crates/ecstore/src/config/storageclass.rs:
  ;; unversioned = 128 KiB/shard * data_shards; versioned = 16 KiB/shard * data_shards.
  (is (> (topo/non-inline-object-bytes :4x4 false) (* 12 128 1024)))
  (is (> (topo/non-inline-object-bytes :4x4 true) (* 12 16 1024)))
  (is (> (topo/non-inline-object-bytes :3x2 false) (* 3 128 1024)))
  (is (> (topo/non-inline-object-bytes :3x2 true) (* 3 16 1024)))
  (is (> (topo/non-inline-object-bytes :4x2 false) (* 4 128 1024)))
  (is (> (topo/non-inline-object-bytes :4x2 true) (* 4 16 1024)))
  (is (> (topo/non-inline-object-bytes :3x1 false) (* 2 128 1024)))
  (is (> (topo/non-inline-object-bytes :3x1 true) (* 2 16 1024)))
  (is (> (topo/non-inline-object-bytes :4x1 false) (* 2 128 1024)))
  (is (> (topo/non-inline-object-bytes :4x1 true) (* 2 16 1024)))
  (is (> (topo/non-inline-object-bytes :dual-3x2 false) (* 3 128 1024)))
  (is (> (topo/non-inline-object-bytes :dual-3x2 true) (* 3 16 1024))))

(deftest dual-3x2-topology-test
  (let [s (:dual-3x2 topo/topologies)
        nodes (topo/resolve-nodes topo/default-jepsen-nodes :dual-3x2 "n%d")]
    (is (true? (topo/dual-site? :dual-3x2)))
    (is (false? (topo/dual-site? :3x2)))
    (is (= 6 (:nodes s)))
    (is (= 3 (:nodes-per-site s)))
    (is (= 2 (:drives-per-node s)))
    (is (= 3 (:parity s)))
    (is (= 3 (:read-quorum s)))
    (is (= 4 (:write-quorum s)))
    (is (= ["a1" "a2" "a3" "b1" "b2" "b3"] nodes))
    (is (= ["a1" "a2" "a3"] (topo/site-a-nodes nodes)))
    (is (= ["b1" "b2" "b3"] (topo/site-b-nodes nodes)))
    (is (= :site-a (topo/node-site "a1")))
    (is (= :site-b (topo/node-site "b2")))
    (is (= "http://a{1...3}:9000/var/lib/rustfs/data{1...2}"
           (topo/site-volumes-arg nodes :dual-3x2 9000 "a1")))
    (is (= "http://b{1...3}:9000/var/lib/rustfs/data{1...2}"
           (topo/site-volumes-arg nodes :dual-3x2 9000 "b1")))))
