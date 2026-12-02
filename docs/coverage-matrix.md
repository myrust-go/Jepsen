# RustFS Jepsen workload coverage

The suite registers 51 workloads across core (5), storage (6), enterprise (19), scanner (9), composite (2), and advanced/upgrade (10) checks. The tables describe checker targets. Live coverage depends on the fixture and on evidence recorded during the run.

## Core Workloads (`--suite core`)

| Workload | Engine / Checker | Verified Invariants |
|---|---|---|
| `register` | Bounded Knossos per key | Linearizable PUT / GET / DELETE and conditional CAS, strict HTTP 200 payload corruption detection, explicit success and conflict samples |
| `append` | Elle `list-append` + `append-coverage-checker` | Strict serializability (G0, G1a, G1b, G1c, G-single, G2-item), non-vacuous append coverage, strict HTTP 200 payload parsing |
| `versioned` | `versioned-checker` | Non-empty unique `VersionId`, zero lost/resurrected versions, single `isLatest`, exact SHA-256 (including `:info` PUTs), hard version delete, cross-node `ListObjectVersions` convergence |
| `multipart` | `multipart-checker` | ≥5 MiB out-of-order multipart all-or-nothing visibility, explicit `AbortMultipartUpload` non-visibility, mid-run real-time freshness, cross-node post-heal SHA-256 |
| `list` | `list-consistency-checker` | Complete cross-node `ListObjectsV2` convergence over overwrites & nested prefixes, zero deleted resurrections, zero phantom or duplicate keys |

## Storage Engine Chaos Workloads (`--suite storage`)

| Workload | Checker | Verified Invariants |
|---|---|---|
| `crash-recovery` | `crash-recovery-checker` | Confirmed full-cluster process kill and restart after two immutable acknowledged writes, one inline and one EC-striped. Every endpoint must verify their SHA-256 and ETag and have no phantom keys. |
| `bitrot-heal` | `bitrot-heal-checker` | Non-inline `part.*` bit-flip, 1-byte tail truncation (`#8005`), and `xl.meta` corruption (`#5837`), byte-`Range` parity reconstruction, verified physical on-disk deep heal (`POST /rustfs/admin/v3/heal/{bucket}`, `scanMode=2`) |
| `batch-delete` | `batch-delete-checker` | S3 batch `DeleteObjects` atomicity, zero resurrection of reported-deleted keys, strict WORM COMPLIANCE+LegalHold protection inside mixed batches |
| `dlock-cache-coherence` | `dlock-cache-coherence-checker` | `HeadObject`/`GetObject`/`Range` ETag & length coherence, cross-node overwrite cache convergence, zero orphaned distributed locks in `/rustfs/admin/v3/top/locks` |
| `bucket-lifecycle` | `bucket-lifecycle-checker` | `BucketNotEmpty` rejection, zero deleted-bucket resurrection (`#9647`), clean bucket recreate without stale object ghosting, cross-node `ListBuckets` convergence |
| `hdd-slow-disk` | `hdd-slow-disk-checker` | Single-drive HDD gray-failure (`:slow-disk`) zero-loss durability, read/write forward progress & latency percentiles, and Scanner `disk_io_budget` / concurrency recovery |

## Enterprise Workloads (`--suite enterprise`)

| # | Workload | Checker | Key Distributed & Chaos Invariants |
|---:|---|---|---|
| 1 | `site-replication` | `site-replication-checker` | Active-active multi-site convergence across IAM/policies/buckets/objects; zero loops |
| 2 | `bucket-replication` | `bucket-replication-checker` | Cross-cluster version & delete-marker replication; out-of-order stale-gen rejection; `REPLICA` loop guard |
| 3 | `worm` | `worm-checker` | `COMPLIANCE` / `GOVERNANCE` / Legal Hold enforcement against bypass & clock-skew attacks |
| 4 | `lifecycle-transition` | `lifecycle-transition-checker` | Cold-tier transition never clobbers newer client overwrite or loses data on tier outage |
| 5 | `lifecycle-expiration` | `lifecycle-expiration-checker` | Accurate age expiration without premature deletion or WORM-locked expiry |
| 6 | `lifecycle-tag` | `lifecycle-tag-checker` | `Prefix + Tag` AND-rules & TOCTOU safety when objects are re-tagged mid-scan |
| 7 | `pool-expansion` | `pool-expansion-checker` | Zero-downtime pre/post-expansion reads and exact cross-pool `ListObjectsV2` union |
| 8 | `pool-decommission` | `pool-decommission-checker` | Write-admission fence (`Decommissioning` rejects new PUTs) and 100% source drain |
| 9 | `pool-rebalance` | `pool-rebalance-checker` | Cross-pool utilization spread reduction with zero missing/duplicate keys |
| 10 | `decommission-safety` | `decommission-safety-checker` | Concurrent overwrite & delete barriers, WORM retention preservation, crash durability |
| 11 | `rebalance-safety` | `rebalance-safety-checker` | Source-shard bitrot healing, destination-durable-before-source-delete, zero duplicate listings |
| 12 | `oidc` | `oidc-checker` | Fail-closed rejection of forged/expired/wrong-aud/revoked/retired-kid tokens; JWKS rotation & outage caching |
| 13 | `notification` | `notification-checker` | At-least-once event delivery per prefix/suffix filter; S3 data path never blocked by target outage |
| 14 | `audit` | `audit-checker` | Zero missing audit entries, intact tamper-evident hash chain, zero credential/secret leaks |
| 15 | `tiering` | `tiering-checker` | In-use remote tier deletion rejected (`TierInUse`); credential rotation preserves stub readability |
| 16 | `tiered-restore` | `tiered-restore-checker` | Bit-exact `RestoreObject`, anti-rollback (`#3074`), and TTL cache expiry preserving cold stub |
| 17 | `s3-tables` | `s3-tables-checker` | Strictly single winner per Iceberg `versionToken` CAS, unbroken snapshot lineage, non-empty namespace protection |
| 18 | `quota` | `quota-checker` | `HARD` quota limit enforced across PUT/CopyObject/multipart; zero byte leaks; WORM-safe `FIFO` eviction |
| 19 | `on-demand-migration` | `on-demand-migration-checker` | Bit-exact lazy pull-through; local overwrite & delete tombstones strictly shadow legacy source (zero resurrection) |

## Scanner-Centric Issue-Driven Workloads (`--suite scanner`, 7 Workloads)

The scanner checkers evaluate observed scanner and data-plane evidence. Admin HTTP success alone does not demonstrate a scan, failover, recovery or repair.

| # | Workload | Checker | Upstream Issues & Verified Invariants |
|---:|---|---|---|
| S1 | `scanner-checkpoint-failover` | `scanner-checkpoint-failover-checker` | `#7108`, `#8494`, `#7964`, `#8461`, `#8457`, `#8618`, `#8141`, `#8297`, `#8888`: SATB convergence under writes, checkpoint survival across leader failover & lock timeouts, `scanner_cycle_mismatch` self-recovery, retryable follower recovery |
| S2 | `scanner-usage-convergence` | `scanner-usage-convergence-checker` | `#9520`, `#9471`, `#9664`, `#9672`, `#8478`, `#9543`, `#8670`, `#6958`, `#8106`, `#8924`: exits `usage_not_durable`/`Partial`, observes follower dirty marks, zero `ENOENT` debt, read-only `/tmp` restore, ILM usage decrement, zero cluster-wide quota 503 |
| S3 | `scanner-mrf-discharge` | `scanner-mrf-discharge-checker` | `#9629`, `#9370`, `#8192`, `#5950`, `#7951`, `#7997`, `#8590`, `#8608`, `#9671`, `#9154`: discharges healthy/legacy/absent MRF entries, prevents MRF Normal bursts from starving scanner/read-repair heals, converges stranded `xl.meta.bkp` |
| S4 | `scanner-deep-bitrot` | `scanner-deep-bitrot-checker` | `#5821`, `#5837`, `#8005`, `#8007`, `#5863`, `#8015`, `#8377`, `#8764`: in-place bitrot heal without `EEXIST`, `xl.meta` corruption & 1-byte tail truncation repair, stale delete-marker rejoin reconciliation, bounded Deep cadence |
| S5 | `scanner-delete-recovery` | `scanner-delete-recovery-checker` | `#9517`, `#9560`, `#8464`, `#8666`, `#9673`, `#9594`, `#9461`, `#9647`, `#9015`: zero phantom keys or resurrected buckets, outdated-gen heal, ignores `.rustfs`, bounded legacy-residue quarantine, `DeleteObject` succeeds under `ENOSPC`, cleans sub-quorum MPUs |
| S6 | `scanner-ilm-repl-coupling` | `scanner-ilm-repl-coupling-checker` | `#8620`, `#8454`, `#8768`, `#9354`, `#9670`, `#8834`, `#8758`, `#9434`, `#8321`, `#7959`: deleted ILM stays stopped after restart, benign already-deleted expiry, replication backfill & zero HEAD-405 heal loops, atomic restore copy-back, tierless no-op & corrupt skip |
| S7 | `scanner-pool-fence` | `scanner-pool-fence-checker` | `#8456`, `#8961`, `#8477`, `#9469`, `#7967`, `#8667`, `#7968`, `#9196`, `#8564`: bounded cache working set, dynamic concurrency recovery, transient drive recovery, non-blocking status reads, >64 part probe, zero decommission `FileCorrupt` / cleanup orphans |
| S8 | `scanner-all-responsibilities` | `scanner-all-responsibilities-checker` | Concurrent all-6 `ScannerWorkSource` duties on `dual-3x2` (usage, ILM, bucket replication, site replication, autonomous bitrot heal, foreground traffic) |
| S9 | `scanner-foreground-sla` | `foreground-sla-checker` | 4-phase foreground latency/throughput isolation (`baseline` -> `scanner-active` -> `scanner-fault` -> `recovery`) |

## Advanced & Upgrade Chaos Workloads (`--suite advanced` / `--suite upgrade`, 10 Workloads)

| # | Workload | Checker | Upstream Issues & Verified Invariants |
|---:|---|---|---|
| 1 | `rolling-upgrade-rollback` (`--suite upgrade`) | `rolling-upgrade-rollback-checker` | `#6747`, `#5922`, `#8003`, `#9815`: Starts on the old binary, writes a sentinel, observes different binary SHA-256 values for an upgrade and matching rollback on every node, and verifies object hashes at each endpoint after recovery. |
| 2 | `cross-pool-lock-and-dual-commit` | `cross-pool-lock-and-dual-commit-checker` | `#9081`, multi-pool (`--pools 2`): concurrent cross-pool PUT, `If-Match` Multipart Complete, and WORM + Rebalance under partitions/kills; 0 orphan WRITE/READ locks in `/rustfs/admin/v3/top/locks` and 0 duplicate `(key, version-id)` entries across pools |
| 3 | `ec1-rejoin-and-double-fault` | `ec1-rejoin-and-double-fault-checker` | `#9480`, `#8953`, `#9474`, `#9815`: `3x1` degraded non-existent `DELETE` never returns 500, `/minio/health/cluster` returns 200 during 1-node loss, stale `pool.bin` rejoin + second drive replacement recovery, bit-exact post-heal readback |
| 4 | `donor-shard-provenance` | `donor-shard-provenance-checker` | Equal-length (>=256 KiB) non-inline target/donor `part.1` swap at identical coding index; `GetObject` never returns HTTP 200 with donor bytes and deep heal (`scanMode=2`) never marks swapped shards `verified_healthy` without repairing them |
| 5 | `quota-v2-sharded-chaos` | `quota-v2-sharded-chaos-checker` | `#9807`: sharded v2 hard quota under high-concurrency PUT + `UploadPart` + trailing-slash keys + deletes; 0 false `QuotaExceeded` when live committed bytes < 50% of limit and 0 over-quota writes admitted |
| 6 | `slow-lock-rpc-h2-chaos` | `slow-lock-rpc-h2-chaos-checker` | `#7962`, `#9811`, `#8843`: `:slow-lock-peer` (>3s RPC latency) with 4 KiB PUTs and 16 MiB streaming GETs; 0 `ENHANCE_YOUR_CALM` GOAWAY storms, 0 `internode body stalled`, bounded lock timeouts, and quorum forward progress |
| 7 | `s3-tables-rename-chaos` | `s3-tables-rename-chaos-checker` | `#9421`, `#8993`: Cross-namespace `RenameTable` under faults, a post-heal rename and read-only catalog comparison on every endpoint. The checker requires snapshot commit evidence for a pass. The current generator does not produce snapshot commits, so a clean run is inconclusive. |
| 8 | `versioned-site-repl-bulk-purge` | `versioned-site-repl-bulk-purge-checker` | `#9068`, `#9670`, `dual-3x2`: Bulk `DeleteObjects` (up to 1,000 keys, with/without `VersionId`) with pre-fault replication evidence, acknowledged hard-delete during a WAN fault, successful converged listings, and space reclamation on Site B for the seeded objects. |
| 9 | `worm-adversarial-chaos` | `worm-adversarial-chaos-checker` | S3 Object Lock immutability under chaos against forged replication headers, multipart overwrites, self-`CopyObject`, batch null-version deletes, and `PutObjectRetention` downgrades; 0 unauthorized mutations/deletes and intact retention/bytes |
| 10 | `fresh-cluster-mrf-no-legacy-storm` | `fresh-cluster-mrf-no-legacy-storm-checker` | `#9810`, `#9790`: Requires observed `:slow-disk`, `:packet`, and a changed digest on an existing `.usage-cache.bin.bkp`. Checks the reported MRF debt and scanner cycle completion after corruption. |

## Live fixtures

| Workload | Required evidence |
|---|---|
| `site-replication` | Configure replication and a separate S3 peer in advance. Set `--site-peer-endpoint` and `--site-peer-bucket` with access for the test credentials. The harness compares acknowledged object digests on both sites. |
| `on-demand-migration` | Configure and enable migration for the test bucket. Supply `--migration-fixture-key` and `--migration-fixture-sha256` for an object present only on the source. The harness checks an increase in inline or background pull counters and an exact read of that fixture. |
| `lifecycle-transition` | Configure a transition rule and provide `--transition-storage-class`. Evidence includes a matching storage class and the acknowledged payload. |
| `decommission-safety`, `rebalance-safety` | The fixture must expose the active and completed states of the same movement. The test verifies acknowledged object payloads after completion. |
| `expansion-decommission-all-features`, `expansion-rebalance-all-features` | Provide two pools and a client thread for each node. A passing run requires active movement around successful S3 operations, matching terminal movement with positive progress and final checks from every endpoint. |

Other enterprise cases can require an external replicator, notification sink, audit sink, identity provider, licensed feature or tier fixture. An available Admin route alone yields an inconclusive result when the workload lacks the feature-specific observation.

The process-crash case requires `--faults crash-all`. To run the upgrade suite, provide `--faults rolling-upgrade --upgrade-from-binary OLD --local-binary NEW` and allow enough time for each node to upgrade and roll back. The purge case requires `dual-3x2` and `--faults site-wan-partition` or `--faults site-wan-clog`. With `scripts/run-suite.sh`, provide additional CLI options after the topology and suite arguments.
