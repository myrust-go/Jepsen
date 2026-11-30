# RustFS Jepsen workload coverage

The suite registers 42 workloads across core (6), storage (6), enterprise (19), scanner (9), and composite (2) checks. The tables describe checker targets. Live coverage depends on the fixture and on evidence recorded during the run.

## Core Workloads (`--suite core`)

| Workload | Engine / Checker | Verified Invariants |
|---|---|---|
| `register` | Bounded Knossos per key | Linearizable PUT / GET / DELETE and conditional CAS, strict HTTP 200 payload corruption detection, explicit success and conflict samples |
| `append` | Elle `list-append` + `append-coverage-checker` | Strict serializability (G0, G1a, G1b, G1c, G-single, G2-item), non-vacuous append coverage, strict HTTP 200 payload parsing |
| `versioned` | `versioned-checker` | Non-empty unique `VersionId`, zero lost/resurrected versions, single `isLatest`, exact SHA-256 (including `:info` PUTs), hard version delete, cross-node `ListObjectVersions` convergence |
| `multipart` | `multipart-checker` | ≥5 MiB out-of-order multipart all-or-nothing visibility, explicit `AbortMultipartUpload` non-visibility, mid-run real-time freshness, cross-node post-heal SHA-256 |
| `list` | `list-consistency-checker` | Complete cross-node `ListObjectsV2` convergence over overwrites & nested prefixes, zero deleted resurrections, zero phantom or duplicate keys |
| `rolling-upgrade` | Knossos, multipart and rolling-upgrade checkers | Register histories and multipart integrity across upgrade and rollback waves using two supplied Linux binaries |

## Storage Engine Chaos Workloads (`--suite storage`)

| Workload | Checker | Verified Invariants |
|---|---|---|
| `crash-recovery` | `crash-recovery-checker` | 100% survival of acknowledged inline and non-inline EC-striped writes across simultaneous full-cluster `SIGKILL` (`:crash-all`), cross-node bit-exact SHA-256 |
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
| 15 | `tiering` | `tiering-checker` | A seed object reports the configured storage class, deleting the in-use tier returns the expected guard error, and the object remains readable with its original digest |
| 16 | `tiered-restore` | `tiered-restore-checker` | Bit-exact `RestoreObject`, anti-rollback (`#3074`), and TTL cache expiry preserving cold stub |
| 17 | `s3-tables` | `s3-tables-checker` | Strictly single winner per Iceberg `versionToken` CAS, unbroken snapshot lineage, non-empty namespace protection |
| 18 | `quota` | `quota-checker` | `HARD` quota limit enforced across PUT/CopyObject/multipart; zero byte leaks; WORM-safe `FIFO` eviction |
| 19 | `on-demand-migration` | `on-demand-migration-checker` | Bit-exact lazy pull-through; local overwrite & delete tombstones strictly shadow legacy source (zero resurrection) |

## Scanner-Centric Issue-Driven Workloads (`--suite scanner`)

The scanner checkers evaluate observed scanner and data-plane evidence. Admin HTTP success alone does not demonstrate a scan, failover, recovery or repair.

| # | Workload | Checker | Upstream Issues & Verified Invariants |
|---:|---|---|---|
| S1 | `scanner-checkpoint-failover` | `scanner-checkpoint-failover-checker` | `#7108`, `#8494`, `#7964`, `#8461`, `#8457`, `#8618`, `#8141`, `#8297`, `#8888`: SATB convergence under writes, checkpoint survival across leader failover & lock timeouts, `scanner_cycle_mismatch` self-recovery, retryable follower recovery |
| S2 | `scanner-usage-convergence` | `scanner-usage-convergence-checker` | `#9520`, `#9471`, `#9664`, `#9672`, `#8478`, `#9543`, `#8670`, `#6958`, `#8106`, `#8924`: exits `usage_not_durable`/`Partial`, observes follower dirty marks, zero `ENOENT` debt, read-only `/tmp` restore, ILM usage decrement, zero cluster-wide quota 503 |
| S3 | `scanner-mrf-discharge` | `scanner-mrf-discharge-checker` | `#9629`, `#9370`, `#8192`, `#5950`, `#7951`, `#7997`, `#8590`, `#8608`, `#9671`, `#9154`: discharges healthy/legacy/absent MRF entries, prevents MRF Normal bursts from starving scanner/read-repair heals, converges stranded `xl.meta.bkp` |
| S4 | `scanner-deep-bitrot` | `scanner-deep-bitrot-checker` | `#5821`, `#5837`, `#8005`, `#8007`, `#5863`, `#8015`, `#8377`, `#8764`: in-place bitrot heal without `EEXIST`, `xl.meta` corruption & 1-byte tail truncation repair, stale delete-marker rejoin reconciliation, bounded Deep cadence |
| S5 | `scanner-delete-recovery` | `scanner-delete-recovery-checker` | `#9517`, `#9560`, `#8464`, `#8666`, `#9673`, `#9594`, `#9461`, `#9647`, `#9015`: zero phantom keys or resurrected buckets, outdated-gen heal, ignores `.rustfs`, bounded legacy-residue quarantine, `DeleteObject` succeeds under `ENOSPC`, cleans sub-quorum MPUs |
| S6 | `scanner-ilm-repl-coupling` | `scanner-ilm-repl-coupling-checker` | `#8620`, `#8454`, `#8768`, `#9354`, `#9670`, `#8834`, `#8758`, `#9434`, `#8321`, `#7959`: deleted ILM stays stopped after restart, benign already-deleted expiry, replication backfill & zero HEAD-405 heal loops, atomic restore copy-back, tierless no-op & corrupt skip |
| S7 | `scanner-pool-fence` | `scanner-pool-fence-checker` | `#8456`, `#8961`, `#8477`, `#9469`, `#7967`, `#8667`, `#7968`, `#9196`, `#8564`, `backlog#2932`, `#2147`: bounded cache working set, dynamic concurrency recovery, transient drive recovery, non-blocking status reads, >64 part probe, zero decommission `FileCorrupt` / cleanup orphans |

The scanner suite also registers `scanner-all-responsibilities` and `scanner-foreground-sla` for six-duty coverage and foreground latency/throughput checks.

## Live fixtures

| Workload | Required evidence |
|---|---|
| `site-replication` | Use `--peer-endpoint` to bootstrap a separate site, or configure replication and a separate S3 peer in advance. For a preconfigured peer, set `--site-peer-endpoint` and `--site-peer-bucket` with access for the test credentials. The harness compares acknowledged object digests on both sites. |
| `tiering`, `tiered-restore` | Supply `--tier-endpoint` or use `2site`. The restore checker requires a completed restore with an observed expiry time, a newer current version, and a read of the original version after expiry. Short runs usually return `:unknown`. |
| `on-demand-migration` | Configure and enable migration for the test bucket. Supply `--migration-fixture-key` and `--migration-fixture-sha256` for an object present only on the source. The harness checks an increase in inline or background pull counters and an exact read of that fixture. |
| `lifecycle-transition` | Configure a transition rule and provide `--transition-storage-class`. Evidence includes a matching storage class and the acknowledged payload. |
| `decommission-safety`, `rebalance-safety` | The fixture must expose the active and completed states of the same movement. The test verifies acknowledged object payloads after completion. |
| `expansion-decommission-all-features`, `expansion-rebalance-all-features` | Provide two pools and a client thread for each node. A passing run requires active movement around successful S3 operations, matching terminal movement with positive progress and final checks from every endpoint. |

Other enterprise cases can require an external replicator, notification sink, audit sink, identity provider, licensed feature or tier fixture. An available Admin route alone yields an inconclusive result when the workload lacks the feature-specific observation.
