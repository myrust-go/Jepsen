# RustFS Jepsen 34-Workload Coverage Matrix (6 Core + 19 Enterprise + 7 Scanner + 2 Composite)

> **Fail-Closed Policy:** Workloads that require external services (multi-site peers, OIDC IdP, remote cold-tier backend, webhook/audit sinks, S3 Tables Iceberg service, ILM rules, or `--upgrade-from-binary` / `--upgrade-to-binary`) or multi-pool harnesses honestly report `:valid? :unknown` when unconfigured rather than emitting vacuous passes. When `--peer-endpoint` / `--tier-endpoint` (or the `2site` / `6x2` Docker topologies) are supplied, `site-replication`, `bucket-replication`, `tiering`, `tiered-restore`, `quota`, and the `composite` multi-pool workloads configure RustFS via Admin v3 and emit real `:valid? true/false` verdicts. Any observed consistency, durability, security, or data-integrity violation always fails closed with `:valid? false`.

## Core Workloads (`--suite core`, 6 Workloads)

All core workloads run end-to-end against any standalone RustFS cluster (`4x4`, `3x2`, `4x2`) and support `--sse-mode {none,sse-s3,sse-c,sse-kms}` (`--kms-key-id`).

| Workload | Engine / Checker | Verified Invariants |
|---|---|---|
| `register` | Knossos `linearizable` (`S3Register`) + `conditional-write-checker` + `payload-integrity-checker` | Linearizable PUT / GET / DELETE / conditional `If-Match` & `If-None-Match` CAS; zero empty/corrupt HTTP 200 bodies |
| `append` | Elle `list-append` + `conditional-write-checker` + `payload-integrity-checker` | Strict serializability (G0, G1a, G1b, G1c, G-single, G2-item); zero empty/corrupt HTTP 200 bodies |
| `versioned` | `versioned-checker` | Non-empty unique `VersionId`, zero lost acknowledged versions, SHA-256 integrity (including indeterminate PUTs), duplicate-free `ListObjectVersions` completeness, current object never disappears without a delete marker |
| `multipart` | `multipart-checker` (`:require-list-uploads? true`) | Parallel out-of-order `>= 3`-part 5 MiB uploads, part overwrite freshness, concurrent `Abort` vs `Complete` race isolation, exact SHA-256, and `ListMultipartUploads` = 0 leaked in-progress uploads |
| `list` | `list-consistency-checker` | Complete duplicate-free `ListObjectsV2`, zero deleted resurrections, zero phantom or failed-write keys |
| `rolling-upgrade` | Knossos `filtered-register-checker` + `multipart-checker` + `rolling-upgrade-checker` | Linearizable register + 3-part multipart invariants preserved across node-by-node `OLD -> NEW` binary upgrade and `NEW -> OLD` live rollback (`--upgrade-from-binary` / `--upgrade-to-binary`) |

## Enterprise Workloads (`--suite enterprise`, 19 Workloads)

| # | Workload | Checker | Standalone / `2site` Status | Key Distributed & Chaos Invariants |
|---:|---|---|---|---|
| 1 | `site-replication` | `site-replication-checker` | **Runs end-to-end on `2site` / `--peer-endpoint`** (`:unknown` standalone) | Active-active multi-site convergence across `site-a` & `site-b`; zero loops |
| 2 | `bucket-replication` | `bucket-replication-checker` | **Runs end-to-end on `2site` / `--peer-endpoint`** (`:unknown` standalone) | Cross-cluster prefix-filtered (`prod/*`) replication, generation freshness, SHA-256 & `REPLICA` header |
| 3 | `worm` | `worm-checker` | **Runs end-to-end standalone** | `COMPLIANCE` / `GOVERNANCE` / Legal Hold enforcement against delete/bypass & clock-skew attacks (requires executed attack ops) |
| 4 | `lifecycle-transition` | `lifecycle-transition-checker` | **Runs with `--tier-endpoint` / `2site`** (`:unknown` standalone; catches corruption/loss) | Cold-tier transition never clobbers newer client overwrite (real-time interval check) or loses data on tier outage |
| 5 | `lifecycle-expiration` | `lifecycle-expiration-checker` | Requires ILM expiration rule (`:unknown` standalone) | Accurate age expiration without premature deletion or WORM-locked expiry |
| 6 | `lifecycle-tag` | `lifecycle-tag-checker` | Requires tag-filtered ILM rule (`:unknown` standalone) | `Prefix + Tag` AND-rules & TOCTOU safety when objects are re-tagged mid-scan |
| 7 | `pool-expansion` | `pool-expansion-checker` | Requires multi-pool harness (`:unknown` standalone; see `--suite composite` / `6x2`) | Zero-downtime pre/post-expansion reads and exact cross-pool `ListObjectsV2` union |
| 8 | `pool-decommission` | `pool-decommission-checker` | Requires multi-pool harness (`:unknown` standalone; see `--suite composite` / `6x2`) | Write-admission fence (`Decommissioning` rejects new PUTs) and 100% source drain |
| 9 | `pool-rebalance` | `pool-rebalance-checker` | Requires multi-pool harness (`:unknown` standalone; see `--suite composite` / `6x2`) | Cross-pool utilization spread reduction with zero missing/duplicate keys |
| 10 | `decommission-safety` | `decommission-safety-checker` | Requires multi-pool harness (`:unknown` standalone; use `expansion-decommission-all-features`) | Concurrent overwrite & delete barriers, WORM retention preservation, crash durability |
| 11 | `rebalance-safety` | `rebalance-safety-checker` | Requires multi-pool harness (`:unknown` standalone; use `expansion-rebalance-all-features`) | Source-shard bitrot healing, destination-durable-before-source-delete, zero duplicate listings |
| 12 | `oidc` | `oidc-checker` | Requires external OIDC IdP (`:unknown` standalone) | Fail-closed rejection of forged/expired/wrong-aud/revoked/retired-kid tokens; JWKS rotation & outage caching |
| 13 | `notification` | `notification-checker` | Requires notification sink target (`:unknown` standalone) | At-least-once event delivery per prefix/suffix filter; S3 data path never blocked by target outage |
| 14 | `audit` | `audit-checker` | Requires audit log sink (`:unknown` standalone) | Zero missing audit entries, intact tamper-evident hash chain, zero credential/secret leaks |
| 15 | `tiering` | `tiering-checker` | **Runs end-to-end on `2site` / `--tier-endpoint`** (`:unknown` standalone) | Registers remote RustFS tier via Admin v3; rejects in-use tier deletion (`force=false`); preserves stub readability |
| 16 | `tiered-restore` | `tiered-restore-checker` | **Runs end-to-end on `2site` / `--tier-endpoint`** (`:unknown` standalone) | Bit-exact `RestoreObject`, anti-rollback (`#3074`), and intact stub verification |
| 17 | `s3-tables` | `s3-tables-checker` | Requires S3 Tables / Iceberg endpoint (`:unknown` standalone) | Strictly single winner per Iceberg `versionToken` CAS, unbroken verified snapshot lineage, non-empty namespace protection |
| 18 | `quota` | `quota-checker` | **Runs end-to-end via Admin v3** (`:unknown` if endpoint unsupported) | Configures `HARD` bucket quota via `/rustfs/admin/v3/quota/<bucket>`, probes overflow rejection, verifies zero byte leaks |
| 19 | `on-demand-migration` | `on-demand-migration-checker` | Requires legacy migration source (`:unknown` standalone) | Bit-exact lazy pull-through; local overwrite & delete tombstones strictly shadow legacy source (zero resurrection) |

## Scanner-Centric Issue-Driven Workloads (`--suite scanner`, 7 Workloads)

Directly targeting the 7 real production scanner/heal/bitrot/MRF/ILM/replication/pool-fencing failure classes from 75+ `rustfs/rustfs` and `rustfs/backlog` issues. Every checker fails closed (`:valid? :unknown` with `:missing-fields`) whenever the target cluster's Admin v3 endpoints do not expose the full required telemetry set, while immediately failing `:valid? false` on any detected regression.

| # | Workload | Checker | Standalone / Telemetry Notes | Upstream Issues & Verified Invariants |
|---:|---|---|---|---|
| S1 | `scanner-checkpoint-failover` | `scanner-checkpoint-failover-checker` | Requires full scanner cycle/checkpoint telemetry (`:unknown` if fields omitted) | `#7108`, `#8494`, `#7964`, `#8461`, `#8457`, `#8618`, `#8141`, `#8297`, `#8888`: SATB convergence under writes, checkpoint survival across leader failover & lock timeouts, `scanner_cycle_mismatch` self-recovery, retryable follower recovery |
| S2 | `scanner-usage-convergence` | `scanner-usage-convergence-checker` | Parses real `/datausageinfo` object counts (fails `false` if count missing or `< expected`; `:unknown` if ILM/quota metrics omitted) | `#9520`, `#9471`, `#9664`, `#9672`, `#8478`, `#9543`, `#8670`, `#6958`, `#8106`, `#8924`: exits `usage_not_durable`/`Partial`, observes follower dirty marks, zero `ENOENT` debt, read-only `/tmp` restore, ILM usage decrement, zero cluster-wide quota 503 |
| S3 | `scanner-mrf-discharge` | `scanner-mrf-discharge-checker` | Requires MRF/heal-lane metrics (`:unknown` if fields omitted) | `#9629`, `#9370`, `#8192`, `#5950`, `#7951`, `#7997`, `#8590`, `#8608`, `#9671`, `#9154`: discharges healthy/legacy/absent MRF entries, prevents MRF Normal bursts from starving scanner/read-repair heals, converges stranded `xl.meta.bkp` |
| S4 | `scanner-deep-bitrot` | `scanner-deep-bitrot-checker` | Writes 128 KiB non-inlined shards, injects SSH bitrot/truncation & inspects server logs for `EEXIST` (`:unknown` if extra heal-metric fields omitted) | `#5821`, `#5837`, `#8005`, `#8007`, `#5863`, `#8015`, `#8377`, `#8764`: in-place bitrot heal without `EEXIST`, `xl.meta` corruption & 1-byte tail truncation repair, stale delete-marker rejoin reconciliation, bounded Deep cadence |
| S5 | `scanner-delete-recovery` | `scanner-delete-recovery-checker` | Verifies zero phantom keys on versioned deletes (`:unknown` if ENOSPC/MPU telemetry omitted) | `#9517`, `#9560`, `#8464`, `#8666`, `#9673`, `#9594`, `#9461`, `#9647`, `#9015`: zero phantom keys or resurrected buckets, outdated-gen heal, ignores `.rustfs`, bounded legacy-residue quarantine, `DeleteObject` succeeds under `ENOSPC`, cleans sub-quorum MPUs |
| S6 | `scanner-ilm-repl-coupling` | `scanner-ilm-repl-coupling-checker` | Requires configured ILM + replication + tier metrics (`:unknown` standalone) | `#8620`, `#8454`, `#8768`, `#9354`, `#9670`, `#8834`, `#8758`, `#9434`, `#8321`, `#7959`: deleted ILM stays stopped after restart, benign already-deleted expiry, replication backfill & zero HEAD-405 heal loops, atomic restore copy-back, tierless no-op & corrupt skip |
| S7 | `scanner-pool-fence` | `scanner-pool-fence-checker` | Requires cache/concurrency/pool-fence telemetry (`:unknown` if fields omitted) | `#8456`, `#8961`, `#8477`, `#9469`, `#7967`, `#8667`, `#7968`, `#9196`, `#8564`, `backlog#2932`, `#2147`: bounded cache working set, dynamic concurrency recovery, transient drive recovery, non-blocking status reads, >64 part probe, zero decommission `FileCorrupt` / cleanup orphans |

## Composite Multi-Pool Workloads (`--suite composite`, 2 Workloads)

Executed end-to-end on multi-pool Docker (`./scripts/up.sh 6x2 && ./scripts/run-suite.sh 6x2`) or VM/host clusters (`--pools 2`, e.g., `3x2 -> 6x2` or `4x4 -> 8x4`, provisioned via `./scripts/provision-orbstack-vms.sh`).

| # | Workload | Checker | Prerequisites | Verified End-to-End Invariants |
|---:|---|---|---|---|
| C1 | `expansion-decommission-all-features` | `expansion-movement-composite-checker` | 2-pool cluster (`6` nodes for `3x2` / `6x2` or `8` nodes for `4x4`) | Live Pool 0 → Pool 0+1 expansion, concurrent lock-free CRUD/Copy/CAS/5 MiB Multipart/Versioning/WORM/Tagging (and optional SSE) during Pool 0 decommission, explicit terminal movement settlement, zero phantom/missing/duplicate/resurrected keys, strict 403 WORM enforcement across every locked version |
| C2 | `expansion-rebalance-all-features` | `expansion-movement-composite-checker` | 2-pool cluster (`6` nodes for `3x2` / `6x2` or `8` nodes for `4x4`) | Live Pool 0 → Pool 0+1 expansion, concurrent lock-free CRUD/Copy/CAS/5 MiB Multipart/Versioning/WORM/Tagging (and optional SSE) during cross-pool rebalance, explicit terminal movement settlement (`completed`/`succeeded`/`stopped`/`idle`), zero phantom/missing/duplicate/resurrected keys, strict 403 WORM enforcement across every locked version |
