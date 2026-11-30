# RustFS Jepsen workload coverage

The suite registers 59 workloads: core (5), storage (6), enterprise (19), scanner (7), composite (2), and gap (20). The tables describe checker targets. A result of `:unknown` is not coverage. Live coverage depends on the fixture and on evidence recorded during the run.

`crash-recovery` induces a full-cluster `SIGKILL` before its final reads, and the checker stays `:unknown` if that crash (or `--faults crash-all`) never happened. `hdd-slow-disk` induces `:slow-disk` for the client window and stays `:unknown` without it. `quota` computes leaked bytes from reported usage minus listed object bytes, and its final phase checks that a delete frees a HARD quota (`#9425`) and that a quiet burst of PUTs is not systematic `namespace_lock_timeout` (`#9690`).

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
| 15 | `tiering` | `tiering-checker` | In-use remote tier deletion rejected (`TierInUse`); credential rotation preserves stub readability |
| 16 | `tiered-restore` | `tiered-restore-checker` | Bit-exact `RestoreObject`, anti-rollback (`#3074`), and TTL cache expiry preserving cold stub |
| 17 | `s3-tables` | `s3-tables-checker` | Strictly single winner per Iceberg `versionToken` CAS, unbroken snapshot lineage, non-empty namespace protection |
| 18 | `quota` | `quota-checker` | `HARD` quota limit enforced across PUT/CopyObject/multipart; zero byte leaks; WORM-safe `FIFO` eviction |
| 19 | `on-demand-migration` | `on-demand-migration-checker` | Bit-exact lazy pull-through; local overwrite & delete tombstones strictly shadow legacy source (zero resurrection) |

## Scanner-Centric Issue-Driven Workloads (`--suite scanner`, 7 Workloads)

The scanner checkers evaluate observed scanner and data-plane evidence. Admin HTTP success alone does not demonstrate a scan, failover, recovery or repair. S1–S7 still return `:unknown` unless every required evidence field is present. This change records the fields a live client can actually see: physical shard restoration and a delete-marker that stays deleted after heal (S4), and a bucket deleted in the same process that must not reappear in `ListBuckets` (S5, `#9647`). It does not invent the remaining scanner, ENOSPC, or migration counters. `bitrot-heal` remains the check that can pass or fail from on-disk bytes alone.

| # | Workload | Checker | Upstream Issues & Verified Invariants |
|---:|---|---|---|
| S1 | `scanner-checkpoint-failover` | `scanner-checkpoint-failover-checker` | `#7108`, `#8494`, `#7964`, `#8461`, `#8457`, `#8618`, `#8141`, `#8297`, `#8888`: SATB convergence under writes, checkpoint survival across leader failover & lock timeouts, `scanner_cycle_mismatch` self-recovery, retryable follower recovery |
| S2 | `scanner-usage-convergence` | `scanner-usage-convergence-checker` | `#9520`, `#9471`, `#9664`, `#9672`, `#8478`, `#9543`, `#8670`, `#6958`, `#8106`, `#8924`: exits `usage_not_durable`/`Partial`, observes follower dirty marks, zero `ENOENT` debt, read-only `/tmp` restore, ILM usage decrement, zero cluster-wide quota 503 |
| S3 | `scanner-mrf-discharge` | `scanner-mrf-discharge-checker` | `#9629`, `#9370`, `#8192`, `#5950`, `#7951`, `#7997`, `#8590`, `#8608`, `#9671`, `#9154`: discharges healthy/legacy/absent MRF entries, prevents MRF Normal bursts from starving scanner/read-repair heals, converges stranded `xl.meta.bkp` |
| S4 | `scanner-deep-bitrot` | `scanner-deep-bitrot-checker` | `#5821`, `#5837`, `#8005`, `#8007`, `#5863`, `#8015`, `#8377`, `#8764`: in-place bitrot heal without `EEXIST`, `xl.meta` corruption & 1-byte tail truncation repair, stale delete-marker rejoin reconciliation, bounded Deep cadence |
| S5 | `scanner-delete-recovery` | `scanner-delete-recovery-checker` | `#9517`, `#9560`, `#8464`, `#8666`, `#9673`, `#9594`, `#9461`, `#9647`, `#9015`: zero phantom keys or resurrected buckets, outdated-gen heal, ignores `.rustfs`, bounded legacy-residue quarantine, `DeleteObject` succeeds under `ENOSPC`, cleans sub-quorum MPUs |
| S6 | `scanner-ilm-repl-coupling` | `scanner-ilm-repl-coupling-checker` | `#8620`, `#8454`, `#8768`, `#9354`, `#9670`, `#8834`, `#8758`, `#9434`, `#8321`, `#7959`: deleted ILM stays stopped after restart, benign already-deleted expiry, replication backfill & zero HEAD-405 heal loops, atomic restore copy-back, tierless no-op & corrupt skip |
| S7 | `scanner-pool-fence` | `scanner-pool-fence-checker` | `#8456`, `#8961`, `#8477`, `#9469`, `#7967`, `#8667`, `#7968`, `#9196`, `#8564`, `backlog#2932`, `#2147`: bounded cache working set, dynamic concurrency recovery, transient drive recovery, non-blocking status reads, >64 part probe, zero decommission `FileCorrupt` / cleanup orphans |

## Gap workloads (`--suite gap`)

These names exist because a registered workload that cannot return true or false is not coverage. Open `rustfs/rustfs` bugs keep the failing assertion. A 1.0.7 cluster run is expected to fail those rows; that failure is the result, not a reason to weaken the checker. This repository's CI does not start a cluster, so none of these rows have a live 1.0.7 result from this change.

| Workload | Issues | What a live run decides | When it stays `:unknown` |
|---|---|---|---|
| `ec0-fail-closed` | `#9764` | On `1x1` (parity 0), GET and Range GET after the only `part.*` is deleted must not be 200 or 206 | Any topology with parity > 0, or no `part.*` file was found |
| `post-object` | `#1073`, `#9730` | Presigned POST with `success_action_status=204` returns 204 and the bytes; a bad signature is 403; `success_action_redirect` is 301/302/303 | One of those three observations is missing |
| `post-object-sts` | `#9730` | AssumeRole, then a browser POST whose session token is only the form field `x-amz-security-token`, returns 204. A 400 (`invalid token1`) fails | AssumeRole does not return a session token |
| `suspended-versioning` | `#9713` | After enable → suspend → null version → delete marker → newer null version → DELETE, default GET is absent and the only `isLatest` is the delete marker. Expected to fail on 1.0.7 | A final endpoint observation is missing or GET did not establish presence or absence |
| `multipart-memory-bound` | `#8271`, `#9145`, `#9413` | RSS after multipart create/complete/abort/delete stays within 50% or 128 MiB of the baseline. The default window is a few cycles, not a 5-minute soak | Fewer than 3 RSS samples or no reclaim sample. Use a longer process only by extending the probe; DST cannot see RSS |
| `availability` | `#9329`, `#8822`, `#9586`, `#9518`, `#9028` | Head 200 must not be followed by GET 503; six Create/Abort multipart calls must not sit at ~5s or 503; with one node in SIGTERM and write quorum still held, PUT p99 stays under 4s and lock timeouts are not the majority. Expected to fail on 1.0.7 where those bugs are open | Topology cannot lose one node and keep write quorum (so the graceful half does not apply), or fewer than four multipart samples |
| `bootstrap-recovery` | `#9270`, `#9509`, `#9511`, `#9553`, `#9627` | Rebuild a wiped node, spoof its hostname off-box, and truncate the first `format.json`. Ready-with-zero-drives, a missing marker, or a poisoned format fails. Expected to fail on 1.0.7 | A phase did not run. This workload wipes the cluster; it is not part of `core` |
| `idle-drive-health` | `#9365` | After 20s with no S3 writes, storage info must not report offline drives | The admin document has no disk counter |
| `ec1-heal` | `#8953` | On `3x1`, deleting one drive's `part.*` leaves the object readable and heal puts a part file back | Parity is not 1 |
| `list-pressure` | `#9395` | Seed `--list-object-count` (default 2000) and ListObjectsV2 must return exactly the seeded keys without duplicates. `:closes-9395?` is true only at 622000 | The probe did not run. The default count does not close the 622k report |
| `rolling-binary-swap` | `#6747`, `#9665` | Replace one node's binary with `--alt-binary`, restart it, and read the object written before the swap | `--alt-binary` was not passed |
| `mixed-version-replication` | `#9670`, `#9665` | A sidecar on port 9100 runs `--alt-binary`. A source delete must become a target delete marker. Expected to fail for 1.0.3 → 1.0.7 until `#9670` is fixed | No `--alt-binary`, or the sidecar or replication target did not come up |
| `s3-tables-merge` | `#9631`, `#9632`, `#9665` | Probes Iceberg REST catalog availability | Merge qualification is `:unknown` until an Iceberg writer supplies valid manifest lists, referenced manifests and data files for the overwrite cases |
| `replication-guards` | `#6826`, `#5442` | With delete-marker replication disabled, a source delete must not create a target delete marker. If list-remote-targets echoes credentials, the session token must still be in them | Replication was not configured, or the replicated PUT never appeared |
| `oidc-minimal-discovery` | `#7330` | Restart the cluster against an IdP document that has issuer, `jwks_uri`, and signing algs only (`HIDE_FROM_UI=on`). AssumeRoleWithWebIdentity succeeds for the configured audience and fails for a wrong one | The restart or the AssumeRole route is unavailable |
| `pool-hot-reload` | pool expansion / decommission hot reload | An externally staged expansion acknowledged by `POST /rustfs/admin/v3/pools/reload` increases pool count and generation, reports zero downtime, and preserves the receiving endpoint's PID and marker listing | No staged volume change, missing reload evidence, or missing PID |
| `copy-object` | CopyObject / UploadPartCopy / Range | Copy preserves bytes and replaced metadata; a wrong `If-Match` is rejected; UploadPartCopy is visible. Select 200 with the wrong body fails. Select 501 does not fail this workload | The copy probe did not run |
| `conditional-get` | `#1458`, `#9136` | Quoted and unquoted `If-None-Match` return 304, unquoted `If-Match` returns 200 with user metadata, a wrong `If-Match` returns 412 | The object was not written |
| `create-bucket-compat` | `#2079` | Plain, `LocationConstraint`, and `x-amz-acl` + `x-amz-object-ownership` CreateBucket are not 501 | Fewer than three variants were attempted |
| `presign-compat` | `#9336`, `#6235` | Presigned GET and PUT succeed, a date 3 minutes ahead still succeeds, and `X-Amz-Date=not-a-date` is 403 | The probe did not run |

Not in this suite:

- **G16 SSE / KMS.** No workload. The product issues in that area are still feature-shaped, and this suite does not claim SSE-S3, SSE-KMS, or SSE-C.
- **G18 `#9656`.** macOS stops accepting connections after about 60 seconds. Data nodes here are Linux. A Darwin binary needs its own accept-loop check; do not treat a green Linux run as covering it.

## Live fixtures

| Workload | Required evidence |
|---|---|
| `site-replication` | Configure replication and a separate S3 peer in advance. Set `--site-peer-endpoint` and `--site-peer-bucket` with access for the test credentials. The harness compares acknowledged object digests on both sites. |
| `on-demand-migration` | Configure and enable migration for the test bucket. Supply `--migration-fixture-key` and `--migration-fixture-sha256` for an object present only on the source. The harness checks an increase in inline or background pull counters and an exact read of that fixture. |
| `lifecycle-transition` | Configure a transition rule and provide `--transition-storage-class`. Evidence includes a matching storage class and the acknowledged payload. |
| `decommission-safety`, `rebalance-safety` | The fixture must expose the active and completed states of the same movement. The test verifies acknowledged object payloads after completion. |
| `expansion-decommission-all-features`, `expansion-rebalance-all-features` | Provide two pools and a client thread for each node. A passing run requires active movement around successful S3 operations, matching terminal movement with positive progress and final checks from every endpoint. |

Other enterprise cases can require an external replicator, notification sink, audit sink, identity provider, licensed feature or tier fixture. An available Admin route alone yields an inconclusive result when the workload lacks the feature-specific observation.
