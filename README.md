# RustFS Jepsen — Distributed Consistency & Fault-Tolerance Suite

[![License](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](LICENSE)

**RustFS Jepsen** is the official [Jepsen](https://jepsen.io/) distributed verification suite for [RustFS](https://github.com/rustfs/rustfs). It deploys real multi-node RustFS erasure-coded clusters over SSH, drives concurrent S3 client traffic via the official AWS SDK v2, injects adversarial network, process, packet, drive, and clock faults, and verifies histories with **Knossos** and **Elle**.

## Workloads & Verified Properties (34 Total)

The suite comprises **34 workloads** across four suites (`--suite core|enterprise|scanner|composite|all`):
- **6 Core workloads** (`register`, `append`, `versioned`, `multipart`, `list`, `rolling-upgrade`) — run end-to-end on any standalone cluster, with optional `--sse-mode {none,sse-s3,sse-c,sse-kms}` (`--kms-key-id`) encryption verification across reads, writes, CAS, multipart, and server-side copies.
- **19 Enterprise workloads** — verify WORM, active-active site & bucket replication (wired end-to-end via `--peer-endpoint` / `2site`), lifecycle, pool operations, OIDC, notifications, audit, remote cold-tiering & restore (wired end-to-end via `--tier-endpoint` / `2site`), S3 Tables, bucket capacity quota (`HARD` enforcement via Admin v3), and on-demand migration. Workloads whose external IdP/sink/Iceberg fixtures are omitted fail closed with `:valid? :unknown` rather than emitting vacuous passes.
- **7 Scanner workloads** — target `crates/scanner` checkpointing, usage census, MRF discharge, deep bitrot healing, delete recovery, ILM/replication coupling, and pool fencing; checkers fail closed (`:valid? :unknown` with `:missing-fields`) when required telemetry is absent.
- **2 Composite multi-pool workloads** (`expansion-decommission-all-features`, `expansion-rebalance-all-features`) — perform live single-pool → multi-pool cluster expansion (`3x2 -> 6x2`, `4x4 -> 8x4`) with concurrent lock-free S3 CRUD/CAS/multipart/versioning/WORM/tagging (and optional SSE encryption) during decommission or rebalance.

| Core Workload | Consistency Engine | Operations | Verified Properties |
|---|---|---|---|
| `register` | **Knossos** (`checker/linearizable`) + `payload-integrity-checker` | `PutObject`, `GetObject`, `DeleteObject`, conditional `If-Match` / `If-None-Match` CAS | Strict linearizability, atomic conditional writes, zero empty/corrupt 200 OK reads |
| `append` | **Elle** (`elle.list-append`) + `payload-integrity-checker` | Conditional S3 read-modify-write list append | Strict serializability (G0, G1a, G1b, G1c, G-single, G2-item) and payload integrity |
| `versioned` | Custom durability checker | S3 versioned `PutObject`, `GetObject(VersionId)`, delete marker, `ListObjectVersions` | Unique non-empty `VersionId`, versions survive delete markers, SHA-256 payload integrity (including indeterminate writes), duplicate-free final listing, current object never vanishes without a delete marker |
| `multipart` | Custom atomicity & leak checker | `CreateMultipartUpload`, parallel out-of-order `>= 3`-part `UploadPart` (5 MiB non-final parts + part overwrite), concurrent `Abort` vs `Complete` races, `ListMultipartUploads` | All-or-nothing visibility, aborted race isolation, mid-run & post-heal freshness, exact SHA-256 integrity, 0 leaked in-progress uploads |
| `list` | Custom convergence checker | Concurrent `PutObject`, `DeleteObject`, post-heal `ListObjectsV2` | Every committed live key present, zero resurrected deleted keys, zero phantom or duplicate keys |
| `rolling-upgrade` | **Knossos** + `multipart-checker` + `rolling-upgrade-checker` | Concurrent linearizable register + 3-part multipart traffic during node-by-node `OLD -> NEW` upgrade & `NEW -> OLD` live rollback | Zero linearizability violations, zero multipart corruption/leaks, and clean rolling forward/rollback binary compatibility |

## Nemesis Fault Matrix

Powered by `jepsen.nemesis.combined` plus RustFS permission & kernel block-layer gray-failure drive nemeses (default `--faults`: `partition,kill,pause,packet,drive`):

- `partition`: Isolated single node, random halves (`:halves`), majority/minority split, and majorities ring via `iptables`.
- `kill`: `SIGKILL` and restart of single or minority `rustfs` processes via `start-stop-daemon` (bypassing systemd `Restart=always`).
- `pause`: `SIGSTOP` / `SIGCONT` process stalls simulating long GC / kernel I/O freezes.
- `packet`: `tc netem` latency jitter (100ms ± 40ms), 15% packet loss, 5% duplicate, 1% corrupt, and 10% reorder.
- `drive`: Deny new path access to one drive for the unprivileged RustFS process, then restore the directory's previous permissions.
- `slow-drive`: Kernel `dm-delay` gray-failure disk I/O latency on Linux loop/block devices (cleanly falling back to `tc netem` node delay in unprivileged containers).
- `flakey-drive`: Kernel `dm-flakey` intermittent `EIO` (`error_writes`) block-device error injection on Linux VMs with guaranteed remount restoration in `teardown!`.
- `clock`: Wall-clock skew bumps (enabled on independent Linux VMs / bare-metal nodes; omitted in shared-kernel Docker).

## Official Topologies

| Topology | Nodes × Drives | Total Drives | Parity | Read Quorum (`R`) | Write Quorum (`W`) | `RUSTFS_VOLUMES` / Deployment Layout |
|---|---:|---:|---:|---:|---:|---|
| `4x4` | 4 × 4 | 16 | 4 | 12 | 12 | `http://n{1...4}:9000/var/lib/rustfs/data{1...4}` |
| `3x2` | 3 × 2 | 6 | 3 | 3 | 4 | `http://n{1...3}:9000/var/lib/rustfs/data{1...2}` |
| `4x2` | 4 × 2 | 8 | 4 | 4 | 5 | `http://n{1...4}:9000/var/lib/rustfs/data{1...2}` |
| `6x2` (Docker multi-pool) | (3+3) × 2 | 12 | 3/pool | 3/pool | 4/pool | 2-pool `3x2 + 3x2` (`n1..n6`) for `--suite composite` |
| `2site` (Docker dual-site) | 2 × (3 × 2) + 1 | 14 | 3/site | 3/site | 4/site | `site-a` (`n1..n3`) + `site-b` (`site-b-n1..3`) + `cold-tier` |

The DB harness always exports a shared `RUSTFS_RPC_SECRET` (`--rpc-secret`, default `jepsen-rpc-secret`). RustFS will not derive internode RPC authentication when either root credential is still the public default `rustfsadmin`, which is what this suite uses. It sets `RUSTFS_UNSAFE_BYPASS_DISK_CHECK=true` only when every data directory on a node has the same `st_dev` (the Docker one-volume-per-node layout). Separate disks keep RustFS's physical-disk independence check on.

## Quickstart

### 1. Run Checker & Topology Unit Tests (No Cluster Required)

Requires JDK 21 or newer and [Leiningen](https://leiningen.org/).

```bash
lein test
lein run test --help
```

### 2. Run Against a Docker Cluster (`4x4`, `3x2`, or `4x2`)

```bash
export JEPSEN_SSH_PUBKEY="$(cat ~/.ssh/id_ed25519.pub)"
export JEPSEN_SSH_KEY="$HOME/.ssh/id_ed25519"

# Start 4x4 topology (4 RustFS nodes + control container)
./scripts/up.sh 4x4

# Execute a single workload inside the control container
docker exec -it rustfs-jepsen-control \
  lein run test \
    --topology 4x4 \
    --workload register \
    --time-limit 90 \
    --concurrency 8 \
    --rate 10 \
    --faults partition,kill,pause,packet,drive \
    --username jepsen \
    --ssh-private-key /root/.ssh/id_ed25519

# Or run all 5 workloads sequentially
docker exec -it rustfs-jepsen-control ./scripts/run-suite.sh 4x4

# Tear down and switch to 3x2 (volumes are wiped so format.json is never reused)
./scripts/up.sh 3x2
```

### 3. Testing a Locally Built RustFS Binary

```bash
lein run test \
  --topology 4x4 \
  --workload append \
  --local-binary /path/to/linux-rustfs \
  --time-limit 120 \
  --faults partition,kill,pause,drive
```

### 4. Inspecting Results

Jepsen stores every run under `store/rustfs-<topology>-<workload>/latest/`:
- `results.edn` — top-level `:valid?` (`true` = passed, `false` = consistency violation, `:unknown` = inconclusive)
- `timeline.html` — interactive operation concurrency timeline
- `latency-raw.png` / `rate.png` — latency & throughput plots annotated with nemesis windows
- `n*/rustfs.log` — collected RustFS server logs from every cluster node

## Documentation

- [Complete 34-Workload Coverage Matrix (6 Core + 19 Enterprise + 7 Scanner + 2 Composite)](docs/coverage-matrix.md)
- [Topologies & Quorum Math](docs/topologies.md)
- [Fault Model, VM Clock Skew & Result Analysis](docs/fault-model.md)
- [Deterministic Simulation Testing Companion (`rustfs/DST`)](https://github.com/rustfs/DST)

## License

Licensed under the [Apache License, Version 2.0](LICENSE).
