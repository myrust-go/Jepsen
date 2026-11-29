# Fault Model, Clock Skew & Result Interpretation

## Error Classification (`:fail` vs `:info`)

In Jepsen, accurately distinguishing definite failures from indeterminate outcomes is essential for Knossos and Elle:

- **`:fail` (Definite failure — operation did NOT commit)**:
  - HTTP `412 PreconditionFailed` / `409 ConditionalRequestConflict` (`If-Match` / `If-None-Match` rejected). AWS documents 409 on a conditional write as "this request did not apply; retry".
  - HTTP `400 BadRequest`, `403 Forbidden`, `405 MethodNotAllowed`
  - HTTP `501 NotImplemented` (RustFS returns this for unsupported conditional forms, such as `If-None-Match` with an ETag instead of `*`). The handler rejected the call before commit.
  - A conditional read-modify-write whose GET failed before the PUT was sent
  - Read errors (reads never mutate cluster state)
- **`:info` (Indeterminate outcome — write MAY have committed before failure)**:
  - Socket / connection timeouts (`SdkClientException`) after the mutating request was sent
  - HTTP `500 InternalError`, `503 SlowDown` / `ServiceUnavailable`, `408 RequestTimeout`
  - Connection reset during active `partition`, `kill`, or `packet` nemesis windows

A conditional PUT or append that never reaches the write is `:fail`, not `:info`. Treating that read failure as indeterminate lets Knossos or Elle pretend the write happened and hide a real stale read.

## Why `start-stop-daemon` Instead of `systemd`?

The official RustFS Linux `.deb`/`.rpm` systemd unit configures `Restart=always` and `ProtectClock=true`:
- `Restart=always` immediately revives killed nodes, defeating Jepsen's `:kill` nemesis.
- `ProtectClock=true` blocks clock adjustments on VM nodes, defeating Jepsen's `:clock` nemesis.

`rustfs.jepsen.db` therefore installs the verified static `rustfs` binary directly and manages it with `start-stop-daemon`.

## Drive Access & Kernel Block-Layer Gray-Failure Faults

- **`drive`**: RustFS runs as the dedicated unprivileged `rustfs-jepsen` service user. The `drive` nemesis removes permissions (`chmod 0000`) from one drive directory and checks that this user cannot traverse it; recovery restores the directory's original mode.
- **`slow-drive`**: On Linux VMs backed by loop/raw block devices (e.g. `./scripts/provision-orbstack-vms.sh`), wraps a drive mount in a kernel `dm-delay` device-mapper target (`delay-ms` default `150ms`); in unprivileged Docker containers without `dmsetup`/block devices, cleanly falls back to `tc netem` node latency.
- **`flakey-drive`**: On Linux VMs with loop/raw block devices and `dmsetup`, wraps a drive mount in a kernel `dm-flakey` target (`up=2s`, `down=3s`, `error_writes`) injecting intermittent kernel `EIO` read/write errors, with guaranteed device-mapper removal and clean remount in `teardown!`.

## Clock Skew Testing (VMs Only)

Docker containers share the host Linux kernel clock (`CAP_SYS_TIME` in one container shifts time for all containers and the host).
- **Docker default**: `--faults partition,kill,pause,packet,drive`
- **Independent VMs (UTM, QEMU/KVM, cloud EC2/GCE instances)**: verify `sudo date -s '+30 seconds'` on `n1` does not shift `n2`, then pass `--faults partition,kill,pause,packet,drive,clock`.

## Interpreting `results.edn`

| `:valid?` | Meaning | Next Step |
|---|---|---|
| `true` | History satisfied Knossos / Elle and all custom invariants | Archive artifacts |
| `false` | Confirmed consistency violation | Inspect `timeline.html`, Elle anomaly cycle graph, and `n*/rustfs.log`; file an issue using the Consistency Violation template |
| `:unknown` | History inconclusive (e.g., fault injection or recovery raised an exception, or a checker reached its search limit) | Inspect the checker details in `results.edn` before rerunning |
