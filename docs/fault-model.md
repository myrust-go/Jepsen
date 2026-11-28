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

## Drive Access Faults

RustFS runs as the dedicated unprivileged `rustfs-jepsen` service user. The `drive` nemesis removes permissions from one drive directory and checks that this user cannot traverse it. Recovery restores the directory's original mode. Files that were already open can still be used until their descriptors close.

## Clock Skew Testing (VMs Only)

Docker containers share the host Linux kernel clock (`CAP_SYS_TIME` in one container shifts time for all containers and the host).
- **Docker default**: `--faults partition,kill,pause,packet,drive`
- **Independent VMs (UTM, QEMU/KVM, cloud EC2/GCE instances)**: verify `sudo date -s '+30 seconds'` on `n1` does not shift `n2`, then pass `--faults partition,kill,pause,packet,drive,clock`.

## Interpreting `results.edn`

| `:valid?` | Meaning | Next Step |
|---|---|---|
| `true` | Every required checker passed for the recorded history | Archive the history with its workload, topology and fault settings |
| `false` | At least one checker rejected the recorded evidence | Find the failing component in `results.edn` and inspect its operations in the history before filing a consistency issue |
| `:unknown` | A required checker lacked evidence or could not finish | Inspect the component's reason, including unavailable fixtures, missing successful operations, failed fault injection or an analysis budget |

The register workload first runs a successful conditional create, an S3 conflict on the same object, and a successful ETag replacement. Its concurrent phase uses recent observations as CAS candidates. Knossos checks each object separately, with a five-second search budget per key. A timed-out key leaves the register result inconclusive unless another key proves a violation.

Client traffic and faults use separate time limits. A future fault therefore leaves busy clients eligible to continue in their configured window. Restarts during a fault window start the process and return control to the nemesis. The recovery phase removes the remaining faults and then verifies that the S3 API responds on every node before final verification.
