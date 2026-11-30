#!/usr/bin/env bash
set -euo pipefail

# Preflight verification for RustFS Jepsen target nodes.
# Checks SSH access, passwordless sudo, required tools, data directories,
# st_dev independence, iptables, and tc netem.

SSH_USER="${JEPSEN_SSH_USER:-jepsen}"
SSH_KEY="${JEPSEN_SSH_KEY:-$HOME/.ssh/id_ed25519}"
DRIVES=4

while [[ $# -gt 0 ]]; do
  case "$1" in
    --drives) DRIVES="$2"; shift 2 ;;
    --user) SSH_USER="$2"; shift 2 ;;
    --key) SSH_KEY="$2"; shift 2 ;;
    *) break ;;
  esac
done

if [[ $# -eq 0 ]]; then
  echo "Usage: $0 [--drives N] [--user USER] [--key PATH] host1 host2 ..." >&2
  exit 1
fi

SSH_OPTS=(-o BatchMode=yes -o StrictHostKeyChecking=no -o ConnectTimeout=5 -i "${SSH_KEY}")

for host in "$@"; do
  echo "==> Checking ${host}"
  ssh "${SSH_OPTS[@]}" "${SSH_USER}@${host}" "bash -s" -- "${DRIVES}" <<'EOF'
set -euo pipefail
DRIVES="$1"
sudo -n true
echo "  sudo: ok"
for tool in start-stop-daemon unzip dd truncate stat sha256sum pkill; do
  command -v "${tool}" >/dev/null
done
echo "  core tools: ok"
if command -v fallocate >/dev/null 2>&1; then
  echo "  fallocate: available (fast :disk-full ENOSPC injection)"
else
  echo "  fallocate: absent (will fall back to dd for :disk-full)"
fi
sudo iptables -L >/dev/null
echo "  iptables: ok"
DEVS=()
for i in $(seq 1 "${DRIVES}"); do
  dir="/var/lib/rustfs/data${i}"
  test -d "${dir}"
  DEVS+=("$(stat -c '%d' "${dir}")")
done
UNIQUE_DEVS="$(printf '%s\n' "${DEVS[@]}" | sort -u | wc -l | tr -d ' ')"
echo "  drives: ${DRIVES} directories present (${UNIQUE_DEVS} distinct st_dev)"
if sudo tc qdisc show >/dev/null 2>&1; then
  echo "  tc netem: available"
else
  echo "  tc netem: NOT available (omit 'packet' from --faults)"
fi
if command -v dmsetup >/dev/null 2>&1; then
  echo "  dmsetup (dm-delay/dm-flakey): available"
else
  echo "  dmsetup (dm-delay/dm-flakey): NOT available (slow-drive and flakey-drive require device-mapper and a dedicated drive mount)"
fi
EOF
done
echo "Preflight complete."
