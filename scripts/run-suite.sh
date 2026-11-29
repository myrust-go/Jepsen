#!/usr/bin/env bash
set -euo pipefail

# Execute a Jepsen workload suite (core, enterprise, scanner, composite, or all) against a running topology.

TOPO="${1:-4x4}"
SUITE="${2:-}"
TIME_LIMIT="${JEPSEN_TIME_LIMIT:-90}"
RATE="${JEPSEN_RATE:-10}"
FAULTS="${JEPSEN_FAULTS:-partition,kill,pause,packet,drive}"
SSE_MODE="${JEPSEN_SSE_MODE:-none}"
SSH_USER="${JEPSEN_SSH_USER:-jepsen}"
SSH_KEY="${JEPSEN_SSH_KEY:-$HOME/.ssh/id_ed25519}"

EXTRA_ARGS=()

case "${TOPO}" in
  4x4|4x2)
    CLUSTER_TOPO="${TOPO}"
    SUITE="${SUITE:-core}"
    CONCURRENCY="${JEPSEN_CONCURRENCY:-8}"
    ;;
  3x2)
    CLUSTER_TOPO="3x2"
    SUITE="${SUITE:-core}"
    CONCURRENCY="${JEPSEN_CONCURRENCY:-6}"
    ;;
  6x2)
    CLUSTER_TOPO="3x2"
    SUITE="${SUITE:-composite}"
    CONCURRENCY="${JEPSEN_CONCURRENCY:-8}"
    EXTRA_ARGS+=(--pools 2)
    ;;
  2site)
    CLUSTER_TOPO="3x2"
    SUITE="${SUITE:-enterprise}"
    CONCURRENCY="${JEPSEN_CONCURRENCY:-6}"
    EXTRA_ARGS+=(
      --peer-endpoint "${JEPSEN_PEER_ENDPOINT:-http://site-b-n1:9000}"
      --peer-nodes "${JEPSEN_PEER_NODES:-site-b-n1,site-b-n2,site-b-n3}"
      --tier-endpoint "${JEPSEN_TIER_ENDPOINT:-http://cold-tier:9000}"
      --tier-node "${JEPSEN_TIER_NODE:-cold-tier}"
    )
    ;;
  *)
    echo "Usage: $0 <4x4|3x2|4x2|6x2|2site> [core|enterprise|scanner|composite|all]" >&2
    exit 1
    ;;
esac

echo "==> Running Jepsen test-all suite=${SUITE} topology=${TOPO} (cluster=${CLUSTER_TOPO}) faults=${FAULTS} sse=${SSE_MODE}"
lein run test-all \
  --topology "${CLUSTER_TOPO}" \
  --suite "${SUITE}" \
  --time-limit "${TIME_LIMIT}" \
  --concurrency "${CONCURRENCY}" \
  --rate "${RATE}" \
  --faults "${FAULTS}" \
  --sse-mode "${SSE_MODE}" \
  --username "${SSH_USER}" \
  --ssh-private-key "${SSH_KEY}" \
  "${EXTRA_ARGS[@]}"
