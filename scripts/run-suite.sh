#!/usr/bin/env bash
set -euo pipefail

TOPO="${1:-4x4}"
TIME_LIMIT="${JEPSEN_TIME_LIMIT:-90}"
RATE="${JEPSEN_RATE:-10}"
FAULTS="${JEPSEN_FAULTS:-partition,kill,pause,packet,drive,drive-ro,asymmetric-partition}"
SSH_USER="${JEPSEN_SSH_USER:-jepsen}"
SSH_KEY="${JEPSEN_SSH_KEY:-$HOME/.ssh/id_ed25519}"
SSE_MODE="${JEPSEN_SSE_MODE:-none}"

case "${TOPO}" in
  4x4|4x2) concurrency=8; suite=core ;;
  3x2) concurrency=6; suite=core ;;
  dual-3x2) concurrency=12; suite=core ;;
  6x2) concurrency=8; suite=composite ;;
  2site) concurrency=6; suite=enterprise ;;
  *) echo "Unknown topology '${TOPO}'" >&2; exit 1 ;;
esac
SUITE="${2:-${suite}}"
case "${SUITE}" in
  core|storage|enterprise|scanner|scanner-full|composite|all) ;;
  *) echo "Unknown suite '${SUITE}'" >&2; exit 1 ;;
esac

POOLS="${JEPSEN_POOLS:-1}"
if [[ "${TOPO}" == "6x2" || ( "${SUITE}" == "composite" && "${POOLS}" -lt 2 ) ]]; then
  POOLS=2
fi

args=(--topology "${TOPO}" --pools "${POOLS}" --suite "${SUITE}"
      --time-limit "${TIME_LIMIT}" --concurrency "${JEPSEN_CONCURRENCY:-${concurrency}}"
      --rate "${RATE}" --faults "${FAULTS}" --sse-mode "${SSE_MODE}"
      --username "${SSH_USER}" --ssh-private-key "${SSH_KEY}")
if [[ "${TOPO}" == "2site" ]]; then
  args+=(--peer-endpoint "${JEPSEN_PEER_ENDPOINT:-http://site-b-n1:9000}"
         --peer-nodes "${JEPSEN_PEER_NODES:-site-b-n1,site-b-n2,site-b-n3}"
         --tier-endpoint "${JEPSEN_TIER_ENDPOINT:-http://cold-tier:9000}"
         --tier-node "${JEPSEN_TIER_NODE:-cold-tier}")
fi
echo "==> Running Jepsen suite=${SUITE} topology=${TOPO} pools=${POOLS} faults=${FAULTS} sse=${SSE_MODE}"
lein run test-all "${args[@]}"
