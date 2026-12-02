#!/usr/bin/env bash
set -euo pipefail

# Bring up a clean topology, removing previous test volumes.
TOPO="${1:-4x4}"
ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

case "${TOPO}" in
  4x4|3x2|4x2|3x1|4x1|dual-3x2) ;;
  *)
    echo "Usage: $0 <4x4|3x2|4x2|3x1|4x1|dual-3x2>" >&2
    exit 1
    ;;
esac

echo "==> Tearing down existing Jepsen Docker topologies..."
"${ROOT_DIR}/scripts/down.sh"

echo "==> Starting ${TOPO} topology..."
docker compose -p "rustfs-jepsen-${TOPO}" -f "${ROOT_DIR}/docker/docker-compose.${TOPO}.yml" up -d --build
echo "==> ${TOPO} topology is ready. Run tests via ./scripts/run-suite.sh ${TOPO}"
