#!/usr/bin/env bash
set -euo pipefail

# Bring up one official RustFS Jepsen topology (4x4, 3x2, 4x2, 6x2, 2site, or dual-3x2) cleanly,
# removing any previous topology volumes so format.json layouts are never mixed.

TOPO="${1:-4x4}"
ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

case "${TOPO}" in
  4x4|3x2|4x2|6x2|2site|dual-3x2) ;;
  *)
    echo "Usage: $0 <4x4|3x2|4x2|6x2|2site|dual-3x2>" >&2
    exit 1
    ;;
esac

echo "==> Tearing down existing Jepsen Docker topologies..."
for existing in 4x4 3x2 4x2 6x2 2site dual-3x2; do
  docker compose -p "rustfs-jepsen-${existing}" -f "${ROOT_DIR}/docker/docker-compose.${existing}.yml" down -v --remove-orphans || true
done

echo "==> Starting ${TOPO} topology..."
docker compose -p "rustfs-jepsen-${TOPO}" -f "${ROOT_DIR}/docker/docker-compose.${TOPO}.yml" up -d --build
echo "==> ${TOPO} topology is ready. Run tests via ./scripts/run-suite.sh ${TOPO}"
