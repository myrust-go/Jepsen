#!/usr/bin/env bash
set -euo pipefail

# Bring up one official RustFS Jepsen topology cleanly, removing any previous
# topology volumes so format.json layouts are never mixed.
# 4x4 / 3x2 / 4x2 are the erasure suites. dual-3x2 is two independent 3x2 sites.
# 3x1 is EC:1. 1x1 is SNSD / EC:0.

TOPO="${1:-4x4}"
ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

if [[ "${TOPO}" != "4x4" && "${TOPO}" != "3x2" && "${TOPO}" != "4x2" && "${TOPO}" != "dual-3x2" && "${TOPO}" != "3x1" && "${TOPO}" != "1x1" ]]; then
  echo "Usage: $0 <4x4|3x2|4x2|dual-3x2|3x1|1x1>" >&2
  exit 1
fi

echo "==> Tearing down existing Jepsen Docker topologies..."
docker compose -p rustfs-jepsen-4x4 -f "${ROOT_DIR}/docker/docker-compose.4x4.yml" down -v --remove-orphans || true
docker compose -p rustfs-jepsen-3x2 -f "${ROOT_DIR}/docker/docker-compose.3x2.yml" down -v --remove-orphans || true
docker compose -p rustfs-jepsen-4x2 -f "${ROOT_DIR}/docker/docker-compose.4x2.yml" down -v --remove-orphans || true
docker compose -p rustfs-jepsen-dual-3x2 -f "${ROOT_DIR}/docker/docker-compose.dual-3x2.yml" down -v --remove-orphans || true
docker compose -p rustfs-jepsen-3x1 -f "${ROOT_DIR}/docker/docker-compose.3x1.yml" down -v --remove-orphans || true
docker compose -p rustfs-jepsen-1x1 -f "${ROOT_DIR}/docker/docker-compose.1x1.yml" down -v --remove-orphans || true

echo "==> Starting ${TOPO} topology..."
docker compose -p "rustfs-jepsen-${TOPO}" -f "${ROOT_DIR}/docker/docker-compose.${TOPO}.yml" up -d --build
echo "==> ${TOPO} topology is ready. Run tests via ./scripts/run-suite.sh ${TOPO}"
