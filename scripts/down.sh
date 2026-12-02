#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
for topology in 4x4 3x2 4x2 3x1 4x1 dual-3x2; do
  docker compose -p "rustfs-jepsen-${topology}" -f "${ROOT_DIR}/docker/docker-compose.${topology}.yml" down -v --remove-orphans || true
done
echo "All RustFS Jepsen topologies stopped and volumes cleaned."
