#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
for existing in 4x4 3x2 4x2 6x2 2site dual-3x2; do
  docker compose -p "rustfs-jepsen-${existing}" -f "${ROOT_DIR}/docker/docker-compose.${existing}.yml" down -v --remove-orphans || true
done
echo "All RustFS Jepsen topologies stopped and volumes cleaned."
