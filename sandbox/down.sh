#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"

echo "[Sandbox] Stopping and removing heterogeneous sandbox containers & volumes..."
docker compose down -v
echo "[Sandbox] Cleaned up."
