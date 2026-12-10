#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"

echo "[Sandbox] Starting heterogeneous databases (PostgreSQL Source, PostgreSQL Target, MySQL 8.0)..."
docker compose up -d --wait

echo "[Sandbox] All heterogeneous sandbox databases are healthy!"
echo "  - PG Source : 127.0.0.1:${SANDBOX_PG_SRC_PORT:-25432} (db=bank_src, user=postgres, pass=sandbox_pg_pass)"
echo "  - PG Target : 127.0.0.1:${SANDBOX_PG_TGT_PORT:-25433} (db=bank_tgt, user=postgres, pass=sandbox_pg_pass)"
echo "  - MySQL 8.0 : 127.0.0.1:${SANDBOX_MYSQL_PORT:-23306} (db=bank_mysql, user=migrator, pass=sandbox_my_pass)"
