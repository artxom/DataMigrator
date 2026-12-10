#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"

"$SCRIPT_DIR/up.sh"

export SANDBOX_PG_SRC_HOST=127.0.0.1
export SANDBOX_PG_SRC_PORT="${SANDBOX_PG_SRC_PORT:-25432}"
export SANDBOX_PG_SRC_DB=bank_src
export SANDBOX_PG_SRC_USER=postgres
export SANDBOX_PG_SRC_PASS=sandbox_pg_pass

export SANDBOX_PG_TGT_HOST=127.0.0.1
export SANDBOX_PG_TGT_PORT="${SANDBOX_PG_TGT_PORT:-25433}"
export SANDBOX_PG_TGT_DB=bank_tgt
export SANDBOX_PG_TGT_USER=postgres
export SANDBOX_PG_TGT_PASS=sandbox_pg_pass

export SANDBOX_MYSQL_HOST=127.0.0.1
export SANDBOX_MYSQL_PORT="${SANDBOX_MYSQL_PORT:-23306}"
export SANDBOX_MYSQL_DB=bank_mysql
export SANDBOX_MYSQL_USER=migrator
export SANDBOX_MYSQL_PASS=sandbox_my_pass

echo "[Sandbox E2E] Running full heterogeneous integration & smoke tests against live PostgreSQL + MySQL..."
cd "$REPO_ROOT"
cargo test --package migrator-app --test sandbox_heterogeneous_e2e -- --ignored --nocapture --test-threads=1
echo "[Sandbox E2E] ALL HETEROGENEOUS SANDBOX TESTS PASSED!"
