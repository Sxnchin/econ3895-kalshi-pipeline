#!/usr/bin/env bash
# Full rebuild-from-raw (§0.1). Stops on the first failure.
#
# Safe to run at any time: every stage is idempotent (§0.4), so this is also the
# recovery procedure after a bad load -- delete warehouse.duckdb and re-run.
# Nothing here touches raw/, which is immutable by contract.
set -euo pipefail
cd "$(dirname "$0")/.."
PY="${PYTHON:-python}"

echo "=== rebuild $(date -u +%Y-%m-%dT%H:%M:%SZ) ==="

run_stage() {
  echo "--- $* ---"
  "$PY" -m "$@"
}

run_stage normalize.load_kalshi    --allow-empty
run_stage normalize.load_candles   --allow-empty
run_stage normalize.load_odds      --allow-empty
run_stage normalize.load_scores    --allow-empty
run_stage normalize.load_runlog
run_stage normalize.build_crosswalk
run_stage normalize.build_paired

echo "=== rebuild complete ==="
