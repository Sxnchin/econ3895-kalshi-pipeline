#!/usr/bin/env bash
# POSIX wrapper for cron. One collector per invocation.
# flock is belt-and-braces: pipeline/lock.py already holds an in-process lock
# so the pipeline behaves identically on Windows, which has no flock.
set -euo pipefail
cd "$(dirname "$0")/.."
ROOT="$(pwd)"
PY="${PYTHON:-python3}"
NAME="${1:?usage: run_collector.sh <collector>}"; shift || true
mkdir -p logs
LOG="logs/${NAME}.log"
{
  echo "=== $(date -u +%Y-%m-%dT%H:%M:%SZ) ${NAME} starting ==="
  if [ "$NAME" = "rebuild" ]; then
    PYTHON="$PY" bash "$ROOT/scripts/rebuild.sh"
  else
    "$PY" "$ROOT/collectors/${NAME}.py" "$@"
  fi
  code=$?
  echo "=== $(date -u +%Y-%m-%dT%H:%M:%SZ) ${NAME} exit=${code} ==="
  exit $code
} >>"$LOG" 2>&1
