"""Append-only run log: every collector invocation, its exit code and duration.

Feeds dashboard panel 5 and the freshness panel. Deliberately a CSV, not a
warehouse table -- it must survive a warehouse rebuild and be writable by a
process that never opens DuckDB.
"""
from __future__ import annotations

import csv
import os
import time
import traceback
from contextlib import contextmanager

from .config import LOG_DIR, RUNLOG_CSV
from .timeutil import iso_utc, now_utc

FIELDS = ("started_utc", "finished_utc", "collector", "exit_code",
          "duration_s", "records", "files", "note")


def _append(row: dict) -> None:
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    new = not RUNLOG_CSV.exists()
    with RUNLOG_CSV.open("a", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=FIELDS)
        if new:
            w.writeheader()
        w.writerow({k: row.get(k, "") for k in FIELDS})


class RunStats:
    """Mutable counters a collector updates as it works."""

    def __init__(self) -> None:
        self.records = 0
        self.files = 0
        self.note = ""


@contextmanager
def run(collector: str):
    """Wrap a collector body. Logs success or failure, then re-raises (§0.5:
    fail loud -- a non-zero exit is what cron MAILTO reports on)."""
    started = now_utc()
    t0 = time.monotonic()
    stats = RunStats()
    try:
        yield stats
    except BaseException as exc:  # noqa: BLE001 -- log then re-raise
        _append({
            "started_utc": iso_utc(started), "finished_utc": iso_utc(now_utc()),
            "collector": collector, "exit_code": 1,
            "duration_s": f"{time.monotonic() - t0:.2f}",
            "records": stats.records, "files": stats.files,
            "note": f"{type(exc).__name__}: {exc}"[:300],
        })
        print(traceback.format_exc(), flush=True)
        raise
    else:
        _append({
            "started_utc": iso_utc(started), "finished_utc": iso_utc(now_utc()),
            "collector": collector, "exit_code": 0,
            "duration_s": f"{time.monotonic() - t0:.2f}",
            "records": stats.records, "files": stats.files, "note": stats.note,
        })


def read_runs(since=None) -> list[dict]:
    """Every row of runs.csv, newest last. The LIVE record of what ran.

    collector_runs in the warehouse is a snapshot refreshed only by the daily
    rebuild, so anything asking "is a collector healthy right now" must read
    this file instead -- reading the table reported a collector as 20 hours
    stale while it was writing raw files that same minute.

    A torn final line (a collector appending as we read) is skipped, not fatal.
    """
    out: list[dict] = []
    try:
        with RUNLOG_CSV.open(newline="", encoding="utf-8") as fh:
            for row in csv.DictReader(fh):
                if not (row.get("collector") or "").strip():
                    continue
                if since and (row.get("started_utc") or "") < since:
                    continue
                out.append(row)
    except OSError:
        return []
    return out
