#!/usr/bin/env python3
"""Load logs/runs.csv into the collector_runs table (spec section 6.5).

WHY a loader at all, when runlog.py already writes a perfectly readable CSV:
the dashboard must read ONE source. If panel 1 (freshness) read the CSV while
panels 2-4 read the warehouse, the page could show a green collector and an
empty table at the same instant and nobody would know which to believe. The CSV
stays the write path -- it survives a warehouse rebuild and needs no DuckDB
lock -- and this module is the only bridge across.

Idempotent on (collector, started_utc), the natural key declared in schema.sql:
runs.csv is append-only, so a re-run re-reads rows that are already loaded and
must leave the table byte-identical.

Two conversions happen here and nowhere else:

  * timestamps: runs.csv holds '2026-08-27T19:30:00Z'; collector_runs columns
    are TIMESTAMP, not TIMESTAMPTZ. DuckDB converts a tz-AWARE datetime to the
    machine's local wall clock on insert (verified: 19:30Z landed as 12:30 on a
    Pacific box), so every value is parsed to aware UTC and then stripped to
    naive UTC. Storage stays UTC (rule: every timestamp stored is UTC).
  * empty strings: the CSV writer emits '' for absent numbers; SQL wants NULL.

usage:
    python -m normalize.load_runlog
    python -m normalize.load_runlog --dry-run
    python normalize/load_runlog.py --csv logs/runs.csv --db warehouse.duckdb
"""
from __future__ import annotations

import argparse
import contextlib
import csv
import datetime as dt
import sys
from pathlib import Path

# Direct-path execution puts normalize/ on sys.path[0]; the repo root must be
# importable for 'from pipeline import ...' either way.
if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from pipeline import db, runlog  # noqa: E402
from pipeline.config import RUNLOG_CSV, WAREHOUSE  # noqa: E402
from pipeline.runlog import FIELDS  # noqa: E402
from pipeline.timeutil import parse_utc  # noqa: E402

TABLE = "collector_runs"
KEY = ("collector", "started_utc")


class MalformedRunLog(RuntimeError):
    """runs.csv holds rows that cannot be keyed. Fail loud rather than drop."""


# --------------------------------------------------------------------------
# Coercion -- CSV is all strings; the warehouse is typed.
# --------------------------------------------------------------------------
def _ts(value: str | None) -> dt.datetime | None:
    """'2026-08-27T19:30:00Z' -> naive UTC datetime (see module docstring)."""
    aware = parse_utc(value)
    return None if aware is None else aware.replace(tzinfo=None)


def _int(value: str | None) -> int | None:
    text = (value or "").strip()
    if not text:
        return None
    try:
        return int(float(text))  # tolerate '0.0' from a hand-edited log
    except ValueError:
        return None


def _float(value: str | None) -> float | None:
    text = (value or "").strip()
    if not text:
        return None
    try:
        return float(text)
    except ValueError:
        return None


def read_rows(path: Path) -> tuple[list[dict], list[tuple[int, str, dict]]]:
    """Parse runs.csv into (loadable rows, rejected rows).

    A row is rejected when it has no collector or an unparseable started_utc --
    without both, the natural key does not exist and the row cannot be made
    idempotent. Everything else is nullable.
    """
    if not path.exists():
        return [], []

    good: list[dict] = []
    bad: list[tuple[int, str, dict]] = []
    with path.open(newline="", encoding="utf-8") as fh:
        reader = csv.DictReader(fh)
        missing = [f for f in ("collector", "started_utc") if f not in (reader.fieldnames or [])]
        if missing:
            raise MalformedRunLog(
                f"{path} header is {reader.fieldnames!r}; expected {list(FIELDS)!r} "
                f"(missing {missing}). Delete or fix the file -- do not guess.")
        for lineno, raw in enumerate(reader, start=2):
            collector = (raw.get("collector") or "").strip()
            started = _ts(raw.get("started_utc"))
            if not collector:
                bad.append((lineno, "empty collector", raw))
                continue
            if started is None:
                bad.append((lineno, f"unparseable started_utc "
                                    f"{raw.get('started_utc')!r}", raw))
                continue
            good.append({
                "started_utc": started,
                "finished_utc": _ts(raw.get("finished_utc")),
                "collector": collector,
                "exit_code": _int(raw.get("exit_code")),
                "duration_s": _float(raw.get("duration_s")),
                "records": _int(raw.get("records")),
                "files": _int(raw.get("files")),
                "note": (raw.get("note") or "").strip() or None,
            })
    return good, bad


def dedupe(rows: list[dict]) -> list[dict]:
    """Last write wins per (collector, started_utc).

    Two rows can share the key when two invocations of the same collector start
    inside the same second -- the schema forbids that pair twice, and the later
    line in an append-only log is the newer truth.
    """
    by_key: dict[tuple, dict] = {}
    for r in rows:
        by_key[(r["collector"], r["started_utc"])] = r
    return list(by_key.values())


def load(csv_path: Path, db_path: Path, *, dry_run: bool = False,
         skip_bad: bool = False) -> tuple[int, int, int, int]:
    """Returns (rows_upserted, keys_collapsed, rows_rejected, rowcount_after).

    keys_collapsed is reported rather than hidden: (collector, started_utc) is
    the schema's primary key but runs.csv timestamps are whole seconds, so two
    invocations of one collector inside the same second collide and only the
    later survives. Seeing the number is how you notice.
    """
    rows, bad = read_rows(csv_path)
    for lineno, why, raw in bad:
        print(f"BAD  {csv_path}:{lineno}: {why} -- {raw}", file=sys.stderr)
    if bad and not skip_bad:
        raise MalformedRunLog(
            f"{len(bad)} unusable row(s) in {csv_path}; re-run with --skip-bad "
            f"to load the rest once you have looked at them.")

    unique = dedupe(rows)
    collapsed = len(rows) - len(unique)
    if dry_run:
        print(f"DRY RUN: would upsert {len(unique)} row(s) from {len(rows)} "
              f"CSV row(s) ({collapsed} duplicate key(s) collapsed) "
              f"into {TABLE} in {db_path}")
        return len(unique), collapsed, len(bad), -1

    with db.session(db_path) as con:
        db.upsert(con, TABLE, unique, KEY)
        after = int(con.execute(f"SELECT count(*) FROM {TABLE}").fetchone()[0])
    return len(unique), collapsed, len(bad), after


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        prog="normalize/load_runlog.py",
        description=("Load the append-only collector run log (logs/runs.csv) "
                     "into the collector_runs warehouse table so the dashboard "
                     "reads a single source. Idempotent on "
                     "(collector, started_utc)."),
        epilog=("examples:\n"
                "  python -m normalize.load_runlog\n"
                "  python -m normalize.load_runlog --dry-run\n"
                "  python normalize/load_runlog.py --csv logs/runs.csv "
                "--db warehouse.duckdb\n"),
        formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--csv", default=str(RUNLOG_CSV), metavar="PATH",
                   help="run log to read (default: %(default)s). A missing "
                        "file loads zero rows and exits 0 -- day one is not an "
                        "error.")
    p.add_argument("--db", default=str(WAREHOUSE), metavar="PATH",
                   help="warehouse to write (default: %(default)s)")
    p.add_argument("--dry-run", action="store_true",
                   help="parse and report, open no write connection")
    p.add_argument("--skip-bad", action="store_true",
                   help="load anyway when rows are missing collector or "
                        "started_utc (they are always printed to stderr first)")
    return p


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    csv_path, db_path = Path(args.csv), Path(args.db)

    # A dry run must leave no trace, including in the run log it is reading.
    ctx = (contextlib.nullcontext(runlog.RunStats()) if args.dry_run
           else runlog.run("load_runlog"))
    with ctx as stats:
        n, collapsed, rejected, after = load(
            csv_path, db_path, dry_run=args.dry_run, skip_bad=args.skip_bad)
        stats.records = n
        stats.files = 1 if csv_path.exists() else 0
        stats.note = f"collapsed={collapsed} rejected={rejected}"
        if not args.dry_run:
            print(f"upserted {n} row(s) from {csv_path} into {TABLE}; "
                  f"table now holds {after} row(s); "
                  f"{collapsed} duplicate key(s) collapsed"
                  + (f"; {rejected} rejected" if rejected else ""))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
