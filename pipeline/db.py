"""DuckDB access. One file, opened per process, schema applied on connect."""
from __future__ import annotations

import contextlib
import time
from pathlib import Path

import duckdb

from .config import SCHEMA_SQL, WAREHOUSE


def connect(path: Path | str | None = None, *, read_only: bool = False,
            wait_s: float = 90.0):
    """Open the warehouse, waiting out a transient lock rather than dying.

    DuckDB is single-writer: one process holding the file blocks every other
    opener, readers included. On 2026-09-10 a hung loader held the lock and the
    nightly rebuild died instantly with an IOException -- and kept dying for
    three days, because nothing retried and nothing noticed. A scheduled job
    that overlaps a slow one is normal; it should wait, not fail the chain.

    `wait_s` is bounded on purpose: a lock held longer than this is a stuck
    process, not contention, and the caller SHOULD fail loudly so the alert
    fires (§0.5).
    """
    p = Path(path) if path is not None else WAREHOUSE
    p.parent.mkdir(parents=True, exist_ok=True)
    deadline = time.monotonic() + max(wait_s, 0.0)
    delay, last = 1.0, None
    while True:
        try:
            con = duckdb.connect(str(p), read_only=read_only)
            break
        except duckdb.IOException as exc:
            last = exc
            if "another process" not in str(exc) and "being used" not in str(exc):
                raise
            if time.monotonic() >= deadline:
                raise duckdb.IOException(
                    f"{p} stayed locked for {wait_s:.0f}s -- another process is "
                    f"stuck holding it, not merely busy. Original: {exc}"
                ) from exc
            print(f"warehouse locked; retrying in {delay:.0f}s", flush=True)
            time.sleep(delay)
            delay = min(delay * 2, 15.0)
    if not read_only:
        con.execute(SCHEMA_SQL.read_text(encoding="utf-8"))
    return con


@contextlib.contextmanager
def session(path=None, *, read_only: bool = False):
    con = connect(path, read_only=read_only)
    try:
        yield con
    finally:
        con.close()


# Above this many rows, executemany is the wrong tool. Measured on this project:
# ~300k candle rows took minutes row-at-a-time and seconds as one set-based
# INSERT from a registered frame; kalshi_quotes hit the same wall at ~500k rows
# and stalled the nightly rebuild entirely. Below the threshold the frame
# construction is pure overhead, so both paths are kept.
BULK_THRESHOLD = 5_000


def _upsert_bulk(con, table: str, rows: list[dict], key: tuple[str, ...]) -> int:
    """Set-based upsert via a registered DataFrame. Same semantics, ~100x faster."""
    import pandas as pd

    cols = list(rows[0].keys())
    updates = ", ".join(f"{c}=excluded.{c}" for c in cols if c not in key)
    frame = pd.DataFrame(rows, columns=cols)
    name = f"_bulk_{table}"
    con.register(name, frame)
    try:
        con.execute(
            f"INSERT INTO {table} ({', '.join(cols)}) "
            f"SELECT {', '.join(cols)} FROM {name} "
            f"ON CONFLICT ({', '.join(key)}) DO "
            + (f"UPDATE SET {updates}" if updates else "NOTHING"))
    finally:
        con.unregister(name)
    return len(rows)


def upsert(con, table: str, rows: list[dict], key: tuple[str, ...]) -> int:
    """Idempotent load (§0.4): INSERT ... ON CONFLICT DO UPDATE on the natural key.

    Re-running a loader over identical raw input must leave the table unchanged.
    """
    if not rows:
        return 0
    if len(rows) >= BULK_THRESHOLD:
        return _upsert_bulk(con, table, rows, key)
    cols = list(rows[0].keys())
    placeholders = ", ".join("?" for _ in cols)
    updates = ", ".join(f"{c}=excluded.{c}" for c in cols if c not in key)
    conflict = ", ".join(key)
    sql = (f"INSERT INTO {table} ({', '.join(cols)}) VALUES ({placeholders}) "
           f"ON CONFLICT ({conflict}) DO "
           + (f"UPDATE SET {updates}" if updates else "NOTHING"))
    con.executemany(sql, [[r.get(c) for c in cols] for r in rows])
    return len(rows)
