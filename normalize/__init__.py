"""Raw -> warehouse loaders (§1), plus the few helpers all three of them share.

WHY the loaders live apart from collectors/: raw capture must stay immutable
and stupid (§0.1) -- it writes whatever the API said and never interprets it.
Every decision about what a payload *means* therefore lives in this package and
nowhere else, so that a wrong decision made in August is fixed by re-running a
loader in October rather than by re-collecting data that no longer exists
(archived Kalshi markets return `[]` forever -- docs/VERIFIED_API.md).

Everything below is a pure function of (raw envelope, row already in the
warehouse). That is what makes a reload idempotent (§0.4): no clocks, no
counters, no "insert if not exists" races.
"""
from __future__ import annotations

import datetime as dt
from collections.abc import Mapping, Sequence
from decimal import Decimal, InvalidOperation
from typing import Any

from pipeline import timeutil

__all__ = [
    "assert_resolution_rate",
    "dollars",
    "existing_rows",
    "fixed_point",
    "iso_date",
    "merge_snapshot",
    "payload_records",
    "table_exists",
    "utc_naive",
]


# ---------------------------------------------------------------- values ---
def dollars(value: Any, field: str = "price") -> Decimal | None:
    """Kalshi's decimal-dollar STRING ('0.8400') -> Decimal.

    Verified live: prices are 4-dp strings, never integer cents, and the
    absent/unknown value is `""` -- NOT `"0"` (docs/VERIFIED_API.md). Empty and
    None therefore become NULL, because a market with no bid is not a market
    bid at zero, and the difference matters for a closing-price study.

    Anything else that will not parse raises: a price we cannot read is an API
    change, and silently nulling it would quietly hollow out the sample (§0.5).
    """
    if value is None:
        return None
    if isinstance(value, bool):  # bool is an int subclass; never a price
        raise ValueError(f"boolean where a {field} was expected: {value!r}")
    if isinstance(value, (int, float, Decimal)):
        return Decimal(str(value))
    s = str(value).strip()
    if not s:
        return None
    try:
        return Decimal(s)
    except InvalidOperation:
        raise ValueError(f"unparseable {field}: {value!r}") from None


def fixed_point(value: Any, field: str = "size") -> float | None:
    """Kalshi's `_fp` fixed-point STRING ('438.88') -> float.

    Sizes/volumes/open interest are `_fp` strings, not integers. They land in
    DOUBLE columns, not DECIMAL: they are counts for weighting and filtering,
    never money, so float error is irrelevant and range is not.
    """
    if value is None:
        return None
    if isinstance(value, bool):
        raise ValueError(f"boolean where a {field} was expected: {value!r}")
    if isinstance(value, (int, float)):
        return float(value)
    s = str(value).strip()
    if not s:
        return None
    try:
        return float(s)
    except ValueError:
        raise ValueError(f"unparseable {field}: {value!r}") from None


# ------------------------------------------------------------ timestamps ---
def utc_naive(value: Any) -> dt.datetime | None:
    """Parse an API timestamp for a DuckDB `TIMESTAMP` column, in UTC.

    THE TRAP, verified 2026-08-27 against duckdb 1.5.5: `TIMESTAMP` is
    tz-naive, and the Python binding converts an *aware* datetime into the
    machine's LOCAL zone on the way in -- `2026-09-22T00:15:00Z` came back out
    as `2026-09-21 17:15` on a UTC-7 box. So every timestamp is converted to
    UTC by timeutil (which rejects naive input) and then has its tzinfo
    stripped: the column is UTC by convention (§0.3), never by offset.

    Returns None for None/empty and for Kalshi's `0001-01-01T00:00:00Z`
    sentinel, both of which timeutil.parse_utc already recognises.
    """
    ts = timeutil.parse_utc(value)
    return None if ts is None else ts.replace(tzinfo=None)


def iso_date(value: str | dt.date | None) -> dt.date | None:
    """'2026-09-21' -> date(2026, 9, 21), for the DATE columns.

    Bound as a real date rather than a string so that a mixed batch (some rows
    freshly parsed, some merged back out of the warehouse) binds one type per
    column instead of relying on DuckDB's VARCHAR->DATE cast.
    """
    if value is None or isinstance(value, dt.date):
        return value
    s = str(value).strip()
    if not s:
        return None
    try:
        return dt.date.fromisoformat(s)
    except ValueError:
        raise ValueError(f"not an ISO date: {value!r}") from None


# ------------------------------------------------------------- raw shapes --
def payload_records(payload: Any) -> list[dict]:
    """Normalise one envelope's `payload` into a list of API objects.

    A collector may write one API object per line (the intended shape) or, if
    it hands rawio the whole decoded response, a single line holding a LIST of
    them. Raw is immutable, so the loader adapts to what is on disk rather than
    the archive being rewritten. Non-dict junk yields nothing and is counted by
    the caller.
    """
    if isinstance(payload, Mapping):
        return [dict(payload)]
    if isinstance(payload, Sequence) and not isinstance(payload, (str, bytes)):
        return [dict(x) for x in payload if isinstance(x, Mapping)]
    return []


# ------------------------------------------------------------- warehouse ---
def table_exists(con, table: str) -> bool:
    """True if `table` is present. A read-only connection does not apply
    schema.sql (pipeline/db.connect), so a dry run against a fresh warehouse
    must not assume the table is there."""
    if con is None:
        return False
    row = con.execute(
        "SELECT count(*) FROM information_schema.tables WHERE table_name = ?",
        [table]).fetchone()
    return bool(row and row[0])


def existing_rows(con, table: str, columns: Sequence[str],
                  key: str) -> dict[Any, dict]:
    """{key_value: {column: value}} for every row already in `table`.

    Read before writing so the loader can merge rather than clobber -- see
    merge_snapshot. These tables are one row per market/event/game, i.e. tens
    of thousands at season scale, so reading them whole is cheaper than a
    per-row round trip and keeps the merge in one obvious place.
    """
    if not table_exists(con, table):
        return {}
    cols = list(columns)
    rows = con.execute(f"SELECT {', '.join(cols)} FROM {table}").fetchall()
    return {r[cols.index(key)]: dict(zip(cols, r)) for r in rows}


def merge_snapshot(new: dict, existing: dict | None, *,
                   stamp: str, first: str | None = None) -> dict:
    """Combine a freshly parsed snapshot row with the one already stored.

    A plain upsert (pipeline/db.upsert) sets EVERY non-key column from the new
    row, which is wrong twice over:

      * `first_seen_utc` would be overwritten by the newest capture, destroying
        the only record we ever get of when a market was first listed. It must
        be min(), and `last_seen_utc` must be max().
      * replaying an old window (`--since` pointed at last week) would push a
        stale `status` back over a newer one. So the mutable columns are taken
        from whichever side carries the later `stamp`, and a reload of old raw
        widens the seen-window without rewriting the snapshot.

    `new` and `existing` must carry the identical column set -- callers fetch
    existing rows with the same column list they build rows from.
    """
    if existing is None:
        return new
    out = dict(new if new[stamp] >= existing[stamp] else existing)
    out[stamp] = max(new[stamp], existing[stamp])
    if first is not None:
        a, b = new.get(first), existing.get(first)
        out[first] = min(x for x in (a, b) if x is not None) if (a or b) else None
    return out


# ------------------------------------------------------------- crosswalk ---
def assert_resolution_rate(kind: str, unresolved: int, total: int,
                           threshold: float, examples: Mapping[str, int]) -> None:
    """Fail the load when too much of the feed does not resolve (§3.2.4).

    An unresolvable team string is a crosswalk GAP to fix, never a game to drop
    -- dropping it would bias the sample toward exactly the teams whose names
    are easy, which is not a defensible sampling rule for a calibration paper.
    A handful of them must not block an overnight load, but a systematic break
    (a feed changing its code vocabulary) has to stop the pipeline before it
    writes a half-populated table that looks fine in the dashboard.
    """
    if total <= 0 or unresolved <= 0:
        return
    rate = unresolved / total
    if rate <= threshold:
        return
    worst = ", ".join(f"{k!r} x{n}" for k, n in
                      sorted(examples.items(), key=lambda kv: -kv[1])[:10])
    raise RuntimeError(
        f"{kind}: {unresolved}/{total} ({rate:.1%}) did not resolve through "
        f"config/teams.csv, above the {threshold:.1%} threshold. Nothing was "
        f"written. Add the missing entries to tools/build_teams_csv.py and "
        f"regenerate teams.csv, then re-run. Worst offenders: {worst}")
