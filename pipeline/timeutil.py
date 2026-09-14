"""UTC in, UTC stored, ET only for the game-date label (§0.3).

Every function here is total and explicit about tz-awareness. A naive datetime
entering this module is a bug and raises.
"""
from __future__ import annotations

import datetime as dt
import re

from .config import ET, UTC

_TICKER_DATE = re.compile(r"^(\d{2})([A-Z]{3})(\d{2})")
_MONTHS = {m: i + 1 for i, m in enumerate(
    ["JAN", "FEB", "MAR", "APR", "MAY", "JUN",
     "JUL", "AUG", "SEP", "OCT", "NOV", "DEC"])}


def now_utc() -> dt.datetime:
    return dt.datetime.now(tz=UTC)


def iso_utc(ts: dt.datetime) -> str:
    """Canonical storage format: '2026-09-13T17:00:00Z'."""
    return require_aware(ts).astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def require_aware(ts: dt.datetime) -> dt.datetime:
    if ts.tzinfo is None or ts.tzinfo.utcoffset(ts) is None:
        raise ValueError(f"naive datetime reached timeutil: {ts!r}")
    return ts


def parse_utc(s: str | dt.datetime | None) -> dt.datetime | None:
    """Parse an ISO-8601 timestamp to an aware UTC datetime.

    Handles the trailing 'Z', fractional seconds of any length, and offsets.
    Returns None for None/empty/Kalshi's zero sentinel '0001-01-01T00:00:00Z'.
    """
    if s is None:
        return None
    if isinstance(s, dt.datetime):
        return require_aware(s).astimezone(UTC)
    s = s.strip()
    if not s or s.startswith("0001-01-01"):
        return None
    iso = s[:-1] + "+00:00" if s.endswith("Z") else s
    try:
        out = dt.datetime.fromisoformat(iso)
    except ValueError:
        return None
    if out.tzinfo is None:
        out = out.replace(tzinfo=UTC)
    return out.astimezone(UTC)


def game_date_et(commence_utc: dt.datetime) -> str:
    """The ET calendar date of a kickoff. THE timezone trap (§3.3).

    A 20:15 ET Monday kickoff is 00:15 UTC Tuesday; taking the UTC date would
    silently misfile every primetime game.
    """
    return require_aware(commence_utc).astimezone(ET).date().isoformat()


def ticker_date_to_et_date(event_ticker: str) -> str | None:
    """'KXNFLGAME-26SEP21NYGLAR' -> '2026-09-21' (already an ET date).

    Only the date portion is parsed. The team codes are NOT parsed out of the
    event ticker -- they are ambiguous (§2) and come from the markets or the
    sub_title instead.
    """
    if "-" not in event_ticker:
        return None
    m = _TICKER_DATE.match(event_ticker.split("-", 1)[1])
    if not m:
        return None
    yy, mon, dd = m.groups()
    if mon not in _MONTHS:
        return None
    try:
        return dt.date(2000 + int(yy), _MONTHS[mon], int(dd)).isoformat()
    except ValueError:
        return None


def closing_cutoff(commence_utc: dt.datetime, offset_min: int) -> dt.datetime:
    """The instant at or before which a quote counts as the closing quote."""
    return require_aware(commence_utc) - dt.timedelta(minutes=offset_min)


def raw_partition(ts: dt.datetime) -> str:
    """Raw files partition by UTC date -- NOT ET. Partitions are an artefact of
    collection, not of the games; keeping them UTC makes 'what did the collector
    write' answerable without a timezone conversion."""
    return require_aware(ts).astimezone(UTC).date().isoformat()
