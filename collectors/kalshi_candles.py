#!/usr/bin/env python3
"""1-minute OHLC backfill for Kalshi game markets, before they disappear.

Cron: daily 04:00 ET. "Backfill" is a misnomer that is worth spelling out --
this collector cannot reach into the past. Candlesticks are only fetchable
while the market is still LISTED. Once an event ages out, every route to it is
closed at once (docs/VERIFIED_API.md, "Archived markets are GONE"):

    GET /events/KXNFLGAME-26JAN25LASEA?with_nested_markets=true -> "markets": []
    GET /markets?event_ticker=KXNFLGAME-26JAN25LASEA            -> {"markets":[]}
    GET /series/KXNFLGAME/markets/KXNFLGAME-26JAN25LASEA-SEA/candlesticks
                                                               -> HTTP 404

So this job runs WHILE the season is live, walking the markets that recently
settled or are about to. A market that returns nothing is reported loudly, by
ticker, with the reason -- a silent zero-row day is indistinguishable from a
healthy one until the data is unrecoverable, which is the exact failure this
whole file exists to prevent (§0.5).

THE 5000-CANDLE CAP
-------------------
The candlesticks endpoint rejects any range wider than config.KALSHI_MAX_CANDLES
periods with HTTP 400. Probed on 2026-08-27 against KXNFLGAME-26AUG27PITBUF-BUF
at period_interval=1:

    span = 4999 minutes -> 200 OK
    span = 5000 minutes -> 200 OK        <- the cap is inclusive
    span = 5001 minutes -> HTTP 400 bad_request

The requested window is therefore cut into chunks of at most
KALSHI_MAX_CANDLES * period_interval minutes and the results are stitched.
Chunks are contiguous and non-overlapping (each starts one second after the
previous one ends); periods are minute-aligned, so no candle falls in the gap
and none is fetched twice.

Nothing here parses a candle (§0.1). Prices arrive as decimal-dollar STRINGS
("0.9900") nested under price/yes_bid/yes_ask, sizes as _fp strings; they are
written through untouched and coerced to DECIMAL(9,4) in normalize/.

usage:
    python -m collectors.kalshi_candles
    python -m collectors.kalshi_candles --since 2026-08-20 --until 2026-08-27
    python -m collectors.kalshi_candles --ticker KXNFLGAME-26AUG27PITBUF-BUF
    python collectors/kalshi_candles.py --dry-run
"""
from __future__ import annotations

import argparse
import datetime as dt
import sys
from dataclasses import dataclass
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from pipeline import db, kalshi_api, rawio, runlog  # noqa: E402
from pipeline.config import (ACTIVE_LEAGUES, KALSHI_MAX_CANDLES, LEAGUES,  # noqa: E402
                             UTC, WAREHOUSE)
from pipeline.timeutil import iso_utc, now_utc, parse_utc  # noqa: E402

COLLECTOR = "kalshi_candles"

# How far back the default run reaches. The job is daily, so one day would be
# the tight answer; three gives two consecutive missed runs' worth of slack
# before data is lost for good, and still fits inside a single 5000-minute
# chunk (3 days = 4320 minutes).
DEFAULT_LOOKBACK_DAYS = 3


@dataclass(frozen=True)
class Target:
    """One market to fetch, and the window it can possibly have candles in."""
    market_ticker: str
    series_ticker: str
    league: str
    open_utc: dt.datetime | None
    close_utc: dt.datetime | None
    status: str
    discovered_via: str


# ------------------------------------------------------------------- §4.1 ---
def chunk_ranges(start_ts: int, end_ts: int,
                 period_interval: int) -> list[tuple[int, int]]:
    """Cut [start_ts, end_ts] into API-legal windows. Epoch seconds in and out.

    The cap is on CANDLE COUNT, not on wall-clock duration, so the chunk width
    scales with period_interval: 5000 minutes at interval=1, 5000 hours at
    interval=60. The bound is inclusive (span == 5000 * interval is accepted,
    5000 * interval + 1 minute is not), so the chunk end is start + span, not
    start + span - 1.
    """
    if period_interval < 1:
        raise ValueError(f"period_interval must be >= 1 minute, got "
                         f"{period_interval}")
    if end_ts < start_ts:
        raise ValueError(f"empty range: start_ts={start_ts} > end_ts={end_ts}")
    span = KALSHI_MAX_CANDLES * 60 * period_interval
    out: list[tuple[int, int]] = []
    cur = start_ts
    while cur <= end_ts:
        stop = min(cur + span, end_ts)
        out.append((cur, stop))
        cur = stop + 1  # one second on: periods are minute-aligned, so no gap
    return out


# ------------------------------------------------------------------- §0.4 ---
def _series_for(ticker: str, leagues: tuple[str, ...]) -> tuple[str, str]:
    """Resolve a market ticker to (league, series) by EXACT series prefix.

    The event ticker is never split on '-' to recover anything (§3.2: 'NOTB'
    is both NO|TB and NOT|B). Matching the configured series ticker as a whole
    prefix is the only safe read, and it doubles as the in-scope check.
    """
    for lg in leagues:
        series = LEAGUES[lg]["kalshi_series"]
        if ticker.startswith(series + "-"):
            return lg, series
    raise ValueError(
        f"market ticker {ticker!r} is not in any in-scope series "
        f"({', '.join(LEAGUES[l]['kalshi_series'] for l in leagues)}). "
        f"Add its league to config.LEAGUES/ACTIVE_LEAGUES, or pass --league.")


def targets_from_tickers(tickers: list[str],
                         leagues: tuple[str, ...]) -> list[Target]:
    """--ticker path: look each market up so its open/close window is real.

    A 404 here is the archived case and is raised, not swallowed: the operator
    named this ticker explicitly, so "it is gone" is the answer they asked for.
    """
    out = []
    for t in tickers:
        lg, series = _series_for(t, leagues)
        body = kalshi_api.get(f"/markets/{t}")
        m = body.get("market") or {}
        out.append(Target(
            market_ticker=t, series_ticker=series, league=lg,
            open_utc=parse_utc(m.get("open_time")),
            close_utc=parse_utc(m.get("close_time")),
            status=m.get("status") or "", discovered_via="--ticker"))
    return out


def targets_from_warehouse(leagues: tuple[str, ...], since: dt.datetime,
                           until: dt.datetime) -> list[Target] | None:
    """Preferred discovery: what the warehouse already knows is listed.

    Returns None -- not [] -- when the warehouse cannot answer (no file, no
    table, no rows), so the caller can fall back to the API instead of
    mistaking an unbuilt warehouse for "nothing to collect".
    """
    if not WAREHOUSE.exists():
        return None
    sql = f"""
        SELECT market_ticker, series_ticker, league, open_time_utc,
               close_time_utc, status
          FROM kalshi_markets
         WHERE league IN ({', '.join('?' for _ in leagues)})
           AND (close_time_utc IS NULL OR close_time_utc >= ?)
           AND (open_time_utc  IS NULL OR open_time_utc  <= ?)
         ORDER BY market_ticker
    """
    with db.session(read_only=True) as con:
        present = con.execute(
            "SELECT 1 FROM information_schema.tables "
            "WHERE table_name = 'kalshi_markets'").fetchone()
        if not present:
            return None
        # DuckDB TIMESTAMP is tz-less by construction and the schema documents
        # it as UTC (§0.3), so the aware bounds are dropped to naive UTC for
        # the comparison and re-attached on the way out. This is the only
        # place a naive datetime is legitimate.
        rows = con.execute(sql, [*leagues,
                                 since.replace(tzinfo=None),
                                 until.replace(tzinfo=None)]).fetchall()
    if not rows:
        return None
    def _out(v):
        """Re-attach UTC to a value read back from a naive TIMESTAMP column.

        parse_utc() deliberately REJECTS naive input, so a DuckDB timestamp
        cannot be handed to it directly -- doing so raised
        'naive datetime reached timeutil' and broke warehouse discovery
        entirely, leaving only the --ticker path working.
        """
        if v is None:
            return None
        if isinstance(v, dt.datetime):
            return v if v.tzinfo else v.replace(tzinfo=UTC)
        return parse_utc(v)

    return [Target(market_ticker=r[0], series_ticker=r[1], league=r[2],
                   open_utc=_out(r[3]), close_utc=_out(r[4]),
                   status=r[5] or "", discovered_via="warehouse")
            for r in rows]


def targets_from_api(leagues: tuple[str, ...], since: dt.datetime,
                     until: dt.datetime) -> list[Target]:
    """Fallback discovery: ask Kalshi which markets are still listed.

    /markets carries no series_ticker field (verified), so the series is
    carried down from the request that produced the market, never inferred
    from the payload.
    """
    out = []
    for lg in leagues:
        series = LEAGUES[lg]["kalshi_series"]
        for m in kalshi_api.iter_markets(series_ticker=series):
            t = m.get("ticker")
            if not t:
                continue
            o, c = parse_utc(m.get("open_time")), parse_utc(m.get("close_time"))
            if c is not None and c < since:
                continue
            if o is not None and o > until:
                continue
            out.append(Target(market_ticker=t, series_ticker=series, league=lg,
                              open_utc=o, close_utc=c,
                              status=m.get("status") or "",
                              discovered_via="api"))
    return sorted(out, key=lambda t: t.market_ticker)


def fetch_window(tgt: Target, since: dt.datetime,
                 until: dt.datetime) -> tuple[int, int] | None:
    """Intersect the requested window with the market's own lifetime.

    close_time is NOT kickoff-plus-a-bit: on an active market it sits ~51h past
    the game to absorb Kalshi's 48h postponement rule
    (KXNFLGAME-26SEP21NYGLAR-LAR closes 2026-09-24T00:15Z for a Sep 21 game),
    so the upper bound is clamped to `until` and never asks for the future.
    """
    lo = max(since, tgt.open_utc) if tgt.open_utc else since
    hi = min(until, tgt.close_utc) if tgt.close_utc else until
    if hi <= lo:
        return None
    return int(lo.timestamp()), int(hi.timestamp())


def collect_market(tgt: Target, start_ts: int, end_ts: int, interval: int,
                   *, dry_run: bool, stats: runlog.RunStats) -> tuple[int, str]:
    """Fetch, stitch and write one market. Returns (n_candles, miss_reason)."""
    chunks = chunk_ranges(start_ts, end_ts, interval)
    if dry_run:
        print(f"  would fetch {tgt.market_ticker} "
              f"[{iso_utc(dt.datetime.fromtimestamp(start_ts, UTC))} .. "
              f"{iso_utc(dt.datetime.fromtimestamp(end_ts, UTC))}] "
              f"interval={interval}m chunks={len(chunks)}")
        return 0, ""

    candles: list[dict] = []
    for s, e in chunks:
        try:
            body = kalshi_api.candlesticks(tgt.series_ticker,
                                           tgt.market_ticker, s, e, interval)
        except kalshi_api.KalshiError as exc:
            # 404 is the archived case and only that case; anything else is a
            # real fault and must take the run down (§0.5).
            if "HTTP 404" not in str(exc):
                raise
            print(f"  MISS {tgt.market_ticker}: HTTP 404 -- market is no "
                  f"longer listed. Its candles are UNRECOVERABLE "
                  f"(docs/VERIFIED_API.md 'Archived markets are GONE').",
                  flush=True)
            return 0, "archived"
        candles.extend(body.get("candlesticks") or [])

    if not candles:
        print(f"  MISS {tgt.market_ticker}: 0 candles over {len(chunks)} "
              f"chunk(s) although the market is still listed "
              f"(status={tgt.status!r}) -- no trading in the window, or the "
              f"window is wrong. Writing no file.", flush=True)
        return 0, "empty"

    path, n = rawio.write_raw(COLLECTOR, candles, request={
        "collector": COLLECTOR,
        "endpoint": (f"/series/{tgt.series_ticker}/markets/"
                     f"{tgt.market_ticker}/candlesticks"),
        "league": tgt.league,
        "series_ticker": tgt.series_ticker,
        "market_ticker": tgt.market_ticker,
        "market_status": tgt.status,
        "discovered_via": tgt.discovered_via,
        "params": {"period_interval": interval,
                   "start_ts": start_ts, "end_ts": end_ts},
        "window_start_utc": iso_utc(dt.datetime.fromtimestamp(start_ts, UTC)),
        "window_end_utc": iso_utc(dt.datetime.fromtimestamp(end_ts, UTC)),
        # Chunk provenance: which requests this one file was stitched from.
        "chunks": [[s, e] for s, e in chunks],
    })
    stats.files += 1
    stats.records += n
    print(f"  {tgt.market_ticker}: {n} candles from {len(chunks)} chunk(s) "
          f"-> {path.name}")
    return n, ""


def _bound(s: str, *, end: bool) -> dt.datetime:
    """Parse --since/--until. A bare ISO date means the whole UTC day.

    UTC, not ET: this is a COLLECTION window, and raw partitions are UTC for
    the same reason (timeutil.raw_partition) -- 'what did the collector ask
    for' must be answerable without a timezone conversion. ET appears in this
    pipeline only as game_date_et (§0.3).
    """
    try:
        d = dt.date.fromisoformat(s)
    except ValueError:
        ts = parse_utc(s)
        if ts is None:
            raise argparse.ArgumentTypeError(
                f"{s!r} is not an ISO date (2026-08-27) or timestamp "
                f"(2026-08-27T12:00:00Z)") from None
        return ts
    t = dt.time(23, 59, 59) if end else dt.time(0, 0, 0)
    return dt.datetime.combine(d, t, tzinfo=UTC)


def since_arg(s: str) -> dt.datetime:
    return _bound(s, end=False)


def until_arg(s: str) -> dt.datetime:
    return _bound(s, end=True)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    ap = argparse.ArgumentParser(
        prog="kalshi_candles",
        description=("Fetch 1-minute OHLC candlesticks for Kalshi game markets "
                     "and write them to raw/ verbatim."),
        epilog=("Candles exist only while a market is LISTED; once its event "
                "ages out the endpoint returns HTTP 404 forever. Run this "
                "during the season, not after it. Markets that return nothing "
                "are printed as MISS lines. Exit 0 on success, non-zero if an "
                "explicitly requested --ticker is gone or if every target came "
                "back empty."))
    ap.add_argument(
        "--league", action="append", choices=sorted(LEAGUES), metavar="LEAGUE",
        help=("league to discover markets for; repeatable. Choices: "
              + ", ".join(sorted(LEAGUES)) + ". Default: config.ACTIVE_LEAGUES = "
              + ", ".join(ACTIVE_LEAGUES)))
    ap.add_argument(
        "--since", type=since_arg, metavar="ISO",
        help=("earliest candle to request, UTC. ISO date (2026-08-27 = from "
              f"00:00:00Z) or full timestamp. Default: {DEFAULT_LOOKBACK_DAYS} "
              "days ago"))
    ap.add_argument(
        "--until", type=until_arg, metavar="ISO",
        help=("latest candle to request, UTC. ISO date (2026-08-27 = through "
              "23:59:59Z) or full timestamp. Default: now. Always clamped to "
              "now -- future candles do not exist"))
    ap.add_argument(
        "--ticker", action="append", metavar="MARKET_TICKER",
        help=("fetch this exact market instead of discovering any; repeatable. "
              "Overrides warehouse/API discovery entirely"))
    ap.add_argument(
        "--interval", type=int, default=1, metavar="MIN",
        help=("candle period in MINUTES (1, 60, 1440). Sets the chunk width: "
              f"{KALSHI_MAX_CANDLES} periods per request"))
    ap.add_argument(
        "--dry-run", action="store_true",
        help=("run discovery and chunking and print the plan, but issue no "
              "candlestick requests and write no raw files"))
    return ap.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    a = parse_args(argv)
    leagues = tuple(dict.fromkeys(a.league or ACTIVE_LEAGUES))
    if a.interval < 1:
        raise SystemExit(f"--interval must be >= 1 minute, got {a.interval}")

    now = now_utc()
    since = a.since or (now - dt.timedelta(days=DEFAULT_LOOKBACK_DAYS))
    until = min(a.until or now, now)  # never ask for the future
    if until <= since:
        raise SystemExit(f"empty window: --since {iso_utc(since)} is not "
                         f"before --until {iso_utc(until)}")

    with runlog.run(COLLECTOR) as stats:
        print(f"{COLLECTOR}: {iso_utc(now)} leagues={','.join(leagues)} "
              f"window=[{iso_utc(since)} .. {iso_utc(until)}] "
              f"interval={a.interval}m{' DRY-RUN' if a.dry_run else ''}")

        # ------------------------------------------------- discovery (§0.4) --
        if a.ticker:
            targets = targets_from_tickers(a.ticker, leagues)
            src = "--ticker"
        else:
            targets = targets_from_warehouse(leagues, since, until)
            src = "warehouse"
            if targets is None:
                print(f"  warehouse {WAREHOUSE.name} has no usable "
                      f"kalshi_markets rows; falling back to a live /markets "
                      f"call")
                targets = targets_from_api(leagues, since, until)
                src = "api"
        print(f"  {len(targets)} target market(s) via {src}")

        if not targets:
            raise RuntimeError(
                f"no markets to fetch for {leagues} in "
                f"[{iso_utc(since)} .. {iso_utc(until)}]. Either the window "
                f"predates every listed market or the series is wrong -- both "
                f"mean this run collected nothing and must not look healthy.")

        # ---------------------------------------------------- fetch (§0.1) --
        n_candles = 0
        hits = 0
        misses: dict[str, list[str]] = {"archived": [], "empty": [],
                                        "no-window": []}
        for tgt in targets:
            win = fetch_window(tgt, since, until)
            if win is None:
                misses["no-window"].append(tgt.market_ticker)
                print(f"  MISS {tgt.market_ticker}: its lifetime "
                      f"[{iso_utc(tgt.open_utc) if tgt.open_utc else '?'} .. "
                      f"{iso_utc(tgt.close_utc) if tgt.close_utc else '?'}] "
                      f"does not overlap the requested window", flush=True)
                continue
            n, reason = collect_market(tgt, win[0], win[1], a.interval,
                                       dry_run=a.dry_run, stats=stats)
            if reason:
                misses[reason].append(tgt.market_ticker)
            elif n:
                hits += 1
                n_candles += n

        # -------------------------------------------------- verdict (§0.5) --
        n_miss = sum(len(v) for v in misses.values())
        for reason, tickers in misses.items():
            if tickers:
                print(f"  MISSES ({reason}, {len(tickers)}): "
                      f"{', '.join(tickers)}")

        if a.ticker and n_miss:
            # Named explicitly by the operator -> its absence is the failure.
            raise RuntimeError(
                f"{n_miss} of {len(targets)} explicitly requested --ticker "
                f"market(s) returned no candles: "
                + "; ".join(f"{k}={v}" for k, v in misses.items() if v))
        if not a.dry_run and hits == 0:
            raise RuntimeError(
                f"all {len(targets)} target market(s) returned zero candles. "
                f"That is either a broken window or markets that have already "
                f"aged out -- both are unrecoverable data loss and must exit "
                f"non-zero (§0.5).")

        stats.note = ("dry-run " if a.dry_run else "") + (
            f"src={src} targets={len(targets)} hits={hits} "
            f"candles={n_candles} misses={n_miss}")
        print(f"{COLLECTOR}: {stats.note} "
              f"files={stats.files} records={stats.records}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
