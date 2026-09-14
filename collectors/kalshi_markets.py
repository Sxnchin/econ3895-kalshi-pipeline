#!/usr/bin/env python3
"""Poll Kalshi for the in-scope game series: events, nested markets, top-of-book.

Cron: every 5 minutes. This is the backbone collector -- if it misses, the data
is gone for good (docs/VERIFIED_API.md, "Archived markets are GONE": once an
event ages out, `/events?with_nested_markets=true` and `/markets?event_ticker=`
both return an empty list, and the candlesticks endpoint 404s). There is no
backfill to fall back on, which is why this runs alongside odds_snapshot.py
rather than after it.

TWO RAW STREAMS, deliberately separate
--------------------------------------
  raw/kalshi_markets/    one file per (series, run): every event the series
                         returns, each carrying its nested markets verbatim.
  raw/kalshi_orderbook/  one file per (market, run), written ONLY inside the
                         config.LOOKAHEAD_HOURS window before a game.

Why split them: the event feed is the identity + quote backbone and has to be
rebuildable on its own; orderbooks are a sparse, window-gated side channel that
exists because the *depth* behind the closing spread (§4) is not carried on the
market object. A gap in one stream must never invalidate the other, so they
never share a file.

Why exact series matching (docs/VERIFIED_API.md, "Series filtering is not
optional"): `category=Sports` returns 3584 series and roughly 280 of them are
NFL-related -- KXNFLSPREAD, KXNFLTOTAL, KXNFL1H, KXNFL1Q, KXNFLPREPACK*,
KXNFLCOMBO, KXNFLMATCHUP, KXNFLWINS-*. Exactly one, KXNFLGAME, is the
single-game moneyline. A substring match on "NFL" would silently fill the
sample with instruments that are not the same bet, and the favorite-longshot
estimate would be measuring a mixture. Series come from config.LEAGUES and are
passed to the API as an exact `series_ticker`; the response is re-checked
against that ticker below because filtering that only exists server-side is
filtering you cannot prove.

Nothing here parses a payload (§0.1). Team identity (§3.2), price coercion and
the event -> game_uid mapping (§3.1) all happen in normalize/.

usage:
    python -m collectors.kalshi_markets
    python -m collectors.kalshi_markets --league nfl --dry-run
    python collectors/kalshi_markets.py --no-orderbook
"""
from __future__ import annotations

import argparse
import datetime as dt
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from pipeline import kalshi_api, rawio, runlog  # noqa: E402
from pipeline.config import ACTIVE_LEAGUES, LEAGUES, LOOKAHEAD_HOURS  # noqa: E402
from pipeline.timeutil import iso_utc, now_utc, parse_utc  # noqa: E402

COLLECTOR = "kalshi_markets"

# Depth to request per side. 10 price levels is well past the top of book the
# closing spread needs, and costs one unauthenticated request either way.
ORDERBOOK_DEPTH = 10

# Only a live market has a book worth capturing. A `finalized` market answers
# 200 with {"orderbook_fp": {"no_dollars": [], "yes_dollars": []}} -- verified
# on KXNFLGAME-26AUG27PITBUF-BUF -- so fetching one burns a request to store
# nothing.
TRADEABLE_STATUS = frozenset({"active", "initialized", "open"})

# §4 window gating needs a kickoff, and Kalshi does not publish one.
# `occurrence_datetime` is NOT kickoff (docs/VERIFIED_API.md): on
# KXNFLGAME-26SEP21NYGLAR it reads 2026-09-22T03:15:00Z for a 20:15 ET Monday
# game -- exactly three hours late -- and it equals expected_expiration_time.
# The same +3h relationship holds across every scheduled market probed on
# 2026-08-27 (26SEP20INDKC -> 03:20Z for a 20:20 ET kickoff; 26AUG27SFLV ->
# 03:00Z for 20:00 ET). So expected_expiration_time minus three hours is a
# usable ESTIMATE of kickoff.
#
# This estimate is used for ONE thing: deciding whether to spend a request on an
# orderbook. It is never written anywhere and never reaches the warehouse. The
# Odds API `commence_time` is the authoritative kickoff (§3.3) and normalize/
# uses that. Being wrong here costs a few redundant HTTP calls, nothing else,
# which is why the window is applied generously rather than tightly.
GAME_DURATION_H = 3.0


# --------------------------------------------------------------------- §4 ---
def estimated_start_utc(market: dict) -> dt.datetime | None:
    """Estimated kickoff, for orderbook scheduling ONLY. Never stored.

    Reads expected_expiration_time (falling back to occurrence_datetime, which
    was observed identical) and subtracts a game's length. Returns None when
    Kalshi gives neither, in which case the caller keeps the market rather than
    dropping it -- an unknown start time is a reason to collect, not to skip.
    """
    est_end = (parse_utc(market.get("expected_expiration_time"))
               or parse_utc(market.get("occurrence_datetime")))
    if est_end is None:
        return None
    return est_end - dt.timedelta(hours=GAME_DURATION_H)


def in_orderbook_window(market: dict, now: dt.datetime) -> bool:
    """True while the game is within LOOKAHEAD_HOURS of starting, or underway.

    The window opens at (estimated kickoff - LOOKAHEAD_HOURS) and closes when
    the game is estimated to be over. It stays open through the game itself
    because a market keeps trading until it settles, and the closing quote
    (§4, at commence_time - CLOSING_OFFSET_MIN) sits right at the front edge --
    clipping the window at kickoff would risk losing the one observation the
    whole study is built on to a clock skew of a few seconds.
    """
    if (market.get("status") or "").lower() not in TRADEABLE_STATUS:
        return False
    start = estimated_start_utc(market)
    if start is None:
        return True  # no start time on the payload -> do not silently skip it
    if now > start + dt.timedelta(hours=GAME_DURATION_H):
        return False
    return (start - now) <= dt.timedelta(hours=LOOKAHEAD_HOURS)


# ------------------------------------------------------------------- §0.1 ---
def collect_series(league: str, series: str, *, want_orderbook: bool,
                   dry_run: bool, stats: runlog.RunStats) -> dict:
    """Fetch one series and write its raw files. Returns per-series counters."""
    captured = now_utc()
    params = {"series_ticker": series, "with_nested_markets": "true",
              "limit": kalshi_api.KALSHI_PAGE_LIMIT}

    events: list[dict] = []
    wrong_series = 0
    for ev in kalshi_api.iter_events(series, with_nested_markets=True):
        # Exact-match guard. The API filters server-side, but a filter you do
        # not verify is an assumption; a sibling series leaking in here is the
        # single most damaging failure this collector can have.
        if (ev.get("series_ticker") or "") != series:
            wrong_series += 1
            continue
        events.append(ev)

    if wrong_series:
        raise kalshi_api.KalshiError(
            f"{wrong_series} event(s) returned for series_ticker={series!r} "
            f"carry a different series_ticker. Refusing to write a mixed raw "
            f"file -- see docs/VERIFIED_API.md 'Series filtering is not "
            f"optional'.")

    # Events with zero nested markets are NORMAL, not an error: 332 of 413
    # KXNFLGAME events were past events with `markets: []` on 2026-08-27. They
    # are still recorded -- the sub_title is the only surviving team reference
    # on an archived event (§3.2) and the crosswalk needs it.
    with_markets = [e for e in events if e.get("markets")]
    n_markets = sum(len(e.get("markets") or []) for e in events)

    # Select before fetching: the orderbook cost is one request per market, so
    # the window decision has to happen without any extra HTTP.
    now = now_utc()
    due: list[tuple[dict, dict]] = []
    if want_orderbook:
        for ev in events:
            for m in ev.get("markets") or []:
                if m.get("ticker") and in_orderbook_window(m, now):
                    due.append((ev, m))

    print(f"[{league}/{series}] events={len(events)} "
          f"with_markets={len(with_markets)} empty={len(events) - len(with_markets)} "
          f"markets={n_markets} orderbook_due={len(due)}"
          + ("  (dry-run: nothing written)" if dry_run else ""))

    files = records = 0
    if not dry_run:
        path, n = rawio.write_raw(COLLECTOR, events, request={
            "collector": COLLECTOR,
            "endpoint": "/events",
            "league": league,
            "series_ticker": series,
            "params": params,
        }, captured_at=captured)
        files += 1
        records += n
        print(f"  wrote {path.name}  ({n} events)")

    n_books = 0
    for ev, m in due:
        ticker = m["ticker"]
        if dry_run:
            start = estimated_start_utc(m)
            eta = "unknown" if start is None else (
                f"T{(start - now).total_seconds() / 3600:+.2f}h")
            print(f"  would fetch orderbook {ticker} (est start {eta})")
            n_books += 1
            continue
        # One raw file per market, on purpose. The orderbook payload is
        # {"orderbook_fp": {...}} with NO ticker inside it -- verified -- so
        # identity lives in the _request envelope, and batching several markets
        # into one file would make every line in it unattributable. Raw stays
        # verbatim (§0.1); the file count pays for it.
        book = kalshi_api.orderbook(ticker, depth=ORDERBOOK_DEPTH)
        _, n = rawio.write_raw("kalshi_orderbook", [book], request={
            "collector": COLLECTOR,
            "endpoint": f"/markets/{ticker}/orderbook",
            "league": league,
            "series_ticker": series,
            "event_ticker": ev.get("event_ticker"),
            "market_ticker": ticker,
            "market_status": m.get("status"),
            "params": {"depth": ORDERBOOK_DEPTH},
        })
        files += 1
        records += n
        n_books += 1

    if want_orderbook and not dry_run:
        print(f"  wrote {n_books} orderbook file(s)")

    stats.files += files
    stats.records += records
    return {"events": len(events), "markets": n_markets,
            "empty_events": len(events) - len(with_markets), "books": n_books}


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    ap = argparse.ArgumentParser(
        prog="kalshi_markets",
        description=("Poll Kalshi game series for events, nested markets and "
                     "pre-game orderbooks; write them to raw/ verbatim."),
        epilog=("Series tickers are matched EXACTLY (KXNFLGAME, not *NFL*): a "
                "substring match pulls in ~280 sibling series -- spreads, "
                "totals, quarters, season-win futures -- that are not the same "
                "bet. Exit 0 on success, non-zero on any failure."))
    ap.add_argument(
        "--league", action="append", choices=sorted(LEAGUES),
        metavar="LEAGUE",
        help=("league to poll; repeatable. Choices: "
              + ", ".join(sorted(LEAGUES))
              + ". Default: config.ACTIVE_LEAGUES = "
              + ", ".join(ACTIVE_LEAGUES)))
    ap.add_argument(
        "--dry-run", action="store_true",
        help=("fetch and report what would be captured, but write no raw "
              "files and issue no orderbook requests"))
    ap.add_argument(
        "--no-orderbook", action="store_true",
        help=("skip the orderbook stream entirely; only the events/markets "
              "feed is captured"))
    return ap.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    a = parse_args(argv)
    leagues = tuple(dict.fromkeys(a.league or ACTIVE_LEAGUES))

    # §0.5 fail loud: every exception below propagates out of the context
    # manager, which logs the failed run and re-raises, so the process exits
    # non-zero and cron/Task Scheduler reports it. Partial success is never
    # reported as success.
    with runlog.run(COLLECTOR) as stats:
        print(f"{COLLECTOR}: {iso_utc(now_utc())} leagues={','.join(leagues)} "
              f"lookahead={LOOKAHEAD_HOURS}h "
              f"orderbook={'off' if a.no_orderbook else 'on'}"
              f"{' DRY-RUN' if a.dry_run else ''}")
        totals = {"events": 0, "markets": 0, "empty_events": 0, "books": 0}
        for lg in leagues:
            series = LEAGUES[lg]["kalshi_series"]
            got = collect_series(lg, series,
                                 want_orderbook=not a.no_orderbook,
                                 dry_run=a.dry_run, stats=stats)
            for k, v in got.items():
                totals[k] += v

        if not totals["events"]:
            # Every in-scope series returning nothing means the filter, the
            # season boundary or the API changed. Silence here would look like
            # a healthy run forever (§0.5).
            raise kalshi_api.KalshiError(
                f"no events returned for any of {leagues} -- series tickers in "
                f"config.LEAGUES may be stale; re-probe before trusting "
                f"docs/VERIFIED_API.md after a season boundary")

        stats.note = ("dry-run " if a.dry_run else "") + (
            f"events={totals['events']} markets={totals['markets']} "
            f"empty_events={totals['empty_events']} books={totals['books']}")
        print(f"{COLLECTOR}: {stats.note} "
              f"files={stats.files} records={stats.records}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
