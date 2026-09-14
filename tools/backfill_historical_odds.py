#!/usr/bin/env python3
"""Recover sportsbook closing lines for kickoffs we failed to capture live.

WHY THIS EXISTS: the book side is the only genuinely unrecoverable input in this
pipeline -- unless the plan includes Historical Odds, which the 20K tier does.
On 2026-09-10..13 the laptop slept for 72 hours and every Week 1 book closing
line was lost. This tool buys them back.

THE ONE THING THAT MUST NOT BE GOT WRONG
----------------------------------------
A historical snapshot is an observation from the PAST. It must be written into
raw/ stamped with the SNAPSHOT's timestamp, never with "now". If it were
stamped now, normalize/load_odds would record observed_utc as today, the ASOF
join in build_paired would see a quote dated after the kickoff, and the closing
price would silently become a post-hoc price -- the single worst corruption this
project could suffer, and one that no assertion would catch because the row
would look perfectly well-formed.

rawio.write_raw(captured_at=...) is therefore passed the snapshot timestamp the
API reports, not the wall clock.

API semantics, verified live 2026-09-13:
  GET /v4/historical/sports/{sport}/odds?date=<ISO8601>
    * costs 10 credits per call (vs 1 for live /odds)
    * returns {timestamp, previous_timestamp, next_timestamp, data:[...]}
    * `timestamp` is the snapshot AT OR BEFORE the requested instant --
      exactly the §4 closing rule, so requesting the cutoff is correct
    * snapshots exist about every 5 minutes
    * 212 games, 11 bookmakers in the 2026-09-13 16:50:36Z snapshot

usage:
    python tools/backfill_historical_odds.py --since 2026-09-09 --until 2026-09-14
    python tools/backfill_historical_odds.py --since 2026-09-09 --dry-run
"""
from __future__ import annotations

import argparse
import datetime as dt
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import requests  # noqa: E402

from pipeline import config as cfg, db, rawio, runlog  # noqa: E402
from pipeline.timeutil import iso_utc, now_utc, parse_utc  # noqa: E402

HIST_COST = 10          # credits per call, measured
# Two slots closer together than this share one snapshot: a single call returns
# the entire slate, and snapshots only exist every ~5 minutes anyway. Without
# this, the four 2026-09-13T20:25:2x kickoffs would cost 40 credits for one
# snapshot's worth of information.
SLOT_MERGE_MIN = 5


def slots_needing_recovery(con, league: str, since: str, until: str,
                           max_lag_min: float) -> list[dt.datetime]:
    """Distinct kickoff instants whose book-side quote is missing or too stale.

    Reads paired_closing rather than guessing: a slot already captured cleanly
    live must not be re-bought at 10 credits a go.
    """
    rows = con.execute(
        """
        SELECT DISTINCT commence_utc
        FROM paired_closing
        WHERE league = ?
          AND closing_offset_min = ?
          AND game_date_et BETWEEN ? AND ?
          AND (book_close_ts IS NULL OR book_lag_min > ?)
        ORDER BY 1
        """,
        [league, cfg.CLOSING_OFFSET_MIN, since, until, max_lag_min]).fetchall()
    now = now_utc()
    out: list[dt.datetime] = []
    for (t,) in rows:
        t = t if t.tzinfo else t.replace(tzinfo=cfg.UTC)
        # A cutoff still in the future has no history to buy, and the live
        # collector is going to capture it properly. Spending 10 credits to be
        # told "no snapshot" would be pure waste.
        if t - dt.timedelta(minutes=cfg.CLOSING_OFFSET_MIN) >= now:
            continue
        if out and (t - out[-1]).total_seconds() / 60.0 <= SLOT_MERGE_MIN:
            continue                      # same snapshot would serve both
        out.append(t)
    return out


def fetch(sport: str, when: dt.datetime) -> tuple[dict, int, int]:
    """One historical snapshot at or before `when`. Returns (body, cost, left)."""
    r = requests.get(
        f"{cfg.ODDS_BASE}/historical/sports/{sport}/odds",
        params={"apiKey": cfg.odds_api_key(), "regions": cfg.ODDS_REGIONS,
                "markets": cfg.ODDS_MARKETS, "oddsFormat": cfg.ODDS_ODDS_FORMAT,
                "date": iso_utc(when)},
        timeout=60,
        headers={"User-Agent": cfg.USER_AGENT})
    if r.status_code == 401:
        raise RuntimeError("Historical Odds rejected the key (401). The free "
                           "tier does not include it -- check ODDS_API_KEY.")
    if r.status_code == 422:
        raise RuntimeError(f"422 for date={iso_utc(when)}: {r.text[:200]}")
    r.raise_for_status()

    def _i(h):
        try:
            return int(r.headers.get(h))
        except (TypeError, ValueError):
            return -1
    return r.json(), _i("x-requests-last"), _i("x-requests-remaining")


def main(argv=None) -> int:
    p = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--since", required=True, metavar="YYYY-MM-DD")
    p.add_argument("--until", required=True, metavar="YYYY-MM-DD")
    p.add_argument("--league", action="append", choices=sorted(cfg.LEAGUES))
    p.add_argument("--max-lag-min", type=float, default=60.0,
                   help="a slot whose live book quote is staler than this is "
                        "treated as missing (default 60)")
    p.add_argument("--dry-run", action="store_true",
                   help="list the slots and the credit cost; buy nothing")
    p.add_argument("--db", default=str(cfg.WAREHOUSE))
    a = p.parse_args(argv)
    leagues = a.league or list(cfg.ACTIVE_LEAGUES)

    with runlog.run("backfill_historical_odds") as stats:
        with db.session(a.db, read_only=True) as con:
            plan = {lg: slots_needing_recovery(con, lg, a.since, a.until,
                                               a.max_lag_min)
                    for lg in leagues}

        total = sum(len(v) for v in plan.values())
        print(f"slots needing recovery ({a.since}..{a.until}, "
              f"lag > {a.max_lag_min:.0f} min):")
        for lg, slots in plan.items():
            print(f"  {lg}: {len(slots)}")
            for s in slots:
                print(f"      cutoff {iso_utc(s - dt.timedelta(minutes=cfg.CLOSING_OFFSET_MIN))}"
                      f"  (kickoff {iso_utc(s)})")
        print(f"\nestimated cost: {total} calls x {HIST_COST} = "
              f"{total * HIST_COST} credits")
        if a.dry_run:
            print("(dry run -- nothing bought)")
            return 0
        if not total:
            print("nothing to recover.")
            return 0

        for lg, slots in plan.items():
            sport = cfg.LEAGUES[lg]["odds_sport"]
            for s in slots:
                cutoff = s - dt.timedelta(minutes=cfg.CLOSING_OFFSET_MIN)
                body, cost, left = fetch(sport, cutoff)
                snap = parse_utc(body.get("timestamp"))
                data = body.get("data") or []
                if snap is None:
                    print(f"  {iso_utc(cutoff)}: no timestamp in response; skipped",
                          file=sys.stderr)
                    continue
                if snap > cutoff:
                    # Would place the quote after the closing cutoff. Refuse.
                    print(f"  REFUSED {iso_utc(snap)} > cutoff {iso_utc(cutoff)}",
                          file=sys.stderr)
                    continue
                # THE critical line: stamp the PAST, not now.
                path, n = rawio.write_raw(
                    "odds_snapshot", data,
                    request={"sport": sport, "league": lg,
                             "regions": cfg.ODDS_REGIONS,
                             "markets": cfg.ODDS_MARKETS,
                             "oddsFormat": cfg.ODDS_ODDS_FORMAT,
                             "reason": "historical backfill",
                             "historical": True,
                             "requested_date": iso_utc(cutoff),
                             "snapshot_timestamp": iso_utc(snap),
                             "quota_last": cost, "quota_remaining": left},
                    captured_at=snap)
                lag = (cutoff - snap).total_seconds() / 60.0
                stats.records += n
                stats.files += 1
                print(f"  {lg} cutoff {iso_utc(cutoff)} -> snapshot "
                      f"{iso_utc(snap)} (lag {lag:.1f} min), {n} games, "
                      f"cost {cost}, remaining {left}")
        stats.note = f"{total} historical call(s)"
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
