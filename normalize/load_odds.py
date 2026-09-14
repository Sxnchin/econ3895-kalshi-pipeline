#!/usr/bin/env python3
"""raw/odds_snapshot -> odds_events, book_quotes.

The sportsbook half of the pair. Two things here are load-bearing for the paper:

  * `commence_time` is the AUTHORITATIVE kickoff for the whole pipeline.
    Kalshi's `occurrence_datetime` is an expiry estimate, not a start time
    (docs/VERIFIED_API.md), so every downstream cutoff is computed from this
    column and no other.

  * `game_date_et` is computed ONCE, here, and stored (§0.3). A 20:15 ET Monday
    kickoff is 00:15 UTC Tuesday; taking the UTC date instead would silently
    misfile every primetime game and lose it in the crosswalk.

Raw American odds are stored unmodified (§4). `implied_raw` still carries the
vig -- de-vigging happens in normalize/devig.py at build time, so the choice of
de-vig method stays a re-runnable decision rather than a capture-time one.
"""
from __future__ import annotations

import argparse
import sys
from collections import Counter
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from normalize import (assert_resolution_rate, existing_rows, iso_date,
                       merge_snapshot, payload_records, utc_naive)  # noqa: E402
from pipeline import config as cfg, db, rawio, runlog, teams  # noqa: E402
from pipeline.timeutil import game_date_et, parse_utc  # noqa: E402

EVENT_COLS = ("odds_event_id", "league", "sport_key", "commence_utc",
              "game_date_et", "home_team_raw", "away_team_raw",
              "home_team_id", "away_team_id", "first_seen_utc", "last_seen_utc")

# Above this share of unresolvable team strings the load fails instead of
# writing a partial table (§3.2.4).
UNRESOLVED_THRESHOLD = 0.02


def american_to_implied(american: int) -> float:
    """American odds -> implied probability, vig included.

        a > 0 :  decimal = 1 + a/100
        a < 0 :  decimal = 1 + 100/|a|
        implied = 1 / decimal

    Kept here (not in devig.py) because it is a pure representation change of
    the number the book published, not a modelling choice.
    """
    a = int(american)
    if a == 0:
        raise ValueError("american odds of 0 are not a price")
    dec = 1.0 + (a / 100.0 if a > 0 else 100.0 / abs(a))
    return 1.0 / dec


def load(con, *, since: str | None, source: str) -> dict:
    sport_league = cfg.sport_to_league()
    events: dict[str, dict] = {}
    quotes: dict[tuple, dict] = {}
    stats = Counter()
    bad_names: Counter = Counter()
    books: Counter = Counter()
    stats_by_league: dict[str, Counter] = {}

    prior = existing_rows(con, "odds_events", EVENT_COLS, "odds_event_id")

    for env in rawio.iter_raw(source, since_date=since):
        observed = utc_naive(env.get("_captured_utc"))
        if observed is None:
            stats["envelope_no_timestamp"] += 1
            continue
        for ev in payload_records(env.get("payload")):
            stats["events_read"] += 1
            sport = ev.get("sport_key")
            league = sport_league.get(sport)
            if league is None:
                # A sport we never asked for is a config gap, not a silent drop.
                stats["unknown_sport"] += 1
                bad_names[f"sport_key={sport}"] += 1
                continue
            per = stats_by_league.setdefault(league, Counter())
            commence = parse_utc(ev.get("commence_time"))
            eid = ev.get("id")
            if not eid or commence is None:
                stats["event_missing_key_fields"] += 1
                continue

            home_raw, away_raw = ev.get("home_team"), ev.get("away_team")
            try:
                home_id = teams.from_name(home_raw, league)
                away_id = teams.from_name(away_raw, league)
            except (teams.UnknownTeam, teams.AmbiguousTeam) as exc:
                stats["unresolved_events"] += 1
                per["unresolved"] += 1
                bad_names[str(exc)[:90]] += 1
                home_id = away_id = None

            row = {
                "odds_event_id": eid, "league": league, "sport_key": sport,
                "commence_utc": commence.replace(tzinfo=None),
                "game_date_et": iso_date(game_date_et(commence)),
                "home_team_raw": home_raw, "away_team_raw": away_raw,
                "home_team_id": home_id, "away_team_id": away_id,
                "first_seen_utc": observed, "last_seen_utc": observed,
            }
            per["total"] += 1
            events[eid] = merge_snapshot(
                row, events.get(eid) or prior.get(eid),
                stamp="last_seen_utc", first="first_seen_utc")

            for bk in ev.get("bookmakers") or []:
                bkey = bk.get("key")
                if not bkey:
                    continue
                bupd = utc_naive(bk.get("last_update"))
                for mkt in bk.get("markets") or []:
                    if mkt.get("key") != "h2h":
                        stats["non_h2h_skipped"] += 1
                        continue
                    for out in mkt.get("outcomes") or []:
                        stats["outcomes_read"] += 1
                        name, price = out.get("name"), out.get("price")
                        if price is None:
                            stats["outcome_no_price"] += 1
                            continue
                        try:
                            tid = teams.from_name(name, league)
                        except (teams.UnknownTeam, teams.AmbiguousTeam) as exc:
                            # 'Draw' in a soccer h2h lands here too, correctly.
                            stats["unresolved_outcomes"] += 1
                            per["unresolved"] += 1
                            per["total"] += 1
                            bad_names[str(exc)[:90]] += 1
                            continue
                        books[bkey] += 1
                        per["total"] += 1
                        quotes[(eid, bkey, tid, observed)] = {
                            "odds_event_id": eid, "book_key": bkey,
                            "team_id": tid, "observed_utc": observed,
                            "book_update_utc": bupd,
                            "american": int(price),
                            "implied_raw": american_to_implied(price),
                        }

    # The assertion is per league, and only for leagues we CLAIM to have a
    # crosswalk for. A league with no teams.csv rows yet (NCAAF: 297 Kalshi
    # codes including FCS) is a known gap, not a regression -- its rows land
    # with NULL team ids and surface in the tier-4 review queue (§3.4), which
    # is the whole reason nothing is discarded. Failing the load for it would
    # also block the NFL rows in the same file, and raw is immutable anyway:
    # the matcher can be fixed in October and re-run (§0.1).
    crosswalked = {t.league for t in teams.load_teams()}
    for league, seen in stats_by_league.items():
        if league not in crosswalked:
            stats[f"NO_CROSSWALK_{league}"] += seen["unresolved"]
            continue
        assert_resolution_rate(
            f"odds team names [{league}]", seen["unresolved"],
            max(seen["total"], 1), UNRESOLVED_THRESHOLD,
            {k: v for k, v in bad_names.items() if f"league={league}" in k})

    stats["books"] = len(books)
    stats["book_detail"] = ", ".join(f"{k}={v}" for k, v in books.most_common())
    return {"events": events, "quotes": quotes, "stats": stats}


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description=__doc__,
                                formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--since", metavar="YYYY-MM-DD",
                   help="only read raw partitions on/after this UTC date")
    p.add_argument("--rebuild", action="store_true",
                   help="truncate odds_events and book_quotes before loading")
    p.add_argument("--dry-run", action="store_true",
                   help="parse and report; write nothing")
    p.add_argument("--db", default=str(cfg.WAREHOUSE), help="warehouse file")
    p.add_argument("--source", default="odds_snapshot", help="raw source dir")
    p.add_argument("--allow-empty", action="store_true",
                   help="exit 0 when raw holds no envelopes")
    a = p.parse_args(argv)

    with runlog.run("load_odds") as rs:
        with db.session(a.db, read_only=False) as con:
            if a.rebuild and not a.dry_run:
                con.execute("DELETE FROM book_quotes")
                con.execute("DELETE FROM odds_events")
            got = load(con, since=a.since, source=a.source)
            ev, qt, st = got["events"], got["quotes"], got["stats"]

            print("load_odds")
            print(f"  events read                {st['events_read']:>8}")
            print(f"  distinct odds events       {len(ev):>8}")
            print(f"  h2h outcomes read          {st['outcomes_read']:>8}")
            print(f"  book quotes                {len(qt):>8}")
            print(f"  books seen                 {st['books']:>8}   "
                  f"{st['book_detail']}")
            for k in ("unresolved_events", "unresolved_outcomes",
                      "unknown_sport", "non_h2h_skipped", "outcome_no_price"):
                if st[k]:
                    print(f"  {k:<26} {st[k]:>8}")

            if not ev and not a.allow_empty:
                print("ERROR: no odds events loaded. Use --allow-empty if that "
                      "is genuinely expected.", file=sys.stderr)
                return 1
            if a.dry_run:
                print("  (dry run -- nothing written)")
                return 0

            db.upsert(con, "odds_events", list(ev.values()), ("odds_event_id",))
            db.upsert(con, "book_quotes", list(qt.values()),
                      ("odds_event_id", "book_key", "team_id", "observed_utc"))
            rs.records = len(ev) + len(qt)
            rs.note = f"events={len(ev)} quotes={len(qt)} books={st['books']}"
            print(f"  odds_events upserted       {len(ev):>8}")
            print(f"  book_quotes upserted       {len(qt):>8}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
