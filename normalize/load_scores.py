#!/usr/bin/env python3
"""raw/scores -> game_results.

The INDEPENDENT settlement source. Its entire purpose is to be able to disagree
with Kalshi: §5 requires that a Kalshi settlement which contradicts the scores
feed is recorded as a data-quality finding, never quietly overwritten. If this
table were derived from Kalshi it could not do that job.

Ties are first-class here. NFL ties are real (2026-08-13 IND vs NE), and Kalshi
settles them `result='scalar'` at $0.50 a side, so `winner_id` is NULL and
`is_tie` is TRUE rather than the row being dropped or coerced to a winner.
"""
from __future__ import annotations

import argparse
import sys
from collections import Counter
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from normalize import (existing_rows, iso_date, merge_snapshot,
                       payload_records, utc_naive)  # noqa: E402
from pipeline import config as cfg, db, rawio, runlog, teams  # noqa: E402
from pipeline.timeutil import game_date_et, parse_utc  # noqa: E402

COLS = ("result_uid", "source", "league", "game_date_et", "commence_utc",
        "home_team_id", "away_team_id", "home_score", "away_score",
        "completed", "winner_id", "is_tie", "observed_utc")


def _score_for(ev: dict, team_name: str) -> int | None:
    """The Odds API returns scores as STRINGS in a list of {name, score}."""
    for s in ev.get("scores") or []:
        if s.get("name") == team_name:
            raw = s.get("score")
            if raw is None or str(raw).strip() == "":
                return None
            try:
                return int(str(raw).strip())
            except ValueError:
                raise ValueError(
                    f"unparseable score {raw!r} for {team_name!r}") from None
    return None


def load(con, *, since: str | None, source: str) -> dict:
    sport_league = cfg.sport_to_league()
    rows: dict[str, dict] = {}
    stats = Counter()
    unresolved: Counter = Counter()
    prior = existing_rows(con, "game_results", COLS, "result_uid")

    for env in rawio.iter_raw(source, since_date=since):
        observed = utc_naive(env.get("_captured_utc"))
        if observed is None:
            stats["envelope_no_timestamp"] += 1
            continue
        for ev in payload_records(env.get("payload")):
            stats["events_read"] += 1
            league = sport_league.get(ev.get("sport_key"))
            eid = ev.get("id")
            if league is None or not eid:
                stats["skipped_unknown_sport"] += 1
                continue

            home_raw, away_raw = ev.get("home_team"), ev.get("away_team")
            try:
                home_id = teams.from_name(home_raw, league)
                away_id = teams.from_name(away_raw, league)
            except (teams.UnknownTeam, teams.AmbiguousTeam) as exc:
                stats["unresolved"] += 1
                unresolved[str(exc)[:90]] += 1
                continue

            hs, as_ = _score_for(ev, home_raw), _score_for(ev, away_raw)
            completed = bool(ev.get("completed"))
            is_tie = bool(completed and hs is not None and as_ is not None
                          and hs == as_)
            winner = None
            if completed and hs is not None and as_ is not None and not is_tie:
                winner = home_id if hs > as_ else away_id
            if completed and (hs is None or as_ is None):
                # 'completed' with no scores is a feed defect, not a 0-0 game.
                stats["completed_without_scores"] += 1
                completed = False

            commence = parse_utc(ev.get("commence_time"))
            # Source-scoped natural key so a re-load upserts instead of
            # duplicating, and so a second scores source could coexist later.
            uid = f"oddsapi:{eid}"
            row = {
                "result_uid": uid, "source": "odds_api", "league": league,
                "game_date_et": iso_date(game_date_et(commence)) if commence else None,
                "commence_utc": commence.replace(tzinfo=None) if commence else None,
                "home_team_id": home_id, "away_team_id": away_id,
                "home_score": hs, "away_score": as_,
                "completed": completed, "winner_id": winner, "is_tie": is_tie,
                "observed_utc": observed,
            }
            if row["game_date_et"] is None:
                stats["missing_commence"] += 1
                continue
            rows[uid] = merge_snapshot(row, rows.get(uid) or prior.get(uid),
                                       stamp="observed_utc")
            stats["completed" if completed else "in_progress"] += 1
            if is_tie:
                stats["ties"] += 1

    stats["unresolved_detail"] = "; ".join(
        f"{k} x{v}" for k, v in unresolved.most_common(5))
    return {"rows": rows, "stats": stats}


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description=__doc__,
                                formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--since", metavar="YYYY-MM-DD")
    p.add_argument("--rebuild", action="store_true",
                   help="truncate game_results before loading")
    p.add_argument("--dry-run", action="store_true")
    p.add_argument("--db", default=str(cfg.WAREHOUSE))
    p.add_argument("--source", default="scores")
    p.add_argument("--allow-empty", action="store_true",
                   help="exit 0 when raw holds no score envelopes")
    a = p.parse_args(argv)

    with runlog.run("load_scores") as rs:
        with db.session(a.db, read_only=False) as con:
            if a.rebuild and not a.dry_run:
                con.execute("DELETE FROM game_results")
            got = load(con, since=a.since, source=a.source)
            rows, st = got["rows"], got["stats"]

            print("load_scores")
            print(f"  events read                {st['events_read']:>8}")
            print(f"  game_results rows          {len(rows):>8}")
            print(f"  completed / in progress    {st['completed']:>8} / "
                  f"{st['in_progress']}")
            print(f"  ties                       {st['ties']:>8}")
            for k in ("unresolved", "completed_without_scores",
                      "skipped_unknown_sport", "missing_commence"):
                if st[k]:
                    print(f"  {k:<26} {st[k]:>8}")
            if st["unresolved_detail"]:
                print(f"  unresolved: {st['unresolved_detail']}")

            if not rows and not a.allow_empty:
                print("ERROR: no score rows loaded. Use --allow-empty if that "
                      "is genuinely expected.", file=sys.stderr)
                return 1
            if a.dry_run:
                print("  (dry run -- nothing written)")
                return 0
            db.upsert(con, "game_results", list(rows.values()), ("result_uid",))
            rs.records = len(rows)
            rs.note = (f"rows={len(rows)} completed={st['completed']} "
                       f"ties={st['ties']}")
            print(f"  game_results upserted      {len(rows):>8}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
