#!/usr/bin/env python3
"""Generate config/teams.csv, then prove it covers the live feeds (§3.2).

The 32 canonical NFL rows below are the ONE hand-maintained artefact in the
pipeline. Everything else is derived. This tool's job is to prove that table
covers every team string the live feeds actually emit, and to fail loudly when
it does not -- so a new alias is a two-minute edit instead of a dropped game.

Traps encoded here, all observed in live KXNFLGAME data on 2026-08-27:
  * Kalshi uses JAC, not JAX.
  * Kalshi used `LA` for the Rams in the 2025 season and `LAR` in 2026, and
    BOTH still appear inside the same series. kalshi_codes is therefore a list.
  * Kalshi uses WAS, not WSH.
  * Display titles are AMBIGUOUS: 'Los Angeles' appears for both LAC and LAR,
    'New York' for both NYG and NYJ. Titles are never used for identity; they
    are listed in AMBIGUOUS_TITLES so the resolver refuses them on purpose.

usage:
    python tools/build_teams_csv.py              # regenerate from the seed
    python tools/build_teams_csv.py --check      # CI: fail if stale/incomplete
    python tools/build_teams_csv.py --offline    # skip the live-feed assertion
"""
from __future__ import annotations

import argparse
import csv
import io
import re
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from pipeline.config import LEAGUES, TEAMS_CSV  # noqa: E402

FIELDS = ("canonical_id", "league", "full_name", "city", "nickname",
          "kalshi_codes", "odds_api_name", "aliases")

# canonical_id, full name (== The Odds API home_team/away_team string),
# city, nickname, kalshi codes (pipe-separated, current code first)
NFL_SEED = [
    ("ARI", "Arizona Cardinals",     "Arizona",       "Cardinals",  "ARI"),
    ("ATL", "Atlanta Falcons",       "Atlanta",       "Falcons",    "ATL"),
    ("BAL", "Baltimore Ravens",      "Baltimore",     "Ravens",     "BAL"),
    ("BUF", "Buffalo Bills",         "Buffalo",       "Bills",      "BUF"),
    ("CAR", "Carolina Panthers",     "Carolina",      "Panthers",   "CAR"),
    ("CHI", "Chicago Bears",         "Chicago",       "Bears",      "CHI"),
    ("CIN", "Cincinnati Bengals",    "Cincinnati",    "Bengals",    "CIN"),
    ("CLE", "Cleveland Browns",      "Cleveland",     "Browns",     "CLE"),
    ("DAL", "Dallas Cowboys",        "Dallas",        "Cowboys",    "DAL"),
    ("DEN", "Denver Broncos",        "Denver",        "Broncos",    "DEN"),
    ("DET", "Detroit Lions",         "Detroit",       "Lions",      "DET"),
    ("GB",  "Green Bay Packers",     "Green Bay",     "Packers",    "GB"),
    ("HOU", "Houston Texans",        "Houston",       "Texans",     "HOU"),
    ("IND", "Indianapolis Colts",    "Indianapolis",  "Colts",      "IND"),
    ("JAX", "Jacksonville Jaguars",  "Jacksonville",  "Jaguars",    "JAC|JAX"),
    ("KC",  "Kansas City Chiefs",    "Kansas City",   "Chiefs",     "KC"),
    ("LAC", "Los Angeles Chargers",  "Los Angeles",   "Chargers",   "LAC"),
    ("LAR", "Los Angeles Rams",      "Los Angeles",   "Rams",       "LAR|LA"),
    ("LV",  "Las Vegas Raiders",     "Las Vegas",     "Raiders",    "LV|OAK"),
    ("MIA", "Miami Dolphins",        "Miami",         "Dolphins",   "MIA"),
    ("MIN", "Minnesota Vikings",     "Minnesota",     "Vikings",    "MIN"),
    ("NE",  "New England Patriots",  "New England",   "Patriots",   "NE"),
    ("NO",  "New Orleans Saints",    "New Orleans",   "Saints",     "NO"),
    ("NYG", "New York Giants",       "New York",      "Giants",     "NYG"),
    ("NYJ", "New York Jets",         "New York",      "Jets",       "NYJ"),
    ("PHI", "Philadelphia Eagles",   "Philadelphia",  "Eagles",     "PHI"),
    ("PIT", "Pittsburgh Steelers",   "Pittsburgh",    "Steelers",   "PIT"),
    ("SEA", "Seattle Seahawks",      "Seattle",       "Seahawks",   "SEA"),
    ("SF",  "San Francisco 49ers",   "San Francisco", "49ers",      "SF"),
    ("TB",  "Tampa Bay Buccaneers",  "Tampa Bay",     "Buccaneers", "TB"),
    ("TEN", "Tennessee Titans",      "Tennessee",     "Titans",     "TEN"),
    ("WAS", "Washington Commanders", "Washington",    "Commanders", "WAS|WSH"),
]

# Display strings that map to more than one team -- never usable for identity.
AMBIGUOUS_TITLES = {"Los Angeles": ["LAC", "LAR"], "New York": ["NYG", "NYJ"]}

SUBTITLE_RE = re.compile(r"^([A-Z0-9]{2,4})\s+(?:vs|at)\s+([A-Z0-9]{2,4})\b")


def observed_kalshi_codes(league: str) -> set[str]:
    """Every team code the live feed emits: market tickers plus sub_titles.

    Both sources are read because archived events return `markets: []` -- for
    those, the sub_title is the only surviving delimited team reference.
    """
    from pipeline import kalshi_api

    series = LEAGUES[league]["kalshi_series"]
    codes: set[str] = set()
    for ev in kalshi_api.iter_events(series, with_nested_markets=True):
        et = ev.get("event_ticker", "")
        for m in ev.get("markets") or []:
            tk = m.get("ticker", "")
            if tk.startswith(et + "-"):
                codes.add(tk[len(et) + 1:])
        m = SUBTITLE_RE.match(ev.get("sub_title") or "")
        if m:
            codes.update(m.groups())
    return codes


def build_rows() -> list[dict]:
    rows = []
    for cid, full, city, nick, kcodes in NFL_SEED:
        aliases = {full, city, nick, f"{city} {nick}"}
        aliases |= {f"{c} {nick}" for c in kcodes.split("|")}
        aliases |= {f"{c} {nick}" for c in (cid,)}
        aliases.discard("")
        rows.append({
            "canonical_id": cid,
            "league": "nfl",
            "full_name": full,
            "city": city,
            "nickname": nick,
            "kalshi_codes": kcodes,
            "odds_api_name": full,
            "aliases": "|".join(sorted(aliases)),
        })
    return rows


def render_csv(rows: list[dict]) -> str:
    buf = io.StringIO()
    w = csv.DictWriter(buf, fieldnames=FIELDS, lineterminator="\n")
    w.writeheader()
    w.writerows(rows)
    return buf.getvalue()


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--check", action="store_true",
                    help="CI mode: verify coverage and freshness, do not write")
    ap.add_argument("--offline", action="store_true",
                    help="skip the live-feed coverage assertion")
    a = ap.parse_args()

    rows = build_rows()
    if len(rows) != 32:
        print(f"FAIL: expected 32 NFL rows, built {len(rows)}", file=sys.stderr)
        return 2

    ids = [r["canonical_id"] for r in rows]
    if len(set(ids)) != len(ids):
        print("FAIL: duplicate canonical_id in seed", file=sys.stderr)
        return 2

    code_owner: dict[str, str] = {}
    for r in rows:
        for c in r["kalshi_codes"].split("|"):
            if c in code_owner:
                print(f"FAIL: kalshi code {c!r} claimed by both "
                      f"{code_owner[c]} and {r['canonical_id']}", file=sys.stderr)
                return 2
            code_owner[c] = r["canonical_id"]

    if not a.offline:
        seen = observed_kalshi_codes("nfl")
        missing = sorted(seen - set(code_owner))
        print(f"kalshi codes observed live : {len(seen)}")
        print(f"kalshi codes in teams.csv  : {len(code_owner)}")
        if missing:
            print(f"\nFAIL: codes in live data with no teams.csv row: {missing}\n"
                  "Add them to NFL_SEED and re-run. Without a row they would be "
                  "dropped silently (§3.2.4).", file=sys.stderr)
            return 2
        unused = sorted(set(code_owner) - seen)
        if unused:
            print(f"note: in teams.csv but not seen this window: {unused} "
                  "(expected for historical/relocation aliases)")

    text = render_csv(rows)
    if a.check:
        if not TEAMS_CSV.exists():
            print(f"FAIL: {TEAMS_CSV} missing", file=sys.stderr)
            return 2
        cur = TEAMS_CSV.read_text(encoding="utf-8").replace("\r\n", "\n")
        if cur != text:
            print("FAIL: teams.csv is stale; re-run without --check",
                  file=sys.stderr)
            return 2
        print("teams.csv is current and covers the live feed.")
        return 0

    TEAMS_CSV.parent.mkdir(parents=True, exist_ok=True)
    TEAMS_CSV.write_text(text, encoding="utf-8", newline="\n")
    print(f"wrote {TEAMS_CSV} ({len(rows)} rows)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
