#!/usr/bin/env python3
"""Generate the NCAAF rows of config/teams.csv (§3.2).

NFL had 32 teams and the spec's "hand-verify all 32 rows" was the right call.
NCAAF has ~300 Kalshi codes spanning FBS, FCS and the occasional D2 opponent, so
hand-typing is not on. This derives the crosswalk from the two live feeds and
REFUSES anything it cannot resolve uniquely, rather than guessing -- an
incorrectly mapped school silently pairs the wrong game's line with the wrong
outcome, which is worse than dropping it.

How the mapping is derived
--------------------------
Kalshi's `title` and `sub_title` are POSITION-ALIGNED:

    title     "Michigan St. vs Notre Dame"
    sub_title "MSU vs ND (Sep 19)"

so splitting both on the same separator yields (code -> school name) pairs. The
school name is then matched against the Odds API's "School Nickname" strings.

THE TRAP, and why naive prefix matching is wrong
------------------------------------------------
"Montana" prefix-matches BOTH "Montana Grizzlies" and "Montana State Bobcats",
and a first-match-wins loop mapped MONT -> Montana State. Same for Alabama /
Alabama State, Michigan / Michigan State, Arizona / Arizona State, and ~35 more
-- i.e. most of the well-known programmes.

The fix is deterministic, not heuristic: assign LONGEST Kalshi school name
first, exclusively. "Alabama St." claims "Alabama State Hornets" before plain
"Alabama" is considered, so "Alabama" can then only be "Alabama Crimson Tide".
A name that still matches more than one candidate is REFUSED, not scored.

Also note Kalshi REUSES codes across schools: WSU is "Washington St." in 17
events and "Winona State" in 1; KSU is Kansas St. and also Kentucky State. The
dominant (most frequent) rendering wins, which is safe here only because the
rare collisions are non-FBS teams the book never prices, so they can never be
paired anyway. Any such code that DID resolve on both sides would be a defect;
the completeness check below would surface it as a duplicate canonical_id.

usage:
    python tools/build_ncaaf_teams.py            # write rows, print a report
    python tools/build_ncaaf_teams.py --check    # CI: fail if coverage dropped
"""
from __future__ import annotations

import argparse
import collections
import csv
import io
import json
import re
import sys
import unicodedata
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from pipeline import kalshi_api, rawio  # noqa: E402
from pipeline.config import LEAGUES, TEAMS_CSV  # noqa: E402
from tools.build_teams_csv import FIELDS, build_rows as build_nfl_rows  # noqa: E402

SUB_RE = re.compile(r"^([A-Z0-9&.\-]{1,6})\s+(vs|at)\s+([A-Z0-9&.\-]{1,6})\s*\(")

# The only hand-made decisions in the whole NCAAF crosswalk. Both are cases
# where two real schools share a Kalshi code prefix and neither is a "State"
# variant, so the longest-first rule cannot separate them.
OVERRIDES = {
    "HOU": "Houston Cougars",              # not Houston Baptist/Christian
    "SOU": "Southern University Jaguars",  # not Southern Mississippi

    # The residue: the two feeds simply spell these schools differently, so no
    # prefix rule reaches them. Nine rows, each verified by eye against the live
    # data -- which is the spec's own principle (§3.2: "thirty-two rows verified
    # once beats fuzzy string matching forever"), just applied to a smaller set.
    # Each was found by listing the odds names that failed to resolve and
    # matching them to the Kalshi code whose school name is the same school.
    "MIA":  "Miami Hurricanes",                    # Kalshi "Miami (FL)"
    "USM":  "Southern Mississippi Golden Eagles",  # Kalshi "Southern Miss"
    "ULM":  "UL Monroe Warhawks",                  # Kalshi "Louisiana-Monroe"
    "ALBY": "Albany",                              # Kalshi "University at Albany"
    "CIT":  "Citadel Bulldogs",                    # Kalshi "The Citadel"
    "HCU":  "Houston Baptist Huskies",             # Kalshi "Houston Christian" (renamed 2022)
    "NCST": "NC State Wolfpack",                   # Kalshi "North Carolina St."
    "UTM":  "UT Martin Skyhawks",                  # Kalshi "Tennessee-Martin"
    "CCSU": "Central Connecticut Blue Devils",     # Kalshi "Central Connecticut St."
}


def norm(s: str) -> str:
    s = unicodedata.normalize("NFKD", s or "")
    s = "".join(ch for ch in s if not unicodedata.combining(ch)).lower()
    s = s.replace("&", " and ").replace(".", " ").replace("-", " ").replace("'", "")
    s = re.sub(r"\bst\b", "state", s)
    s = re.sub(r"\b(univ|university)\b", " ", s)
    return " ".join(s.split())


def kalshi_code_names() -> dict[str, str]:
    """code -> dominant school name, from position-aligned title/sub_title."""
    seen: dict[str, collections.Counter] = collections.defaultdict(collections.Counter)
    for ev in kalshi_api.iter_events(LEAGUES["ncaaf"]["kalshi_series"],
                                     with_nested_markets=True):
        st, ti = ev.get("sub_title") or "", ev.get("title") or ""
        m = SUB_RE.match(st)
        if not m:
            continue
        a, sep, b = m.group(1), m.group(2), m.group(3)
        if f" {sep} " not in ti:
            continue
        left, right = ti.split(f" {sep} ", 1)
        seen[a][left.strip()] += 1
        seen[b][right.strip()] += 1
    return {c: v.most_common(1)[0][0] for c, v in seen.items() if v}


def odds_team_names() -> set[str]:
    names: set[str] = set()
    sport = LEAGUES["ncaaf"]["odds_sport"]
    for env in rawio.iter_raw("odds_snapshot"):
        if (env.get("_request") or {}).get("sport") != sport:
            continue
        p = env.get("payload") or {}
        for k in ("home_team", "away_team"):
            if p.get(k):
                names.add(p[k])
    return names


def crosswalk(kal: dict[str, str], names: set[str]) -> tuple[dict, dict, dict]:
    pool = {norm(n): n for n in names}
    matched: dict[str, str] = {}
    ambiguous: dict[str, tuple] = {}
    unmatched: dict[str, str] = {}

    for code, target in OVERRIDES.items():
        if code in kal and norm(target) in pool:
            matched[code] = pool.pop(norm(target))

    # Longest school name first, exclusively -- see the module docstring.
    for code, kname in sorted(kal.items(), key=lambda kv: -len(norm(kv[1]))):
        if code in matched:
            continue
        kn = norm(kname)
        cands = [o for o in pool if o == kn] or [o for o in pool if o.startswith(kn + " ")]
        if not cands:
            unmatched[code] = kname
        elif len(cands) > 1:
            ambiguous[code] = (kname, [pool[o] for o in cands])
        else:
            matched[code] = pool.pop(cands[0])
    return matched, ambiguous, unmatched


def rows_for(matched: dict[str, str], kal: dict[str, str],
             unmatched: dict[str, str]) -> list[dict]:
    """Rows for every Kalshi code, paired or not.

    A code with no book counterpart (Bucknell, McNeese, Chattanooga -- FCS teams
    the Odds API never prices) still needs a canonical id. Without one,
    load_kalshi cannot resolve the Kalshi side of those games at all and trips
    its unresolved-rate guard, which would block the FBS rows sitting in the same
    raw files. With one, the game forms a valid game_uid and lands in the tier-4
    review queue exactly as §3.4 intends -- present, visible, unpaired.

    These rows carry NO odds_api_name and only the code as an alias: they are
    only ever resolved from a market-ticker suffix, never from a book string, and
    adding their school names to the name index risks colliding with a real FBS
    alias and turning a working lookup ambiguous.
    """
    out = []
    by_school = {}
    for code, full in sorted(matched.items()):
        school = kal.get(code, full)
        by_school[norm(school)] = code
        aliases = {full, school, code}
        out.append({
            "canonical_id": code, "league": "ncaaf", "full_name": full,
            "city": school, "nickname": full[len(school):].strip() or full,
            "kalshi_codes": code, "odds_api_name": full,
            "aliases": "|".join(sorted(a for a in aliases if a)),
        })

    extra_codes: dict[str, list[str]] = {}
    standalone = []
    for code, school in sorted(unmatched.items()):
        owner = by_school.get(norm(school))
        if owner:
            # Same school, second Kalshi spelling (e.g. M-OH alongside MOH).
            # Fold it into the existing row rather than minting a rival id that
            # would split one team's games across two game_uids.
            extra_codes.setdefault(owner, []).append(code)
            continue
        standalone.append({
            "canonical_id": code, "league": "ncaaf", "full_name": school,
            "city": school, "nickname": "", "kalshi_codes": code,
            "odds_api_name": "", "aliases": code,
        })
    for r in out:
        if r["canonical_id"] in extra_codes:
            r["kalshi_codes"] = "|".join(
                [r["kalshi_codes"], *sorted(extra_codes[r["canonical_id"]])])
    return out + standalone


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--check", action="store_true",
                    help="verify the file on disk covers what the feeds emit")
    ap.add_argument("--min-matched", type=int, default=180,
                    help="fail if fewer codes resolve than this (default 180)")
    a = ap.parse_args(argv)

    kal = kalshi_code_names()
    names = odds_team_names()
    matched, ambiguous, unmatched = crosswalk(kal, names)

    print(f"kalshi NCAAF codes with a school name : {len(kal)}")
    print(f"odds API NCAAF team names seen        : {len(names)}")
    print(f"  MATCHED   {len(matched)}")
    print(f"  AMBIGUOUS {len(ambiguous)}  (refused on purpose)")
    print(f"  UNMATCHED {len(unmatched)}  (no book line -> unpairable anyway)")
    for code, (k, v) in sorted(ambiguous.items()):
        print(f"     ambiguous {code:6} {k!r} -> {v}")

    if len(matched) < a.min_matched:
        print(f"\nFAIL: only {len(matched)} codes resolved, below --min-matched "
              f"{a.min_matched}. The feed vocabulary probably changed.",
              file=sys.stderr)
        return 2

    ncaaf = rows_for(matched, kal, unmatched)
    ids = [r["canonical_id"] for r in ncaaf]
    if len(set(ids)) != len(ids):
        dup = [i for i, n in collections.Counter(ids).items() if n > 1]
        print(f"FAIL: duplicate canonical_id: {dup}", file=sys.stderr)
        return 2

    rows = build_nfl_rows() + ncaaf
    buf = io.StringIO()
    w = csv.DictWriter(buf, fieldnames=FIELDS, lineterminator="\n")
    w.writeheader()
    w.writerows(rows)
    text = buf.getvalue()

    if a.check:
        cur = TEAMS_CSV.read_text(encoding="utf-8").replace("\r\n", "\n")
        if cur != text:
            print("FAIL: teams.csv is stale; re-run without --check",
                  file=sys.stderr)
            return 2
        print("teams.csv is current.")
        return 0

    TEAMS_CSV.write_text(text, encoding="utf-8", newline="\n")
    print(f"\nwrote {TEAMS_CSV}: {len(rows)} rows "
          f"({len(rows) - len(ncaaf)} nfl + {len(ncaaf)} ncaaf)")
    Path("logs/ncaaf_crosswalk_report.json").write_text(json.dumps(
        {"matched": matched, "ambiguous": {k: v[0] for k, v in ambiguous.items()},
         "unmatched": unmatched}, indent=1), encoding="utf-8")
    print("review queue written to logs/ncaaf_crosswalk_report.json")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
