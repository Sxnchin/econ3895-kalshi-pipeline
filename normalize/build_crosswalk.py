#!/usr/bin/env python3
"""Build game_crosswalk -- the single definition of "the same game" (§3).

Kalshi and The Odds API share no identifier. Kalshi's key is an event ticker
(`KXNFLGAME-26SEP21NYGLAR`); the book's key is an opaque event id. The only
fact both sides agree on is *which two teams met on which ET calendar date*, so
that is the join key: teams.game_uid() -- a sorted, unordered team pair plus the
ET date (§3.1). Home/away is deliberately NOT part of the key, because the two
sources disagree about it often enough that baking it in would lose games.

Two properties matter more than the headline match rate:

  * NOTHING IS DISCARDED (§3.4). Every Kalshi event and every odds event lands
    in game_crosswalk carrying a match_tier. A game that failed to match is a
    row in the review queue, never a silent drop, and it carries the ACTUAL
    strings that failed in raw_kalshi/raw_odds so the dashboard (§6.3) can show
    them and fixing the crosswalk is a two-minute edit to teams.csv.
  * NOTHING IS COLLAPSED (§3.5). Two real games that produce the same game_uid
    are a doubleheader, not a duplicate. Because game_uid is the PRIMARY KEY,
    an upsert would quietly merge them into one row and destroy a game. This
    build refuses: it raises DoubleheaderCollision unless --allow-doubleheaders
    is passed, which instead assigns the §3.5 game-number ordinal.

Tiers, in the order they are assigned:

  1 exact       game_uid identical on both sides.
  2 shifted     same team pair, |date delta| <= MAX_DATE_DELTA_DAYS and the two
                timestamps within MAX_COMMENCE_DELTA_HOURS -- a postponement.
                date_delta_days is recorded (signed: kalshi_date - odds_date).
  3 ambiguous   same team pair exists on the other side, but no candidate
                survives the tier-2 window. Review queue; both sides' strings
                are written so the reviewer can see the near miss.
  4 unmatched   no team pair on the other side at all. Review queue;
                unmatched_side names the source that owns the orphan row.

usage:
    python -m normalize.build_crosswalk --dry-run
    python -m normalize.build_crosswalk --league nfl --rebuild
    python normalize/build_crosswalk.py --help
"""
from __future__ import annotations

import argparse
import datetime as dt
import re
import sys
from dataclasses import dataclass, field
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from pipeline import db, runlog, teams, timeutil  # noqa: E402
from pipeline.config import ACTIVE_LEAGUES, LEAGUES, UTC, WAREHOUSE  # noqa: E402

# --------------------------------------------------------------------------
# §3.4 The tier-2 window. These are constants, not literals scattered through
# the matcher, because the temptation to "just widen it a bit" when the match
# rate looks low is exactly the failure this pipeline must not have:
#
#   * A loose date window happily matches the WRONG meeting of the same two
#     teams. Division rivals play twice a season; NHL/NBA opponents can meet on
#     back-to-back nights. At +-2 days a same-pair collision is essentially
#     impossible in NFL and still rare elsewhere; at +-7 days it is routine, and
#     a mismatched pair silently pollutes every closing price downstream.
#   * A postponement that moves a game more than two days is not a schedule
#     shift, it is a different game object on both sides, and the honest answer
#     is tier 3 (a human looks at it) rather than a confident wrong join.
#
# Widening either constant is a research decision that changes the sample. It
# belongs in the paper's robustness table, not in a quiet edit here.
# --------------------------------------------------------------------------
MAX_DATE_DELTA_DAYS = 2
MAX_COMMENCE_DELTA_HOURS = 72

TIER_EXACT, TIER_SHIFTED, TIER_AMBIGUOUS, TIER_UNMATCHED = 1, 2, 3, 4
TIER_NAME = {1: "exact", 2: "matched_shifted", 3: "ambiguous", 4: "unmatched"}

# Columns of game_crosswalk, in schema.sql order. Every row dict must carry
# exactly these keys -- db.upsert() takes its column list from rows[0].
CROSSWALK_COLS = (
    "game_uid", "league", "game_date_et", "commence_utc", "team_lo", "team_hi",
    "home_team_id", "away_team_id", "is_neutral_site", "kalshi_event_ticker",
    "odds_event_id", "match_tier", "date_delta_days", "unmatched_side",
    "raw_kalshi", "raw_odds", "matched_at_utc",
)

# Same date prefix timeutil.ticker_date_to_et_date() parses. Only the DATE is
# read off a ticker; the team pair that follows is never split blind (§2).
_TICKER_DATE_PREFIX = re.compile(r"^\d{2}[A-Z]{3}\d{2}")

# Sorts a row with no known kickoff to the end of a doubleheader ranking.
_FAR_FUTURE = dt.datetime.max.replace(tzinfo=UTC)


class CrosswalkError(RuntimeError):
    """A defect that must not be papered over. Exits non-zero (§0.5)."""


class DoubleheaderCollision(CrosswalkError):
    """Two distinct games produced one game_uid (§3.5)."""


# --------------------------------------------------------------------------
# Storage helpers
# --------------------------------------------------------------------------
# DuckDB TIMESTAMP is tz-NAIVE. Verified 2026-08-27: handing it a tz-aware
# datetime silently rebases the value to the machine's LOCAL zone
# (2026-09-22T00:15Z was stored as 2026-09-21 17:15). Every timestamp in this
# warehouse is UTC by contract (§0.3), so values are stripped to naive UTC on
# the way in and re-tagged UTC on the way out. Never pass an aware datetime.
def _to_db(ts: dt.datetime | None) -> dt.datetime | None:
    if ts is None:
        return None
    return timeutil.require_aware(ts).astimezone(UTC).replace(tzinfo=None)


def _from_db(ts: dt.datetime | None) -> dt.datetime | None:
    if ts is None:
        return None
    return ts if ts.tzinfo else ts.replace(tzinfo=UTC)


def _date_str(v) -> str | None:
    """DuckDB DATE -> 'YYYY-MM-DD'. Tolerates a string already in that form."""
    if v is None:
        return None
    if isinstance(v, dt.datetime):
        return v.date().isoformat()
    if isinstance(v, dt.date):
        return v.isoformat()
    s = str(v).strip()
    return s[:10] or None


def _parse_date(s: str) -> dt.date:
    return dt.date.fromisoformat(s)


# --------------------------------------------------------------------------
# §3.3 The two sides
# --------------------------------------------------------------------------
@dataclass
class KalshiSide:
    """One Kalshi event, rebuilt from its (normally two) market rows."""
    event_ticker: str
    league: str
    date_et: str
    lo: str
    hi: str
    codes: dict[str, set[str]]          # team_id -> observed ticker suffixes
    anchor_utc: dt.datetime | None      # coarse instant, NOT kickoff -- see below
    anchor_is_proxy: bool
    title: str | None
    sub_title: str | None
    markets: tuple[str, ...]
    away_id: str | None = None          # from {AWAY}{HOME} ticker order, or None
    home_id: str | None = None

    @property
    def uid(self) -> str:
        return teams.game_uid(self.league, self.date_et, self.lo, self.hi)

    @property
    def raw(self) -> str:
        """The strings a human needs to fix this row (§6.3)."""
        parts = [self.event_ticker]
        if self.sub_title:
            parts.append(self.sub_title)
        elif self.title:
            parts.append(self.title)
        if self.markets:
            parts.append("markets=" + ",".join(self.markets))
        return " | ".join(parts)


@dataclass
class OddsSide:
    """One Odds API event. commence_utc here is the AUTHORITATIVE kickoff."""
    odds_event_id: str
    league: str
    date_et: str
    lo: str
    hi: str
    commence_utc: dt.datetime
    home_id: str
    away_id: str
    home_raw: str
    away_raw: str

    @property
    def uid(self) -> str:
        return teams.game_uid(self.league, self.date_et, self.lo, self.hi)

    @property
    def raw(self) -> str:
        return (f"{self.odds_event_id} | {self.away_raw} @ {self.home_raw} | "
                f"{timeutil.iso_utc(self.commence_utc)}")


@dataclass
class Built:
    """A crosswalk row plus the metadata the doubleheader pass needs.

    db holds exactly CROSSWALK_COLS; the rest never reaches the warehouse.
    """
    db: dict
    league: str
    date_et: str
    lo: str
    hi: str
    sort_ts: dt.datetime | None   # ranking key for the §3.5 ordinal
    tiebreak: str


@dataclass
class Findings:
    """Things a human must look at. Printed, never silently corrected."""
    defects: list[str] = field(default_factory=list)
    home_away_disagree: list[str] = field(default_factory=list)
    ticker_order_unresolved: list[str] = field(default_factory=list)
    ordinals: list[str] = field(default_factory=list)


K_SQL = """
SELECT event_ticker, team_code, team_id, opponent_id, event_title,
       event_sub_title, ticker_date_et, close_time_utc, occurrence_utc,
       market_ticker
FROM kalshi_markets
WHERE league = ?
ORDER BY event_ticker, market_ticker
"""

O_SQL = """
SELECT odds_event_id, commence_utc, game_date_et, home_team_raw,
       away_team_raw, home_team_id, away_team_id
FROM odds_events
WHERE league = ?
ORDER BY odds_event_id
"""


def _codes_for(team_id: str, league: str, observed: set[str]) -> set[str]:
    """Ticker suffixes this team can wear: what we actually saw, else teams.csv.

    teams.csv carries a LIST because Kalshi used `LA` for the Rams in 2025 and
    `LAR` in 2026 inside the same series (§2). The observed suffix is preferred
    because it is what this very event used.
    """
    out = {c.upper() for c in observed if c}
    if out:
        return out
    try:
        return {c.upper() for c in teams.get(team_id, league).kalshi_codes}
    except teams.UnknownTeam:
        return set()


def ticker_home_away(event_ticker: str,
                     codes: dict[str, set[str]]) -> tuple[str, str] | None:
    """({AWAY}, {HOME}) off the event ticker -- the FALLBACK path only (§3.4).

    Verified in 81/81 live events that the pair segment is the concatenation of
    the two market-ticker suffixes in away-then-home order. It still cannot be
    split blind: `NOTB` is NO|TB or NOT|B with equal syntactic claim. So the two
    KNOWN codes are tested as a prefix + exact remainder, and the answer is
    accepted only when exactly one ordering of the two known teams reproduces
    the segment. Anything else returns None and is reported, not guessed.
    """
    if "-" not in event_ticker:
        return None
    tail = event_ticker.split("-", 1)[1]
    m = _TICKER_DATE_PREFIX.match(tail)
    if not m:
        return None
    pair = tail[m.end():].upper()
    if not pair:
        return None
    hits: set[tuple[str, str]] = set()
    for away in codes:
        for home in codes:
            if away == home:
                continue
            for ca in codes[away]:
                if ca and pair.startswith(ca) and pair[len(ca):] in codes[home]:
                    hits.add((away, home))
    return hits.pop() if len(hits) == 1 else None


def load_kalshi(con, league: str, found: Findings) -> dict[str, KalshiSide]:
    """kalshi_markets -> one KalshiSide per event, keyed by game_uid."""
    grouped: dict[str, dict] = {}
    for (ev, code, tid, oid, title, sub, tdate, close_ts, occ_ts,
         mkt) in con.execute(K_SQL, [league]).fetchall():
        g = grouped.setdefault(ev, {
            "codes": {}, "title": title, "sub": sub, "date": None,
            "close": None, "occ": None, "markets": [],
        })
        g["title"] = g["title"] or title
        g["sub"] = g["sub"] or sub
        if tid:
            g["codes"].setdefault(tid, set()).add((code or "").upper())
        # opponent_id completes the pair even when only one market has landed
        # yet (a collector can see one side of an event before the other).
        if oid:
            g["codes"].setdefault(oid, set())
        g["date"] = g["date"] or _date_str(tdate)
        for k, v in (("close", close_ts), ("occ", occ_ts)):
            v = _from_db(v)
            if v is not None and (g[k] is None or v < g[k]):
                g[k] = v
        if mkt:
            g["markets"].append(mkt)

    out: dict[str, KalshiSide] = {}
    for ev, g in sorted(grouped.items()):
        # The event ticker's date prefix is the same fact as ticker_date_et and
        # survives a NULL column, so it is the fallback.
        date_et = g["date"] or timeutil.ticker_date_to_et_date(ev)
        ids = sorted(t for t in g["codes"] if t)
        if date_et is None or len(ids) != 2:
            found.defects.append(
                f"kalshi {ev}: date={date_et!r} teams={ids} -- cannot form a "
                f"game_uid; kalshi_markets rows are incomplete "
                f"(sub_title={g['sub']!r}) [league={league}]")
            continue
        lo, hi = ids
        codes = {t: _codes_for(t, league, g["codes"][t]) for t in ids}
        # §2: Kalshi's own timestamps sit AFTER the game -- occurrence_datetime
        # was observed equal to expected_expiration_time (3h past kickoff) and,
        # on settled markets, 10s past close_time. So this is a coarse anchor
        # for the +-72h sanity check ONLY; it is never stored as commence_utc.
        anchor = g["close"] or g["occ"]
        proxy = anchor is None
        if proxy:
            # No timestamp at all (archived events carry no markets). Noon ET on
            # the ticker date keeps the tier-2 test total and centred.
            anchor = dt.datetime.fromisoformat(f"{date_et}T12:00:00").replace(
                tzinfo=timeutil.ET).astimezone(UTC)
        side = KalshiSide(
            event_ticker=ev, league=league, date_et=date_et, lo=lo, hi=hi,
            codes=codes, anchor_utc=anchor, anchor_is_proxy=proxy,
            title=g["title"], sub_title=g["sub"],
            markets=tuple(sorted(g["markets"])),
        )
        order = ticker_home_away(ev, codes)
        if order:
            side.away_id, side.home_id = order
        else:
            found.ticker_order_unresolved.append(
                f"{ev}: codes={ {t: sorted(c) for t, c in codes.items()} }")
        uid = side.uid
        if uid in out:
            # Two Kalshi events, same pair, same ET date. Real doubleheader or a
            # duplicated listing -- either way not something to overwrite.
            found.defects.append(
                f"kalshi {ev} and {out[uid].event_ticker} both map to {uid} "
                f"[league={league}]")
        out[uid] = side
    return out


def load_odds(con, league: str, found: Findings) -> dict[str, OddsSide]:
    """odds_events -> one OddsSide per event, keyed by game_uid."""
    out: dict[str, OddsSide] = {}
    for (oid, commence, gdate, home_raw, away_raw, home_id,
         away_id) in con.execute(O_SQL, [league]).fetchall():
        commence = _from_db(commence)
        # team_id is normally resolved by the odds loader; re-resolving from the
        # raw name here means an un-normalised row still reaches the crosswalk
        # instead of vanishing, and the failing string is reported verbatim.
        pair: list[str] = []
        for role, tid, raw in (("home", home_id, home_raw),
                               ("away", away_id, away_raw)):
            if tid:
                pair.append(tid)
                continue
            try:
                pair.append(teams.from_name(raw or "", league))
            except (teams.UnknownTeam, teams.AmbiguousTeam) as exc:
                found.defects.append(
                    f"odds {oid}: {role}_team_raw={raw!r} unresolved -- {exc} "
                    f"[league={league}]")
                pair.append("")
        home, away = pair
        date_et = _date_str(gdate) or (
            timeutil.game_date_et(commence) if commence else None)
        if not home or not away or home == away or commence is None or not date_et:
            found.defects.append(
                f"odds {oid}: home={home_raw!r}->{home!r} away={away_raw!r}->"
                f"{away!r} commence={commence!r} date={date_et!r} -- cannot "
                f"form a game_uid [league={league}]")
            continue
        lo, hi = sorted([home, away])
        side = OddsSide(odds_event_id=oid, league=league, date_et=date_et,
                        lo=lo, hi=hi, commence_utc=commence, home_id=home,
                        away_id=away, home_raw=home_raw or "",
                        away_raw=away_raw or "")
        uid = side.uid
        if uid in out:
            found.defects.append(
                f"odds {oid} and {out[uid].odds_event_id} both map to {uid} "
                f"[league={league}]")
        out[uid] = side
    return out


# --------------------------------------------------------------------------
# §3.4 Row construction
# --------------------------------------------------------------------------
def _row(*, league: str, date_et: str, lo: str, hi: str, tier: int,
         now: dt.datetime, commence=None, home=None, away=None,
         kalshi_event=None, odds_event=None, delta=None, side=None,
         raw_kalshi=None, raw_odds=None, game_no=None) -> dict:
    return {
        "game_uid": teams.game_uid(league, date_et, lo, hi, game_no=game_no),
        "league": league,
        "game_date_et": date_et,
        "commence_utc": _to_db(commence),
        "team_lo": lo,
        "team_hi": hi,
        "home_team_id": home,
        "away_team_id": away,
        # No source in the pipeline marks neutral sites yet; the column exists
        # so §4 can populate it without a migration. Never guessed from a title.
        "is_neutral_site": False,
        "kalshi_event_ticker": kalshi_event,
        "odds_event_id": odds_event,
        "match_tier": tier,
        "date_delta_days": delta,
        "unmatched_side": side,
        "raw_kalshi": raw_kalshi,
        "raw_odds": raw_odds,
        "matched_at_utc": _to_db(now),
    }


def _matched(k: KalshiSide, o: OddsSide, tier: int, delta: int,
             now: dt.datetime, found: Findings) -> Built:
    """A row with both sides present.

    Home/away comes from the odds side, always: it is the only source that
    states it explicitly. Kalshi's ticker order is used purely as a cross-check
    here, and a disagreement is REPORTED, not repaired -- silently preferring
    one source would hide a genuine identity bug (§3.4).
    """
    if k.home_id and k.away_id and (k.home_id, k.away_id) != (o.home_id, o.away_id):
        found.home_away_disagree.append(
            f"{o.uid}: kalshi {k.event_ticker} says {k.away_id}@{k.home_id}, "
            f"odds {o.odds_event_id} says {o.away_id}@{o.home_id} "
            f"(odds kept)")
    # The odds date wins the key: commence_time is the authoritative kickoff
    # (§2), so a shifted match is filed under the date the game actually had.
    return Built(
        db=_row(league=o.league, date_et=o.date_et, lo=o.lo, hi=o.hi, tier=tier,
                now=now, commence=o.commence_utc, home=o.home_id,
                away=o.away_id, kalshi_event=k.event_ticker,
                odds_event=o.odds_event_id, delta=delta),
        league=o.league, date_et=o.date_et, lo=o.lo, hi=o.hi,
        sort_ts=o.commence_utc, tiebreak=o.odds_event_id)


def _orphan_kalshi(k: KalshiSide, tier: int, now: dt.datetime,
                   counterpart: str | None) -> Built:
    return Built(
        db=_row(league=k.league, date_et=k.date_et, lo=k.lo, hi=k.hi, tier=tier,
                now=now, commence=None, home=k.home_id, away=k.away_id,
                kalshi_event=k.event_ticker, side="kalshi",
                raw_kalshi=k.raw, raw_odds=counterpart),
        league=k.league, date_et=k.date_et, lo=k.lo, hi=k.hi,
        sort_ts=k.anchor_utc, tiebreak=k.event_ticker)


def _orphan_odds(o: OddsSide, tier: int, now: dt.datetime,
                 counterpart: str | None) -> Built:
    return Built(
        db=_row(league=o.league, date_et=o.date_et, lo=o.lo, hi=o.hi, tier=tier,
                now=now, commence=o.commence_utc, home=o.home_id,
                away=o.away_id, odds_event=o.odds_event_id, side="odds",
                raw_odds=o.raw, raw_kalshi=counterpart),
        league=o.league, date_et=o.date_et, lo=o.lo, hi=o.hi,
        sort_ts=o.commence_utc, tiebreak=o.odds_event_id)


def match_league(con, league: str, now: dt.datetime,
                 found: Findings) -> list[Built]:
    """Run the four tiers for one league. Every input produces a row."""
    kal = load_kalshi(con, league, found)
    odd = load_odds(con, league, found)
    rows: list[Built] = []

    # -- tier 1: identical game_uid ----------------------------------------
    for uid in sorted(set(kal) & set(odd)):
        rows.append(_matched(kal[uid], odd[uid], TIER_EXACT, 0, now, found))
    left_k = {u: k for u, k in kal.items() if u not in odd}
    left_o = {u: o for u, o in odd.items() if u not in kal}

    # -- tier 2: same pair, inside BOTH windows -----------------------------
    by_pair_k: dict[tuple[str, str], list[KalshiSide]] = {}
    by_pair_o: dict[tuple[str, str], list[OddsSide]] = {}
    for k in left_k.values():
        by_pair_k.setdefault((k.lo, k.hi), []).append(k)
    for o in left_o.values():
        by_pair_o.setdefault((o.lo, o.hi), []).append(o)

    cands = []
    for pair, ks in by_pair_k.items():
        for k in ks:
            for o in by_pair_o.get(pair, ()):
                delta = (_parse_date(k.date_et) - _parse_date(o.date_et)).days
                if abs(delta) > MAX_DATE_DELTA_DAYS:
                    continue
                gap_h = abs((k.anchor_utc - o.commence_utc).total_seconds()) / 3600.0
                if gap_h > MAX_COMMENCE_DELTA_HOURS:
                    continue
                # Sorted so the closest candidate claims each side first; the
                # ticker/id tail makes the greedy pass deterministic.
                cands.append((abs(delta), gap_h, k.event_ticker,
                              o.odds_event_id, k, o, delta))
    cands.sort(key=lambda c: c[:4])
    used_k: set[str] = set()
    used_o: set[str] = set()
    for _, _, kt, ot, k, o, delta in cands:
        if kt in used_k or ot in used_o:
            continue
        used_k.add(kt)
        used_o.add(ot)
        rows.append(_matched(k, o, TIER_SHIFTED, delta, now, found))

    # -- tiers 3 and 4: everything that is left ----------------------------
    # A pair that exists on the other side but could not clear the window is
    # ambiguous (3); a pair the other side has never heard of is unmatched (4).
    # unmatched_side names the source that OWNS the orphan row, which is what
    # the §6.3 review queue filters on.
    for k in sorted(left_k.values(), key=lambda x: x.event_ticker):
        if k.event_ticker in used_k:
            continue
        near = [o.raw for o in by_pair_o.get((k.lo, k.hi), ())]
        tier = TIER_AMBIGUOUS if near else TIER_UNMATCHED
        rows.append(_orphan_kalshi(k, tier, now, " ;; ".join(near[:3]) or None))
    for o in sorted(left_o.values(), key=lambda x: x.odds_event_id):
        if o.odds_event_id in used_o:
            continue
        near = [k.raw for k in by_pair_k.get((o.lo, o.hi), ())]
        tier = TIER_AMBIGUOUS if near else TIER_UNMATCHED
        rows.append(_orphan_odds(o, tier, now, " ;; ".join(near[:3]) or None))
    return rows


# --------------------------------------------------------------------------
# §3.5 Doubleheaders
# --------------------------------------------------------------------------
def enforce_unique(rows: list[Built], allow: bool, found: Findings) -> None:
    """Assert game_uid uniqueness; on collision, fail loud or ordinalise.

    game_uid is the PRIMARY KEY of game_crosswalk, so a collision that reached
    db.upsert() would merge two real games into one row and delete a game from
    the sample without a single error message. An explicit raise (not `assert`,
    which vanishes under python -O) is the only acceptable default.

    --allow-doubleheaders instead ranks the colliding games by commence_time
    within the (league, date, pair) key and appends teams.game_uid's game_no
    ordinal. Only colliding keys are ordinalised: a game with no twin keeps its
    plain uid, so enabling the flag for MLB does not rewrite every existing key
    and invalidate every downstream join.
    """
    groups: dict[tuple[str, str, str, str], list[Built]] = {}
    for b in rows:
        groups.setdefault((b.league, b.date_et, b.lo, b.hi), []).append(b)
    collisions = {k: v for k, v in groups.items() if len(v) > 1}
    if not collisions:
        return
    if not allow:
        detail = "\n".join(
            f"  {teams.game_uid(*k)}\n" + "\n".join(
                f"    kalshi={b.db['kalshi_event_ticker']!r} "
                f"odds={b.db['odds_event_id']!r} tier={b.db['match_tier']} "
                f"commence={b.db['commence_utc']}" for b in v)
            for k, v in sorted(collisions.items()))
        raise DoubleheaderCollision(
            f"{len(collisions)} game_uid collision(s) -- two games would be "
            f"collapsed into one primary key (§3.5):\n{detail}\n"
            f"Re-run with --allow-doubleheaders to assign game-number ordinals, "
            f"but only after confirming these really are two games and not one "
            f"game listed twice.")
    for key, members in sorted(collisions.items()):
        # NULL commence sorts last: an unmatched Kalshi orphan has no
        # authoritative kickoff, so it cannot claim game 1 over a real one.
        members.sort(key=lambda b: (b.sort_ts is None,
                                    b.sort_ts or _FAR_FUTURE, b.tiebreak))
        for n, b in enumerate(members, start=1):
            b.db["game_uid"] = teams.game_uid(b.league, b.date_et, b.lo, b.hi,
                                              game_no=n)
            found.ordinals.append(
                f"{b.db['game_uid']} <- kalshi={b.db['kalshi_event_ticker']} "
                f"odds={b.db['odds_event_id']} commence={b.db['commence_utc']}")


# --------------------------------------------------------------------------
# §6.3 Reporting -- the review queue is only useful if it is legible
# --------------------------------------------------------------------------
def report(rows: list[Built], found: Findings) -> dict[int, int]:
    hist = {t: 0 for t in TIER_NAME}
    for b in rows:
        hist[b.db["match_tier"]] = hist.get(b.db["match_tier"], 0) + 1
    total = len(rows)
    print("\n== tier histogram ==")
    for t in sorted(TIER_NAME):
        pct = (100.0 * hist[t] / total) if total else 0.0
        print(f"  tier {t} {TIER_NAME[t]:<16} {hist[t]:>6}  {pct:5.1f}%")
    print(f"  {'total':<23} {total:>6}")

    review = [b for b in rows if b.db["match_tier"] >= TIER_AMBIGUOUS]
    print(f"\n== review queue: tier 3 + 4 ({len(review)} rows) ==")
    if not review:
        print("  (empty -- every event matched)")
    for b in sorted(review, key=lambda x: (x.db["match_tier"],
                                           x.db["game_date_et"],
                                           x.db["game_uid"])):
        d = b.db
        print(f"  [{d['match_tier']} {TIER_NAME[d['match_tier']]:<15}] "
              f"{d['game_uid']}  side={d['unmatched_side']}")
        if d["raw_kalshi"]:
            print(f"        kalshi: {d['raw_kalshi']}")
        if d["raw_odds"]:
            print(f"        odds  : {d['raw_odds']}")

    if found.home_away_disagree:
        print(f"\n== home/away DISAGREEMENT ({len(found.home_away_disagree)}) "
              f"-- a finding, not a fixup ==")
        for line in found.home_away_disagree:
            print(f"  {line}")
    if found.ticker_order_unresolved:
        print(f"\n== kalshi ticker order unresolved "
              f"({len(found.ticker_order_unresolved)}) -- home/away left NULL "
              f"where the odds side is missing ==")
        for line in found.ticker_order_unresolved:
            print(f"  {line}")
    if found.ordinals:
        print(f"\n== §3.5 doubleheader ordinals assigned "
              f"({len(found.ordinals)}) ==")
        for line in found.ordinals:
            print(f"  {line}")
    if found.defects:
        print(f"\n== DEFECTS ({len(found.defects)}) -- rows that could not "
              f"form a game_uid at all ==")
        for line in found.defects:
            print(f"  {line}")
    return hist


ASSERT_SQL = ("INSERT INTO build_assertions (built_at_utc, stage, assertion, "
              "passed, n_violations, detail) VALUES (?, ?, ?, ?, ?, ?)")


def write_assertions(con, now: dt.datetime, hist: dict[int, int],
                     found: Findings) -> None:
    """Leave evidence behind, so a bad build is visible without the traceback.

    build_assertions has no primary key: it is an append-only log, one batch per
    build, distinguished by stage='crosswalk'.
    """
    queue = hist.get(TIER_AMBIGUOUS, 0) + hist.get(TIER_UNMATCHED, 0)
    checks = [
        # Reaching this function at all means enforce_unique() passed -- it
        # raises otherwise -- so the interesting number is how many uids needed
        # a §3.5 ordinal to get there.
        ("game_uid_unique", True, len(found.ordinals),
         f"{len(found.ordinals)} doubleheader ordinal(s) assigned"),
        ("home_away_sources_agree", not found.home_away_disagree,
         len(found.home_away_disagree), "; ".join(found.home_away_disagree)[:500]),
        ("no_unformable_rows", not found.defects, len(found.defects),
         "; ".join(found.defects)[:500]),
        ("review_queue_empty", queue == 0, queue,
         f"tier3={hist.get(TIER_AMBIGUOUS, 0)} "
         f"tier4={hist.get(TIER_UNMATCHED, 0)}"),
    ]
    con.executemany(ASSERT_SQL, [
        [_to_db(now), "crosswalk", name, bool(ok), int(n), detail or ""]
        for name, ok, n, detail in checks])


# --------------------------------------------------------------------------
# CLI
# --------------------------------------------------------------------------
def parse_args(argv=None) -> argparse.Namespace:
    ap = argparse.ArgumentParser(
        prog="build_crosswalk",
        description=("Match Kalshi events to sportsbook events and load "
                     "game_crosswalk (§3). Nothing is discarded: unmatched "
                     "events land as tier 3/4 review rows carrying the strings "
                     "that failed."),
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=(f"tier 2 window (not to be widened): |date delta| <= "
                f"{MAX_DATE_DELTA_DAYS}d AND timestamps within "
                f"{MAX_COMMENCE_DELTA_HOURS}h."))
    ap.add_argument(
        "--league", default="active",
        choices=(*sorted(LEAGUES), "active", "all"),
        help=("league to build; 'active' = config.ACTIVE_LEAGUES "
              f"({', '.join(ACTIVE_LEAGUES)}), 'all' = every league in "
              "config.LEAGUES (default: active)"))
    ap.add_argument(
        "--rebuild", action="store_true",
        help=("DELETE the selected leagues' existing game_crosswalk rows before "
              "loading, so rows whose source events disappeared do not linger. "
              "Without it the load is a pure upsert and stale rows survive."))
    ap.add_argument(
        "--allow-doubleheaders", action="store_true",
        help=("on a game_uid collision, assign the §3.5 game-number ordinal "
              "(rank by commence_time within the date) instead of failing. "
              "OFF by default: for NFL/NBA/NHL a collision means bad data, not "
              "two games, and silently collapsing them would delete a game."))
    ap.add_argument(
        "--dry-run", action="store_true",
        help="match and print the full report, but write nothing to the warehouse")
    ap.add_argument(
        "--db", default=None, metavar="PATH",
        help=(f"warehouse path override for tests/fixtures "
              f"(default: {WAREHOUSE})"))
    return ap.parse_args(argv)


def main(argv=None) -> int:
    args = parse_args(argv)
    leagues = (list(ACTIVE_LEAGUES) if args.league == "active"
               else sorted(LEAGUES) if args.league == "all" else [args.league])

    with runlog.run("build_crosswalk") as stats:
        now = timeutil.now_utc()
        found = Findings()
        rows: list[Built] = []
        # Opened read-write even for --dry-run: db.connect() applies schema.sql,
        # which is what guarantees the input tables exist on a fresh warehouse.
        with db.session(args.db) as con:
            for lg in leagues:
                got = match_league(con, lg, now, found)
                print(f"{lg}: {len(got)} crosswalk rows from "
                      f"{sum(1 for b in got if b.db['kalshi_event_ticker'])} "
                      f"kalshi / "
                      f"{sum(1 for b in got if b.db['odds_event_id'])} odds "
                      f"references")
                rows.extend(got)

            # §3.5 runs over the whole result set, because a tier-2 shift can
            # move a game onto a date that already has one.
            enforce_unique(rows, args.allow_doubleheaders, found)
            hist = report(rows, found)

            if args.dry_run:
                print(f"\nDRY RUN: {len(rows)} rows NOT written to "
                      f"{args.db or WAREHOUSE}")
            else:
                if args.rebuild:
                    n = 0
                    for lg in leagues:
                        n += len(con.execute(
                            "DELETE FROM game_crosswalk WHERE league = ? "
                            "RETURNING 1", [lg]).fetchall())
                    print(f"\n--rebuild: deleted {n} existing row(s) for "
                          f"{', '.join(leagues)}")
                db.upsert(con, "game_crosswalk", [b.db for b in rows],
                          key=("game_uid",))
                write_assertions(con, now, hist, found)
                print(f"\nwrote {len(rows)} row(s) to game_crosswalk in "
                      f"{args.db or WAREHOUSE}")

        stats.records = len(rows)
        stats.note = " ".join(f"tier{t}={hist.get(t, 0)}" for t in sorted(TIER_NAME))

        # Raised AFTER the write on purpose: the good rows and the review queue
        # are worth having, and the non-zero exit is what makes the scheduler
        # report that the input was incomplete (§0.5).
        # ...but only for a league we CLAIM to have a crosswalk for. A league
        # with no teams.csv rows at all (NCAAF: 297 Kalshi codes including FCS)
        # is a known gap, not a regression, and its rows are exactly what the
        # tier-4 review queue exists to surface (§3.4). Failing on it would
        # block the NFL rows in the same build and turn a scheduled job red
        # every night for a reason nobody is going to act on tonight.
        crosswalked = {t.league for t in teams.load_teams()}
        pending = sorted(lg for lg in leagues if lg not in crosswalked)
        blocking = [d for d in found.defects
                    if not any(f"league={lg}" in d for lg in pending)]
        if pending:
            known = len(found.defects) - len(blocking)
            print(f"\nNOTE: {known} unformable row(s) belong to league(s) with "
                  f"no crosswalk yet ({', '.join(pending)}). They are in the "
                  f"tier-4 review queue, not lost -- raw is immutable, so "
                  f"re-run this build after extending teams.csv (§0.1).")
        if blocking:
            raise CrosswalkError(
                f"{len(blocking)} row(s) could not form a game_uid; see the "
                f"DEFECTS block above. Fix teams.csv or the upstream normalizer.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
