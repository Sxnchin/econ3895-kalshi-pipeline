"""Build `paired_closing`: two rows per matched game per closing offset (§5).

THIS TABLE IS THE PAPER. Everything upstream exists to make these rows
defensible, so this module is written to be read by a referee, not just run.

What it does
------------
For every game in `game_crosswalk` at match tier 1 or 2, and every offset in
config.SENSITIVITY_OFFSETS_MIN, emit exactly TWO rows -- one per team -- pairing

    Kalshi's yes-price for that team   <->   the sportsbook's price for that team

both taken by the SAME closing rule (§4): *the last quote observed at or before
commence_utc - offset*. The actual observation timestamp and the lag behind the
cutoff are stored on both sides (`kalshi_close_ts` / `kalshi_lag_min`,
`book_close_ts` / `book_lag_min`), because a comparison of two prices is only
honest if the reader can see how far apart in time they were taken. A referee
who suspects the Kalshi side is systematically staler than the book side can
test that directly from this table instead of taking it on trust.

Three design commitments worth stating up front
-----------------------------------------------
1. ONE RULE, ONE IMPLEMENTATION. The closing quote for both sources is selected
   by the same DuckDB ASOF JOIN shape (see _KALSHI_CLOSE_SQL / _BOOK_CLOSE_SQL).
   They are deliberately near-identical text: if the rule ever changes for one
   side, the diff makes it obvious that it did not change for the other.

2. A MISSING QUOTE IS DATA, NOT AN ERROR (§6.2). If Kalshi never quoted a team,
   or no book did, the row is still emitted with NULLs on that side and the miss
   is recorded with a reason. Dropping it would silently condition the sample on
   coverage, and coverage is not random -- it correlates with obscure games,
   which is exactly the longshot end of the distribution this paper measures.

3. A DISAGREEMENT IS RECORDED, NEVER OVERWRITTEN (§5). `outcome_win` comes from
   Kalshi's own settlement. The independent scores feed is used only to set
   `settlement_agrees`. If they conflict, both facts survive in the table and
   the build reports the count; it does not "fix" one from the other, and it
   does not fail the build over it.

De-vig: `book_implied_devig` and `consensus_devig` are MULTIPLICATIVE, as the
schema comment specifies ("Shin left to R"). normalize/devig.py implements
additive, power and Shin as well, so the robustness column can be produced from
this table without re-collecting anything -- but this builder does not expose a
method flag, because a flag would let two runs write different numbers into the
same column name and nobody would know which one the paper used.

Ties: `outcome_win` is 1.0 / 0.0 / **0.5** and never a boolean. NFL ties settle
`result: "scalar"` at $0.50 a side (verified live: KXNFLGAME-26AUG13INDNE). The
"sums to 1 per game" assertion below therefore has to be arithmetic, not
logical -- 0.5 + 0.5 = 1 is a PASS.

Usage
-----
    python -m normalize.build_paired --help
    python -m normalize.build_paired --dry-run
    python -m normalize.build_paired --rebuild --export-parquet export/
    python normalize/build_paired.py --offset 5 --offset 60 --league nfl

Exit codes: 0 all assertions passed; non-zero if any hard assertion failed or
anything raised. Every assertion result, pass or fail, is written to
`build_assertions` first, so a failing build leaves evidence behind (§5).
"""
from __future__ import annotations

import argparse
import datetime as dt
import statistics
import sys
from dataclasses import dataclass, field
from decimal import Decimal
from pathlib import Path
from typing import Any, Iterable, Sequence

# Direct-path execution (`python normalize/build_paired.py`) puts normalize/ on
# sys.path but not the repo root, so `pipeline` would not import. Running as
# `python -m normalize.build_paired` sets __package__ and skips this.
if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from normalize.devig import DevigResult, multiplicative  # noqa: E402
from pipeline import config, db, runlog  # noqa: E402
from pipeline.timeutil import (closing_cutoff, game_date_et,  # noqa: E402
                               iso_utc, now_utc, require_aware)

COLLECTOR = "build_paired"

# §5 The sample is matched games only: tier 1 (exact) and tier 2 (date-shifted
# postponement). Tier 3 is ambiguous and tier 4 is unmatched -- both are
# crosswalk work items (§6.3), not observations, and neither belongs in a
# regression. Fixed here rather than exposed as a flag: the sample definition is
# a paper decision, not a runtime convenience.
MATCH_TIERS = (1, 2)

# Natural key of the deliverable, straight out of schema.sql. Re-running the
# build over the same warehouse must not duplicate a row (§0.4).
PAIRED_KEY = ("game_uid", "team_id", "closing_offset_min")

# book_key written when no book in config.PRIMARY_BOOK_PREFERENCE quoted the
# game, and the consensus median stands in as the comparison price. It is a
# sentinel in a VARCHAR column of real book keys, so it is deliberately a word
# no book uses, and it is checked for, not guessed at, downstream.
CONSENSUS_BOOK_KEY = "consensus"

# A book's quote competes for the closing line only if it was observed within
# this many minutes of the cutoff. Sixty is generous next to the 4-7 minute
# median lag the collectors achieve, and tight next to the multi-day staleness
# it exists to exclude.
MAX_BOOK_STALENESS_MIN = 60

# Tolerance for the "sums to exactly 1" assertions. The de-vig re-normalises to
# machine precision, so anything above this is a real defect, not float noise.
SUM_TOL = 1e-9

# How many offending keys to name in a build_assertions.detail string. Enough to
# start debugging from the table alone; not so many that the column becomes a
# dump file.
_DETAIL_EXAMPLES = 8


# --------------------------------------------------------------------------
# Type coercion at the DuckDB boundary
# --------------------------------------------------------------------------
# schema.sql declares TIMESTAMP, not TIMESTAMPTZ, so DuckDB hands back NAIVE
# datetimes and the pipeline's convention (§0.3, rule: everything stored is UTC)
# is that their wall clock IS UTC. Both helpers below exist because that
# convention is only safe if it is applied at exactly one boundary.
#
# TRAP, verified on this machine: binding an AWARE datetime into a TIMESTAMP
# column makes DuckDB convert it to the session TimeZone
# (here America/Los_Angeles), so 2026-09-22T00:15Z lands as 2026-09-21 17:15.
# Every value bound below is therefore made naive-UTC first, never handed over
# aware.
def _aware(ts: dt.datetime | None) -> dt.datetime | None:
    """Naive-UTC (as stored) or already-aware -> aware UTC. None passes through."""
    if ts is None:
        return None
    if ts.tzinfo is None:
        return ts.replace(tzinfo=config.UTC)
    return ts.astimezone(config.UTC)


def _naive(ts: dt.datetime | None) -> dt.datetime | None:
    """Aware -> the naive UTC wall clock DuckDB's TIMESTAMP columns expect."""
    if ts is None:
        return None
    return require_aware(ts).astimezone(config.UTC).replace(tzinfo=None)


def _f(x: Any) -> float | None:
    """DECIMAL(9,4) comes back as decimal.Decimal; the arithmetic here is float."""
    if x is None:
        return None
    return float(x) if isinstance(x, (Decimal, int, float)) else float(x)


def _minutes(later: dt.datetime | None, earlier: dt.datetime | None) -> float | None:
    """Signed minutes between two aware instants. Positive == `earlier` is older."""
    if later is None or earlier is None:
        return None
    return (later - earlier).total_seconds() / 60.0


# --------------------------------------------------------------------------
# §4 Closing-quote selection -- ONE rule, two sources
# --------------------------------------------------------------------------
# ASOF JOIN is exactly the "last row at or before" semantic §4 defines, executed
# by the engine instead of by a hand-rolled sort in Python that would have to be
# re-verified every time someone touched it. Written twice, near-identically, on
# purpose: the symmetry is the guarantee.
#
# The book side carries book_key on the target so ASOF returns the latest quote
# PER BOOK rather than one row for the whole game; the Kalshi side needs no such
# fan-out because a team has exactly one market in a game.
# The Kalshi observation pool is the UNION of two sources, and it has to be:
#
#   kalshi_quotes  -- the 5-minute poller. Live only; if the collector was not
#                     running, the observation does not exist and never will.
#   kalshi_candles -- 1-minute bars carrying yes_bid/yes_ask, fetchable
#                     RETROACTIVELY back to the market's open instant.
#
# Reading only the poller threw away the entire recovery path. During the
# 2026-09-10 -> 09-13 outage no poller quote was written for any Week 1 game,
# yet the candles for exactly those games were still retrievable and were
# back-filled. Joining only kalshi_quotes would have reported those games as
# uncovered while the data sat in the warehouse.
#
# A candle's quote is true as of the END of its bar, so period_start + interval
# is the observation instant -- using period_start would date every candle-derived
# close one bar early and silently bias the closing price.
#
# The expiry trap: once a market settles the book empties and the final bars read
# yes_bid=0.00 / yes_ask=1.00. That is not a quote, it is an absence, and it
# would look like a 100%-wide spread. Excluded explicitly.
# Only the window that can matter is materialised: matched markets, and the day
# before each market's latest cutoff. Copying every poll and every one-minute bar
# for every market (8M+ rows by mid-October) ran this build out of memory. A
# quote older than a day before its cutoff could only ever produce a close the
# report's 60-minute quality gate rejects, so nothing usable is lost.
_KALSHI_OBS_WINDOW = "INTERVAL 1 DAY"

_KALSHI_OBS_SQL = f"""
CREATE OR REPLACE TEMP TABLE _kalshi_obs AS
WITH w AS (
  SELECT market_ticker,
         min(cutoff_utc) - {_KALSHI_OBS_WINDOW} AS lo,
         max(cutoff_utc) AS hi
  FROM _paired_targets
  WHERE market_ticker IS NOT NULL
  GROUP BY 1
)
SELECT q.market_ticker, q.observed_utc, q.yes_bid, q.yes_ask, q.last_price, q.status,
       'poll' AS src
FROM kalshi_quotes q JOIN w USING (market_ticker)
WHERE q.observed_utc BETWEEN w.lo AND w.hi
UNION ALL
SELECT c.market_ticker,
       c.period_start + INTERVAL 1 MINUTE * c.interval_min AS observed_utc,
       c.yes_bid_close, c.yes_ask_close, c.close_p, NULL AS status,
       'candle' AS src
FROM kalshi_candles c JOIN w USING (market_ticker)
WHERE c.period_start + INTERVAL 1 MINUTE * c.interval_min BETWEEN w.lo AND w.hi
  AND c.yes_bid_close IS NOT NULL
  AND c.yes_ask_close IS NOT NULL
  AND NOT (c.yes_bid_close = 0 AND c.yes_ask_close = 1)
"""

_KALSHI_CLOSE_SQL = """
SELECT t.game_uid, t.closing_offset_min, t.team_id, t.market_ticker,
       q.observed_utc, q.yes_bid, q.yes_ask, q.last_price, q.status, q.src
FROM _paired_targets t
ASOF JOIN _kalshi_obs q
       ON q.market_ticker = t.market_ticker
      AND q.observed_utc <= t.cutoff_utc
WHERE t.market_ticker IS NOT NULL
"""

_BOOK_CLOSE_SQL = """
SELECT t.game_uid, t.closing_offset_min, t.team_id, t.book_key,
       b.observed_utc, b.book_update_utc, b.american, b.implied_raw
FROM _paired_book_targets t
ASOF JOIN book_quotes b
       ON b.odds_event_id = t.odds_event_id
      AND b.team_id = t.team_id
      AND b.book_key = t.book_key
      AND b.observed_utc <= t.cutoff_utc
"""

# The book-side fan-out: every (event, team, book) that ever quoted, crossed with
# every target. Building it in SQL keeps the target list out of Python memory.
_BOOK_TARGETS_SQL = """
CREATE OR REPLACE TEMP TABLE _paired_book_targets AS
SELECT t.game_uid, t.closing_offset_min, t.team_id,
       t.odds_event_id, k.book_key, t.cutoff_utc
FROM _paired_targets t
JOIN (SELECT DISTINCT odds_event_id, team_id, book_key FROM book_quotes) k
  ON k.odds_event_id = t.odds_event_id
 AND k.team_id = t.team_id
WHERE t.odds_event_id IS NOT NULL
"""


# --------------------------------------------------------------------------
# Small records
# --------------------------------------------------------------------------
@dataclass
class Assertion:
    """One check, its verdict, and enough detail to act on it.

    `informational=True` marks a check that is REPORTED but never fails the
    build -- currently only the Kalshi-vs-scores settlement cross-check (§5,
    assertion d), where a disagreement is a finding to write up, not a reason to
    refuse to produce the table.
    """

    stage: str
    name: str
    passed: bool
    n_violations: int = 0
    detail: str = ""
    informational: bool = False

    @property
    def fatal(self) -> bool:
        return not self.passed and not self.informational


@dataclass
class Miss:
    """A coverage gap (§6.2). Emitted as a NULL side, never as a dropped row."""

    game_uid: str
    closing_offset_min: int
    team_id: str | None
    side: str          # 'kalshi' | 'book' | 'game'
    reason: str


@dataclass
class BuildOutput:
    rows: list[dict] = field(default_factory=list)
    misses: list[Miss] = field(default_factory=list)
    assertions: list[Assertion] = field(default_factory=list)
    n_games: int = 0
    n_offsets: int = 0
    disagreements: list[str] = field(default_factory=list)


# --------------------------------------------------------------------------
# Warehouse reads
# --------------------------------------------------------------------------
def _rows(con, sql: str, params: Sequence[Any] | None = None) -> list[dict]:
    cur = con.execute(sql, list(params)) if params else con.execute(sql)
    if cur.description is None:
        return []
    cols = [d[0] for d in cur.description]
    return [dict(zip(cols, r)) for r in cur.fetchall()]


def load_crosswalk(con, leagues: Sequence[str] | None) -> list[dict]:
    """Matched games only (§5). Ordered so a rebuild is byte-comparable."""
    sql = (f"SELECT * FROM game_crosswalk WHERE match_tier IN "
           f"({', '.join(str(t) for t in MATCH_TIERS)})")
    params: list[Any] = []
    if leagues:
        sql += f" AND league IN ({', '.join('?' for _ in leagues)})"
        params.extend(leagues)
    sql += " ORDER BY game_date_et, game_uid"
    return _rows(con, sql, params)


def load_markets(con, leagues: Sequence[str] | None) -> dict[tuple[str, str], dict]:
    """(event_ticker, team_id) -> market row.

    Keyed on team_id rather than on the ticker suffix because the suffix is a
    Kalshi code that changes between seasons (LA -> LAR, verified) while the
    canonical id does not (§2, teams.csv).
    """
    sql = "SELECT * FROM kalshi_markets WHERE team_id IS NOT NULL"
    params: list[Any] = []
    if leagues:
        sql += f" AND league IN ({', '.join('?' for _ in leagues)})"
        params.extend(leagues)
    out: dict[tuple[str, str], dict] = {}
    for m in _rows(con, sql, params):
        out[(m["event_ticker"], m["team_id"])] = m
    return out


def load_settlements(con) -> dict[str, dict]:
    return {s["market_ticker"]: s
            for s in _rows(con, "SELECT * FROM kalshi_settlements")}


def load_results(con, leagues: Sequence[str] | None) -> dict[tuple, list[dict]]:
    """(league, team_lo, team_hi) -> results, for the independent cross-check.

    Indexed by the unordered team pair rather than by game_uid so a tier-2
    date-shifted game still finds its score: the postponed date is precisely
    what makes the uid differ (§3.1). The date is then used to disambiguate.
    """
    sql = "SELECT * FROM game_results"
    params: list[Any] = []
    if leagues:
        sql += f" WHERE league IN ({', '.join('?' for _ in leagues)})"
        params.extend(leagues)
    out: dict[tuple, list[dict]] = {}
    for r in _rows(con, sql, params):
        lo, hi = sorted([r["home_team_id"], r["away_team_id"]])
        out.setdefault((r["league"], lo, hi), []).append(r)
    return out


def _pick_result(candidates: list[dict], game_date: dt.date | None) -> dict | None:
    """Nearest completed result to the crosswalk's game date.

    Preferring `completed` over proximity is deliberate: a doubleheader-free
    league that lists both a postponed shell and the played game should
    cross-check against the one with a score in it.
    """
    if not candidates:
        return None
    def rank(r: dict) -> tuple:
        d = r.get("game_date_et")
        delta = abs((d - game_date).days) if (d and game_date) else 999
        return (0 if r.get("completed") else 1, delta)
    return sorted(candidates, key=rank)[0]


# --------------------------------------------------------------------------
# Price construction
# --------------------------------------------------------------------------
def kalshi_close_price(yes_bid: float | None, yes_ask: float | None,
                       last_price: float | None) -> tuple[float | None, str]:
    """The Kalshi price this paper compares against the book. Returns (p, basis).

    The MID-QUOTE ((bid + ask) / 2) is used whenever a two-sided market exists,
    and `last_price` is the fallback. This is a research decision, so:

      * The mid is a *current* price. `last_price` is whenever someone last
        traded, which on a thin market can be hours stale and would import an
        unmeasurable amount of staleness into the very quantity §4 is trying to
        time precisely. The mid is contemporaneous with `observed_utc` by
        construction.
      * The mid is the standard no-arbitrage midpoint used against a de-vigged
        book price, which is also a midpoint of sorts -- comparing a de-vigged
        book number to a Kalshi *trade* price would compare two different kinds
        of object.

    The full spread survives in `kalshi_spread`, so an analyst who distrusts the
    mid on a wide market can filter on it; nothing is thrown away here. Note
    that a settled or halted market can quote 0.0000/1.0000 -- a mid of 0.50
    carrying a spread of 1.00, i.e. no information at all. That is why the
    spread is stored next to the price rather than being discarded after use.
    """
    if yes_bid is not None and yes_ask is not None and yes_ask >= yes_bid:
        return (yes_bid + yes_ask) / 2.0, "mid"
    if last_price is not None:
        return last_price, "last"
    if yes_bid is not None:
        return yes_bid, "bid_only"
    if yes_ask is not None:
        return yes_ask, "ask_only"
    return None, "none"


def _devig_book(per_team: dict[str, float]) -> tuple[dict[str, float], float]:
    """Multiplicative de-vig of one book's two-sided quote for one game.

    Order is pinned by sorted team id so the mapping back from devig.py's
    positional tuple cannot drift.
    """
    teams = sorted(per_team)
    res: DevigResult = multiplicative([per_team[t] for t in teams])
    return dict(zip(teams, res.probabilities)), res.overround


def _consensus(devigged: dict[str, dict[str, float]],
               teams: Sequence[str]) -> dict[str, float]:
    """Median de-vigged probability per team across books, re-normalised.

    For a two-outcome market the re-normalisation is a formality: each book's
    pair sums to 1, so p_B = 1 - p_A exactly and the median is order-reversing,
    giving median(p_B) = 1 - median(p_A). It is applied anyway because (a) it
    makes the "de-vigged set sums to 1" assertion exact rather than
    exact-up-to-float, and (b) it is the correct thing for a three-outcome sport
    where the identity genuinely fails.
    """
    med = {t: statistics.median([d[t] for d in devigged.values()]) for t in teams}
    total = sum(med.values())
    if total <= 0:
        return {}
    return {t: v / total for t, v in med.items()}


# --------------------------------------------------------------------------
# The build
# --------------------------------------------------------------------------
def build(con, offsets: Sequence[int], leagues: Sequence[str] | None,
          built_at: dt.datetime) -> BuildOutput:
    """Assemble every paired_closing row in memory, then assert over them.

    Assertions run against the in-memory rows rather than against the table so
    that --dry-run checks exactly the same objects a real run would write. A
    dry run that could not fail would be worth nothing.
    """
    out = BuildOutput(n_offsets=len(offsets))
    xw = load_crosswalk(con, leagues)
    out.n_games = len(xw)
    markets = load_markets(con, leagues)
    settlements = load_settlements(con)
    results = load_results(con, leagues)

    # ---- assertion (e): the crosswalk must not claim a game twice ----------
    # game_uid is the crosswalk's PRIMARY KEY, so this can only fire if the
    # table was loaded around the constraint (a parquet restore, a bulk COPY).
    # Cheap insurance on the join key that every row below is built from: a
    # duplicate here would silently double every game in the regression.
    seen: dict[str, int] = {}
    for r in xw:
        seen[r["game_uid"]] = seen.get(r["game_uid"], 0) + 1
    dup = sorted(k for k, v in seen.items() if v > 1)
    out.assertions.append(Assertion(
        stage="game_crosswalk", name="e_crosswalk_game_uid_unique",
        passed=not dup, n_violations=len(dup),
        detail=_examples("duplicate game_uid", dup) if dup
        else f"{len(xw)} crosswalk rows at tiers {MATCH_TIERS}, all distinct"))

    # ---- targets: one per (game, offset, team) ----------------------------
    targets: list[list[Any]] = []
    games: list[dict] = []          # crosswalk rows that survived to be built
    for g in xw:
        commence = _aware(g.get("commence_utc"))
        if commence is None:
            # Without a kickoff there is no cutoff, so there is no closing price
            # to define. Recorded as a game-level miss (§6.2) rather than
            # crashing: it is a crosswalk gap to fix, and the other games in the
            # sample are still buildable.
            out.misses.append(Miss(g["game_uid"], -1, None, "game",
                                   "no_commence_utc"))
            continue
        g["_commence"] = commence
        games.append(g)
        for off in offsets:
            cutoff = _naive(closing_cutoff(commence, off))
            for team in (g["team_lo"], g["team_hi"]):
                mkt = markets.get((g.get("kalshi_event_ticker"), team))
                targets.append([g["game_uid"], off, team,
                                mkt["market_ticker"] if mkt else None,
                                g.get("odds_event_id"), cutoff])

    con.execute("""
        CREATE OR REPLACE TEMP TABLE _paired_targets (
            game_uid VARCHAR, closing_offset_min INTEGER, team_id VARCHAR,
            market_ticker VARCHAR, odds_event_id VARCHAR, cutoff_utc TIMESTAMP)
    """)
    if targets:
        con.executemany("INSERT INTO _paired_targets VALUES (?,?,?,?,?,?)",
                        targets)
    con.execute(_BOOK_TARGETS_SQL)
    con.execute(_KALSHI_OBS_SQL)

    # ---- §4 closing quotes, same rule both sides --------------------------
    k_close: dict[tuple, dict] = {}
    for r in _rows(con, _KALSHI_CLOSE_SQL):
        k_close[(r["game_uid"], r["closing_offset_min"], r["team_id"])] = r

    b_close: dict[tuple, dict[str, dict]] = {}
    for r in _rows(con, _BOOK_CLOSE_SQL):
        key = (r["game_uid"], r["closing_offset_min"])
        b_close.setdefault(key, {}).setdefault(r["book_key"], {})[r["team_id"]] = r

    # ---- rows ------------------------------------------------------------
    built_naive = _naive(built_at)
    for g in games:
        commence = g["_commence"]
        teams = (g["team_lo"], g["team_hi"])
        result = _pick_result(results.get((g["league"], *sorted(teams)), []),
                              g.get("game_date_et"))
        for off in offsets:
            cutoff = closing_cutoff(commence, off)
            book = _book_side(g, off, teams, b_close, out)
            for team in teams:
                opponent = teams[1] if team == teams[0] else teams[0]
                row = _row(g, off, team, opponent, commence, cutoff, built_naive)
                _fill_kalshi(row, g, off, team, cutoff, markets, k_close, out)
                _fill_book(row, book, team)
                _fill_outcome(row, team, result, settlements, out)
                out.rows.append(row)

    out.assertions.extend(_run_assertions(out.rows))
    return out


def _row(g: dict, off: int, team: str, opponent: str, commence: dt.datetime,
         cutoff: dt.datetime, built_naive: dt.datetime) -> dict:
    """A fully-populated row template: every paired_closing column, NULL by
    default. Built from a fixed key order so db.upsert() sees identical columns
    on every row, and so a column added to schema.sql shows up as a KeyError
    here rather than as a silently missing value."""
    return {
        "game_uid": g["game_uid"],
        "league": g["league"],
        "game_date_et": g["game_date_et"],
        "commence_utc": _naive(commence),
        "closing_offset_min": off,
        "team_id": team,
        "opponent_id": opponent,
        "is_home": (None if g.get("home_team_id") is None
                    else g["home_team_id"] == team),
        "is_neutral_site": bool(g.get("is_neutral_site")),
        "kalshi_ticker": None,
        "kalshi_close_price": None,
        "kalshi_close_ts": None,
        "kalshi_yes_bid": None,
        "kalshi_yes_ask": None,
        "kalshi_spread": None,
        "kalshi_lag_min": None,
        "kalshi_close_src": None,
        "book_key": None,
        "book_close_american": None,
        "book_close_ts": None,
        "book_implied_raw": None,
        "book_implied_devig": None,
        "book_overround": None,
        "book_lag_min": None,
        "n_books": 0,
        "consensus_devig": None,
        "outcome_win": None,
        "settled_at": None,
        "settlement_agrees": None,
        "match_tier": g["match_tier"],
        "built_at_utc": built_naive,
    }


def _fill_kalshi(row: dict, g: dict, off: int, team: str, cutoff: dt.datetime,
                 markets: dict, k_close: dict, out: BuildOutput) -> None:
    mkt = markets.get((g.get("kalshi_event_ticker"), team))
    if mkt is None:
        reason = ("no_kalshi_event" if not g.get("kalshi_event_ticker")
                  else "no_kalshi_market_for_team")
        out.misses.append(Miss(g["game_uid"], off, team, "kalshi", reason))
        return
    row["kalshi_ticker"] = mkt["market_ticker"]
    q = k_close.get((g["game_uid"], off, team))
    if q is None:
        # The market exists but nothing was captured before the cutoff -- the
        # collector started late, or the market listed after T-offset. A real
        # coverage fact, and one that biases toward obscure games if ignored.
        out.misses.append(Miss(g["game_uid"], off, team, "kalshi",
                               "no_kalshi_quote_before_cutoff"))
        return
    bid, ask = _f(q["yes_bid"]), _f(q["yes_ask"])
    price, _basis = kalshi_close_price(bid, ask, _f(q["last_price"]))
    observed = _aware(q["observed_utc"])
    row["kalshi_close_price"] = price
    row["kalshi_close_ts"] = _naive(observed)
    row["kalshi_yes_bid"] = bid
    row["kalshi_yes_ask"] = ask
    row["kalshi_spread"] = None if (bid is None or ask is None) else ask - bid
    row["kalshi_lag_min"] = _minutes(cutoff, observed)
    # Provenance: "poll" (live snapshot) or "candle" (retroactive bar).
    row["kalshi_close_src"] = q.get("src")


def _book_side(g: dict, off: int, teams: Sequence[str], b_close: dict,
               out: BuildOutput) -> dict:
    """Everything about the sportsbook side that is decided per GAME, not per
    team: which books quoted both sides, the de-vig of each, the consensus, and
    which single book is the comparison line.

    The primary book is chosen once for the game and applied to both rows. If it
    were chosen per team, a game where Pinnacle quoted only the favourite would
    end up with two rows priced by two different books, whose de-vigged
    probabilities would not sum to 1 -- and assertion (f) would be measuring the
    builder's inconsistency instead of the data's.
    """
    by_book = b_close.get((g["game_uid"], off), {})
    if not by_book:
        reason = ("no_odds_event" if not g.get("odds_event_id")
                  else "no_book_quote_before_cutoff")
        for team in teams:
            out.misses.append(Miss(g["game_uid"], off, team, "book", reason))
        return {}

    # Only two-sided books can be de-vigged: the vig is a property of the whole
    # market (see devig._validate). A one-sided capture is dropped from the
    # consensus and reported, not silently normalised against nothing.
    complete = {bk: q for bk, q in by_book.items()
                if all(t in q and q[t].get("implied_raw") is not None
                       for t in teams)}
    if not complete:
        for team in teams:
            out.misses.append(Miss(g["game_uid"], off, team, "book",
                                   "book_quotes_one_sided_only"))
        return {}

    # Freshness gate. A book that last quoted days before kickoff is not a
    # closing line, and must not be allowed to (a) win the primary slot just by
    # being preferred, or (b) sit in the consensus median beside books that
    # quoted minutes before the cutoff. Both happened: NYJ-TEN 2026-09-13 was
    # priced off betonlineag's quote from Sept 10 while DraftKings, FanDuel,
    # Caesars and three others had all quoted 4 minutes before the cutoff.
    # When NO book is fresh the full set is kept so the row still carries a
    # price, and book_lag_min reports the staleness honestly.
    cutoff = g["_commence"] - dt.timedelta(minutes=off)
    def _staleness(q):
        newest = max(_aware(q[t]["observed_utc"]) for t in teams)
        return (cutoff - newest).total_seconds() / 60.0
    fresh = {bk: q for bk, q in complete.items()
             if _staleness(q) <= MAX_BOOK_STALENESS_MIN}
    if fresh:
        complete = fresh

    devigged: dict[str, dict[str, float]] = {}
    overrounds: dict[str, float] = {}
    for bk, q in complete.items():
        p, v = _devig_book({t: float(q[t]["implied_raw"]) for t in teams})
        devigged[bk] = p
        overrounds[bk] = v

    consensus = _consensus(devigged, teams)

    # §4 primary comparison line, in preference order; the consensus median
    # stands in when none of the preferred books quoted this game.
    primary = next((b for b in config.PRIMARY_BOOK_PREFERENCE if b in complete),
                   None)
    return {
        "quotes": complete,
        "devigged": devigged,
        "overrounds": overrounds,
        "consensus": consensus,
        "n_books": len(complete),
        "primary": primary,
        "teams": tuple(teams),
    }


def _fill_book(row: dict, book: dict, team: str) -> None:
    if not book:
        return
    row["n_books"] = book["n_books"]
    row["consensus_devig"] = book["consensus"].get(team)
    primary = book["primary"]
    cutoff_ref = _aware(row["commence_utc"]) - dt.timedelta(
        minutes=row["closing_offset_min"])

    if primary is not None:
        q = book["quotes"][primary][team]
        observed = _aware(q["observed_utc"])
        row["book_key"] = primary
        row["book_close_american"] = q["american"]
        row["book_close_ts"] = _naive(observed)
        row["book_implied_raw"] = _f(q["implied_raw"])
        row["book_implied_devig"] = book["devigged"][primary][team]
        row["book_overround"] = book["overrounds"][primary]
        row["book_lag_min"] = _minutes(cutoff_ref, observed)
        return

    # Consensus fallback. `book_close_american` stays NULL on purpose: the
    # median of several books' de-vigged probabilities is not a price any book
    # posted, and writing a synthesised American number into a column of real
    # quotes would make a fabricated line indistinguishable from a captured one.
    # The comparable numbers -- implied_raw, overround -- are medians and are
    # labelled as such by book_key = 'consensus'.
    row["book_key"] = CONSENSUS_BOOK_KEY
    row["book_implied_devig"] = book["consensus"].get(team)
    row["book_implied_raw"] = statistics.median(
        [_f(q[team]["implied_raw"]) for q in book["quotes"].values()])
    row["book_overround"] = statistics.median(list(book["overrounds"].values()))
    # The consensus "closes" when its freshest input closed -- the same "last
    # observation at or before the cutoff" rule of §4, applied to the set.
    latest = max(_aware(q[team]["observed_utc"])
                 for q in book["quotes"].values())
    row["book_close_ts"] = _naive(latest)
    row["book_lag_min"] = _minutes(cutoff_ref, latest)


def _fill_outcome(row: dict, team: str, result: dict | None,
                  settlements: dict, out: BuildOutput) -> None:
    """outcome_win from Kalshi (§5); the scores feed only sets the agreement flag.

    Kalshi is the source of truth here because it is the source of the price:
    the payout that defines whether a 0.84 quote was right is Kalshi's own
    settlement. The independent feed is a *check* on that, and the two are kept
    in separate columns precisely so a disagreement can be counted and written
    up rather than resolved by fiat.
    """
    s = settlements.get(row["kalshi_ticker"]) if row["kalshi_ticker"] else None
    if s is not None:
        row["outcome_win"] = _f(s.get("outcome_win"))
        row["settled_at"] = s.get("settled_at_utc")

    independent = _independent_outcome(result, team)
    if row["outcome_win"] is not None and independent is not None:
        agrees = abs(row["outcome_win"] - independent) < 1e-9
        row["settlement_agrees"] = agrees
        if not agrees:
            out.disagreements.append(
                f"{row['game_uid']}/{team}@{row['closing_offset_min']}: "
                f"kalshi={row['outcome_win']} scores={independent}")


def _independent_outcome(result: dict | None, team: str) -> float | None:
    """1 / 0 / 0.5 from the scores feed, or None if it cannot say.

    An incomplete game yields None rather than 0: "did not win yet" and "lost"
    are different facts, and conflating them would manufacture a disagreement
    with Kalshi on every in-progress game.
    """
    if result is None or not result.get("completed"):
        return None
    if result.get("is_tie"):
        return 0.5
    w = result.get("winner_id")
    if w is None:
        return None
    return 1.0 if w == team else 0.0


# --------------------------------------------------------------------------
# §5 Assertions -- every one runs, every result is recorded
# --------------------------------------------------------------------------
def _examples(label: str, items: Iterable[Any]) -> str:
    items = list(items)
    head = ", ".join(str(i) for i in items[:_DETAIL_EXAMPLES])
    more = f" (+{len(items) - _DETAIL_EXAMPLES} more)" if len(items) > _DETAIL_EXAMPLES else ""
    return f"{label}: {head}{more}"[:1000]


def _run_assertions(rows: list[dict]) -> list[Assertion]:
    """Assertions (a)-(d), (f), (g) over the built rows. (e) runs on the
    crosswalk in build() because it is a property of the input, not the output."""
    out: list[Assertion] = []

    # (a) The closing quote must not postdate its own cutoff, on BOTH sides.
    # This is the assertion that would catch a >= / <= slip in the ASOF join, or
    # a timezone error that shifted one source by hours -- the two failure modes
    # that would invalidate the entire comparison while leaving it plausible.
    for side, ts_col in (("kalshi", "kalshi_close_ts"), ("book", "book_close_ts")):
        bad = []
        checked = 0
        for r in rows:
            ts = r[ts_col]
            if ts is None:
                continue
            checked += 1
            cutoff = _aware(r["commence_utc"]) - dt.timedelta(
                minutes=r["closing_offset_min"])
            if _aware(ts) > cutoff:
                bad.append(f"{r['game_uid']}/{r['team_id']}"
                           f"@{r['closing_offset_min']}")
        out.append(Assertion(
            stage="paired_closing",
            name=f"a_{side}_close_at_or_before_cutoff",
            passed=not bad, n_violations=len(bad),
            detail=_examples(f"{ts_col} after commence_utc - offset", bad) if bad
            else f"{checked} non-null {ts_col} values, all at or before cutoff"))

    # (b) Exactly two rows per (game_uid, offset). A missing side is a NULL, not
    # a missing row (§6.2), so anything other than 2 means a game leaked in with
    # one team, or a team was emitted twice.
    counts: dict[tuple, int] = {}
    for r in rows:
        k = (r["game_uid"], r["closing_offset_min"])
        counts[k] = counts.get(k, 0) + 1
    bad = [f"{k[0]}@{k[1]}={v}" for k, v in sorted(counts.items()) if v != 2]
    out.append(Assertion(
        stage="paired_closing", name="b_two_rows_per_game_offset",
        passed=not bad, n_violations=len(bad),
        detail=_examples("row count != 2", bad) if bad
        else f"{len(counts)} (game_uid, offset) pairs, all with exactly 2 rows"))

    # (c) outcome_win sums to exactly 1 per (game, offset).
    # ARITHMETIC, NOT BOOLEAN, and deliberately so: a tie settles 'scalar' at
    # $0.50 a side, so the two rows contribute 0.5 + 0.5 = 1 and PASS. Writing
    # this as "exactly one row is a winner" would fail every tied game and
    # would have been the natural way to write it. Ungraded games (both sides
    # NULL) are skipped -- they are not yet settled, which is not a violation.
    sums: dict[tuple, list[float | None]] = {}
    for r in rows:
        sums.setdefault((r["game_uid"], r["closing_offset_min"]), []).append(
            r["outcome_win"])
    bad, graded, ties = [], 0, 0
    for k, vals in sorted(sums.items()):
        present = [v for v in vals if v is not None]
        if not present:
            continue
        graded += 1
        if any(abs(v - 0.5) < 1e-9 for v in present):
            ties += 1
        if len(present) != len(vals) or abs(sum(present) - 1.0) > SUM_TOL:
            bad.append(f"{k[0]}@{k[1]}=sum({present})")
    out.append(Assertion(
        stage="paired_closing", name="c_outcome_win_sums_to_one",
        passed=not bad, n_violations=len(bad),
        detail=_examples("outcome_win does not sum to 1", bad) if bad
        else (f"{graded} settled (game_uid, offset) pairs sum to 1.0 "
              f"(+/-{SUM_TOL}); {ties} of them contain a 0.5 tie settlement")))

    # (d) INFORMATIONAL by design (§5): report how often Kalshi's settlement and
    # the independent scores feed disagree; never fail the build on it. A
    # disagreement is a finding for the write-up -- and possibly a crosswalk
    # error -- but the table must still be produced so it can be inspected.
    dis = [f"{r['game_uid']}/{r['team_id']}@{r['closing_offset_min']}"
           for r in rows if r["settlement_agrees"] is False]
    checked = sum(1 for r in rows if r["settlement_agrees"] is not None)
    out.append(Assertion(
        stage="paired_closing", name="d_settlement_agrees_with_scores",
        passed=not dis, n_violations=len(dis), informational=True,
        detail=(_examples(f"{len(dis)} of {checked} cross-checked rows disagree",
                          dis) if dis
                else f"{checked} rows cross-checked against game_results, "
                     f"0 disagreements; "
                     f"{sum(1 for r in rows if r['settlement_agrees'] is None)} "
                     f"rows had no independent result to check against")))

    # (f1) Every stored probability lies in [0, 1]. Catches a cents/dollars mix-up
    # (a price of 84 instead of 0.84) the instant it appears.
    prob_cols = ("kalshi_close_price", "kalshi_yes_bid", "kalshi_yes_ask",
                 "book_implied_raw", "book_implied_devig", "consensus_devig")
    bad, checked = [], 0
    for r in rows:
        for c in prob_cols:
            v = r[c]
            if v is None:
                continue
            checked += 1
            if not (0.0 <= float(v) <= 1.0):
                bad.append(f"{r['game_uid']}/{r['team_id']}"
                           f"@{r['closing_offset_min']}.{c}={v}")
    out.append(Assertion(
        stage="paired_closing", name="f_probabilities_within_unit_interval",
        passed=not bad, n_violations=len(bad),
        detail=_examples("probability outside [0,1]", bad) if bad
        else f"{checked} non-null probability values across {len(prob_cols)} "
             f"columns, all within [0,1]"))

    # (f2) The de-vigged set sums to 1 per game. This is what makes
    # book_implied_devig a probability distribution over the game rather than
    # two unrelated numbers, and it is only meaningful because the primary book
    # is chosen per game (see _book_side).
    bad, pairs = [], 0
    for col in ("book_implied_devig", "consensus_devig"):
        by_game: dict[tuple, list[float | None]] = {}
        for r in rows:
            by_game.setdefault((r["game_uid"], r["closing_offset_min"]), []).append(r[col])
        for k, vals in sorted(by_game.items()):
            present = [v for v in vals if v is not None]
            if not present:
                continue
            pairs += 1
            if len(present) != len(vals) or abs(sum(present) - 1.0) > SUM_TOL:
                bad.append(f"{col}:{k[0]}@{k[1]}=sum({[round(v, 6) for v in present]})")
    out.append(Assertion(
        stage="paired_closing", name="f_devig_set_sums_to_one",
        passed=not bad, n_violations=len(bad),
        detail=_examples("de-vigged set does not sum to 1", bad) if bad
        else f"{pairs} de-vigged game-sets sum to 1.0 (+/-{SUM_TOL})"))

    # (g) THE timezone trap (§0.3, §3.3), asserted on the deliverable itself:
    # game_date_et must be the ET calendar date of commence_utc. A 20:15 ET
    # Monday kickoff is 00:15 UTC Tuesday, so a naive .date() upstream misfiles
    # every primetime game -- and every one of them would still look perfectly
    # plausible in this table. Tier 2 is EXEMPT: a date-shifted postponement is
    # matched precisely because the dates differ, so those are reported, not
    # failed.
    bad, shifted = [], 0
    for r in rows:
        expected = game_date_et(_aware(r["commence_utc"]))
        stored = r["game_date_et"]
        stored_s = stored.isoformat() if hasattr(stored, "isoformat") else str(stored)
        if stored_s == expected:
            continue
        if r["match_tier"] == 2:
            shifted += 1
        else:
            bad.append(f"{r['game_uid']}: stored={stored_s} et(commence)={expected}")
    out.append(Assertion(
        stage="paired_closing", name="g_game_date_et_matches_commence_et",
        passed=not bad, n_violations=len(bad),
        detail=_examples("game_date_et != ET date of commence_utc", bad) if bad
        else f"all tier-1 rows agree with timeutil.game_date_et(commence_utc); "
             f"{shifted} tier-2 rows are date-shifted by design"))

    return out


# --------------------------------------------------------------------------
# Persistence
# --------------------------------------------------------------------------
def write_assertions(con, assertions: Sequence[Assertion],
                     built_at: dt.datetime) -> int:
    """Append-only evidence (§5). Written BEFORE the rows so a build that then
    refuses to write still leaves its reasons in the warehouse."""
    if not assertions:
        return 0
    con.executemany(
        "INSERT INTO build_assertions "
        "(built_at_utc, stage, assertion, passed, n_violations, detail) "
        "VALUES (?,?,?,?,?,?)",
        [[_naive(built_at), a.stage, a.name, a.passed, a.n_violations,
          (("INFORMATIONAL -- reported, never fatal. " if a.informational else "")
           + a.detail)[:2000]] for a in assertions])
    return len(assertions)


def write_rows(con, rows: list[dict], offsets: Sequence[int],
               leagues: Sequence[str] | None, rebuild: bool) -> int:
    """Upsert on the natural key (§0.4). --rebuild first deletes the slice being
    rebuilt, which is the only way to retire a row whose game has since left the
    crosswalk -- an upsert alone can never delete."""
    con.execute("BEGIN TRANSACTION")
    try:
        if rebuild and offsets:
            sql = (f"DELETE FROM paired_closing WHERE closing_offset_min IN "
                   f"({', '.join('?' for _ in offsets)})")
            params: list[Any] = [int(o) for o in offsets]
            if leagues:
                sql += f" AND league IN ({', '.join('?' for _ in leagues)})"
                params.extend(leagues)
            con.execute(sql, params)
        n = db.upsert(con, "paired_closing", rows, PAIRED_KEY)
        con.execute("COMMIT")
        return n
    except BaseException:
        con.execute("ROLLBACK")
        raise


def export_parquet(con, dest: Path, offsets: Sequence[int],
                   leagues: Sequence[str] | None) -> list[Path]:
    """§0: a Parquet drop the supervisor can open without installing the pipeline.

    Both the table and the assertion log go out, because a deliverable whose
    provenance cannot be checked is not a deliverable. DuckDB writes Parquet
    natively, so no pyarrow round-trip is involved.
    """
    dest.mkdir(parents=True, exist_ok=True)
    where = ""
    params: list[Any] = []
    if offsets:
        where = (f" WHERE closing_offset_min IN "
                 f"({', '.join('?' for _ in offsets)})")
        params.extend(int(o) for o in offsets)
        if leagues:
            where += f" AND league IN ({', '.join('?' for _ in leagues)})"
            params.extend(leagues)
    written = []
    paired = dest / "paired_closing.parquet"
    con.execute(
        f"COPY (SELECT * FROM paired_closing{where} "
        f"ORDER BY league, game_date_et, game_uid, closing_offset_min, team_id) "
        f"TO '{paired.as_posix()}' (FORMAT PARQUET)", params)
    written.append(paired)
    assertions = dest / "build_assertions.parquet"
    con.execute(
        f"COPY (SELECT * FROM build_assertions ORDER BY built_at_utc, assertion) "
        f"TO '{assertions.as_posix()}' (FORMAT PARQUET)")
    written.append(assertions)
    return written


# --------------------------------------------------------------------------
# Reporting
# --------------------------------------------------------------------------
def report(out: BuildOutput, offsets: Sequence[int]) -> None:
    print(f"\n{'=' * 72}\nbuild_paired -- {len(out.rows)} rows "
          f"({out.n_games} games x {len(offsets)} offsets x 2 teams)\n{'=' * 72}",
          flush=True)

    filled = {c: sum(1 for r in out.rows if r[c] is not None)
              for c in ("kalshi_close_price", "book_implied_devig",
                        "consensus_devig", "outcome_win")}
    n = len(out.rows) or 1
    print("coverage (§6.2):", flush=True)
    for c, v in filled.items():
        print(f"  {c:22s} {v:6d} / {len(out.rows):<6d} ({100.0 * v / n:5.1f}%)",
              flush=True)
    both = sum(1 for r in out.rows
               if r["kalshi_close_price"] is not None
               and r["book_implied_devig"] is not None)
    print(f"  {'BOTH sides priced':22s} {both:6d} / {len(out.rows):<6d} "
          f"({100.0 * both / n:5.1f}%)", flush=True)
    consensus_rows = sum(1 for r in out.rows if r["book_key"] == CONSENSUS_BOOK_KEY)
    print(f"  rows priced off the consensus median (no preferred book): "
          f"{consensus_rows}", flush=True)

    if out.misses:
        by_reason: dict[str, int] = {}
        for m in out.misses:
            by_reason[f"{m.side}:{m.reason}"] = by_reason.get(
                f"{m.side}:{m.reason}", 0) + 1
        print("\ncoverage misses by reason (rows kept, side NULLed):", flush=True)
        for k, v in sorted(by_reason.items(), key=lambda kv: -kv[1]):
            print(f"  {v:6d}  {k}", flush=True)
        print("  examples: " + "; ".join(
            f"{m.game_uid}/{m.team_id}@{m.closing_offset_min}:{m.reason}"
            for m in out.misses[:5]), flush=True)
    else:
        print("\ncoverage misses: none", flush=True)

    if out.disagreements:
        print(f"\nsettlement disagreements (RECORDED, not overwritten -- §5): "
              f"{len(out.disagreements)}", flush=True)
        for d in out.disagreements[:10]:
            print(f"  {d}", flush=True)

    print("\nassertions (§5):", flush=True)
    for a in out.assertions:
        tag = ("PASS" if a.passed else
               ("WARN" if a.informational else "FAIL"))
        print(f"  [{tag}] {a.name:42s} violations={a.n_violations}", flush=True)
        print(f"         {a.detail[:180]}", flush=True)


class AssertionsFailed(RuntimeError):
    """Raised so runlog records exit_code=1 and the process exits non-zero."""


# --------------------------------------------------------------------------
# CLI
# --------------------------------------------------------------------------
def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(
        prog="build_paired",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        description=(
            "Build paired_closing: two rows per matched game (one per team) per "
            "closing offset, pairing Kalshi's mid-quote against the sportsbook's "
            "de-vigged price under one identical closing rule (§4, §5)."),
        epilog=(
            "Every assertion is written to build_assertions whether it passes or "
            "fails; the process exits non-zero if any HARD assertion failed. The "
            "settlement cross-check against the scores feed is informational: it "
            "reports the disagreement count and never fails the build (§5).\n\n"
            "examples:\n"
            "  python -m normalize.build_paired --dry-run\n"
            "  python -m normalize.build_paired --rebuild --export-parquet export/\n"
            "  python -m normalize.build_paired --offset 5 --offset 60 --league nfl\n"))
    p.add_argument(
        "--offset", type=int, action="append", dest="offsets", metavar="MIN",
        help=("closing offset in minutes before kickoff; repeat for several. "
              "The closing price is the last quote at or before "
              "commence_utc - MIN. Default: the sensitivity grid "
              f"{list(config.SENSITIVITY_OFFSETS_MIN)} "
              f"(the paper's headline is {config.CLOSING_OFFSET_MIN})."))
    p.add_argument(
        "--league", action="append", dest="leagues", metavar="LEAGUE",
        choices=sorted(config.LEAGUES),
        help=("restrict to this league; repeat for several. Default: every "
              "league present in the crosswalk."))
    p.add_argument(
        "--rebuild", action="store_true",
        help=("delete the (offset, league) slice before writing, instead of "
              "upserting into it. Needed to retire rows for games that have "
              "since dropped out of the crosswalk; an upsert cannot delete."))
    p.add_argument(
        "--fail-fast", action="store_true",
        help=("if any hard assertion fails, write the assertion log and exit "
              "WITHOUT writing paired_closing, leaving the previous table "
              "intact. Default: write the rows anyway (so they can be "
              "inspected) and still exit non-zero."))
    p.add_argument(
        "--export-parquet", metavar="DIR", type=Path,
        help=("also write DIR/paired_closing.parquet and "
              "DIR/build_assertions.parquet. Parquet is written by DuckDB "
              "itself, so the recipient needs nothing installed (§0)."))
    p.add_argument(
        "--dry-run", action="store_true",
        help=("build and assert over exactly the rows a real run would write, "
              "print the report, then write NOTHING -- no rows, no assertion "
              "log, no Parquet. Still exits non-zero if an assertion failed."))
    p.add_argument(
        "--db", metavar="PATH", type=Path, default=None,
        help=f"warehouse to read and write (default: {config.WAREHOUSE}).")
    return p.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    args = parse_args(argv)
    offsets = sorted(set(args.offsets or config.SENSITIVITY_OFFSETS_MIN))
    leagues = sorted(set(args.leagues)) if args.leagues else None
    built_at = now_utc()

    # §0.5 fail loud: the body runs inside runlog.run so a raise is recorded
    # with exit_code=1 and re-raised, rather than being swallowed into a
    # partial success.
    with runlog.run(COLLECTOR) as stats:
        print(f"build_paired: offsets={offsets} "
              f"leagues={leagues or 'ALL'} tiers={list(MATCH_TIERS)} "
              f"built_at={iso_utc(built_at)}"
              f"{' [DRY RUN]' if args.dry_run else ''}", flush=True)
        with db.session(args.db) as con:
            out = build(con, offsets, leagues, built_at)
            report(out, offsets)
            failed = [a for a in out.assertions if a.fatal]

            if args.dry_run:
                print(f"\n[DRY RUN] nothing written: {len(out.rows)} rows and "
                      f"{len(out.assertions)} assertion results discarded.",
                      flush=True)
            else:
                write_assertions(con, out.assertions, built_at)
                if failed and args.fail_fast:
                    print(f"\n--fail-fast: {len(failed)} hard assertion(s) "
                          f"failed; paired_closing left untouched.", flush=True)
                else:
                    n = write_rows(con, out.rows, offsets, leagues, args.rebuild)
                    print(f"\nwrote {n} rows to paired_closing "
                          f"({'rebuild' if args.rebuild else 'upsert'})",
                          flush=True)
                    stats.records = n
                    if args.export_parquet:
                        for p in export_parquet(con, args.export_parquet,
                                                offsets, leagues):
                            print(f"exported {p}", flush=True)
                            stats.files += 1

            stats.note = (f"{len(out.rows)} rows, {len(out.misses)} misses, "
                          f"{len(failed)} failed assertions, "
                          f"{len(out.disagreements)} settlement disagreements")
            if failed:
                raise AssertionsFailed(
                    f"{len(failed)} of {len(out.assertions)} assertions failed: "
                    + ", ".join(a.name for a in failed)
                    + ". See the build_assertions table for the detail.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
