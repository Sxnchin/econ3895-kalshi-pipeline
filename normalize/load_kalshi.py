"""Kalshi raw snapshots -> kalshi_markets, kalshi_quotes, kalshi_settlements.

WHY: raw/kalshi_markets/ holds whatever `/events?with_nested_markets=true` and
`/markets` returned, verbatim (§0.1). Nothing in there says which team a
contract is about in a machine-readable field, so this module is the single
place that turns Kalshi tickers into canonical team ids, and it can be re-run
over the whole archive whenever that mapping improves (§0.4).

Team identity, in priority order (docs/VERIFIED_API.md, §2 / §3.2):

  1. The market TICKER SUFFIX -- `ticker[len(event_ticker) + 1:]` -> teams
     .from_kalshi_code. Authoritative, one team per market, no ambiguity.
  2. The event `sub_title` CODES ('NYG vs LAR (Sep 21)', 'LA at SEA (Jan 25)')
     when the event carries no markets at all. That is normal, not an error:
     119 of 200 live KXNFLGAME events (Dec 2025 - Jan 2026) return
     `"markets": []` because archived markets are deleted, and the sub_title is
     then the only surviving team reference.
  3. There is no rule 3. The concatenated event ticker is NEVER split -- 'NOTB'
     is NO|TB or NOT|B and nothing in the payload says which -- and `title` /
     `yes_sub_title` / `no_sub_title` are never used for identity: they are
     provably mislabelled (KXNFLGAME-26AUG27PITBUF calls both sides
     Pittsburgh) and ambiguous ('Los Angeles' is LAC and LAR).

A code that will not resolve is COUNTED and REPORTED as a crosswalk gap, and
past a threshold it fails the load before anything is written (§3.2.4).
"""
from __future__ import annotations

import argparse
import contextlib
import re
import sys
from collections import Counter, defaultdict
from dataclasses import dataclass, field
from decimal import Decimal
from pathlib import Path
from typing import Any, Iterator

# Runnable as 'python -m normalize.load_kalshi' AND as 'python
# normalize/load_kalshi.py' (§9). The direct-path form puts normalize/ on
# sys.path instead of the repo root, so the imports below would fail without
# this; -m already has the root and skips it.
if __package__ in (None, ""):  # pragma: no cover - import bootstrap
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from normalize import (assert_resolution_rate, dollars, existing_rows,
                       fixed_point, iso_date, merge_snapshot, payload_records,
                       table_exists, utc_naive)
from pipeline import config, db, rawio, runlog, teams, timeutil

RAW_SOURCE = "kalshi_markets"

# --------------------------------------------------------------------------
# §2 identity
# --------------------------------------------------------------------------
# 'NYG vs LAR (Sep 21)' / 'LA at SEA (Jan 25)'. Matched on the CODES only --
# two to four upper-case characters either side of the separator -- because the
# display words around them are the ambiguous part. The optional 'Prefix: ' arm
# absorbs the glued-on labels seen on titles ('Hall of Fame Game: Carolina').
# The separator flipped between seasons ('at' in 2025, 'vs' in 2026), so both
# are accepted and neither is read as home/away information here: kalshi_markets
# stores no home/away, that comes from the odds side (§3, VERIFIED_API.md).
_SUB_TITLE_CODES = re.compile(
    r"^\s*(?:[^:]{0,40}:\s*)?([A-Z][A-Z0-9]{1,3})\s+(?:vs\.?|at|@)\s+"
    r"([A-Z][A-Z0-9]{1,3})\b")

# §3.2.4 An unresolvable code is a crosswalk GAP, not a game to drop. NFL has
# 32 fixed franchises and teams.csv was generated from the live feed, so the
# expected rate is exactly zero. The 2% allowance is deliberately narrow: at two
# markets per event it is about "one game in a twenty-five-game week", enough
# that a single mid-season rebrand does not block an overnight load, far too
# tight to let a systematic break through (the Rams silently switching LA ->
# LAR inside one series is exactly the failure this must catch).
MAX_UNKNOWN_CODE_RATE = 0.02

# --------------------------------------------------------------------------
# §4 settlement
# --------------------------------------------------------------------------
# The market object's own `status` on a settled market reads 'finalized'; the
# /markets query parameter that selects them is 'settled'. Accept both, since
# raw may have been captured either way.
SETTLED_STATUSES = frozenset({"finalized", "settled"})

# outcome_win is DECIMAL(3,2), NOT a boolean: NFL ties settle result='scalar'
# at $0.50 a side (verified: KXNFLGAME-26AUG13INDNE, both markets). 0.5 + 0.5
# still sums to 1 per game, which is the invariant build_paired asserts (§5).
OUTCOME_WIN = {"yes": Decimal("1.00"),
               "no": Decimal("0.00"),
               "scalar": Decimal("0.50")}

MARKET_COLS = ("market_ticker", "event_ticker", "series_ticker", "league",
               "team_code", "team_id", "opponent_id", "event_title",
               "event_sub_title", "ticker_date_et", "market_type", "status",
               "open_time_utc", "close_time_utc", "expiration_time_utc",
               "occurrence_utc", "first_seen_utc", "last_seen_utc")


# --------------------------------------------------------------------------
# Counters -- everything skipped or unresolved is reported, never swallowed
# --------------------------------------------------------------------------
@dataclass
class Summary:
    envelopes: int = 0
    event_payloads: int = 0
    market_payloads: int = 0
    unrecognised_payloads: int = 0
    events_seen: int = 0
    events_without_markets: int = 0
    subtitle_unparsed: Counter = field(default_factory=Counter)
    subtitle_mismatch: Counter = field(default_factory=Counter)
    skipped_series: Counter = field(default_factory=Counter)
    codes_seen: int = 0
    unknown_codes: Counter = field(default_factory=Counter)
    opponent_unresolved: int = 0
    distinct_markets: int = 0
    quotes_parsed: int = 0
    settlements_parsed: int = 0
    settled_without_result: Counter = field(default_factory=Counter)
    result_without_settled_status: Counter = field(default_factory=Counter)
    scalar_value_surprise: Counter = field(default_factory=Counter)
    scalar_void: Counter = field(default_factory=Counter)
    market_rows: int = 0
    quote_rows: int = 0
    settlement_rows: int = 0

    @property
    def unknown_code_count(self) -> int:
        return sum(self.unknown_codes.values())

    def note(self) -> str:
        return (f"markets={self.market_rows} quotes={self.quote_rows} "
                f"settlements={self.settlement_rows} "
                f"unknown_codes={self.unknown_code_count}")


# --------------------------------------------------------------------------
# §2 parsing helpers
# --------------------------------------------------------------------------
def team_code_from_ticker(market_ticker: str, event_ticker: str) -> str | None:
    """'KXNFLGAME-26SEP21NYGLAR-LAR' + its event -> 'LAR'.

    The only authoritative team reference on a Kalshi market. Returns None -- so
    the caller can COUNT it -- rather than guessing when the ticker does not
    actually sit under the event it claims: a shape change must surface as a
    crosswalk gap, not as a silently mis-attributed contract.
    """
    if not market_ticker or not event_ticker:
        return None
    prefix = f"{event_ticker}-"
    if not market_ticker.startswith(prefix):
        return None
    return market_ticker[len(prefix):].strip() or None


def subtitle_codes(sub_title: str | None) -> tuple[str, str] | None:
    """'NYG vs LAR (Sep 21)' -> ('NYG', 'LAR'); unparseable -> None.

    Order is {away}{home} -- it matches the event-ticker concatenation in 81/81
    live events -- but that ordering is deliberately NOT stored here. Home/away
    comes from the Odds API, which states it explicitly (§3).
    """
    if not sub_title:
        return None
    m = _SUB_TITLE_CODES.match(sub_title)
    return (m.group(1), m.group(2)) if m else None


def _price(market: dict, field_name: str) -> Decimal | None:
    """`{field}_dollars` first, integer cents only as a documented fallback.

    Live payloads carry only the `_dollars` strings (verified 2026-08-27), but
    Kalshi ships `price_level_structure`/`price_ranges` on every market
    precisely because the tick can change. If the dollars key ever disappears
    we convert the legacy cents integer rather than quietly writing NULL prices
    into a study whose entire subject is prices.
    """
    key = f"{field_name}_dollars"
    if key in market:
        return dollars(market.get(key), key)
    if market.get(field_name) is not None:
        cents = fixed_point(market.get(field_name), field_name)
        return None if cents is None else Decimal(str(cents)) / Decimal(100)
    return None


def _resolve_code(code: str | None, league: str, summary: Summary) -> str | None:
    """teams.from_kalshi_code, but counting the gaps instead of raising.

    One UnknownTeam must not abort a load of 10,000 markets; the aggregate rate
    decides that, once, in assert_resolution_rate (§3.2.4).
    """
    if not code:
        return None
    summary.codes_seen += 1
    try:
        return teams.from_kalshi_code(code, league)
    except teams.UnknownTeam:
        summary.unknown_codes[f"{league}:{code}"] += 1
        return None


# --------------------------------------------------------------------------
# §0.1 raw scan -- one pass, streaming; raw is never modified
# --------------------------------------------------------------------------
def _scan(source: str, since: str | None, summary: Summary
          ) -> tuple[dict, dict, dict, dict]:
    """Stream raw envelopes into per-ticker snapshots, quotes and settlements.

    Returns (snapshots, quotes, settlements, event_meta) where
      snapshots[ticker] = {payload of the LATEST capture, first/last capture}
      quotes[(ticker, observed_utc)] = one kalshi_quotes row
      settlements[ticker] = one kalshi_settlements row
      event_meta[event_ticker] = title/sub_title/markets-present
    """
    series_league = config.series_to_league()
    snapshots: dict[str, dict] = {}
    quotes: dict[tuple[str, Any], dict] = {}
    settlements: dict[str, dict] = {}
    event_meta: dict[str, dict] = {}

    for env in rawio.iter_raw(source, since):
        summary.envelopes += 1
        # The capture instant is OUR clock, written by rawio, and it is half of
        # the kalshi_quotes primary key. A missing one is a bug in the archive,
        # not a payload quirk, so it stops the load (§0.5).
        captured = timeutil.parse_utc(env.get("_captured_utc"))
        if captured is None:
            raise ValueError(
                f"raw envelope without a usable _captured_utc: "
                f"{env.get('_captured_utc')!r} (source={env.get('_source')!r})")
        observed = captured.replace(tzinfo=None)

        for rec in payload_records(env.get("payload")):
            if rec.get("ticker"):
                # A bare market object, from GET /markets. Its event context is
                # only the event_ticker; the series prefix is read off that
                # ticker's FIRST hyphen-delimited field, which is the series and
                # contains no team codes -- this is not splitting the pair.
                summary.market_payloads += 1
                ev = rec.get("event_ticker") or ""
                series = ev.split("-", 1)[0] if "-" in ev else ""
                _ingest_market(rec, ev, series, observed, series_league,
                               snapshots, quotes, settlements, summary)
            elif rec.get("event_ticker"):
                summary.event_payloads += 1
                ev = rec["event_ticker"]
                series = rec.get("series_ticker") or (
                    ev.split("-", 1)[0] if "-" in ev else "")
                markets = rec.get("markets") or []
                meta = event_meta.get(ev)
                if meta is None or observed >= meta["observed"]:
                    event_meta[ev] = {
                        "observed": observed,
                        "title": rec.get("title") or None,
                        "sub_title": rec.get("sub_title") or None,
                        "series_ticker": series,
                        "had_markets": bool(markets) or bool(
                            meta and meta["had_markets"]),
                    }
                for m in markets:
                    _ingest_market(m, ev, series, observed, series_league,
                                   snapshots, quotes, settlements, summary)
            else:
                summary.unrecognised_payloads += 1

    summary.events_seen = len(event_meta)
    summary.events_without_markets = sum(
        1 for m in event_meta.values() if not m["had_markets"])
    summary.distinct_markets = len(snapshots)
    summary.quotes_parsed = len(quotes)
    summary.settlements_parsed = len(settlements)
    return snapshots, quotes, settlements, event_meta


def _ingest_market(rec: dict, event_ticker: str, series: str, observed,
                   series_league: dict, snapshots: dict, quotes: dict,
                   settlements: dict, summary: Summary) -> None:
    """One market object at one capture instant -> snapshot + quote (+ settlement)."""
    ticker = (rec.get("ticker") or "").strip()
    if not ticker:
        summary.unrecognised_payloads += 1
        return
    league = series_league.get(series)
    if league is None:
        # Sports we do not model. kalshi_markets.league is NOT NULL and the
        # crosswalk only knows the configured leagues, so these are counted and
        # skipped rather than half-loaded (config.LEAGUES is the only list).
        summary.skipped_series[series or "?"] += 1
        return

    snap = snapshots.get(ticker)
    if snap is None:
        snapshots[ticker] = {"payload": rec, "event_ticker": event_ticker,
                             "series_ticker": series, "league": league,
                             "first": observed, "last": observed}
    else:
        snap["first"] = min(snap["first"], observed)
        if observed >= snap["last"]:
            # The newest capture wins for the mutable columns (status moves
            # unopened -> active -> closed -> finalized over a market's life).
            snap.update(payload=rec, last=observed, event_ticker=event_ticker,
                        series_ticker=series, league=league)

    # §4 one quote row per (market, capture instant) -- the PK, and the reason
    # every snapshot is worth keeping even when nothing moved.
    quotes[(ticker, observed)] = {
        "market_ticker": ticker,
        "observed_utc": observed,
        "yes_bid": _price(rec, "yes_bid"),
        "yes_ask": _price(rec, "yes_ask"),
        "no_bid": _price(rec, "no_bid"),
        "no_ask": _price(rec, "no_ask"),
        "last_price": _price(rec, "last_price"),
        "previous_price": _price(rec, "previous_price"),
        "yes_bid_size": fixed_point(rec.get("yes_bid_size_fp"), "yes_bid_size_fp"),
        "yes_ask_size": fixed_point(rec.get("yes_ask_size_fp"), "yes_ask_size_fp"),
        "volume": fixed_point(rec.get("volume_fp"), "volume_fp"),
        "volume_24h": fixed_point(rec.get("volume_24h_fp"), "volume_24h_fp"),
        "open_interest": fixed_point(rec.get("open_interest_fp"),
                                     "open_interest_fp"),
        # liquidity_dollars is money, but the column is DOUBLE and the value is
        # only ever used as a depth filter, so it is read as a plain float.
        "liquidity": fixed_point(rec.get("liquidity_dollars"),
                                 "liquidity_dollars"),
        "status": rec.get("status") or None,
    }

    _ingest_settlement(rec, ticker, observed, settlements, summary)


def _ingest_settlement(rec: dict, ticker: str, observed, settlements: dict,
                       summary: Summary) -> None:
    """Settled markets only. A live market has result='' and is not an outcome."""
    status = (rec.get("status") or "").strip().lower()
    result = (rec.get("result") or "").strip().lower()
    if status not in SETTLED_STATUSES:
        if result in OUTCOME_WIN:
            # A result on a market that is not settled yet: do not write an
            # outcome we might have to take back. Counted so it is visible.
            summary.result_without_settled_status[f"{ticker}:{status}"] += 1
        return
    if result not in OUTCOME_WIN:
        summary.settled_without_result[f"{ticker}:{result or 'empty'}"] += 1
        return

    value = _price(rec, "settlement_value")
    outcome = OUTCOME_WIN[result]
    if result == "scalar" and value is not None and value != Decimal("0.5000"):
        # A scalar is NOT always a tie. Kalshi's rules resolve a game that is not
        # completed normally "to a fair price", e.g. KXNCAAFGAME-26OCT17CHSOCLEM
        # settled 0.98 / 0.02 and KXNCAAFGAME-26AUG27LAFGTWN 0.48 / 0.52. Mapping
        # those to 0.5 invented a coin-flip result for a game that never had a
        # normal finish, and still summed to 1, so no assertion caught it. A
        # fair-price resolution is a pricing decision, not an outcome: the
        # settlement is kept on record, but outcome_win stays NULL so the game
        # leaves the outcome sample instead of entering it as a fake tie.
        summary.scalar_value_surprise[f"{ticker}:{value}"] += 1
        outcome = None
    elif result == "scalar":
        # A $0.50 scalar is a TIE only if the market closed on or after game
        # day. Kalshi also settles at $0.50 when it VOIDS a market: on
        # 2026-10-06 it closed and refunded ~25 Oct 17 NCAAF markets
        # (KXNCAAFGAME-26OCT17CINWVU and others) eleven days before kickoff,
        # and every one of those games was then played to a decisive result
        # (WVU 45-42, Florida 27-24, ...). College football cannot tie at all.
        # Treating those refunds as 0.5 outcomes would have planted ~25 fake
        # ties in the sample, and they still sum to 1, so no assertion fires.
        # The game date is read from the event ticker; the close from Kalshi's
        # own close_time, so the rule needs no outside source.
        game_day = timeutil.ticker_date_to_et_date(rec.get("event_ticker") or "")
        closed = timeutil.parse_utc(rec.get("close_time"))
        if not game_day or closed is None or closed.date().isoformat() < game_day:
            summary.scalar_void[f"{ticker}:closed {closed and closed.date()}"] += 1
            outcome = None

    prior = settlements.get(ticker)
    if prior is not None and prior["_observed"] > observed:
        return
    settlements[ticker] = {
        "market_ticker": ticker,
        "result": result,
        "settlement_value": value,
        "outcome_win": outcome,
        "settled_at_utc": utc_naive(rec.get("settlement_ts")),
        "status": rec.get("status") or None,
        "_observed": observed,
    }


# --------------------------------------------------------------------------
# §3.2 identity pass -- runs after the scan so both markets of an event are in
# --------------------------------------------------------------------------
def _event_pairs(event_meta: dict, snapshots: dict, by_event: dict,
                 summary: Summary) -> dict[str, tuple[str | None, str | None]]:
    """Resolve each event's team pair from its sub_title codes, and cross-check
    it against the market-ticker suffixes wherever markets are present.

    The sub_title is the fallback identity for archived, market-less events; on
    events that DO have markets it is used only to corroborate the tickers and
    to fill an opponent when only one of the two markets was captured.
    """
    pairs: dict[str, tuple[str | None, str | None]] = {}
    for ev, meta in event_meta.items():
        league = config.series_to_league().get(meta["series_ticker"])
        if league is None:
            continue
        codes = subtitle_codes(meta["sub_title"])
        if codes is None:
            summary.subtitle_unparsed[f"{ev}:{meta['sub_title']!r}"] += 1
            continue
        pair = tuple(_resolve_code(c, league, summary) for c in codes)
        pairs[ev] = pair

        # Cross-check (VERIFIED_API.md): whenever the event carries markets,
        # the two ticker suffixes and the two sub_title codes must name the same
        # pair. A disagreement means one of the two is mislabelled, which is a
        # data-quality finding worth reporting, not worth papering over.
        tickers = by_event.get(ev, [])
        if len(tickers) >= 2 and all(pair):
            from_tickers = {snapshots[t]["team_id"] for t in tickers}
            if None not in from_tickers and from_tickers != set(pair):
                summary.subtitle_mismatch[
                    f"{ev}: tickers={sorted(x for x in from_tickers)} "
                    f"sub_title={sorted(x for x in pair)}"] += 1
    return pairs


def _build_market_rows(snapshots: dict, event_meta: dict, summary: Summary
                       ) -> list[dict]:
    """Snapshots -> kalshi_markets rows, with team identity resolved."""
    by_event: dict[str, list[str]] = defaultdict(list)
    for ticker, snap in snapshots.items():
        league = snap["league"]
        snap["team_code"] = team_code_from_ticker(ticker, snap["event_ticker"])
        snap["team_id"] = _resolve_code(snap["team_code"], league, summary)
        by_event[snap["event_ticker"]].append(ticker)

    pairs = _event_pairs(event_meta, snapshots, by_event, summary)

    rows: list[dict] = []
    for ticker, snap in snapshots.items():
        rec = snap["payload"]
        ev = snap["event_ticker"]
        meta = event_meta.get(ev, {})
        team_id = snap["team_id"]

        # Opponent: the sibling market's suffix first (authoritative), then the
        # sub_title pair minus our own team -- which is what carries an event
        # whose second market was never captured.
        opponent = None
        siblings = [snapshots[t]["team_id"] for t in by_event[ev] if t != ticker]
        resolved_siblings = {s for s in siblings if s and s != team_id}
        if len(resolved_siblings) == 1:
            opponent = resolved_siblings.pop()
        elif team_id and ev in pairs:
            other = [p for p in pairs[ev] if p and p != team_id]
            if len(other) == 1:
                opponent = other[0]
        if opponent is None:
            summary.opponent_unresolved += 1

        rows.append({
            "market_ticker": ticker,
            "event_ticker": ev,
            "series_ticker": snap["series_ticker"],
            "league": snap["league"],
            "team_code": snap["team_code"],
            "team_id": team_id,
            "opponent_id": opponent,
            "event_title": meta.get("title"),
            "event_sub_title": meta.get("sub_title"),
            # Only the DATE is read off the event ticker, never the team codes.
            # It is already an ET calendar date (§3.3).
            "ticker_date_et": iso_date(timeutil.ticker_date_to_et_date(ev)),
            "market_type": rec.get("market_type") or None,
            "status": rec.get("status") or None,
            "open_time_utc": utc_naive(rec.get("open_time")),
            "close_time_utc": utc_naive(rec.get("close_time")),
            "expiration_time_utc": utc_naive(rec.get("expiration_time")),
            # Stored for reference ONLY. Verified to be an expiry estimate: on
            # KXNFLGAME-26SEP21NYGLAR it equals expected_expiration_time, three
            # hours AFTER kickoff. The Odds API commence_time is kickoff.
            "occurrence_utc": utc_naive(rec.get("occurrence_datetime")),
            "first_seen_utc": snap["first"],
            "last_seen_utc": snap["last"],
        })
    return rows


# --------------------------------------------------------------------------
# §0.4 write
# --------------------------------------------------------------------------
def load(con, *, since: str | None = None, dry_run: bool = False,
         rebuild: bool = False, source: str = RAW_SOURCE,
         allow_empty: bool = False) -> Summary:
    """Rebuild the Kalshi tables from raw. Returns the Summary for reporting."""
    summary = Summary()

    if rebuild and not dry_run:
        # Raw is immutable, so a rebuild that dies half way is repaired by
        # running it again -- which is exactly why truncating first is safe.
        for table in ("kalshi_markets", "kalshi_quotes", "kalshi_settlements"):
            if table_exists(con, table):
                con.execute(f"DELETE FROM {table}")

    snapshots, quotes, settlements, event_meta = _scan(source, since, summary)
    if summary.envelopes == 0 and not allow_empty:
        raise RuntimeError(
            f"no raw envelopes under {config.RAW_DIR / source} "
            f"(since={since!r}). Either the collector has never run or --since "
            f"is past the last partition; loading nothing is not success "
            f"(§0.5). Pass --allow-empty to accept an empty archive.")

    market_rows = _build_market_rows(snapshots, event_meta, summary)

    # §3.2.4 The gate runs BEFORE any write: a broken crosswalk must leave the
    # warehouse untouched rather than half-populated with NULL team ids.
    # Scoped to leagues we CLAIM to have a crosswalk for. teams.csv is NFL-only
    # today; NCAAF has 297 Kalshi codes (FBS + FCS) and no rows yet, so its
    # unresolved codes are a known gap, not a regression. They still land in the
    # table with NULL team ids and surface in the tier-4 review queue (§3.4).
    # Failing here would block the NFL rows in the same file and turn the
    # nightly job red for a reason nobody can act on tonight -- and raw is
    # immutable, so the matcher can be fixed later and re-run (§0.1).
    crosswalked = {t.league for t in teams.load_teams()}
    blocking_codes = {k: v for k, v in summary.unknown_codes.items()
                      if str(k).split(":", 1)[0] in crosswalked}
    blocking_n = sum(blocking_codes.values())
    pending_n = summary.unknown_code_count - blocking_n
    if pending_n:
        print(f"  NOTE: {pending_n} unresolved code(s) belong to league(s) with "
              f"no crosswalk yet; they are in the review queue, not lost.")
    assert_resolution_rate("kalshi team codes", blocking_n,
                           summary.codes_seen, MAX_UNKNOWN_CODE_RATE,
                           blocking_codes)

    if dry_run or con is None:
        summary.market_rows = len(market_rows)
        summary.quote_rows = len(quotes)
        summary.settlement_rows = len(settlements)
        return summary

    # first_seen_utc/last_seen_utc are a window, not a value: a plain upsert
    # would overwrite first_seen with the newest capture, so merge with what is
    # already stored (min/max) before writing.
    prior = existing_rows(con, "kalshi_markets", MARKET_COLS, "market_ticker")
    merged = [merge_snapshot(r, prior.get(r["market_ticker"]),
                             stamp="last_seen_utc", first="first_seen_utc")
              for r in market_rows]

    summary.market_rows = db.upsert(con, "kalshi_markets", merged,
                                    ("market_ticker",))
    summary.quote_rows = db.upsert(con, "kalshi_quotes", list(quotes.values()),
                                   ("market_ticker", "observed_utc"))
    summary.settlement_rows = db.upsert(
        con, "kalshi_settlements",
        [{k: v for k, v in s.items() if not k.startswith("_")}
         for s in settlements.values()],
        ("market_ticker",))
    return summary


# --------------------------------------------------------------------------
# CLI (§9)
# --------------------------------------------------------------------------
@contextlib.contextmanager
def warehouse(path: str | None, *, dry_run: bool) -> Iterator[Any]:
    """Open the warehouse read-write, or read-only for a dry run.

    A dry run against a warehouse that does not exist yet yields None rather
    than creating the file -- 'show me what this would do' must not leave a
    2 MB DuckDB behind.
    """
    target = Path(path) if path else config.WAREHOUSE
    if dry_run:
        if not target.exists():
            print(f"dry-run: no warehouse at {target}; "
                  f"reporting parse results only")
            yield None
            return
        with db.session(target, read_only=True) as con:
            yield con
        return
    with db.session(target) as con:
        yield con


def _print_counter(label: str, counter: Counter, limit: int = 8) -> None:
    if not counter:
        return
    total = sum(counter.values())
    head = ", ".join(f"{k} x{n}" for k, n in counter.most_common(limit))
    more = "" if len(counter) <= limit else f", (+{len(counter) - limit} more)"
    print(f"  {label:<28} {total:>7}   {head}{more}")


def _report(s: Summary, *, dry_run: bool) -> None:
    tag = "DRY RUN would upsert" if dry_run else "upserted"
    print("load_kalshi")
    print(f"  {'raw envelopes read':<28} {s.envelopes:>7}   "
          f"(event payloads={s.event_payloads}, market payloads="
          f"{s.market_payloads})")
    print(f"  {'events seen':<28} {s.events_seen:>7}   "
          f"(without markets={s.events_without_markets} -- archived, expected)")
    print(f"  {'distinct markets':<28} {s.distinct_markets:>7}")
    print(f"  {'team codes resolved':<28} "
          f"{s.codes_seen - s.unknown_code_count:>7} / {s.codes_seen}")
    print(f"  {'kalshi_markets ' + tag:<28} {s.market_rows:>7}")
    print(f"  {'kalshi_quotes ' + tag:<28} {s.quote_rows:>7}")
    print(f"  {'kalshi_settlements ' + tag:<28} {s.settlement_rows:>7}")
    if s.opponent_unresolved:
        print(f"  {'opponent unresolved':<28} {s.opponent_unresolved:>7}")
    _print_counter("UNKNOWN team codes", s.unknown_codes)
    _print_counter("sub_title unparsed", s.subtitle_unparsed)
    _print_counter("sub_title vs ticker clash", s.subtitle_mismatch)
    _print_counter("series skipped", s.skipped_series)
    _print_counter("settled, no result", s.settled_without_result)
    _print_counter("result, not settled", s.result_without_settled_status)
    _print_counter("scalar not at $0.50", s.scalar_value_surprise)
    _print_counter("scalar void (closed before game)", s.scalar_void)
    if s.unrecognised_payloads:
        print(f"  {'unrecognised payloads':<28} {s.unrecognised_payloads:>7}")


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        prog="load_kalshi",
        description=(
            "Load raw Kalshi snapshots into kalshi_markets, kalshi_quotes and "
            "kalshi_settlements. Idempotent: re-running over the same raw "
            "input leaves the warehouse unchanged (§0.4)."),
        epilog=(
            "examples:\n"
            "  python -m normalize.load_kalshi --dry-run\n"
            "  python normalize/load_kalshi.py --since 2026-09-01\n"
            "  python -m normalize.load_kalshi --rebuild\n"),
        formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument(
        "--since", metavar="YYYY-MM-DD",
        help="Skip raw partitions older than this UTC date. Partitions are "
             "named by the UTC capture date, not the ET game date, so widen "
             "the window by a day if you are chasing a specific game.")
    p.add_argument(
        "--rebuild", action="store_true",
        help="DELETE the three Kalshi tables before loading, then rebuild them "
             "from raw. Use after changing teams.csv or the parsing rules. "
             "Combined with --since it truncates everything and reloads only "
             "the window.")
    p.add_argument(
        "--dry-run", action="store_true",
        help="Parse raw and print the summary without writing anything. Opens "
             "the warehouse read-only, and not at all if it does not exist.")
    p.add_argument(
        "--db", metavar="PATH",
        help=f"Warehouse file to load into (default: {config.WAREHOUSE}).")
    p.add_argument(
        "--source", default=RAW_SOURCE, metavar="NAME",
        help=f"Raw source directory to read (default: {RAW_SOURCE}).")
    p.add_argument(
        "--allow-empty", action="store_true",
        help="Exit 0 when the raw archive holds no envelopes. Without this an "
             "empty load is an error, because 'loaded nothing' is the failure "
             "mode a scheduled job must not report as success (§0.5).")
    return p


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    if args.rebuild and args.since:
        print("WARNING: --rebuild with --since truncates the whole table and "
              "then reloads only the window; everything older is dropped.")
    # §0.5 the body runs inside runlog.run so a failure is recorded and then
    # re-raised -- a non-zero exit is the point, not a caught exception.
    with runlog.run("load_kalshi") as stats:
        with warehouse(args.db, dry_run=args.dry_run) as con:
            summary = load(con, since=args.since, dry_run=args.dry_run,
                           rebuild=args.rebuild, source=args.source,
                           allow_empty=args.allow_empty)
        stats.records = (summary.market_rows + summary.quote_rows
                         + summary.settlement_rows)
        stats.note = summary.note()
        _report(summary, dry_run=args.dry_run)
    return 0


if __name__ == "__main__":
    sys.exit(main())
