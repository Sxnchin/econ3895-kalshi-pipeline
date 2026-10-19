"""Tests for the failure modes that would silently corrupt the sample.

Not trivia tests. Each one here corresponds to something that was either
verified live against the API or actually broke during the build. No network,
no ODDS_API_KEY required.

    python -m pytest tests/ -q
"""
from __future__ import annotations

import datetime as dt
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from pipeline import db, teams  # noqa: E402
from pipeline.config import ET, UTC  # noqa: E402
from pipeline.timeutil import (closing_cutoff, game_date_et, iso_utc,  # noqa: E402
                               parse_utc, ticker_date_to_et_date)


# --------------------------------------------------------------------------
# §3.3 The timezone trap. This is the bug that loses every primetime game and
# does it silently, so it gets the most tests.
# --------------------------------------------------------------------------
class TestTimezoneTrap:
    def test_monday_night_kickoff_files_under_previous_et_date(self):
        """20:15 ET Monday is 00:15 UTC Tuesday. The ET date must win."""
        kick = parse_utc("2026-09-22T00:15:00Z")
        assert kick.date() == dt.date(2026, 9, 22)      # the UTC date...
        assert game_date_et(kick) == "2026-09-21"       # ...is NOT the label

    def test_season_opener_agrees_with_kalshi_ticker(self):
        """The real 2026 opener: NE @ SEA, commence 2026-09-10T00:15:00Z.

        Kalshi's event ticker is KXNFLGAME-26SEP09NESEA. If these two disagree
        the game does not match and is lost from the sample.
        """
        kick = parse_utc("2026-09-10T00:15:00Z")
        assert game_date_et(kick) == "2026-09-09"
        assert ticker_date_to_et_date("KXNFLGAME-26SEP09NESEA") == "2026-09-09"

    def test_sunday_afternoon_slate_is_same_day_in_both_zones(self):
        kick = parse_utc("2026-09-13T17:00:00Z")        # 13:00 ET
        assert game_date_et(kick) == "2026-09-13"

    @pytest.mark.parametrize("ticker,expected", [
        ("KXNFLGAME-26SEP21NYGLAR", "2026-09-21"),
        ("KXNFLGAME-25DEC07NOTB", "2025-12-07"),        # ambiguous team pair
        ("KXNCAAFGAME-26AUG27AUSCFUR", "2026-08-27"),
    ])
    def test_ticker_date_parsing(self, ticker, expected):
        assert ticker_date_to_et_date(ticker) == expected

    def test_naive_datetime_is_rejected_not_guessed(self):
        with pytest.raises(ValueError, match="naive"):
            game_date_et(dt.datetime(2026, 9, 21, 20, 15))

    def test_kalshi_zero_sentinel_is_none(self):
        assert parse_utc("0001-01-01T00:00:00Z") is None
        assert parse_utc("") is None
        assert parse_utc(None) is None

    def test_fractional_seconds_round_trip(self):
        assert iso_utc(parse_utc("2026-08-25T15:29:04.507519Z")) == \
            "2026-08-25T15:29:04Z"


# --------------------------------------------------------------------------
# §4 The closing window. "at or BEFORE the cutoff" -- an off-by-one here makes
# every closing price subtly invalid.
# --------------------------------------------------------------------------
class TestClosingWindow:
    def test_cutoff_is_offset_before_kickoff(self):
        kick = parse_utc("2026-09-22T00:15:00Z")
        assert iso_utc(closing_cutoff(kick, 5)) == "2026-09-22T00:10:00Z"

    def test_quote_exactly_at_cutoff_is_admissible(self):
        """'at or before' -- the boundary instant COUNTS."""
        kick = parse_utc("2026-09-22T00:15:00Z")
        cutoff = closing_cutoff(kick, 5)
        assert parse_utc("2026-09-22T00:10:00Z") <= cutoff

    def test_quote_one_second_after_cutoff_is_not(self):
        kick = parse_utc("2026-09-22T00:15:00Z")
        cutoff = closing_cutoff(kick, 5)
        assert not parse_utc("2026-09-22T00:10:01Z") <= cutoff


# --------------------------------------------------------------------------
# §3.2 Team identity. Every case here was observed in live data.
# --------------------------------------------------------------------------
class TestTeamIdentity:
    def test_rams_have_two_live_kalshi_codes(self):
        """`LA` in 2025 events, `LAR` in 2026 -- both inside KXNFLGAME."""
        assert teams.from_kalshi_code("LA") == "LAR"
        assert teams.from_kalshi_code("LAR") == "LAR"

    def test_jacksonville_is_JAC_on_kalshi(self):
        assert teams.from_kalshi_code("JAC") == "JAX"
        assert teams.from_kalshi_code("JAX") == "JAX"

    def test_washington_alias(self):
        assert teams.from_kalshi_code("WAS") == "WAS"
        assert teams.from_kalshi_code("WSH") == "WAS"

    @pytest.mark.parametrize("ambiguous", ["Los Angeles", "New York"])
    def test_ambiguous_display_titles_are_refused_not_guessed(self, ambiguous):
        """'Los Angeles' is LAC and LAR; 'New York' is NYG and NYJ.

        Guessing here would mislabel roughly half of those games.
        """
        with pytest.raises(teams.AmbiguousTeam):
            teams.from_name(ambiguous)

    def test_odds_api_full_names_resolve(self):
        assert teams.from_name("Los Angeles Rams") == "LAR"
        assert teams.from_name("Los Angeles Chargers") == "LAC"
        assert teams.from_name("New York Giants") == "NYG"
        assert teams.from_name("New York Jets") == "NYJ"

    def test_unknown_code_raises_rather_than_dropping_the_game(self):
        with pytest.raises(teams.UnknownTeam):
            teams.from_kalshi_code("ZZZ")

    def test_all_32_nfl_teams_present(self):
        nfl = [t for t in teams.load_teams() if t.league == "nfl"]
        assert len(nfl) == 32
        assert len({t.canonical_id for t in nfl}) == 32


# --------------------------------------------------------------------------
# §3.1 game_uid: sorted, unordered pair. Home/away must not leak into the key.
# --------------------------------------------------------------------------
class TestGameUid:
    def test_key_is_symmetric_in_the_team_pair(self):
        a = teams.game_uid("nfl", "2026-09-21", "NYG", "LAR")
        b = teams.game_uid("nfl", "2026-09-21", "LAR", "NYG")
        assert a == b == "nfl_2026-09-21_LAR-NYG"

    def test_team_cannot_play_itself(self):
        with pytest.raises(ValueError):
            teams.game_uid("nfl", "2026-09-21", "PHI", "PHI")

    def test_doubleheader_ordinal_changes_the_key(self):
        base = teams.game_uid("mlb", "2026-07-04", "NYY", "BOS")
        g2 = teams.game_uid("mlb", "2026-07-04", "NYY", "BOS", game_no=2)
        assert base != g2 and g2.endswith("_g2")


# --------------------------------------------------------------------------
# Ties. Verified live: KXNFLGAME-26AUG13INDNE settled result='scalar' at $0.50.
# A boolean outcome_win cannot represent this.
# --------------------------------------------------------------------------
class TestTieSettlement:
    def test_scalar_result_maps_to_half(self):
        from decimal import Decimal
        from normalize.load_kalshi import OUTCOME_WIN
        assert OUTCOME_WIN["yes"] == Decimal("1.00")
        assert OUTCOME_WIN["no"] == Decimal("0.00")
        assert OUTCOME_WIN["scalar"] == Decimal("0.50")

    def test_tie_still_sums_to_one_across_a_game(self):
        """§5's assertion survives a tie only because 0.5 + 0.5 == 1."""
        from decimal import Decimal
        from normalize.load_kalshi import OUTCOME_WIN
        assert OUTCOME_WIN["scalar"] * 2 == Decimal("1.00")

    def test_outcome_is_not_boolean(self):
        """A bool column would coerce a tie to True or False and corrupt it."""
        from normalize.load_kalshi import OUTCOME_WIN
        assert not isinstance(OUTCOME_WIN["scalar"], bool)


# --------------------------------------------------------------------------
# Odds conversion.
# --------------------------------------------------------------------------
class TestAmericanOdds:
    def test_underdog_and_favorite(self):
        from normalize.load_odds import american_to_implied
        assert american_to_implied(150) == pytest.approx(0.4)
        assert american_to_implied(-180) == pytest.approx(0.642857, abs=1e-5)

    def test_overround_is_positive_for_a_real_book_pair(self):
        """NE +150 / SEA -180, DraftKings, captured 2026-08-28."""
        from normalize.load_odds import american_to_implied
        total = american_to_implied(150) + american_to_implied(-180)
        assert total > 1.0
        assert total == pytest.approx(1.042857, abs=1e-5)

    def test_zero_is_not_a_price(self):
        from normalize.load_odds import american_to_implied
        with pytest.raises(ValueError):
            american_to_implied(0)


# --------------------------------------------------------------------------
# §0.4 Idempotency, and the DuckDB timestamp trap that broke candle discovery.
# --------------------------------------------------------------------------
class TestWarehouse:
    def test_upsert_twice_does_not_duplicate(self, tmp_path):
        wh = tmp_path / "t.duckdb"
        row = dict(market_ticker="X", result="scalar", settlement_value=0.5,
                   outcome_win=0.5, settled_at_utc=None, status="finalized")
        with db.session(wh) as con:
            for _ in range(3):
                db.upsert(con, "kalshi_settlements", [row], ("market_ticker",))
            n = con.execute("SELECT count(*) FROM kalshi_settlements").fetchone()[0]
        assert n == 1

    def test_aware_datetime_must_be_stripped_before_storage(self, tmp_path):
        """DuckDB TIMESTAMP is tz-naive and the binding rebases an AWARE value
        into local time. Storing naive-UTC is the contract (§0.3)."""
        wh = tmp_path / "t.duckdb"
        aware = dt.datetime(2026, 9, 22, 0, 15, tzinfo=UTC)
        with db.session(wh) as con:
            db.upsert(con, "odds_events", [dict(
                odds_event_id="e1", league="nfl", sport_key="americanfootball_nfl",
                commence_utc=aware.replace(tzinfo=None),
                game_date_et=dt.date(2026, 9, 21),
                home_team_raw="A", away_team_raw="B",
                home_team_id="LAR", away_team_id="NYG",
                first_seen_utc=aware.replace(tzinfo=None),
                last_seen_utc=aware.replace(tzinfo=None))], ("odds_event_id",))
            got = con.execute("SELECT commence_utc FROM odds_events").fetchone()[0]
        assert got == dt.datetime(2026, 9, 22, 0, 15)   # unshifted


# --------------------------------------------------------------------------
# Orderbook: both sides are BIDS, ascending, so best bid is the LAST element.
# Taking [0] yields the worst resting order and looks plausible.
# --------------------------------------------------------------------------
class TestOrderbook:
    BOOK = {"orderbook_fp": {
        "yes_dollars": [["0.5600", "583.00"], ["0.7000", "39.00"],
                        ["0.7600", "1113.88"]],
        "no_dollars": [["0.1400", "200.00"], ["0.1700", "39.00"],
                       ["0.2100", "3248.00"]]}}

    def test_best_bid_is_last_and_ask_is_complement(self):
        ob = self.BOOK["orderbook_fp"]
        best_yes_bid = float(ob["yes_dollars"][-1][0])
        best_no_bid = float(ob["no_dollars"][-1][0])
        yes_ask = 1.0 - best_no_bid
        assert best_yes_bid == pytest.approx(0.76)
        assert yes_ask == pytest.approx(0.79)     # matches yes_ask_dollars live
        assert yes_ask - best_yes_bid == pytest.approx(0.03)

    def test_taking_first_element_would_be_wrong(self):
        ob = self.BOOK["orderbook_fp"]
        assert float(ob["yes_dollars"][0][0]) != float(ob["yes_dollars"][-1][0])


# --------------------------------------------------------------------------
# Single-instance lock: an overlapping tick is normal, not a failure.
# --------------------------------------------------------------------------
class TestLock:
    def test_second_acquisition_is_refused(self):
        from pipeline.lock import LockBusy, single_instance
        with single_instance("pytest_lock_a"):
            with pytest.raises(LockBusy):
                with single_instance("pytest_lock_a"):
                    pass

    def test_lock_is_released_after_the_block(self):
        from pipeline.lock import single_instance
        with single_instance("pytest_lock_b"):
            pass
        with single_instance("pytest_lock_b"):
            pass    # must not raise


# --------------------------------------------------------------------------
# Scalar settlements are NOT all ties. Verified live 2026-10-19: Kalshi voided
# ~25 Oct 17 NCAAF markets on Oct 6 at $0.50, and every game was then played to
# a decisive result. A refund must never enter the sample as a 0.5 outcome.
# --------------------------------------------------------------------------
class TestScalarVoidVsTie:
    def _settle(self, ticker, event, close, value):
        from collections import defaultdict
        from normalize.load_kalshi import Summary, _ingest_settlement
        rec = {"status": "finalized", "result": "scalar", "event_ticker": event,
               "close_time": close, "settlement_value_dollars": value}
        out, summ = {}, Summary()
        _ingest_settlement(rec, ticker, parse_utc("2026-10-19T00:00:00Z"), out, summ)
        return out[ticker]["outcome_win"]

    def test_market_voided_before_its_game_is_not_an_outcome(self):
        assert self._settle("KXNCAAFGAME-26OCT17CINWVU-CIN", "KXNCAAFGAME-26OCT17CINWVU",
                            "2026-10-06T01:29:15Z", "0.5000") is None

    def test_half_settlement_after_the_game_is_a_tie(self):
        from decimal import Decimal
        assert self._settle("KXNFLGAME-26OCT11NYGWAS-NYG", "KXNFLGAME-26OCT11NYGWAS",
                            "2026-10-11T20:50:45Z", "0.5000") == Decimal("0.50")

    def test_fair_price_off_half_is_not_an_outcome(self):
        assert self._settle("KXNCAAFGAME-26OCT17CHSOCLEM-CLEM", "KXNCAAFGAME-26OCT17CHSOCLEM",
                            "2026-10-18T03:00:00Z", "0.9800") is None
