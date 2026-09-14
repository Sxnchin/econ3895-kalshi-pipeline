"""Central configuration. Every other module imports paths and constants from here.

Design principle: one definition of the closing window, one definition of the
raw layout, one definition of which leagues are in scope. Nothing else may
hardcode these.
"""
from __future__ import annotations

import os
from pathlib import Path
from zoneinfo import ZoneInfo

# --------------------------------------------------------------------------
# Paths
# --------------------------------------------------------------------------
ROOT = Path(os.environ.get("ECON3895_ROOT", Path(__file__).resolve().parent.parent))


def _load_dotenv(path: Path) -> None:
    """Minimal .env loader, applied at import.

    Cron and Task Scheduler start with a near-empty environment, so relying on
    the caller's shell to have exported ODDS_API_KEY is exactly how a collector
    silently stops working at 1am. A real environment variable always wins, so
    the scheduler can still override the file.
    """
    try:
        text = path.read_text(encoding="utf-8")
    except OSError:
        return
    for line in text.splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, _, val = line.partition("=")
        key, val = key.strip(), val.strip().strip('"').strip("'")
        if key and key not in os.environ:
            os.environ[key] = val


_load_dotenv(ROOT / ".env")
RAW_DIR = ROOT / "raw"
LOG_DIR = ROOT / "logs"
CONFIG_DIR = ROOT / "config"
EXPORT_DIR = ROOT / "export"
WAREHOUSE = ROOT / "warehouse.duckdb"
TEAMS_CSV = CONFIG_DIR / "teams.csv"
RUNLOG_CSV = LOG_DIR / "runs.csv"
SCHEMA_SQL = Path(__file__).resolve().parent / "schema.sql"

# --------------------------------------------------------------------------
# Time
# --------------------------------------------------------------------------
ET = ZoneInfo("America/New_York")
UTC = ZoneInfo("UTC")

# §4 The closing price is the last quote observed at or before
# commence_time - CLOSING_OFFSET_MIN.  Fixed once, applied identically to both
# sources.  Sensitivity to this choice is tested by rebuilding with a different
# value -- never by changing what is collected.
CLOSING_OFFSET_MIN = 5

# Alternate offsets the paired build also materialises, for the robustness
# table in the paper. Keep CLOSING_OFFSET_MIN in this list.
SENSITIVITY_OFFSETS_MIN = (0, 5, 15, 60)

# --------------------------------------------------------------------------
# Leagues in scope
# --------------------------------------------------------------------------
# kalshi_series : the ONLY series that is a single-game moneyline. Sibling
#                 series (KXNFLSPREAD, KXNFL1H, KXNFLTOTAL, ...) are excluded
#                 by exact-match on this ticker, never by substring.
# odds_sport    : The Odds API sport key.
LEAGUES: dict[str, dict] = {
    "nfl": {
        "kalshi_series": "KXNFLGAME",
        "odds_sport": "americanfootball_nfl",
        "priority": 1,
        "expect_teams": 32,
    },
    "ncaaf": {
        "kalshi_series": "KXNCAAFGAME",
        "odds_sport": "americanfootball_ncaaf",
        "priority": 2,
        "expect_teams": None,  # FBS membership churns; do not assert a count
    },
    "nba": {
        "kalshi_series": "KXNBAGAME",
        "odds_sport": "basketball_nba",
        "priority": 3,
        "expect_teams": 30,
    },
    "nhl": {
        "kalshi_series": "KXNHLGAME",
        "odds_sport": "icehockey_nhl",
        "priority": 4,
        "expect_teams": 32,
    },
}

# Leagues the collectors actually poll right now. Add "nba"/"nhl" in October.
ACTIVE_LEAGUES = ("nfl", "ncaaf")


def series_to_league() -> dict[str, str]:
    return {v["kalshi_series"]: k for k, v in LEAGUES.items()}


def sport_to_league() -> dict[str, str]:
    return {v["odds_sport"]: k for k, v in LEAGUES.items()}


# --------------------------------------------------------------------------
# APIs
# --------------------------------------------------------------------------
KALSHI_BASE = "https://api.elections.kalshi.com/trade-api/v2"
ODDS_BASE = "https://api.the-odds-api.com/v4"

# Kalshi market data is unauthenticated and free -> poll generously.
KALSHI_PAGE_LIMIT = 200
KALSHI_TIMEOUT = 30
KALSHI_MAX_CANDLES = 5000  # hard API cap, verified: exceeding it returns HTTP 400

# The Odds API is metered -> poll deliberately. See docs/quota.md.
ODDS_REGIONS = "us"
ODDS_MARKETS = "h2h"
ODDS_ODDS_FORMAT = "american"  # store raw American odds; de-vig at analysis time
ODDS_TIMEOUT = 30

# §4 primary comparison line. Pinnacle is not in the Odds API `us` region;
# it is `eu`. If the tier does not include it, the consensus median across all
# captured books is used instead -- build_paired computes both.
PRIMARY_BOOK_PREFERENCE = ("pinnacle", "betonlineag", "lowvig")

# Adaptive scheduling (§4)
BURST_WINDOW_MIN = 45      # inside T-45min -> collect every run (1-min cadence)
BASE_INTERVAL_MIN = 10     # outside the burst window -> collect every 10 min
LOOKAHEAD_HOURS = 6        # games considered "upcoming" for the cadence decision

# --------------------------------------------------------------------------
# Odds API quota budget -- the binding constraint on this project
# --------------------------------------------------------------------------
# MEASURED 2026-08-27: the project key is on the FREE tier, 500 requests/month,
# and one /odds call costs exactly 1 credit (us x h2h) while returning the ENTIRE
# slate -- 272 NFL events in one response. The spec's 10-minute baseline polling
# would cost ~4,320/month/sport, which is 8.6x the allowance.
#
# So the collector is SLOT-TARGETED rather than periodic: NFL kickoffs cluster
# into a handful of distinct times per week (Thu 20:15, Sun 13:00, Sun 16:05,
# Sun 16:25, Sun 20:20, Mon 20:15 ET), and one call captures every game sharing
# a slot. Firing a small ladder of calls before each distinct kickoff time buys
# the closing line for every game at a fraction of the periodic cost.
# Set ODDS_MONTHLY_BUDGET in .env when the department upgrades the tier -- that
# is the ONLY change needed to move from the free 500 to 20,000.
ODDS_MONTHLY_BUDGET = int(os.environ.get("ODDS_MONTHLY_BUDGET", "500"))
# Never spend below this; reserved for scores.py and manual recovery.
ODDS_BUDGET_RESERVE = int(os.environ.get("ODDS_BUDGET_RESERVE", "60"))
# Minutes before each distinct kickoff at which to spend one call. The closing
# price (CLOSING_OFFSET_MIN) must be in this ladder, and the entries around it
# are what make the sensitivity analysis in SENSITIVITY_OFFSETS_MIN possible.
ODDS_TARGET_OFFSETS_MIN = (1440, 360, 60, 15, 5, 1)

# --------------------------------------------------------------------------
# Two-speed collection
# --------------------------------------------------------------------------
# BASELINE: a steady hourly pulse, so there is a visible price path and a
# regular "it works" signal -- but only while a kickoff is near enough for the
# lines to be worth anything. Measured 2026-08-28: two captures 6.4 minutes
# apart, ~20h before the earliest kickoff, differed on 2 of 830 quotes (0.2%).
# Polling a frozen line costs credits and buys nothing, hence the horizon.
ODDS_BASELINE_INTERVAL_MIN = int(os.environ.get("ODDS_BASELINE_INTERVAL_MIN", "60"))
# Hours before kickoff that the hourly pulse switches on. THIS IS THE COST DIAL.
# Measured against the real 117-slot NFL season (one call covers every game):
#     12h horizon -> ~2,600 credits/season   24h -> ~3,300   always-on -> ~4,700
#     the ladder alone                       ->   ~700
# NCAAF roughly doubles all of it. The free tier supplies ~2,250 over the whole
# season, so 12 is the largest value that is honest on the free tier for ONE
# league. Raise to 36 once the 20K tier is live -- that is the only change
# needed, and ODDS_MONTHLY_BUDGET guards the mistake either way.
ODDS_BASELINE_HORIZON_H = int(os.environ.get("ODDS_BASELINE_HORIZON_H", "12"))

# RAPID: inside this window the line is actually moving and every observation is
# research-grade, so cadence goes to the tick interval. This is the window the
# closing price is drawn from, so it is the one place we deliberately overspend.
ODDS_RAPID_WINDOW_MIN = int(os.environ.get("ODDS_RAPID_WINDOW_MIN", "15"))
ODDS_RAPID_INTERVAL_MIN = int(os.environ.get("ODDS_RAPID_INTERVAL_MIN", "1"))

# Where collection notices go: "baseline" (hourly pulses + entering/leaving
# rapid mode, but NOT every rapid tick), "all", or "none". Rapid mode fires
# every minute; notifying on each would be 15 buzzes per kickoff and would train
# you to ignore the channel that also carries the outage alerts.
ODDS_NOTIFY_MODE = os.environ.get("ODDS_NOTIFY_MODE", "baseline")
ODDS_NOTIFY_CHANNEL = os.environ.get("ODDS_NOTIFY_CHANNEL", "ntfy")
# A cron tick can be late; accept a target that came due within this many
# minutes. Wider than the tick interval, narrower than the gap between targets.
ODDS_SLOT_TOLERANCE_MIN = 4
# Collect regardless if the on-disk slate is older than this, so the kickoff
# schedule cannot go stale (postponements, newly listed games).
ODDS_REFRESH_HOURS = 12
# Abandon the ladder for slots further out than this; they get refreshed later.
ODDS_SLOT_HORIZON_HOURS = 30

# Freshness thresholds for the dashboard (minutes since last successful write)
FRESHNESS_RED_MIN = {
    "kalshi_markets": 20,
    "odds_snapshot": 30,
    "scores": 60 * 30,
    "kalshi_candles": 60 * 30,
}

COLLECTORS = ("kalshi_markets", "odds_snapshot", "scores", "kalshi_candles")

USER_AGENT = "econ3895-research/1.0 (UNC Charlotte; academic data collection)"


def odds_api_key() -> str:
    """Read the Odds API key, failing loudly (§0.5) rather than silently no-op."""
    key = os.environ.get("ODDS_API_KEY", "").strip()
    if not key:
        raise RuntimeError(
            "ODDS_API_KEY is not set. Copy .env.example to .env and fill it in, "
            "or export it in the cron/Task Scheduler environment."
        )
    return key
