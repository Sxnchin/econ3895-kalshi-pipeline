"""The Odds API client -- metered, so every call is accounted for.

Verified live on 2026-08-27 with the project key:

  GET /v4/sports/                                      cost 0, lists sports
  GET /v4/sports/americanfootball_nfl/odds             cost 1  (us x h2h)
      -> 272 upcoming NFL events in a SINGLE response, 9 bookmakers
  Quota headers returned on every call:
      x-requests-remaining, x-requests-used, x-requests-last

The project key is on the FREE tier: 500 requests/month. The spec's baseline of
10-minute polling would need ~4,320/month/sport -- 8.6x over budget. The
collector is therefore slot-targeted and quota-aware rather than periodic; see
docs/quota.md and collectors/odds_snapshot.py.

Cost model: one call costs 1 credit PER REGION PER MARKET. `us` x `h2h` = 1.
Adding `eu` (the only region carrying Pinnacle) would double every call, so the
sharp-book comparison uses the consensus median instead (§4).
"""
from __future__ import annotations

import json
import time
from dataclasses import dataclass, asdict
from typing import Any

import requests

from .config import (LOG_DIR, ODDS_BASE, ODDS_MARKETS, ODDS_ODDS_FORMAT,
                     ODDS_REGIONS, ODDS_TIMEOUT, USER_AGENT, odds_api_key)
from .timeutil import iso_utc, now_utc

RETRY_STATUS = {429, 500, 502, 503, 504}
QUOTA_STATE = LOG_DIR / "odds_quota.json"


class OddsApiError(RuntimeError):
    pass


class OddsQuotaExhausted(OddsApiError):
    """The monthly allowance is spent. Not a bug -- a budget event."""


@dataclass(frozen=True)
class Quota:
    """Parsed from the response headers. `last` is the cost of the call just made."""
    remaining: int | None
    used: int | None
    last: int | None
    observed_utc: str

    @classmethod
    def from_headers(cls, h) -> "Quota":
        def _i(k):
            v = h.get(k)
            try:
                return int(v)
            except (TypeError, ValueError):
                return None
        return cls(_i("x-requests-remaining"), _i("x-requests-used"),
                   _i("x-requests-last"), iso_utc(now_utc()))


_SESSION = requests.Session()
_SESSION.headers.update({"User-Agent": USER_AGENT, "Accept": "application/json"})


def _persist_quota(q: Quota) -> None:
    """Record the newest quota reading so the collector can budget WITHOUT
    spending a call to find out how much is left."""
    try:
        LOG_DIR.mkdir(parents=True, exist_ok=True)
        QUOTA_STATE.write_text(json.dumps(asdict(q), indent=1), encoding="utf-8")
    except OSError as exc:
        print(f"WARN: could not persist quota state: {exc}", flush=True)


def last_known_quota() -> Quota | None:
    """The most recent reading, or None if no call has ever been made."""
    try:
        d = json.loads(QUOTA_STATE.read_text(encoding="utf-8"))
        return Quota(d.get("remaining"), d.get("used"), d.get("last"),
                     d.get("observed_utc", ""))
    except (OSError, json.JSONDecodeError, TypeError):
        return None


def _get(path: str, params: dict, *, retries: int = 3) -> tuple[Any, Quota]:
    url = f"{ODDS_BASE}{path}"
    p = dict(params)
    p["apiKey"] = odds_api_key()
    delay = 1.0
    last_err = None
    for attempt in range(retries + 1):
        try:
            r = _SESSION.get(url, params=p, timeout=ODDS_TIMEOUT)
        except requests.RequestException as exc:
            last_err = f"{type(exc).__name__}: {exc}"
        else:
            q = Quota.from_headers(r.headers)
            if q.remaining is not None or q.used is not None:
                _persist_quota(q)
            if r.status_code == 200:
                return r.json(), q
            # 401 must name the fix, not surface a raw traceback.
            if r.status_code == 401:
                raise OddsApiError(
                    "The Odds API rejected the key (401). Check ODDS_API_KEY in "
                    ".env or the scheduler environment. Response: "
                    f"{r.text[:200]}")
            if r.status_code == 422:
                raise OddsApiError(
                    f"The Odds API rejected the request (422) -- usually an "
                    f"unknown sport key or bad params. url={url} "
                    f"params={ {k: v for k, v in p.items() if k != 'apiKey'} } "
                    f"body={r.text[:200]}")
            if r.status_code == 429:
                raise OddsQuotaExhausted(
                    f"Quota exhausted or rate-limited (429). remaining="
                    f"{q.remaining}. Body: {r.text[:200]}")
            if r.status_code not in RETRY_STATUS:
                raise OddsApiError(
                    f"GET {url} -> HTTP {r.status_code}: {r.text[:300]}")
            last_err = f"HTTP {r.status_code}: {r.text[:200]}"
        if attempt < retries:
            time.sleep(delay)
            delay = min(delay * 2, 8)
    raise OddsApiError(f"GET {url} failed after {retries + 1} attempts: {last_err}")


def get_odds(sport: str, *, regions: str = ODDS_REGIONS,
             markets: str = ODDS_MARKETS,
             odds_format: str = ODDS_ODDS_FORMAT) -> tuple[list[dict], Quota]:
    """All upcoming events for one sport, with every bookmaker's h2h prices.

    One call returns the whole slate -- 272 NFL events were returned on
    2026-08-27 -- so cost is per call, not per game.
    """
    body, q = _get(f"/sports/{sport}/odds",
                   {"regions": regions, "markets": markets,
                    "oddsFormat": odds_format})
    if not isinstance(body, list):
        raise OddsApiError(f"expected a list of events, got {type(body).__name__}")
    return body, q


def get_scores(sport: str, days_from: int = 3) -> list[dict]:
    """Final scores. The vendor caps daysFrom at 3.

    Signature kept positional for collectors/scores.py, which resolves this
    function by name.
    """
    if not 1 <= int(days_from) <= 3:
        raise ValueError(f"daysFrom must be 1..3 (vendor cap), got {days_from}")
    body, _q = _get(f"/sports/{sport}/scores",
                    {"daysFrom": int(days_from), "dateFormat": "iso"})
    if not isinstance(body, list):
        raise OddsApiError(f"expected a list of events, got {type(body).__name__}")
    return body


def get_sports() -> list[dict]:
    """Free (cost 0) -- useful as a key/liveness check."""
    body, _ = _get("/sports/", {})
    return body
