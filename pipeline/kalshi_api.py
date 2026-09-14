"""Thin, unauthenticated Kalshi market-data client.

Verified against the live API on 2026-08-27:
  * GET /series?category=Sports          -> 3584 series, single response, no cursor
  * GET /events?series_ticker=&with_nested_markets=true  -> cursor-paginated
  * GET /markets?series_ticker=&status=  -> cursor-paginated
  * GET /markets/{ticker}/orderbook      -> unauthenticated, 200
  * GET /markets/trades?ticker=          -> unauthenticated, 200
  * GET /series/{s}/markets/{m}/candlesticks -> unauthenticated; HTTP 400 if the
    requested range would exceed 5000 candles (config.KALSHI_MAX_CANDLES)

This module performs HTTP and pagination only. It does not interpret payloads --
that is the normalizer's job, and raw capture must see the API objects verbatim.
"""
from __future__ import annotations

import time
from typing import Iterator

import requests

from .config import (KALSHI_BASE, KALSHI_PAGE_LIMIT, KALSHI_TIMEOUT,
                     USER_AGENT)

RETRY_STATUS = {429, 500, 502, 503, 504}


class KalshiError(RuntimeError):
    pass


def _session() -> requests.Session:
    s = requests.Session()
    s.headers.update({"User-Agent": USER_AGENT, "Accept": "application/json"})
    return s


_SESSION = _session()


def get(path: str, params: dict | None = None, *, retries: int = 4) -> dict:
    """GET with bounded exponential backoff. Raises (loudly) on final failure."""
    url = f"{KALSHI_BASE}{path}"
    delay = 1.0
    last = None
    for attempt in range(retries + 1):
        try:
            r = _SESSION.get(url, params=params or {}, timeout=KALSHI_TIMEOUT)
            if r.status_code == 200:
                return r.json()
            if r.status_code not in RETRY_STATUS:
                raise KalshiError(
                    f"GET {url} params={params} -> HTTP {r.status_code}: "
                    f"{r.text[:300]}")
            last = f"HTTP {r.status_code}: {r.text[:200]}"
        except requests.RequestException as exc:
            last = f"{type(exc).__name__}: {exc}"
        if attempt < retries:
            time.sleep(delay)
            delay = min(delay * 2, 16)
    raise KalshiError(f"GET {url} params={params} failed after "
                      f"{retries + 1} attempts: {last}")


def _paginate(path: str, params: dict, key: str,
              max_pages: int = 200) -> Iterator[dict]:
    """Follow Kalshi's opaque `cursor` until it is empty or absent.

    Kalshi returns cursor="" (not null, not absent) on the final page.
    """
    p = dict(params)
    p.setdefault("limit", KALSHI_PAGE_LIMIT)
    seen_cursors: set[str] = set()
    for _ in range(max_pages):
        body = get(path, p)
        for item in body.get(key) or []:
            yield item
        cur = (body.get("cursor") or "").strip()
        if not cur or cur in seen_cursors:
            return
        seen_cursors.add(cur)
        p["cursor"] = cur
    raise KalshiError(f"pagination on {path} exceeded {max_pages} pages -- "
                      f"refusing to loop forever")


def iter_series(category: str = "Sports") -> Iterator[dict]:
    body = get("/series", {"category": category})
    yield from body.get("series") or []


def iter_events(series_ticker: str, *, with_nested_markets: bool = True,
                status: str | None = None) -> Iterator[dict]:
    params: dict = {"series_ticker": series_ticker}
    if with_nested_markets:
        params["with_nested_markets"] = "true"
    if status:
        params["status"] = status
    yield from _paginate("/events", params, "events")


def iter_markets(series_ticker: str | None = None, *,
                 event_ticker: str | None = None,
                 status: str | None = None) -> Iterator[dict]:
    params: dict = {}
    if series_ticker:
        params["series_ticker"] = series_ticker
    if event_ticker:
        params["event_ticker"] = event_ticker
    if status:
        params["status"] = status
    yield from _paginate("/markets", params, "markets")


def orderbook(ticker: str, depth: int = 10) -> dict:
    return get(f"/markets/{ticker}/orderbook", {"depth": depth})


def candlesticks(series_ticker: str, market_ticker: str, start_ts: int,
                 end_ts: int, period_interval: int = 1) -> dict:
    """1-minute OHLC. period_interval is in MINUTES (1, 60, 1440).

    The caller must keep (end_ts - start_ts) / (60 * period_interval) under
    config.KALSHI_MAX_CANDLES; the API rejects wider ranges with HTTP 400.
    """
    return get(
        f"/series/{series_ticker}/markets/{market_ticker}/candlesticks",
        {"start_ts": start_ts, "end_ts": end_ts,
         "period_interval": period_interval},
    )
