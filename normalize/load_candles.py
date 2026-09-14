#!/usr/bin/env python3
"""raw/kalshi_candles -> kalshi_candles.

The PRIMARY Kalshi closing-price source. Candles carry per-minute `yes_bid` and
`yes_ask` back to the market's open instant, so the closing quote can be
reconstructed exactly for any cutoff, independent of how often the 5-minute
poller happened to fire (docs/VERIFIED_API.md). The poller is the safety net;
this table is the measurement.

Two shape facts that are easy to get wrong:

  * `end_period_ts` is the period END, in unix seconds. The schema stores
    `period_start`, so the interval is subtracted. Getting this backwards
    shifts every closing price by one bar -- a silent, uniform bias.
  * A minute with no trades still produces a candle, but its `price` block
    carries only `previous_dollars` (no open/high/low/close). The QUOTES are
    still present and are what we actually want, so such a bar is kept with a
    NULL trade price rather than dropped.
"""
from __future__ import annotations

import argparse
import datetime as dt
import sys
from collections import Counter
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from normalize import dollars, fixed_point, payload_records  # noqa: E402
from pipeline import config as cfg, db, rawio, runlog  # noqa: E402

UTC = dt.timezone.utc
BATCH = 20_000


def _row(payload: dict, ticker: str, interval_min: int) -> dict | None:
    end_ts = payload.get("end_period_ts")
    if not isinstance(end_ts, (int, float)):
        return None
    # end_period_ts is the period END; the schema stores the START.
    start = dt.datetime.fromtimestamp(int(end_ts), UTC) - dt.timedelta(
        minutes=interval_min)
    price = payload.get("price") or {}
    bid = payload.get("yes_bid") or {}
    ask = payload.get("yes_ask") or {}
    return {
        "market_ticker": ticker,
        "period_start": start.replace(tzinfo=None),   # naive UTC (§0.3)
        "interval_min": interval_min,
        "open_p": dollars(price.get("open_dollars"), "open"),
        "high_p": dollars(price.get("high_dollars"), "high"),
        "low_p": dollars(price.get("low_dollars"), "low"),
        "close_p": dollars(price.get("close_dollars"), "close"),
        "yes_bid_close": dollars(bid.get("close_dollars"), "yes_bid"),
        "yes_ask_close": dollars(ask.get("close_dollars"), "yes_ask"),
        "volume": fixed_point(payload.get("volume_fp"), "volume"),
        "open_interest": fixed_point(payload.get("open_interest_fp"), "oi"),
    }


def load(con, *, since: str | None, source: str, dry_run: bool) -> Counter:
    st = Counter()
    pending: dict[tuple, dict] = {}
    key = ("market_ticker", "period_start", "interval_min")

    # Bulk path. db.upsert()'s executemany is fine for the hundreds of rows the
    # other loaders produce, but candles arrive by the hundred thousand -- one
    # market's full life is ~9,600 one-minute bars, and a season is millions.
    # Registering a frame and letting DuckDB do a single set-based INSERT turns
    # minutes into seconds; row-at-a-time was measured too slow to finish.
    cols = ("market_ticker", "period_start", "interval_min", "open_p", "high_p",
            "low_p", "close_p", "yes_bid_close", "yes_ask_close", "volume",
            "open_interest")
    updates = ", ".join(f"{c}=excluded.{c}" for c in cols if c not in key)
    sql = (f"INSERT INTO kalshi_candles ({', '.join(cols)}) "
           f"SELECT {', '.join(cols)} FROM _candles_batch "
           f"ON CONFLICT ({', '.join(key)}) DO UPDATE SET {updates}")

    def flush():
        if pending and not dry_run:
            frame = pd.DataFrame(list(pending.values()), columns=list(cols))
            # Decimals survive as objects; cast to float for the DECIMAL(9,4)
            # columns so DuckDB binds one type per column instead of guessing.
            for c in ("open_p", "high_p", "low_p", "close_p",
                      "yes_bid_close", "yes_ask_close"):
                frame[c] = frame[c].astype("float64")
            con.register("_candles_batch", frame)
            try:
                con.execute(sql)
            finally:
                con.unregister("_candles_batch")
        st["upserted"] += len(pending)
        pending.clear()

    for env in rawio.iter_raw(source, since_date=since):
        req = env.get("_request") or {}
        ticker = req.get("market_ticker")
        interval = req.get("period_interval") or req.get("interval") or 1
        if not ticker:
            st["envelope_without_ticker"] += 1
            continue
        try:
            interval = int(interval)
        except (TypeError, ValueError):
            interval = 1
        for payload in payload_records(env.get("payload")):
            st["candles_read"] += 1
            row = _row(payload, ticker, interval)
            if row is None:
                st["candle_without_end_ts"] += 1
                continue
            if row["close_p"] is None:
                # No trade that minute. The quotes are still real -- keep it.
                st["no_trade_bars"] += 1
            pending[(row["market_ticker"], row["period_start"],
                     row["interval_min"])] = row
            if len(pending) >= BATCH:
                flush()
    flush()
    st["markets"] = len({k[0] for k in pending} | set())
    return st


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description=__doc__,
                                formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--since", metavar="YYYY-MM-DD")
    p.add_argument("--rebuild", action="store_true",
                   help="truncate kalshi_candles before loading")
    p.add_argument("--dry-run", action="store_true")
    p.add_argument("--db", default=str(cfg.WAREHOUSE))
    p.add_argument("--source", default="kalshi_candles")
    p.add_argument("--allow-empty", action="store_true",
                   help="exit 0 when no candle envelopes exist yet")
    a = p.parse_args(argv)

    with runlog.run("load_candles") as rs:
        with db.session(a.db, read_only=False) as con:
            if a.rebuild and not a.dry_run:
                con.execute("DELETE FROM kalshi_candles")
            st = load(con, since=a.since, source=a.source, dry_run=a.dry_run)
            n = con.execute(
                "SELECT count(*) FROM kalshi_candles").fetchone()[0]
            print("load_candles")
            print(f"  candles read               {st['candles_read']:>8}")
            print(f"  upserted                   {st['upserted']:>8}")
            print(f"  bars with no trade         {st['no_trade_bars']:>8}"
                  "   (quotes kept, trade price NULL)")
            for k in ("envelope_without_ticker", "candle_without_end_ts"):
                if st[k]:
                    print(f"  {k:<26} {st[k]:>8}")
            print(f"  table now holds            {n:>8}")
            if not st["candles_read"] and not a.allow_empty:
                print("ERROR: no candles found in raw. Run "
                      "collectors/kalshi_candles.py first, or pass "
                      "--allow-empty.", file=sys.stderr)
                return 1
            rs.records = st["upserted"]
            rs.note = f"read={st['candles_read']} upserted={st['upserted']}"
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
