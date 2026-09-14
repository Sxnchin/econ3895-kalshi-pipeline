# Verified API behaviour — probed live 2026-08-27

Everything in this file was observed against the live APIs, not read from docs.
Where it contradicts the original spec, **this file wins** and the contradiction
is called out. Re-probe before trusting any of it after a season boundary.

---

## Kalshi (`https://api.elections.kalshi.com/trade-api/v2`)

Unauthenticated and free for all market data used here.

| Endpoint | Status | Notes |
|---|---|---|
| `GET /series?category=Sports` | 200 | **3584** series in ONE response, no cursor |
| `GET /events?series_ticker=&with_nested_markets=true` | 200 | cursor-paginated, 200/page |
| `GET /markets?series_ticker=&status=` | 200 | cursor-paginated |
| `GET /markets/{t}/orderbook?depth=` | 200 | unauthenticated |
| `GET /markets/trades?ticker=` | 200 | unauthenticated, tick-level with `created_time` |
| `GET /series/{s}/markets/{m}/candlesticks` | 200 | unauthenticated; **HTTP 400 if range > 5000 candles** |

`cursor` is `""` (empty string) on the final page, not null and not absent.

### Series filtering is not optional
`category=Sports` returns 3584 series; **1227** of them contain `GAME`. There are
~280 NFL-related series. Exactly **one** is the single-game moneyline:
`KXNFLGAME`. Siblings that must be excluded include `KXNFLSPREAD`, `KXNFLTOTAL`,
`KXNFL1H`, `KXNFL1Q`, `KXNFLPREPACK*`, `KXNFLCOMBO`, `KXNFLMATCHUP`,
`KXNFLWINS-*`, `KXNFLEXACTWINS*`. **Match the series ticker exactly** — a
substring match on `NFL` pulls in ~280 wrong series.

Confirmed game series: `KXNFLGAME`, `KXNCAAFGAME`, `KXNBAGAME`, `KXNHLGAME`,
`KXMLBGAME`.

### Prices are decimal-dollar STRINGS, not integer cents
> **Contradicts the spec**, which specified `kalshi_spread_cents`.

Market objects carry `yes_bid_dollars`, `yes_ask_dollars`, `no_bid_dollars`,
`no_ask_dollars`, `last_price_dollars`, `previous_price_dollars` — all strings
like `"0.8400"` (4 dp). Size/volume fields are `_fp` fixed-point strings
(`open_interest_fp`, `volume_fp`, `volume_24h_fp`, `yes_bid_size_fp`).
`price_level_structure` is `"linear_cent"` today with `price_ranges` step
`0.0100`, but the field exists precisely because that can change. Store
`DECIMAL(9,4)` probabilities; never `INTEGER` cents.

### Ties settle `result: "scalar"` at $0.50
> **Contradicts the spec**, which assumed a binary outcome.

Of 68 finalized KXNFLGAME markets: `yes` 33, `no` 33, **`scalar` 2**. The scalar
pair is `KXNFLGAME-26AUG13INDNE-{IND,NE}`, each with
`settlement_value_dollars: "0.5000"` — the game tied. `outcome_win` must be
`DECIMAL(3,2)` taking 1 / 0 / **0.5**, not a boolean. The spec assertion
"`outcome_win` sums to exactly 1 per `game_uid`" still holds (0.5 + 0.5 = 1).

Ties are a *research* decision too: favorite-longshot calibration usually drops
or pushes them. Flag them, do not silently bucket them.

### `occurrence_datetime` is NOT kickoff — do not use it
For `KXNFLGAME-26SEP21NYGLAR-LAR` (an 8:15pm ET Monday game):
`occurrence_datetime = 2026-09-22T03:15:00Z` — three hours *after* kickoff, and
exactly equal to `expected_expiration_time`. For a settled market it instead sat
10 seconds after `close_time`. It is an expiry estimate, not a start time.

**The Odds API `commence_time` is the authoritative kickoff.** Kalshi's value is
stored for reference only.

### `yes_sub_title` / `no_sub_title` are unreliable
`KXNFLGAME-26AUG27PITBUF-PIT` reports `yes_sub_title: "Pittsburgh"` and
`no_sub_title: "PIT Steelers"` — both sides labelled Pittsburgh. On
`...NYGLAR-LAR`, `no_sub_title` is `"Los Angeles R"` while `rules_primary` says
"If Los Angeles R wins ... resolves to Yes". **Never use these for identity.**
The market-ticker suffix is authoritative.

### Orderbook shape — best bid is the LAST element

`GET /markets/{ticker}/orderbook?depth=5` returns only `orderbook_fp`, with two
arrays of `[price_string, size_string]`:

```json
{"orderbook_fp": {
   "yes_dollars": [["0.5600","583.00"], ..., ["0.7600","1113.88"]],
   "no_dollars":  [["0.1400","200.00"], ..., ["0.2100","3248.00"]]}}
```

Three traps:

1. **Both arrays are BIDS.** There is no ask array. The YES ask is derived:
   `yes_ask = 1 - best_no_bid`. Verified live on
   `KXNFLGAME-26SEP21NYGLAR-LAR`: best no bid `0.2100` → `yes_ask = 0.7900`,
   exactly matching the market object's `yes_ask_dollars`.
2. **Arrays are sorted ASCENDING**, so the best (highest) bid is the **last**
   element, not the first. Taking `[0]` silently yields the worst resting order
   in the book — which would look plausible and be wrong in every row.
3. Prices and sizes are both strings; sizes are fixed-point (`"1113.88"`).

The closing spread is therefore
`kalshi_spread = yes_ask - yes_bid = (1 - best_no_bid) - best_yes_bid`
= `0.7900 - 0.7600 = 0.0300` in the verified example. In **dollars**, not cents.

### Candlesticks carry BID/ASK, back to market open — the Kalshi closing price is reconstructable

> **This changes the build order.** See the correction at the bottom of
> `docs/SPEC.md`.

`GET /series/{s}/markets/{m}/candlesticks?period_interval=1` returns, per minute:

```json
{"end_period_ts": 1787864400,
 "price":   {"open_dollars","high_dollars","low_dollars","close_dollars","mean_dollars","previous_dollars"},
 "yes_bid": {"open_dollars","high_dollars","low_dollars","close_dollars"},
 "yes_ask": {"open_dollars","high_dollars","low_dollars","close_dollars"},
 "volume_fp": "482.26", "open_interest_fp": "121554.30"}
```

`yes_bid` and `yes_ask` are **quotes**, not just trades. Verified on
`KXNFLGAME-26AUG27PITBUF-PIT`, walking back in 4999-minute chunks:

| chunk (UTC) | candles | first candle |
|---|---|---|
| 08-24 15:41 → 08-28 03:00 | 2677 | 08-24 15:41 |
| 08-21 04:22 → 08-24 15:41 | 4058 | 08-21 04:22 |
| 08-17 17:03 → 08-21 04:22 | 2911 | **08-18 01:06** |
| 08-14 05:44 → 08-17 17:03 | 0 | (pre-open, returns empty, not an error) |

**9,646 one-minute records covering the market's entire life** — the first
candle is 08-18 01:06, one minute after the market's `open_time` of
`2026-08-18T01:05:00Z`.

Consequences:

1. **The Kalshi closing price does not depend on our polling cadence.** For any
   cutoff, the exact minute-resolution bid/ask/last can be reconstructed after
   the fact. The 5-minute `kalshi_markets.py` poller is a liveness and
   redundancy mechanism, not the primary closing-price source.
2. **But it expires.** Candles are only fetchable while the market is listed,
   and archived markets return nothing at all. The retroactive path has a
   deadline, so `kalshi_candles.py` is critical-path, not optional cleanup.
3. Chunk requests at ≤ 4999 minutes; wider ranges are rejected with HTTP 400.
   A pre-open chunk returns an empty list, which is normal.

**Trap: do not blindly take the last candle.** After expiry the book empties and
the final candles read `yes_ask.close = 1.0000`, `yes_bid.close = 0.0000` — a
full-width spread that is not a real quote. Always select the last candle at or
before the cutoff, and treat a spread near 1.00 as a non-quote.

The `/markets/trades` endpoint is likewise retroactive and tick-level
(`created_time`, `yes_price_dollars`, `no_price_dollars`, `taker_side`,
`count_fp`), newest-first and cursor-paginated. 12,000 trades came back in 12
pages for the same market. Useful as an independent cross-check on the candle
close, but a trade price is not a quote — keep the distinction in the paper.

### Archived markets are GONE
> **Contradicts the spec's build order**, which ranks Kalshi third because
> "Kalshi candlesticks can be backfilled".

`GET /events/KXNFLGAME-26JAN25LASEA?with_nested_markets=true` → `"markets": []`.
`GET /markets?event_ticker=KXNFLGAME-26JAN25LASEA` → `{"markets":[]}`.
Once an event ages out, its markets are unretrievable — so candlesticks cannot
be fetched for them either. **Both sides are unrecoverable.** Candle backfill
only works for markets still listed, so `kalshi_markets.py` must be scheduled
alongside `odds_snapshot.py`, not after it.

### Team codes: derive per series, never split the event ticker
`KXNFLGAME` emits **32** codes:
`ARI ATL BAL BUF CAR CHI CIN CLE DAL DEN DET GB HOU IND JAC KC LAC LAR LV MIA
MIN NE NO NYG NYJ PHI PIT SEA SF TB TEN WAS`

plus `LA` in archived 2025 events → **33 distinct codes for 32 teams**.

* Kalshi uses **JAC**, not JAX; **WAS**, not WSH.
* The Rams were **`LA`** in the 2025 season and **`LAR`** in 2026 — *both inside
  `KXNFLGAME`*. A single `kalshi_code` column cannot represent this; `teams.csv`
  carries a pipe-separated `kalshi_codes` list.
* A *different* series uses different codes again: `KXNFLWINS-LA` is the Rams
  while `KXNFLGAME` uses `LAR`. Derive codes from the series you actually read.

Event-ticker pair == concatenation of the two market-ticker suffixes in **0
mismatches / 81 events**, confirming `{YY}{MMM}{DD}{AWAY}{HOME}` — but the pair
still cannot be split safely (`NOTB` → `NO|TB` or `NOT|B`), so it is never
parsed. Only the **date** prefix is read off the event ticker.

### Display titles are ambiguous — fatal for matching
Extracted from live `title` / `sub_title` pairs:

| display string | resolves to |
|---|---|
| `Los Angeles` | **LAC and LAR** |
| `New York` | **NYG and NYJ** |
| `Los Angeles R` | LA *and* LAR (same team, two codes) |
| `Hall of Fame Game: Carolina` | CAR, with a prefix glued on |

Title case also flipped between seasons: 2025 events read `"Los Angeles R at
Seattle"` (`at`), 2026 events read `"NY Giants vs LA Rams"` (`vs`). **Home/away
cannot be recovered from the title.** Use the Odds API's explicit
`home_team`/`away_team`; fall back to event-ticker order `{AWAY}{HOME}` only
when the odds side is absent, and flag it.

`sub_title` (`"NYG vs LAR (Sep 21)"`) *is* delimited and is the only surviving
team reference on archived events — use it as the fallback, and cross-check it
against market-ticker suffixes whenever markets are present.

### Nested markets are absent on past events
Of 200 events returned for `KXNFLGAME`: 81 (Aug–Sep 2026) carry 2 markets each;
119 (Dec 2025 – Jan 2026) carry **zero**. A collector must not treat an empty
`markets` list as an error.

---

## The Odds API (`https://api.the-odds-api.com/v4`)

Reachable; **requires a key** (`?apiKey=` → `401 INVALID_KEY` without one). No
key was present in this environment — set `ODDS_API_KEY` before the odds
collector can run. See `docs/quota.md` for the tier arithmetic.

`commence_time` is UTC. `game_date_et` must be computed as
`commence_time.astimezone("America/New_York").date()` — a 20:15 ET Monday
kickoff is `00:15Z Tuesday`, so a naive date match loses every primetime game.
Verified round-trip: `2026-09-22T00:15:00Z` → `game_date_et = 2026-09-21`,
which matches Kalshi's ticker date `26SEP21`.

---

## Environment

Python 3.14.0 and 3.11.9. `duckdb` installed during setup. `streamlit`,
`pandas`, `pyarrow`, `numpy`, `scipy`, `requests`, `tzdata` already present.
**No `flock`, no `cron`** — this is Windows 11. See `scripts/` for both the
POSIX and the Task Scheduler scheduling paths.
