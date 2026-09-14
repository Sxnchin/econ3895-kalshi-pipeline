# ECON 3895 — Kalshi vs. Sportsbook Data Pipeline Spec

> This is the design spec as written. Where live API behaviour contradicts it,
> `docs/VERIFIED_API.md` records the contradiction and **wins**. Section numbers
> here are cited throughout the code as `§n`.

Research question: does the favorite-longshot bias documented in bookmaker
markets (Berkowitz, Depken & Gandar) persist when the same game is priced by
an exchange rather than a bookmaker? Unit of analysis: one game, two paired
closing prices (Kalshi contract, sportsbook moneyline), one realized outcome.
The deliverable of this pipeline is a `paired_closing` table. Everything else
exists to make that table trustworthy.

---

## 0. Design principles

1. **Raw is immutable.** Collectors write append-only gzipped JSONL and never
   parse, reshape, or drop fields. Every downstream stage is recomputable from
   raw. If the matcher is wrong in October, you re-run it — you do not re-collect.
2. **Collectors fail independently.** Kalshi being down must not stop odds
   collection. Separate processes, separate cron entries, separate logs.
3. **UTC internally, ET for game-date labels only.** Every timestamp stored is
   UTC ISO-8601. The only place ET appears is the `game_date_et` label used for
   matching, computed once and stored.
4. **Idempotent.** Re-running any stage over the same raw input produces the
   same output. Use natural keys and upserts, never blind appends, in the
   normalized layer.
5. **Fail loud.** A collector that errors exits non-zero. Cron `MAILTO` catches
   it. Silent partial success is the enemy.

---

## 1. Architecture

```
collectors/           cron-driven, write-only to raw/
  kalshi_markets.py     every 5 min      snapshot sports markets
  kalshi_candles.py     daily 04:00 ET   1-min OHLC backfill for settled markets
  odds_snapshot.py      adaptive (§4)    sportsbook h2h odds
  scores.py             daily 06:00 ET   final scores / settlement
raw/<source>/<YYYY-MM-DD>/<source>_<UTC>.jsonl.gz     immutable
normalize/            idempotent, rebuild-from-raw
  load_kalshi.py      -> kalshi_quotes, kalshi_markets, kalshi_settlements
  load_odds.py        -> book_quotes
  load_scores.py      -> game_results
  build_crosswalk.py  -> game_crosswalk        (§3)
  build_paired.py     -> paired_closing        (§5)
warehouse.duckdb      single file, versioned by rebuild not by edit
dashboard/app.py      Streamlit, read-only against warehouse.duckdb
```

DuckDB over Postgres: single file, no server, reads gzipped JSONL directly
(`read_json_auto`), and Depken can be handed the `.duckdb` file or a Parquet
export without installing anything.

---

## 2. Kalshi ticker anatomy

Hierarchy is Series → Event → Market. Observed NFL event tickers:

```
KXNFLGAME-26AUG13DETCIN     Detroit vs Cincinnati
KXNFLGAME-26JAN04WASPHI     Washington at Philadelphia
KXNFLGAME-26AUG13GBPIT      Green Bay vs Pittsburgh
KXNFLGAME-25DEC07NOTB       New Orleans at Tampa Bay
```

Pattern: `KXNFLGAME-{YY}{MMM}{DD}{AWAY}{HOME}`, and each event contains one
market per team, suffixed `-{TEAM}`.

**Do not parse the team codes out of the event ticker.** Codes are variable
length (`GB`, `NO`, `TB` are two characters; `WAS`, `PHI`, `DET` are three), so
`NOTB` is ambiguous between `NO|TB` and `NOT|B`. There is no reliable split.
Instead read the team codes off the **market** tickers inside the event — each
market carries exactly one team suffix, so the two markets in an event give you
both teams unambiguously. Cross-check against the event `title`
("Washington at Philadelphia") to recover home/away.

> **Contradicted in practice** — see `VERIFIED_API.md`. Titles are ambiguous
> (`Los Angeles` → LAC *and* LAR), the `at`/`vs` convention flipped between
> seasons, and archived events carry no markets at all. The `sub_title` codes
> are the correct fallback.

Series to collect: enumerate via `GET /series?category=sports` rather than
hardcoding. Priority order for this project: NFL game markets first (season
opens September), then NCAAF, then NBA/NHL in October. Restrict to single-game
moneyline-equivalent markets — exclude props, futures, win totals, and
multivariate/combo series, which have no clean sportsbook counterpart.

---

## 3. Matching (the crosswalk)

### 3.1 Canonical key

```
game_uid = "{league}_{game_date_et}_{team_lo}-{team_hi}"
# e.g. nfl_2026-09-13_PHI-WAS   (team ids sorted alphabetically)
```

Sorted, unordered team pair — never home/away order. Neutral-site games and
disagreements between sources about which team is "home" then cost nothing.
Home/away is stored as an attribute, not baked into the key.

### 3.2 Team identity: deterministic crosswalk, not fuzzy matching

Build `teams.csv` with one row per team:

| canonical_id | league | full_name | kalshi_code | odds_api_name | aliases |
|---|---|---|---|---|---|
| PHI | nfl | Philadelphia Eagles | PHI | Philadelphia Eagles | Philly |

Generate it, don't hand-type it:

1. Pull every distinct market-ticker team suffix from a week of Kalshi sports
   markets.
2. Pull every distinct `home_team`/`away_team` string from a week of Odds API
   responses.
3. Join what you can automatically, then **hand-verify all 32 rows.** Thirty-two
   rows verified once beats fuzzy string matching forever.
4. Assert completeness in CI: any team string seen in raw data that is absent
   from `teams.csv` raises, it does not silently drop a game.

Known traps to check explicitly: JAC vs JAX (Jacksonville), LAR/LAC, NYG/NYJ,
WAS/WSH, and Kalshi's abbreviated display titles ("New York G at Las Vegas").

> All confirmed live, plus one the spec missed: the Rams are `LA` in 2025 events
> and `LAR` in 2026 events **within the same series**, so `kalshi_code` must be
> a list. See `VERIFIED_API.md`.

### 3.3 Date: the timezone trap

Kalshi's event ticker date is the ET game date. The Odds API `commence_time` is
UTC. A 8:15pm ET Monday kickoff is 00:15 UTC Tuesday — naive date matching
silently loses every primetime game.

Compute `game_date_et = commence_time_utc.astimezone("America/New_York").date()`
for the odds side, and take the ticker date for the Kalshi side. They should
then agree.

### 3.4 Match algorithm

```
tier 1  exact game_uid match                          -> matched
tier 2  team pair matches, date differs by <= 2 days,
        commence_time within 72h                      -> matched_shifted (flag)
tier 3  team pair matches, no date candidate           -> ambiguous (queue)
tier 4  no team pair match                             -> unmatched (queue)
```

Every row lands in `game_crosswalk` with `match_tier` and `matched_at`. Nothing
is discarded. Tiers 3 and 4 surface in the dashboard as a review queue — that
queue is how you discover the crosswalk gaps, and it should trend to zero.

Tier 2 exists for postponements (weather, injury delays). Do not widen it
further without manual review; a loose window will happily match the wrong
meeting of the same two teams.

### 3.5 Doubleheaders

Two games between the same teams on the same ET date break the key. Rare in
NFL/NBA/NHL, routine in MLB. If MLB enters the sample, extend the key with a
game-number ordinal derived from `commence_time` rank within the date. Assert
uniqueness of `game_uid` at build time so this fails loudly rather than
silently collapsing two games into one row.

---

## 4. Capture cadence and the closing-price definition

**Definition, fixed now and applied identically to both sources:** the closing
price is the last quote observed at or before `commence_time - 5 minutes`.
Record the actual observation timestamp alongside it so the gap is measurable
and reportable, and so sensitivity to the 5-minute choice can be tested. The
literature finds calibration moves sharply near expiry, so this is a defended
research choice, not an implementation detail.

**Adaptive scheduling.** Cron cannot express "every minute near kickoff." So run
the collector every minute and let it decide:

```
upcoming = games with commence_time in the next 6 hours
if any game is within T-45min:  collect now (1-min resolution)
elif last collection > 10 min:  collect now
else:                           exit 0 silently
```

Wrap every cron entry in `flock -n` so a slow run never overlaps itself.

**Quota arithmetic — do this before writing code.** One Odds API `/odds` call
returns all upcoming games for a sport, so cost is per call, not per game, but
scales with regions × markets. Ten-minute polling is ~4,300 calls/month per
sport before the kickoff-window bursts. Check the current tier limits and size
the plan against that number; the free tier will not cover it. Kalshi's public
market data is unauthenticated and free, so asymmetric budgets are fine —
poll Kalshi generously, poll the books deliberately.

**Books to capture:** take the full `us` bookmaker list, but designate one sharp
book (Pinnacle if the tier includes it, else the consensus median) as the
primary comparison line, and store the rest for robustness checks. De-vig at
analysis time, not capture time — store raw American odds.

---

## 5. `paired_closing` (the deliverable)

One row per game per side:

```
game_uid, league, game_date_et, commence_time_utc,
team_id, opponent_id, is_home, is_neutral_site,
kalshi_ticker, kalshi_close_price, kalshi_close_ts, kalshi_yes_bid, kalshi_yes_ask,
book_key, book_close_american, book_close_ts, book_implied_raw, book_implied_devig,
kalshi_spread_cents, book_overround,
outcome_win, settled_at, match_tier
```

Build assertions that must pass:

- `kalshi_close_ts` and `book_close_ts` both ≤ `commence_time - 5min`
- both sides of a game present (two rows per `game_uid`)
- `outcome_win` sums to exactly 1 per `game_uid`
- Kalshi settlement agrees with the independent scores feed — disagreements are
  a data-quality finding worth reporting, not something to quietly overwrite

---

## 6. Dashboard requirements

Streamlit, read-only, refreshed on load. Five panels, in priority order:

1. **Freshness.** Minutes since last successful write per collector, red past
   threshold. This is the single most important number on the page.
2. **Closing-line coverage.** For every settled game: did both sides get a quote
   inside the window? Shown as a percentage by league by week, with the misses
   listed. This is the metric that determines whether you have a paper.
3. **Match review queue.** Tier 3/4 rows with the raw strings that failed, so
   fixing the crosswalk is a two-minute job.
4. **Volume trend.** Rows written per collector per day. A flat line is a
   silent failure; a cliff is an API change.
5. **Run log.** Last 50 cron invocations with exit codes and durations.

Run it on the same box behind `streamlit run --server.port`. No auth needed if
it is localhost-only; do not expose it publicly with an API key in the env.

---

## 7. Build order

1. `teams.csv` + crosswalk generator, validated against one week of both feeds.
   **Do this before any collector is scheduled.** If matching does not work on a
   week of data, it will not work on a season of it.
2. `odds_snapshot.py` + cron. Sportsbook lines are the only genuinely
   unrecoverable input — Kalshi candlesticks can be backfilled, closing lines
   from three weeks ago cannot.
3. `kalshi_markets.py` + cron.
4. `scores.py`, then `build_paired.py` with assertions.
5. Dashboard.
6. `kalshi_candles.py` backfill — last, because it is recoverable at any time.

Ship 1–3 before NFL Week 1. Everything after that can be built while data
accumulates.

> ## Corrections to the build order
>
> **Step 2's premise is false.** Archived Kalshi markets return `[]`, so nothing
> can be backfilled once an event ages out. Kalshi closing prices are *equally*
> unrecoverable — `kalshi_markets.py` must be scheduled alongside
> `odds_snapshot.py`, not after it.
>
> **Step 6 is badly mis-ranked.** Candlesticks carry per-minute `yes_bid` and
> `yes_ask` back to the market's open instant, so the Kalshi closing price can
> be reconstructed exactly, independent of polling cadence — but only while the
> market is still listed. `kalshi_candles.py` is therefore *critical path with a
> deadline*, not "last, because it is recoverable at any time." It is the
> primary Kalshi closing-price source; the 5-minute poller is the safety net.
>
> **Revised order:** 1. `teams.csv` + crosswalk → 2. `odds_snapshot.py` **and**
> `kalshi_markets.py` together → 3. `kalshi_candles.py` daily → 4. `scores.py`
> + `build_paired.py` → 5. dashboard.
>
> The genuine asymmetry is not Kalshi-vs-books, it is *retroactive-vs-not*: the
> Kalshi side has a perfect retroactive path with an expiry date, the sportsbook
> side has none at any price this project will pay.
