# ECON 3895 — Kalshi vs. Sportsbook closing prices

Does the favorite–longshot bias documented in bookmaker markets (Berkowitz,
Depken & Gandar) persist when the same game is priced by an **exchange** rather
than a **bookmaker**?

Unit of analysis: one game, two paired closing prices (Kalshi contract,
sportsbook moneyline), one realized outcome. The deliverable is the
`paired_closing` table in `warehouse.duckdb`. Everything else exists to make
that table trustworthy.

* Design spec: [`docs/SPEC.md`](docs/SPEC.md)
* **Live-probed API behaviour: [`docs/VERIFIED_API.md`](docs/VERIFIED_API.md)** —
  read this before trusting the spec; several spec assumptions are wrong.
* Odds API quota sizing: [`docs/quota.md`](docs/quota.md)

---

## Timeline

| date | event |
|---|---|
| **now** | NFL preseason in progress — Kalshi markets are live and collectable |
| **2026-09-10** | Season opener (Thu, 1 game) |
| **2026-09-13** | First full slate (Sun, 13 games) |

Collectors 1–3 must be running before the opener. Start them against the
**preseason** slate this week: it is a free live-fire validation of matching and
coverage, and preseason rows can be excluded from the final sample with a
filter.

---

## Quick start

```bash
python -m pip install -r requirements.txt
```

```bash
cp .env.example .env   # then fill in ODDS_API_KEY
```

```bash
python tools/build_teams_csv.py
```

```bash
python collectors/kalshi_markets.py --dry-run
```

Then install the schedulers — POSIX cron or Windows Task Scheduler, see
[`scripts/README.md`](scripts/README.md).

Rebuild the warehouse from raw at any time:

```bash
bash scripts/rebuild.sh
```

Dashboard (localhost only — never expose it publicly with the API key in env):

```bash
streamlit run dashboard/app.py --server.port 8501 --server.address 127.0.0.1
```

---

## Layout

```
pipeline/            shared contract — imported everywhere, owned by nobody else
  config.py            paths, leagues, the closing-window definition, thresholds
  timeutil.py          UTC/ET; game_date_et; closing_cutoff; ticker date parsing
  teams.py             deterministic identity + game_uid. No fuzzy matching.
  rawio.py             immutable gzipped-JSONL capture (atomic rename)
  runlog.py            per-invocation run log
  kalshi_api.py        unauthenticated Kalshi client, cursor pagination
  odds_api.py          The Odds API client, exposes quota headers
  db.py / schema.sql   DuckDB connection + DDL

collectors/          cron-driven, WRITE-ONLY to raw/
  kalshi_markets.py    every 5 min      events + nested markets + orderbooks
  kalshi_candles.py    daily 04:00 ET   1-min OHLC, chunked under the 5000 cap
  odds_snapshot.py     every minute     self-throttling (§4), single-instance lock
  scores.py            daily 06:00 ET   independent settlement source

raw/<source>/<UTC-date>/<source>_<UTC>.jsonl.gz        immutable, append-only

normalize/           idempotent, rebuild-from-raw
  load_kalshi.py       -> kalshi_markets, kalshi_quotes, kalshi_settlements
  load_candles.py      -> kalshi_candles  (per-minute bid/ask; the
                          primary Kalshi closing-price source)
  load_odds.py         -> odds_events, book_quotes
  load_scores.py       -> game_results
  load_runlog.py       -> collector_runs
  build_crosswalk.py   -> game_crosswalk   (§3 tiers 1–4, nothing discarded)
  devig.py             pure de-vig math, unit-tested
  build_paired.py      -> paired_closing   (§5 + build assertions)

dashboard/app.py     Streamlit, read-only
scripts/             cron + Task Scheduler + rebuild wrappers
tools/               build_teams_csv.py (the one hand-verified artefact)
tests/               pytest; no network, no API key required
```

---

## The five rules

1. **Raw is immutable.** Collectors never parse. Every downstream table is
   recomputable from `raw/`. A matcher bug in October is a re-run, not a
   re-collection.
2. **Collectors fail independently.** Kalshi being down must not stop odds
   collection.
3. **UTC internally, ET only for `game_date_et`.** A 20:15 ET Monday kickoff is
   00:15 UTC Tuesday; a naive date match silently loses every primetime game.
4. **Idempotent.** Natural keys and upserts. Loading twice changes nothing.
5. **Fail loud.** Non-zero exit, caught by cron `MAILTO`. Silent partial success
   is the enemy.

---

## Things that will bite you

These are all confirmed against the live API — details and evidence in
[`docs/VERIFIED_API.md`](docs/VERIFIED_API.md).

* **Team codes are not stable across seasons.** The Rams are `LA` in 2025
  events and `LAR` in 2026 events, *inside the same series*. `teams.csv` carries
  a list of codes per team, not one.
* **Display titles are ambiguous.** `Los Angeles` means both LAC and LAR;
  `New York` means both NYG and NYJ. `teams.from_name()` refuses them rather
  than guessing.
* **Never split the event ticker.** `NOTB` is `NO|TB` or `NOT|B` — unresolvable.
  Only the date prefix is parsed.
* **`occurrence_datetime` is not kickoff.** It tracks expiry. The Odds API
  `commence_time` is authoritative.
* **Ties are real.** They settle `result='scalar'` at $0.50 per side, so
  `outcome_win` is `1 / 0 / 0.5`, never a boolean.
* **Prices are decimal-dollar strings**, not integer cents.
* **Archived Kalshi markets are gone** — `markets: []`. Nothing is backfillable
  once an event ages out, candles included.
* **Exact-match the series ticker.** `KXNFLGAME` is the only single-game
  moneyline series; a substring match on `NFL` pulls in ~280 prop, spread,
  quarter, and futures series.

---

## Sharing the data

`warehouse.duckdb` is a single file — hand it over as-is, or export Parquet:

```bash
python normalize/build_paired.py --export-parquet export/
```
