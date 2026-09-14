# Odds API quota — the binding constraint

All numbers measured against the live API on 2026-08-27 with the project key.
Nothing here is from a pricing page except the tier table, which is transcribed.

## Measured cost model

| fact | value | how |
|---|---|---|
| cost of one `/odds` call | **1 credit** | `x-requests-last: 1` |
| cost of one `/scores` call | **2 credits** | `x-requests-last: 2` (daysFrom=3) |
| cost of one `/historical/.../odds` call | **10 credits** | `x-requests-last: 10` |
| what one call returns | **the entire slate** | 272 NFL events in one response |
| billing multiplier | credits × regions × markets | `us` × `h2h` = 1 |
| free-tier allowance | **500 / month** | `x-requests-remaining: 500` on a fresh key |
| books returned (`us`) | **9** | draftkings, fanduel, mybookieag, betrivers, betmgm, bovada, lowvig, betonlineag, betus |
| Pinnacle in `us`? | **no** | it is `eu`; adding that region doubles every call |

Book coverage is very uneven: DraftKings priced all 272 NFL games, FanDuel only
32, the rest 14–18. Far-future games are effectively DraftKings-only, and the
field fills in as kickoff approaches.

## Why the spec's cadence does not fit

The spec's §4 baseline — poll every 10 minutes, burst to 1-minute inside T-45 —
costs:

```
10-min polling      6/hr x 24 x 30            = 4,320 credits / month / sport
free tier                                     =   500 credits / month
                                                ---------------------------
                                                  8.6x over budget
```

## What actually fits: slot-targeted collection

Cost scales with **distinct kickoff times**, not games, because one call
captures every game sharing a slot. Measured from the live slate:

| league | games | distinct slots | slots/week |
|---|---|---|---|
| NFL | 272 | **117** | 6.5 |
| NCAAF | 109 listed | 46 | 5.8 |

NFL kickoffs cluster into roughly six slots a week: Thu 20:15, Sun 13:00,
Sun 16:05, Sun 16:25, Sun 20:20, Mon 20:15 ET.

`collectors/odds_snapshot.py` therefore spends a ladder of calls before each
distinct kickoff — `ODDS_TARGET_OFFSETS_MIN = (1440, 360, 60, 15, 5, 1)` — and
exits 0 silently the rest of the time. It runs every minute and decides.

```
NFL full regular season   117 slots x 6 offsets  =   702 credits
                          spread over ~4.5 months = ~156 / month
scores, daily, 2 leagues  2 credits x 30         =    60 / month
```

**NFL alone fits inside the free tier**, with the 60-credit reserve intact.

### Season totals

| scope | credits / season | verdict on free tier |
|---|---|---|
| NFL only | ~700 | fits |
| NFL + NCAAF | ~3,000 | **over** (~2,000 available Sept–Dec) |
| + NBA + NHL | ~14,000 | needs 20K |

## Tier recommendation: 20K at $30/month

| tier | price | credits | historical odds | bookmakers |
|---|---|---|---|---|
| Starter | free | 500 | **no** | most |
| **20K** | **$30/mo** | 20,000 | **yes** | all |
| 100K | $59/mo | 100,000 | yes | all |
| 5M / 15M | $119 / $249 | — | yes | all |

Credits are not the reason to upgrade. The reasons, in order:

1. **NCAAF is where the longshot tail lives.** In 109 college games the quoted
   implied probabilities ran down to **0.020**, with 153 quotes under 0.10 and
   38 under 0.05. NFL essentially never reaches there. Favorite–longshot bias is
   *measured in that tail*; an NFL-only sample gives a few dozen tail
   observations and an interval too wide to publish.
2. **Historical Odds is the only insurance that exists.** The whole architecture
   is built around never missing a kickoff window, because the Kalshi side is
   permanently unrecoverable once an event ages out (archived markets return
   `[]`). Historical Odds makes at least the book half of a missed weekend
   recoverable. Free tier does not include it.
3. **"All bookmakers" includes Pinnacle**, the sharp comparison line §4 asks for.

**Do not buy 100K.** Its only advantage is dense periodic polling; the Kalshi
side already gives a complete minute-resolution price path for free,
retroactively (`docs/VERIFIED_API.md`). Upgrade only if book-side intraday paths
become part of the paper.

> **MEASURED 2026-09-13:** a `/v4/historical/sports/{sport}/odds` call costs
> **10 credits** (vs 1 for live `/odds`). Snapshots exist roughly every 5
> minutes, and requesting a timestamp returns the snapshot **at or before** it —
> which is exactly the §4 closing rule, so requesting the cutoff is correct.
>
> Recovering the whole of NFL Week 1 after the 72-hour outage cost **4 calls =
> 40 credits** and landed every book quote 4.4 minutes behind its cutoff, i.e.
> tighter than most live captures. `tools/backfill_historical_odds.py` merges
> slots within 5 minutes of each other and skips slots already captured cleanly,
> so it never re-buys what it has.

## Guard rails in code

* `ODDS_MONTHLY_BUDGET` / `ODDS_BUDGET_RESERVE` in `pipeline/config.py`, both
  overridable from `.env`. Moving from free to 20K is a one-line change.
* `pipeline/odds_api.py` parses `x-requests-remaining` on every call and
  persists it to `logs/odds_quota.json`, so the collector can budget **without
  spending a call to find out how much is left**.
* Below the reserve, `odds_snapshot.py` prints `BUDGET STOP` and **exits 0** — a
  budget stop is a planned event, not a failure, and must not page anyone.
* The dashboard surfaces remaining quota alongside collector freshness.
