# Scheduling

Two paths. Windows Task Scheduler is installed and running on this box now;
`crontab.example` is for the department Linux server later. The collector code
is identical — only the trigger differs. Overlap protection lives *in the
collectors* (`pipeline/lock.py`), not the scheduler, so behaviour matches on
both platforms.

## Cadences

| job | cadence | why |
|---|---|---|
| `odds_snapshot` | every **1 min** | self-throttling and two-speed; see below |
| `kalshi_markets` | every **5 min** | free and unauthenticated, so poll generously |
| `kalshi_candles` | daily **04:00 ET** | primary Kalshi closing price; only fetchable while markets are listed |
| `scores` | daily **06:00 ET** | after the latest games finish; independent settlement source |
| `rebuild` | daily **07:00 ET** | rebuild the warehouse from raw; idempotent |

`kalshi_markets` is scheduled **alongside** `odds_snapshot`, not after it. The
spec ranked Kalshi third on the belief that candles are backfillable; archived
Kalshi markets return `[]` forever, so nothing is (`docs/VERIFIED_API.md`).

## Windows (installed here)

```powershell
powershell -ExecutionPolicy Bypass -File .\scripts\register_tasks.ps1
```

**Timezone.** Task Scheduler triggers fire in *local* time. This machine is on
Pacific; the spec's daily jobs are Eastern. Pacific is always ET−3 (both zones
shift on the same dates), so the installer converts: 04:00 ET → 01:00 PT,
06:00 ET → 03:00 PT, 07:00 ET → 04:00 PT. On an Eastern box pass
`-EtOffsetHours 0`.

Check status, run one now, watch logs, remove everything:

```powershell
Get-ScheduledTask -TaskName "ECON3895-*" | Select TaskName,State
```

```powershell
Start-ScheduledTask -TaskName "ECON3895-odds_snapshot"
```

```powershell
Get-Content logs\odds_snapshot.log -Tail 20 -Wait
```

```powershell
powershell -ExecutionPolicy Bypass -File .\scripts\register_tasks.ps1 -Unregister
```

A task result of `0` is success. `267009` means still running; `267011` means it
has never run.

## Linux (department server)

```bash
crontab scripts/crontab.example
```

Edit `ECON3895_ROOT` and `MAILTO` first. The file sets `TZ=America/New_York`
explicitly — do not rely on the box's timezone, or the "06:00 ET" scores job
runs at 01:00 ET on a UTC server, before the late games have final scores.

`MAILTO` is the entire alerting strategy (§0.5): a collector that fails exits
non-zero and cron mails the output.

## Verifying it is actually working

Freshness is the number that matters. The dashboard shows it first:

```bash
streamlit run dashboard/app.py --server.port 8501 --server.address 127.0.0.1
```

Keep it on `127.0.0.1`. Do not expose it publicly — the API key is in the
process environment.

Signals that something is wrong even though nothing is red:

* **Flat volume trend** — a collector is running and writing nothing.
* **`BUDGET STOP` in `logs/odds_snapshot.log`** — the Odds API reserve was hit.
  Expected near month end on the free tier; raise `ODDS_MONTHLY_BUDGET` in
  `.env` after upgrading.
* **Review queue not shrinking** — `teams.csv` is missing entries. Tier 3/4 rows
  carry the exact strings that failed.

## Recovery

Raw is immutable, so the warehouse is always disposable:

```bash
rm warehouse.duckdb && bash scripts/rebuild.sh
```

---

## Alerting: heartbeat and watchdog

Two extra tasks, neither of which collects anything. They only *report* on the
collectors.

| task | cadence | behaviour |
|---|---|---|
| `ECON3895-heartbeat` | every 6 h | **always** notifies — proves the checker itself is alive |
| `ECON3895-watchdog` | every 30 min | notifies **only** on a break, de-duplicated |

> **The collectors are NOT on a 6-hour cadence and must never be.** The closing
> price is the last quote at or before `commence − 5 min`, so `odds_snapshot`
> has to fire minutes before each kickoff. A six-hourly collector would miss
> every closing window and the project would produce nothing. Six hours is the
> *heartbeat*, not the collection interval.

`tools/healthcheck.py` runs six checks — freshness, non-zero exits, Odds API
quota, raw volume (a collector can exit 0 and write nothing: that is the silent
failure), build assertions, and closing-line coverage. Exit codes: `0` healthy,
`1` degraded, `2` broken.

The watchdog de-duplicates: an identical failure is not re-sent for 6 hours, so
a persistent break does not fire 48 pages a day and get muted. A **new** failure
pages immediately even during a cooldown, and a recovery clears the state so the
next break is not swallowed. Tune with `--cooldown-hours`.

```bash
python tools/healthcheck.py
```

```bash
python tools/healthcheck.py --test-notify --notify ntfy
```

### Phone setup (ntfy)

1. Install **ntfy** (iOS / Android / ntfy.sh in a browser).
2. Subscribe to the topic in `.env` under `NTFY_TOPIC`.
3. Anyone who knows that topic can read and post to it — treat it as a secret.
   Rotate by changing `NTFY_TOPIC` in `.env`; nothing else needs to change.

To switch to real SMS instead, fill in the `SMTP_*` and `ALERT_TO` block in
`.env` (point `ALERT_TO` at a carrier gateway) and change `--notify ntfy` to
`--notify smtp` in `scripts/run_collector.ps1`.

### Two-speed odds collection

The task ticks every minute but only *spends* a credit when one of these fires:

| mode | when | cadence |
|---|---|---|
| **rapid** | kickoff within `ODDS_RAPID_WINDOW_MIN` (15) | every 1 min |
| **ladder** | a `ODDS_TARGET_OFFSETS_MIN` rung is due | once per rung per slot |
| **baseline** | a kickoff within `ODDS_BASELINE_HORIZON_H` (12h) | hourly |
| idle | otherwise | no call |

Rapid takes precedence over everything: the hourly pulse must never be the
reason a T-1 observation was skipped.

`ODDS_BASELINE_HORIZON_H` is the cost dial. Measured against the real 117-slot
NFL season (one call covers every game):

| horizon | NFL credits/season |
|---|---|
| ladder only (no baseline) | ~700 |
| 12h | ~2,600 |
| 24h | ~3,300 |
| always-on | ~4,700 |

NCAAF roughly doubles each. The free tier supplies ~2,250 across the season, so
**12 is the honest maximum on free for one league**. Raise it to 36 once the 20K
tier is live — that is the only change needed, and `ODDS_MONTHLY_BUDGET` guards
the mistake either way.

Notifications go out on baseline pulses and on the closing rung, not on every
rapid tick (that would be ~15 buzzes per kickoff on the same channel that
carries outage alerts). Routine successes post at ntfy's `min` priority so the
phone does not buzz for good news. Set `ODDS_NOTIFY_MODE=all` or `none` to
change it.

### No console windows

The scheduled action is **`pythonw.exe`**, not `powershell.exe`. Task Scheduler
launching PowerShell pops a visible console window on every run, and this task
runs every minute — a terminal flashing on screen all day. `pythonw` has no
console subsystem, and `scripts/run_collector.py` spawns its children with
`CREATE_NO_WINDOW`, because a console-less parent still hands its children a
fresh console otherwise. **Both halves are required.**

`scripts/run_collector.ps1` is kept for interactive use, where you want output.

### Gotcha: Task Scheduler repetition expires by default

`New-ScheduledTaskTrigger -Once -RepetitionInterval` **without**
`-RepetitionDuration` does not mean "forever" — it defaults to **one day**, then
the task silently stops firing. Nothing errors; `Get-ScheduledTask` still shows
`Ready`.

This is a real latent bug and worth fixing, but note it was **not** the cause of
the 19-hour outage on 2026-08-28 — that was Modern Standby (see below). Both
failures look identical from the outside, which is the point: for a pipeline
whose input is unrecoverable, anything that stops collection without erroring is
the worst failure mode there is.

Two defences are now in place:

* `register_tasks.ps1` sets `-RepetitionDuration (New-TimeSpan -Days 3650)` and
  then **asserts** it by reading the trigger back, exiting non-zero if any
  interval task came out bounded. (Do not use `[TimeSpan]::MaxValue` — it
  serialises to `P99999999DT23H59M59S` and Task Scheduler rejects it at
  registration time, past any try/catch around the trigger.)
* The 6-hourly heartbeat means a stalled schedule shows up as *silence* on your
  phone within six hours rather than whenever you next happen to look.

Check it yourself at any time:

```powershell
(Get-ScheduledTask -TaskName "ECON3895-odds_snapshot").Triggers[0].Repetition
```

`Duration` must be `P3650D` (or empty, meaning Indefinitely). If it is `P1D`,
re-run the installer.

## Does it run unattended?

Only while the machine is powered on **and awake** — and awake is the hard part.

### Modern Standby ate 19 hours of collection

`powercfg /query SCHEME_CURRENT SUB_SLEEP STANDBYIDLE` reports `0x0` (never) on
both AC and DC, which looks like sleep is disabled. **It is not.** `powercfg /a`
shows this box supports only `Standby (S0 Low Power Idle)` — Modern Standby —
and S1/S2/S3 are unavailable. Modern Standby is not governed by that timeout, so
the system suspends regardless.

What that looked like in the data on 2026-08-28:

| evidence | value |
|---|---|
| System log | "entering sleep" 08-27 21:11 PT → "returned from a low power state" 08-28 16:23 PT |
| `odds_snapshot` gap | 1,153 min (19.2 h) |
| `kalshi_markets` | **one run of 69,207 s that exited 0** |

That single 19-hour "run" is the signature: the process was *frozen* mid-execution,
not killed, so it resumed and reported success. `-MultipleInstances IgnoreNew`
then correctly suppressed every scheduled run behind it. Nothing errored,
nothing alerted, and every kickoff inside that window is unrecoverable.

Mitigations, in order of strength:

1. **Disable Modern Standby** (admin, needs a reboot):
   `reg add "HKLM\System\CurrentControlSet\Control\Power" /v PlatformAoAcOverride /t REG_DWORD /d 0 /f`
   This restores classic S3 sleep, which the `0x0` timeout then genuinely
   prevents. Reversible by deleting the value.
2. **`tools/stay_awake.py`** — holds
   `SetThreadExecutionState(ES_CONTINUOUS | ES_SYSTEM_REQUIRED)`, the same
   userland power request a media player makes. No admin, no reboot, ends when
   the process exits. Does not stop a lid-close or a deliberate Sleep.
3. **Accept the gaps** and rely on the heartbeat to tell you they happened.

Also not survived: shutdown, or losing network. All of these show up as a missed
heartbeat — which is exactly why the heartbeat reports "still alive" instead of
only paging on failure. **Silence is the alert.**

The dashboard is **not** a scheduled task; start it when you want to look:

```bash
streamlit run dashboard/app.py --server.port 8501 --server.address 127.0.0.1
```
