#!/usr/bin/env python3
"""Sportsbook h2h closing lines -- slot-targeted and quota-aware (§4).

WHY THIS IS NOT A PERIODIC POLLER
---------------------------------
The spec's cadence ("collect every 10 min, burst to 1-min inside T-45") costs
~4,320 credits/month/sport. The project key is on the free tier: 500/month.
Measured 2026-08-27, one call costs 1 credit and returns the ENTIRE slate --
272 NFL events in a single response. And kickoffs cluster hard: 272 NFL games
occupy only 117 distinct start times (6.5/week).

So instead of polling the clock, this collector polls the SCHEDULE. For each
distinct kickoff time it spends a short ladder of calls
(config.ODDS_TARGET_OFFSETS_MIN), and one call captures every game sharing that
slot. Full NFL regular season: ~700 credits instead of ~19,000.

THE ORDERING RULE THAT MAKES THE DATA VALID
-------------------------------------------
The closing price is the last quote at or BEFORE commence - CLOSING_OFFSET_MIN.
A call fired even one minute late is useless for that offset. So a target is
"due" only in the window [T - offset - tolerance, T - offset] -- i.e. we always
fire at or before the cutoff, never after it.

Run this every minute from cron/Task Scheduler. It exits 0 silently when there
is nothing due, so an every-minute schedule is cheap.
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from pipeline import notify, odds_api, rawio, runlog  # noqa: E402
from pipeline import config as cfg  # noqa: E402
from pipeline.lock import LockBusy, single_instance  # noqa: E402
from pipeline.timeutil import iso_utc, now_utc, parse_utc  # noqa: E402

STATE = cfg.LOG_DIR / "odds_targets.json"


# ------------------------------------------------------------------ state ---
def _load_state() -> dict:
    try:
        return json.loads(STATE.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return {}


def _save_state(state: dict) -> None:
    cfg.LOG_DIR.mkdir(parents=True, exist_ok=True)
    tmp = STATE.with_suffix(".tmp")
    tmp.write_text(json.dumps(state, indent=1, sort_keys=True), encoding="utf-8")
    tmp.replace(STATE)


def _prune(state: dict) -> dict:
    """Drop targets for kickoffs more than a week past. Unbounded growth in a
    file rewritten every minute is a slow-motion outage."""
    cutoff = now_utc().timestamp() - 7 * 86400
    out = {}
    for league, hits in state.items():
        keep = {}
        for key, when in (hits or {}).items():
            ts = parse_utc(key.split("|", 1)[0])
            if ts and ts.timestamp() >= cutoff:
                keep[key] = when
        out[league] = keep
    return out


# ------------------------------------------------- the slate, free of cost ---
def latest_slate(league: str) -> tuple[list[dict], object]:
    """Most recent raw odds snapshot for a league, read off disk.

    Deciding whether to collect must not itself cost a credit, so the kickoff
    schedule comes from the last snapshot we already wrote.
    """
    sport = cfg.LEAGUES[league]["odds_sport"]
    newest_ts, newest = None, []
    for env in rawio.iter_raw("odds_snapshot"):
        if (env.get("_request") or {}).get("sport") != sport:
            continue
        ts = parse_utc(env.get("_captured_utc"))
        if ts is None:
            continue
        if newest_ts is None or ts > newest_ts:
            newest_ts, newest = ts, []
        if ts == newest_ts:
            newest.append(env.get("payload"))
    return [x for x in newest if isinstance(x, dict)], newest_ts


def due_targets(events: list[dict], collected: dict) -> list[tuple[str, int]]:
    """(commence_time, offset_min) pairs whose collection window is open now."""
    now = now_utc()
    horizon = cfg.ODDS_SLOT_HORIZON_HOURS * 60
    slots = {e.get("commence_time") for e in events if e.get("commence_time")}
    due = []
    for ct in sorted(x for x in slots if x):
        t = parse_utc(ct)
        if t is None:
            continue
        mins_to_kick = (t - now).total_seconds() / 60.0
        if mins_to_kick < 0 or mins_to_kick > horizon:
            continue
        for off in cfg.ODDS_TARGET_OFFSETS_MIN:
            # Fire at or BEFORE the cutoff, never after it.
            if off <= mins_to_kick <= off + cfg.ODDS_SLOT_TOLERANCE_MIN:
                if f"{ct}|{off}" not in collected:
                    due.append((ct, off))
    return due


def minutes_to_next_kickoff(events: list[dict]) -> float | None:
    """Minutes until the soonest kickoff still ahead of us, or None."""
    now = now_utc()
    best = None
    for e in events:
        t = parse_utc(e.get("commence_time"))
        if t is None:
            continue
        m = (t - now).total_seconds() / 60.0
        if m >= 0 and (best is None or m < best):
            best = m
    return best


def cadence_decision(events: list[dict], collected: dict,
                     slate_age_min: float | None) -> tuple[str, str, list]:
    """(mode, reason, ladder_targets). mode is rapid | baseline | ladder | idle.

    Precedence matters. Rapid wins over everything because that window is where
    the closing price comes from; the hourly baseline must never be the reason a
    T-1 observation was skipped.
    """
    to_kick = minutes_to_next_kickoff(events)
    targets = due_targets(events, collected)
    age = slate_age_min if slate_age_min is not None else 1e9

    if to_kick is not None and to_kick <= cfg.ODDS_RAPID_WINDOW_MIN:
        if age >= cfg.ODDS_RAPID_INTERVAL_MIN:
            return ("rapid",
                    f"kickoff in {to_kick:.0f} min -- rapid mode "
                    f"(every {cfg.ODDS_RAPID_INTERVAL_MIN} min)", targets)
        return ("idle", f"rapid mode, but collected {age:.1f} min ago", targets)

    if targets:
        nearest = min(targets, key=lambda x: x[1])
        return ("ladder", f"ladder target T-{nearest[1]}min for {nearest[0]}",
                targets)

    if (to_kick is not None
            and to_kick <= cfg.ODDS_BASELINE_HORIZON_H * 60
            and age >= cfg.ODDS_BASELINE_INTERVAL_MIN):
        return ("baseline",
                f"hourly pulse, next kickoff in {to_kick / 60:.1f}h", targets)

    if age >= cfg.ODDS_REFRESH_HOURS * 60:
        return ("baseline", f"slate stale ({age / 60:.1f}h)", targets)

    nxt = "no upcoming kickoff" if to_kick is None else f"kickoff in {to_kick / 60:.1f}h"
    return ("idle", f"{nxt}; last collection {age:.0f} min ago", targets)


def summarise(events: list[dict], prev: list[dict]) -> str:
    """Compact 'what changed' line for the notification body."""
    books = {b.get("key") for e in events for b in (e.get("bookmakers") or [])}

    def prices(evs):
        out = {}
        for e in evs:
            for b in e.get("bookmakers") or []:
                for m in b.get("markets") or []:
                    if m.get("key") != "h2h":
                        continue
                    for o in m.get("outcomes") or []:
                        if o.get("price") is not None:
                            out[(e.get("id"), b.get("key"), o.get("name"))] = o["price"]
        return out

    now_p, old_p = prices(events), prices(prev)
    shared = set(now_p) & set(old_p)
    moved = [(k, old_p[k], now_p[k]) for k in shared if old_p[k] != now_p[k]]
    line = (f"{len(events)} games, {len(books)} books, "
            f"{len(now_p)} quotes")
    if not shared:
        return line + " (first snapshot)"
    biggest = max(moved, key=lambda x: abs(x[2] - x[1])) if moved else None
    line += f"; {len(moved)}/{len(shared)} quotes moved"
    if biggest:
        (_, bk, team), a, b = biggest
        line += f"; biggest {team} {a:+d} -> {b:+d} ({bk})"
    return line


# ------------------------------------------------------------------ budget ---
def budget_ok(verbose: bool = True) -> tuple[bool, str]:
    q = odds_api.last_known_quota()
    if q is None or q.remaining is None:
        return True, "no quota reading yet (first call will establish it)"
    if q.remaining <= cfg.ODDS_BUDGET_RESERVE:
        return False, (f"remaining={q.remaining} is at or below the reserve of "
                       f"{cfg.ODDS_BUDGET_RESERVE}; refusing to spend. Raise "
                       f"ODDS_MONTHLY_BUDGET/ODDS_BUDGET_RESERVE in .env after "
                       f"upgrading the tier.")
    return True, f"remaining={q.remaining}"


# -------------------------------------------------------------------- main ---
def collect(league: str, stats, *, reason: str) -> int:
    sport = cfg.LEAGUES[league]["odds_sport"]
    events, quota = odds_api.get_odds(sport)
    path, n = rawio.write_raw("odds_snapshot", events, request={
        "sport": sport, "league": league, "regions": cfg.ODDS_REGIONS,
        "markets": cfg.ODDS_MARKETS, "oddsFormat": cfg.ODDS_ODDS_FORMAT,
        "reason": reason,
        "quota_remaining": quota.remaining, "quota_used": quota.used,
        "quota_last": quota.last,
    })
    stats.records += n
    stats.files += 1
    print(f"  collected {league}: {n} events -> {path.name} "
          f"(cost {quota.last}, remaining {quota.remaining}) [{reason}]")
    return n, events, quota


def run(args, stats) -> int:
    state = _prune(_load_state())
    spent = 0
    notes = []
    for league in args.league:
        collected = state.setdefault(league, {})
        prev_events, slate_ts = latest_slate(league)
        age_min = ((now_utc() - slate_ts).total_seconds() / 60.0
                   if slate_ts else None)

        if args.force:
            mode, reason, targets = "forced", "forced", []
        elif not prev_events:
            mode, reason, targets = "baseline", "bootstrap: no slate on disk", []
        else:
            mode, reason, targets = cadence_decision(prev_events, collected,
                                                     age_min)
        if mode == "idle":
            if args.verbose:
                print(f"  {league}: idle -- {reason}")
            continue

        ok, why = budget_ok()
        if not ok:
            print(f"BUDGET STOP: {why}", file=sys.stderr)
            stats.note = "budget stop"
            _notify(args, "ECON3895 odds BUDGET STOP", why, notify.WARN)
            return 0                      # a budget stop is not a failure
        if args.dry_run:
            print(f"  DRY RUN {league}: mode={mode} -- {reason} "
                  f"({len(targets)} ladder target(s); {why})")
            continue

        n, events, quota = collect(league, stats, reason=f"{mode}: {reason}")
        spent += 1
        notes.append(f"{league}:{mode}")

        stamp = iso_utc(now_utc())
        for ct, off in targets:
            collected[f"{ct}|{off}"] = stamp
        state[league] = collected
        _save_state(state)

        # Rapid mode fires every minute; notifying on each would be ~15 buzzes
        # per kickoff on the same channel that carries outage alerts.
        want = cfg.ODDS_NOTIFY_MODE
        speak = (want == "all"
                 or (want == "baseline" and mode in ("baseline", "forced"))
                 or (want == "baseline" and mode == "ladder"
                     and targets and min(t[1] for t in targets)
                     <= cfg.CLOSING_OFFSET_MIN))
        if speak:
            body = (f"{summarise(events, prev_events)}\n"
                    f"mode={mode} ({reason})\n"
                    f"credits left: {quota.remaining}")
            _notify(args, f"ECON3895 {league} odds captured", body, notify.OK)

    if not args.dry_run:
        stats.note = f"{spent} call(s) {' '.join(notes)}".strip()
    return 0


def _notify(args, title: str, body: str, priority: str) -> None:
    channel = getattr(args, "notify", None) or cfg.ODDS_NOTIFY_CHANNEL
    if channel == "none" or cfg.ODDS_NOTIFY_MODE == "none":
        return
    # quiet_ok: routine success posts at ntfy's "min" priority so the phone does
    # not buzz for good news, while WARN/FAIL still cut through.
    result = notify.send(channel, title, body, priority, quiet_ok=True)
    print(f"  notify[{channel}] -> {result}")


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--league", action="append", choices=sorted(cfg.LEAGUES),
                   help="repeatable; default is config.ACTIVE_LEAGUES")
    p.add_argument("--force", action="store_true",
                   help="ignore the schedule and collect now (still budgeted)")
    p.add_argument("--dry-run", action="store_true",
                   help="decide and report; make no API call")
    p.add_argument("--verbose", action="store_true",
                   help="say why nothing was due (normally silent, for cron)")
    p.add_argument("--notify", choices=sorted(notify.CHANNELS),
                   help=f"override the notification channel "
                        f"(default {cfg.ODDS_NOTIFY_CHANNEL})")
    return p


def main(argv=None) -> int:
    args = build_parser().parse_args(argv)
    if not args.league:
        args.league = list(cfg.ACTIVE_LEAGUES)
    try:
        with single_instance("odds_snapshot"):
            with runlog.run("odds_snapshot") as stats:
                return run(args, stats)
    except LockBusy as exc:
        # Overlap is expected on an every-minute schedule, not a failure.
        if args.verbose:
            print(f"  {exc}")
        return 0


if __name__ == "__main__":
    raise SystemExit(main())
