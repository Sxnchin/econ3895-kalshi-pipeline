#!/usr/bin/env python3
"""Health check + notifier. Heartbeat on a schedule, page on a break.

IMPORTANT: this does NOT change how often the collectors run, and it must not.
The closing price is defined as the last quote at or before
commence - CLOSING_OFFSET_MIN, so `odds_snapshot` has to be able to fire minutes
before a kickoff. A six-hourly collector would miss every closing window and
the project would produce nothing. What runs every six hours is *this* -- a
read-only check that reports whether the collectors are healthy.

Checks, in the order they would ruin the project:

  1. FRESHNESS   -- has each collector exited 0 recently enough?
  2. FAILURES    -- any non-zero exits in the window?
  3. QUOTA       -- Odds API credits above the reserve?
  4. VOLUME      -- are raw bytes still landing? (a collector can exit 0 and
                    write nothing; that is the silent failure)
  5. ASSERTIONS  -- did the last build_paired pass?
  6. COVERAGE    -- of settled games, how many got both sides in the window?

usage:
    python tools/healthcheck.py                       # print status, exit 0/1
    python tools/healthcheck.py --heartbeat           # always notify
    python tools/healthcheck.py --alert-only          # notify only if broken
    python tools/healthcheck.py --notify ntfy --heartbeat
    python tools/healthcheck.py --test-notify         # send a test and exit

exit codes:  0 = healthy   1 = degraded (warn)   2 = broken (page)
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import smtplib
import sys
import urllib.request
from dataclasses import dataclass, field
from email.message import EmailMessage
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from pipeline import config as cfg, db  # noqa: E402
from pipeline.timeutil import now_utc  # noqa: E402

OK, WARN, FAIL = "OK", "WARN", "FAIL"
RANK = {OK: 0, WARN: 1, FAIL: 2}


@dataclass
class Check:
    name: str
    status: str
    detail: str


@dataclass
class Report:
    checks: list[Check] = field(default_factory=list)

    def add(self, name: str, status: str, detail: str) -> None:
        self.checks.append(Check(name, status, detail))

    @property
    def worst(self) -> str:
        return max((c.status for c in self.checks), key=lambda s: RANK[s],
                   default=OK)

    def headline(self) -> str:
        bad = [c for c in self.checks if c.status != OK]
        stamp = now_utc().strftime("%m-%d %H:%MZ")
        if not bad:
            return f"ECON3895 OK {stamp}"
        worst = self.worst
        return f"ECON3895 {worst} {stamp}: " + "; ".join(
            f"{c.name}" for c in bad[:3])

    def body(self) -> str:
        lines = [f"[{c.status}] {c.name}: {c.detail}" for c in self.checks]
        return "\n".join(lines)


def _runs_from_csv(since: dt.datetime) -> dict:
    """{collector: (last_ok_naive_utc, failures_since)} straight from runs.csv.

    Tolerates a row being written concurrently: a torn final line is skipped
    rather than taking the health check down.
    """
    import csv

    out: dict[str, tuple] = {}
    try:
        with cfg.RUNLOG_CSV.open(newline="", encoding="utf-8") as fh:
            for row in csv.DictReader(fh):
                coll = (row.get("collector") or "").strip()
                if not coll:
                    continue
                last_ok, fails = out.get(coll, (None, 0))
                try:
                    code = int(row.get("exit_code") or 1)
                except ValueError:
                    continue
                fin = _parse_naive(row.get("finished_utc"))
                start = _parse_naive(row.get("started_utc"))
                if code == 0 and fin is not None:
                    last_ok = fin if last_ok is None else max(last_ok, fin)
                if code != 0 and start is not None and start >= since:
                    fails += 1
                out[coll] = (last_ok, fails)
    except OSError:
        return {}
    return out


def _parse_naive(s) -> dt.datetime | None:
    if not s:
        return None
    try:
        return dt.datetime.strptime(str(s).strip(), "%Y-%m-%dT%H:%M:%SZ")
    except ValueError:
        return None


def raw_gaps(source: str, *, lookback_h: int, gap_min: int) -> list[tuple]:
    """Stretches in the last `lookback_h` where no raw file was written.

    Uses file mtimes rather than the run log on purpose: a suspended process
    still logs a successful run when it thaws (kalshi_markets recorded a single
    69,207-second run that exited 0), so the run log can look fine across an
    outage. Bytes on disk cannot lie about when they landed.
    """
    base = cfg.RAW_DIR / source
    if not base.exists():
        return []
    cutoff = now_utc().timestamp() - lookback_h * 3600
    stamps = []
    for day in base.iterdir():
        if not day.is_dir():
            continue
        for f in day.glob(f"{source}_*.jsonl.gz"):
            m = f.stat().st_mtime
            if m >= cutoff:
                stamps.append(m)
    if len(stamps) < 2:
        return []
    stamps.sort()
    out = []
    for a, b in zip(stamps, stamps[1:]):
        mins = (b - a) / 60.0
        if mins > gap_min:
            out.append((dt.datetime.fromtimestamp(a, dt.timezone.utc),
                        dt.datetime.fromtimestamp(b, dt.timezone.utc), mins))
    return out


# --------------------------------------------------------------- checks ---
def run_checks(window_h: int = 6) -> Report:
    r = Report()
    now = now_utc().replace(tzinfo=None)
    since = now - dt.timedelta(hours=window_h)

    if not cfg.WAREHOUSE.exists():
        r.add("warehouse", FAIL, f"{cfg.WAREHOUSE} does not exist")
        return r

    # 1 + 2. freshness and failures, from logs/runs.csv -- NOT collector_runs.
    #
    # collector_runs is only refreshed by normalize/load_runlog.py, which runs
    # inside the DAILY rebuild. Reading it here made the check report
    # "odds_snapshot last ok 1197 min ago" while the collector was in fact
    # writing raw files that same minute -- a false page every day until the
    # 07:00 ET rebuild caught up. runs.csv is appended by every invocation, so
    # it is the live truth; the warehouse copy is a snapshot for the dashboard.
    seen = _runs_from_csv(since)

    with db.session(cfg.WAREHOUSE, read_only=True) as con:
        for coll in cfg.COLLECTORS:
            last_ok, fails = seen.get(coll, (None, 0))
            red = cfg.FRESHNESS_RED_MIN.get(coll, 60)
            if last_ok is None:
                r.add(f"freshness/{coll}", FAIL, "has never exited 0")
                continue
            age = (now - last_ok).total_seconds() / 60.0
            status = FAIL if age > red else OK
            r.add(f"freshness/{coll}", status,
                  f"last ok {age:.0f} min ago (red > {red} min)")
            if fails:
                r.add(f"failures/{coll}", WARN,
                      f"{fails} non-zero exit(s) in the last {window_h}h")

        # 5. last build assertions
        a = con.execute(
            "SELECT sum(CASE WHEN passed THEN 0 ELSE 1 END), count(*) "
            "FROM build_assertions WHERE stage = 'paired_closing' "
            "AND built_at_utc = (SELECT max(built_at_utc) FROM build_assertions "
            "                    WHERE stage = 'paired_closing')").fetchone()
        if a and a[1]:
            bad, total = int(a[0] or 0), int(a[1])
            r.add("assertions", FAIL if bad else OK,
                  f"{total - bad}/{total} passed on the last build_paired")

        # 6. coverage of settled games
        cov = con.execute(
            "SELECT count(*) FROM paired_closing "
            "WHERE outcome_win IS NOT NULL "
            "  AND closing_offset_min = ?", [cfg.CLOSING_OFFSET_MIN]).fetchone()
        settled = int(cov[0]) if cov else 0
        both = con.execute(
            "SELECT count(*) FROM paired_closing "
            "WHERE outcome_win IS NOT NULL AND closing_offset_min = ? "
            "  AND kalshi_close_price IS NOT NULL "
            "  AND book_implied_devig IS NOT NULL",
            [cfg.CLOSING_OFFSET_MIN]).fetchone()
        n_both = int(both[0]) if both else 0
        if settled == 0:
            r.add("coverage", OK, "no settled games yet (expected pre-season)")
        else:
            pct = 100.0 * n_both / settled
            r.add("coverage", OK if pct >= 95 else WARN,
                  f"{n_both}/{settled} settled rows priced on both venues "
                  f"({pct:.0f}%)")

    # 3. quota
    try:
        q = json.loads((cfg.LOG_DIR / "odds_quota.json").read_text("utf-8"))
        rem = q.get("remaining")
        if rem is None:
            r.add("quota", WARN, "no quota reading yet")
        else:
            r.add("quota", WARN if rem <= cfg.ODDS_BUDGET_RESERVE else OK,
                  f"{rem} Odds API credits left (reserve {cfg.ODDS_BUDGET_RESERVE})")
    except (OSError, json.JSONDecodeError):
        r.add("quota", WARN, "logs/odds_quota.json unreadable")

    # 7. OUTAGE WINDOWS -- did collection stop at any point in the last day?
    #
    # Every other check answers "is it healthy right now", which is exactly the
    # question that missed the 19-hour suspend on 2026-08-28: by the time anyone
    # looked, everything was green again and the gap was only visible by reading
    # run logs by hand. A gap is unrecoverable data, so it is worth reporting
    # once, loudly, after the fact.
    for source, gap_min in (("odds_snapshot", 30), ("kalshi_markets", 30)):
        gaps = raw_gaps(source, lookback_h=26, gap_min=gap_min)
        if not gaps:
            r.add(f"continuity/{source}", OK, "no collection gaps in 26h")
            continue
        worst = max(gaps, key=lambda g: g[2])
        r.add(f"continuity/{source}", WARN,
              f"{len(gaps)} gap(s) > {gap_min} min in the last 26h; worst "
              f"{worst[2]:.0f} min from {worst[0]:%m-%d %H:%M}Z to "
              f"{worst[1]:%m-%d %H:%M}Z -- any kickoff in that window lost its "
              f"closing quote and cannot be recovered")

    # 4. volume -- are raw bytes still landing?
    for source in cfg.COLLECTORS:
        base = cfg.RAW_DIR / source
        newest = 0.0
        for day in (base.iterdir() if base.exists() else []):
            if day.is_dir():
                for f in day.glob(f"{source}_*.jsonl.gz"):
                    newest = max(newest, f.stat().st_mtime)
        if not newest:
            r.add(f"volume/{source}", WARN, "no raw files at all")
            continue
        age_m = (now_utc().timestamp() - newest) / 60.0
        red = cfg.FRESHNESS_RED_MIN.get(source, 60)
        # A collector that exits 0 but writes nothing is THE silent failure.
        r.add(f"volume/{source}", WARN if age_m > red * 3 else OK,
              f"newest raw file {age_m:.0f} min old")
    return r


# ------------------------------------------------------------ notifiers ---
def notify_ntfy(title: str, body: str, priority: str) -> str:
    """ntfy.sh -- no account, no key. Install the ntfy app, subscribe to the
    topic, and it becomes a phone push. Treat the topic name as a secret:
    anyone who knows it can read and post to it."""
    topic = os.environ.get("NTFY_TOPIC", "").strip()
    if not topic:
        raise RuntimeError("NTFY_TOPIC is not set in .env")
    url = os.environ.get("NTFY_SERVER", "https://ntfy.sh").rstrip("/") + "/" + topic
    req = urllib.request.Request(
        url, data=body.encode("utf-8"), method="POST",
        headers={"Title": title,
                 "Priority": "urgent" if priority == FAIL else "default",
                 "Tags": {"OK": "white_check_mark", "WARN": "warning",
                          "FAIL": "rotating_light"}[priority]})
    with urllib.request.urlopen(req, timeout=20) as resp:
        return f"ntfy {resp.status}"


def notify_smtp(title: str, body: str, priority: str) -> str:
    """SMTP. Point ALERT_TO at a carrier SMS gateway for a real text message:
       Verizon  <number>@vtext.com        AT&T   <number>@txt.att.net
       T-Mobile <number>@tmomail.net      Google Fi <number>@msg.fi.google.com
    Gmail needs an App Password, not the account password."""
    host = os.environ.get("SMTP_HOST", "").strip()
    user = os.environ.get("SMTP_USER", "").strip()
    pw = os.environ.get("SMTP_PASS", "").strip()
    to = os.environ.get("ALERT_TO", "").strip()
    if not (host and to):
        raise RuntimeError("SMTP_HOST and ALERT_TO must be set in .env")
    port = int(os.environ.get("SMTP_PORT", "587"))
    msg = EmailMessage()
    msg["Subject"] = title
    msg["From"] = os.environ.get("ALERT_FROM", user or "econ3895@localhost")
    msg["To"] = to
    # SMS gateways truncate hard; lead with the headline.
    msg.set_content(f"{title}\n\n{body}")
    with smtplib.SMTP(host, port, timeout=30) as s:
        s.starttls()
        if user:
            s.login(user, pw)
        s.send_message(msg)
    return f"smtp -> {to}"


def notify_console(title: str, body: str, priority: str) -> str:
    print(f"\n[{priority}] {title}\n{body}")
    return "console"


NOTIFIERS = {"ntfy": notify_ntfy, "smtp": notify_smtp, "console": notify_console}


def send(channel: str, title: str, body: str, priority: str) -> None:
    fn = NOTIFIERS.get(channel)
    if fn is None:
        raise SystemExit(f"unknown --notify channel {channel!r}; "
                         f"choose from {', '.join(NOTIFIERS)}")
    try:
        print(f"notified via {fn(title, body, priority)}")
    except Exception as exc:                       # noqa: BLE001
        # A broken notifier must not mask a broken pipeline, and must not
        # silently swallow the alert either.
        print(f"NOTIFY FAILED ({channel}): {type(exc).__name__}: {exc}",
              file=sys.stderr)
        notify_console(title, body, priority)


ALERT_STATE = cfg.LOG_DIR / "alert_state.json"


def ping_deadman(healthy: bool) -> str:
    """Ping an EXTERNAL dead-man's switch (healthchecks.io or compatible).

    THE FLAW THIS FIXES, and it is the one that actually cost data:
    every alarm in this project runs on the machine it is watching. When the
    laptop slept from 2026-09-10 23:19Z to 09-13 23:39Z, the collectors stopped
    AND SO DID THE WATCHDOG. No alert could fire, because the thing that fires
    alerts was asleep too. Seventy-two hours passed in silence, and the Sept 13
    slate's book-side closing lines are gone for good.

    "Silence is the alert" only works if something OUTSIDE notices the silence.
    A dead-man's switch inverts the logic: we ping on every healthy check, and
    if the pings STOP the external service alerts you. It cannot be taken down
    by the same power event that takes down the pipeline.

    Set DEADMAN_URL in .env. Append /fail for the unhealthy ping so a degraded
    pipeline pages immediately instead of waiting for the grace period.
    """
    url = os.environ.get("DEADMAN_URL", "").strip()
    if not url:
        return "not configured"
    target = url.rstrip("/") if healthy else url.rstrip("/") + "/fail"
    try:
        req = urllib.request.Request(target, method="GET",
                                     headers={"User-Agent": cfg.USER_AGENT})
        with urllib.request.urlopen(req, timeout=15) as resp:
            return f"deadman {resp.status}"
    except Exception as exc:                                    # noqa: BLE001
        # Never let the dead-man's switch itself break the health check.
        return f"deadman FAILED: {type(exc).__name__}: {exc}"


def should_send(rep: Report, cooldown_h: float) -> tuple[bool, str]:
    """Suppress a repeat of an identical alert inside the cooldown.

    A pager that fires every 30 minutes for the same broken collector gets
    muted by its owner within a day, and then a real outage goes unseen. The
    signature is the set of failing check names, so a NEW failure always pages
    immediately even while an old one is still cooling down, and recovery
    resets the state so the next break is not swallowed.
    """
    sig = "|".join(sorted(c.name for c in rep.checks if c.status != OK))
    now = now_utc()
    try:
        st = json.loads(ALERT_STATE.read_text("utf-8"))
    except (OSError, json.JSONDecodeError):
        st = {}

    if not sig:                       # healthy -- clear so the next break pages
        if st.get("signature"):
            _write_alert_state({})
            return True, "recovered"
        return False, "healthy, nothing to report"

    if st.get("signature") == sig:
        last = st.get("sent_utc")
        try:
            age_h = (now - dt.datetime.fromisoformat(last)).total_seconds() / 3600
        except (TypeError, ValueError):
            age_h = 1e9
        if age_h < cooldown_h:
            return False, (f"same failure already alerted {age_h:.1f}h ago "
                           f"(cooldown {cooldown_h}h)")
    _write_alert_state({"signature": sig, "sent_utc": now.isoformat()})
    return True, "new or cooled-down failure"


def _write_alert_state(d: dict) -> None:
    try:
        cfg.LOG_DIR.mkdir(parents=True, exist_ok=True)
        ALERT_STATE.write_text(json.dumps(d, indent=1), encoding="utf-8")
    except OSError as exc:
        print(f"WARN: could not write alert state: {exc}", flush=True)


def main(argv=None) -> int:
    p = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--notify", default="console", choices=sorted(NOTIFIERS),
                   help="where to send the message (default: console)")
    p.add_argument("--heartbeat", action="store_true",
                   help="notify even when everything is healthy")
    p.add_argument("--alert-only", action="store_true",
                   help="notify only when degraded or broken")
    p.add_argument("--window-hours", type=int, default=6,
                   help="how far back to count failures (default 6)")
    p.add_argument("--test-notify", action="store_true",
                   help="send a test message and exit")
    p.add_argument("--set-deadman", metavar="URL",
                   help="write DEADMAN_URL into .env, ping it, and exit")
    p.add_argument("--cooldown-hours", type=float, default=6.0,
                   help="suppress an identical repeat alert for this long "
                        "(default 6). A NEW failure always pages immediately.")
    a = p.parse_args(argv)

    if a.set_deadman:
        import re
        env = cfg.ROOT / ".env"
        txt = env.read_text(encoding="utf-8") if env.exists() else ""
        line = f"DEADMAN_URL={a.set_deadman.strip()}"
        if re.search(r"(?m)^DEADMAN_URL=", txt):
            txt = re.sub(r"(?m)^DEADMAN_URL=.*$", line, txt)
        else:
            txt = txt.rstrip("\n") + "\n" + line + "\n"
        env.write_text(txt, encoding="utf-8")
        os.environ["DEADMAN_URL"] = a.set_deadman.strip()
        print(f"wrote DEADMAN_URL to {env}")
        print("healthy ping ->", ping_deadman(True))
        print("Now confirm the check shows 'up' at healthchecks.io.")
        return 0

    if a.test_notify:
        send(a.notify, "ECON3895 test",
             "If you can read this, alerting works.", OK)
        return 0

    rep = run_checks(a.window_hours)
    print(rep.headline())
    print(rep.body())

    # Ping the external switch on EVERY run, before any notify decision: its
    # whole job is to notice when this process stops happening at all.
    print(f"deadman: {ping_deadman(rep.worst != FAIL)}")

    if a.heartbeat:
        # The heartbeat's whole job is to prove the checker itself still runs,
        # so it is never deduplicated.
        send(a.notify, rep.headline(), rep.body(), rep.worst)
    elif a.alert_only:
        ok_to_send, why = should_send(rep, a.cooldown_hours)
        print(f"alert decision: {'SEND' if ok_to_send else 'suppress'} -- {why}")
        if ok_to_send:
            send(a.notify, rep.headline(), rep.body(), rep.worst)

    return {OK: 0, WARN: 1, FAIL: 2}[rep.worst]


if __name__ == "__main__":
    raise SystemExit(main())
