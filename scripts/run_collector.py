#!/usr/bin/env python3
"""Task Scheduler entry point. Runs one collector with NO console window.

WHY THIS REPLACED run_collector.ps1 AS THE SCHEDULED ACTION:
the PowerShell wrapper worked, but Task Scheduler launching `powershell.exe`
pops a visible console window every time. `odds_snapshot` runs every minute, so
that is a terminal flashing on the user's screen all day. A monitoring system
nobody can stand to leave running is a monitoring system that gets switched off.

The fix is two-fold and both halves are required:
  1. The task invokes **pythonw.exe**, which has no console subsystem at all.
  2. Every child process is spawned with CREATE_NO_WINDOW, because a console-less
     parent still gives its children a fresh console on Windows otherwise.

The PowerShell wrapper is kept for interactive use, where seeing the output is
the point. This one is for the scheduler.

usage (normally only invoked by Task Scheduler):
    pythonw.exe scripts/run_collector.py odds_snapshot
    python      scripts/run_collector.py rebuild --verbose
"""
from __future__ import annotations

import argparse
import datetime as dt
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

LOG_DIR = ROOT / "logs"
MAX_LOG_LINES = 20_000

# Collector name -> argv after the interpreter. 'rebuild' and the watchdogs are
# not collectors; they are chained here so the scheduler has one entry point.
JOBS: dict[str, list[list[str]]] = {
    "odds_snapshot":  [["collectors/odds_snapshot.py"]],
    "kalshi_markets": [["collectors/kalshi_markets.py"]],
    "kalshi_candles": [["collectors/kalshi_candles.py"]],
    "scores":         [["collectors/scores.py"]],
    "heartbeat":      [["tools/healthcheck.py", "--heartbeat", "--notify", "ntfy"]],
    "watchdog":       [["tools/healthcheck.py", "--alert-only", "--notify", "ntfy"]],
    "rebuild": [
        ["-m", "normalize.load_kalshi", "--allow-empty"],
        ["-m", "normalize.load_candles", "--allow-empty"],
        ["-m", "normalize.load_odds", "--allow-empty"],
        ["-m", "normalize.load_scores", "--allow-empty"],
        ["-m", "normalize.load_runlog"],
        ["-m", "normalize.build_crosswalk"],
        ["-m", "normalize.build_paired"],
    ],
}

# The health checks report status through their exit code (1 = degraded,
# 2 = broken) and have already sent the notification themselves. Failing the
# scheduled task on top of that would just add a second, redundant alarm.
NEVER_FAIL_THE_TASK = {"heartbeat", "watchdog"}

NO_WINDOW = getattr(subprocess, "CREATE_NO_WINDOW", 0) if sys.platform == "win32" else 0


def interpreter() -> str:
    """A CONSOLE python for the children.

    sys.executable is pythonw.exe when the scheduler starts us, and pythonw
    swallows stdout/stderr, so the children would produce no log output at all.
    Swap back to python.exe and suppress the window with CREATE_NO_WINDOW.
    """
    exe = Path(sys.executable)
    if exe.name.lower() == "pythonw.exe":
        console = exe.with_name("python.exe")
        if console.exists():
            return str(console)
    return str(exe)


def log(path: Path, line: str) -> None:
    with path.open("a", encoding="utf-8", newline="\n") as fh:
        fh.write(line.rstrip("\n") + "\n")


def trim(path: Path) -> None:
    """Keep the log bounded -- an every-minute job would otherwise fill a disk."""
    try:
        lines = path.read_text(encoding="utf-8", errors="replace").splitlines()
    except OSError:
        return
    if len(lines) > MAX_LOG_LINES:
        path.write_text("\n".join(lines[-MAX_LOG_LINES:]) + "\n",
                        encoding="utf-8", newline="\n")


def stamp() -> str:
    return dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description=__doc__,
                                formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("job", choices=sorted(JOBS))
    p.add_argument("--verbose", action="store_true",
                   help="also echo to stdout (useless under pythonw)")
    a = p.parse_args(argv)

    LOG_DIR.mkdir(parents=True, exist_ok=True)
    logfile = LOG_DIR / f"{a.job}.log"
    py = interpreter()
    log(logfile, f"=== {stamp()} {a.job} starting ===")

    code = 0
    for step in JOBS[a.job]:
        cmd = [py, *step]
        try:
            r = subprocess.run(cmd, cwd=str(ROOT), capture_output=True,
                               text=True, encoding="utf-8", errors="replace",
                               creationflags=NO_WINDOW)
        except OSError as exc:
            log(logfile, f"FAILED TO LAUNCH {cmd}: {exc}")
            code = 1
            break
        for stream in (r.stdout, r.stderr):
            for line in (stream or "").splitlines():
                log(logfile, line)
                if a.verbose:
                    print(line)
        if r.returncode != 0:
            code = r.returncode
            # rebuild is a chain: a failed stage must stop the ones after it,
            # which depend on its output.
            if len(JOBS[a.job]) > 1:
                log(logfile, f"stage {' '.join(step)} exited {r.returncode}; "
                             f"stopping the chain")
                break

    if a.job in NEVER_FAIL_THE_TASK:
        log(logfile, f"=== {stamp()} {a.job} exit={code} "
                     f"(reported as 0: status travels by notification) ===")
        code = 0
    else:
        log(logfile, f"=== {stamp()} {a.job} exit={code} ===")

    trim(logfile)
    return code


if __name__ == "__main__":
    raise SystemExit(main())
