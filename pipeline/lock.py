"""Portable single-instance lock.

The spec says to wrap every cron entry in `flock -n`. There is no flock on
Windows, and the pipeline has to run on both, so overlap protection lives in
the process instead of the scheduler. The POSIX crontab still uses flock as a
second belt; this is the one that works everywhere.

An overlapping tick is NORMAL for the every-minute collector, so failing to
acquire is not an error -- the caller exits 0.
"""
from __future__ import annotations

import contextlib
import os
from pathlib import Path

from .config import LOG_DIR
from .timeutil import now_utc


class LockBusy(RuntimeError):
    """Another instance holds the lock. Expected; exit 0."""


def _pid_alive(pid: int) -> bool:
    if pid <= 0:
        return False
    try:
        if os.name == "nt":
            import ctypes
            # PROCESS_QUERY_LIMITED_INFORMATION
            h = ctypes.windll.kernel32.OpenProcess(0x1000, False, pid)
            if not h:
                return False
            ctypes.windll.kernel32.CloseHandle(h)
            return True
        os.kill(pid, 0)
    except (OSError, PermissionError):
        # PermissionError on POSIX means it exists but is not ours.
        return isinstance(getattr(os, "kill", None), object) and False
    except Exception:
        return False
    return True


@contextlib.contextmanager
def single_instance(name: str, *, stale_after_s: int = 900):
    """O_CREAT|O_EXCL lockfile carrying the pid and acquisition time.

    A lock whose owning pid is gone, or which is older than stale_after_s, is
    reclaimed -- otherwise a killed collector would wedge the schedule forever.
    """
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    path = Path(LOG_DIR) / f"{name}.lock"
    acquired = False
    try:
        try:
            fd = os.open(str(path), os.O_CREAT | os.O_EXCL | os.O_WRONLY)
        except FileExistsError:
            if _reclaim_if_dead(path, stale_after_s):
                fd = os.open(str(path), os.O_CREAT | os.O_EXCL | os.O_WRONLY)
            else:
                raise LockBusy(f"{name} is already running ({path})") from None
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            fh.write(f"{os.getpid()}\n{now_utc().isoformat()}\n")
        acquired = True
        yield path
    finally:
        if acquired:
            try:
                path.unlink(missing_ok=True)
            except OSError as exc:
                print(f"WARN: could not release lock {path}: {exc}", flush=True)


def _reclaim_if_dead(path: Path, stale_after_s: int) -> bool:
    try:
        txt = path.read_text(encoding="utf-8").split()
        pid = int(txt[0]) if txt else -1
    except (OSError, ValueError):
        pid = -1
    try:
        age = (now_utc().timestamp() - path.stat().st_mtime)
    except OSError:
        age = 0.0
    if pid > 0 and _pid_alive(pid) and age < stale_after_s:
        return False
    print(f"WARN: reclaiming stale lock {path} (pid={pid}, age={age:.0f}s)",
          flush=True)
    try:
        path.unlink(missing_ok=True)
        return True
    except OSError:
        return False
