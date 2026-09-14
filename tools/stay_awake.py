#!/usr/bin/env python3
"""Hold the machine awake while collection is live.

WHY: this box only supports Modern Standby (S0 Low Power Idle) -- `powercfg /a`
reports S1/S2/S3 as unavailable. Modern Standby is NOT governed by the classic
STANDBYIDLE timeout, so `powercfg` reporting "0x0" (never) is misleading: the
system suspends anyway.

It did, for 19 hours. On 2026-08-27 21:11 PT the System log recorded "The system
is entering sleep"; it resumed 2026-08-28 16:23 PT. Across that window every
collector was frozen -- `kalshi_markets` logged a SINGLE run of 69,207 seconds
that still exited 0, because the process was suspended mid-execution rather than
killed. Nothing errored. Nothing alerted. Every kickoff in that window is gone
and cannot be recovered.

WHAT THIS DOES: calls SetThreadExecutionState(ES_CONTINUOUS | ES_SYSTEM_REQUIRED)
and holds it. That is the same userland power request a media player makes while
playing -- it does not change any system setting, needs no administrator, and
ends the moment this process exits. ES_DISPLAY_REQUIRED is deliberately NOT set:
the screen may sleep, only the system may not.

This is a mitigation, not a guarantee. It does not stop a lid-close suspend, a
deliberate Sleep from the Start menu, hibernation, or a power cut. The 6-hourly
heartbeat remains the real safety net: if the box goes down, the alert is the
silence.

usage:
    python tools/stay_awake.py            # hold until Ctrl-C / process exit
    python tools/stay_awake.py --status   # report support and exit
"""
from __future__ import annotations

import argparse
import ctypes
import sys
import time

ES_CONTINUOUS = 0x80000000
ES_SYSTEM_REQUIRED = 0x00000001
ES_AWAYMODE_REQUIRED = 0x00000040


def set_state(flags: int) -> int:
    if sys.platform != "win32":
        raise RuntimeError("stay_awake is Windows-only; on Linux use "
                           "systemd-inhibit or disable suspend on the server.")
    prev = ctypes.windll.kernel32.SetThreadExecutionState(ctypes.c_uint(flags))
    if prev == 0:
        raise OSError("SetThreadExecutionState failed "
                      f"(GetLastError={ctypes.GetLastError()})")
    return prev


def main(argv=None) -> int:
    p = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--status", action="store_true",
                   help="report platform support and exit")
    p.add_argument("--away-mode", action="store_true",
                   help="also request Away Mode (keeps background work running "
                        "on systems that honour it; ignored where unsupported)")
    a = p.parse_args(argv)

    if a.status:
        print(f"platform: {sys.platform}")
        print("run `powercfg /a` to see which sleep states this box supports.")
        print("If only 'Standby (S0 Low Power Idle)' is listed, the classic "
              "STANDBYIDLE timeout does NOT prevent suspend and this helper "
              "(or disabling Modern Standby) is required.")
        return 0

    flags = ES_CONTINUOUS | ES_SYSTEM_REQUIRED
    if a.away_mode:
        flags |= ES_AWAYMODE_REQUIRED
    set_state(flags)
    print("holding system awake (ES_CONTINUOUS | ES_SYSTEM_REQUIRED). "
          "Display may still sleep. Ctrl-C to release.", flush=True)
    try:
        while True:
            # Re-assert periodically: the request is per-thread and is dropped
            # if anything resets it, and a cheap reassert costs nothing.
            set_state(flags)
            time.sleep(60)
    except KeyboardInterrupt:
        pass
    finally:
        # Releasing is just clearing the continuous flag.
        try:
            set_state(ES_CONTINUOUS)
            print("released; normal power policy restored.")
        except OSError:
            pass
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
