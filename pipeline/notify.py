"""Push notifications. Shared by the health checks and the collectors.

Channels are configured entirely in .env so no credential ever reaches a
scheduled-task definition (which any local admin can read).

ntfy  -- free, no account. The topic name IS the secret: anyone who knows it can
         read and post. NTFY_TOPIC, optionally NTFY_SERVER.
smtp  -- point ALERT_TO at a carrier SMS gateway for a real text message.
         SMTP_HOST/PORT/USER/PASS, ALERT_FROM, ALERT_TO.
"""
from __future__ import annotations

import os
import smtplib
import sys
import urllib.request
from email.message import EmailMessage

OK, WARN, FAIL = "OK", "WARN", "FAIL"

# ntfy priorities. "min" does not buzz the phone -- routine success notices use
# it so that a high-frequency success feed never trains you to ignore the alerts
# that matter.
_PRIORITY = {OK: "default", WARN: "high", FAIL: "urgent", "quiet": "min"}
_TAGS = {OK: "white_check_mark", WARN: "warning", FAIL: "rotating_light",
         "quiet": "chart_with_upwards_trend"}


class NotifyError(RuntimeError):
    pass


def notify_ntfy(title: str, body: str, priority: str = OK) -> str:
    topic = os.environ.get("NTFY_TOPIC", "").strip()
    if not topic:
        raise NotifyError("NTFY_TOPIC is not set in .env")
    base = os.environ.get("NTFY_SERVER", "https://ntfy.sh").rstrip("/")
    req = urllib.request.Request(
        f"{base}/{topic}", data=body.encode("utf-8"), method="POST",
        headers={"Title": title,
                 "Priority": _PRIORITY.get(priority, "default"),
                 "Tags": _TAGS.get(priority, "information_source")})
    with urllib.request.urlopen(req, timeout=20) as resp:
        return f"ntfy {resp.status}"


def notify_smtp(title: str, body: str, priority: str = OK) -> str:
    host = os.environ.get("SMTP_HOST", "").strip()
    to = os.environ.get("ALERT_TO", "").strip()
    if not (host and to):
        raise NotifyError("SMTP_HOST and ALERT_TO must be set in .env")
    user = os.environ.get("SMTP_USER", "").strip()
    msg = EmailMessage()
    msg["Subject"] = title
    msg["From"] = os.environ.get("ALERT_FROM", user or "econ3895@localhost")
    msg["To"] = to
    msg.set_content(f"{title}\n\n{body}")     # SMS gateways truncate; lead well
    with smtplib.SMTP(host, int(os.environ.get("SMTP_PORT", "587")),
                      timeout=30) as s:
        s.starttls()
        if user:
            s.login(user, os.environ.get("SMTP_PASS", ""))
        s.send_message(msg)
    return f"smtp -> {to}"


def notify_console(title: str, body: str, priority: str = OK) -> str:
    print(f"\n[{priority}] {title}\n{body}")
    return "console"


CHANNELS = {"ntfy": notify_ntfy, "smtp": notify_smtp, "console": notify_console,
            "none": lambda *a, **k: "disabled"}


def send(channel: str, title: str, body: str, priority: str = OK, *,
         quiet_ok: bool = False) -> str:
    """Best-effort notify. NEVER raises.

    A broken notifier must not take down the collector that was trying to
    report success -- but it must not swallow the message either, so a failure
    falls back to the console (which lands in the collector's log file).
    """
    fn = CHANNELS.get(channel)
    if fn is None:
        print(f"unknown notify channel {channel!r}", file=sys.stderr)
        return "unknown-channel"
    if quiet_ok and priority == OK:
        priority = "quiet"
    try:
        return fn(title, body, priority)
    except Exception as exc:                                    # noqa: BLE001
        print(f"NOTIFY FAILED ({channel}): {type(exc).__name__}: {exc}",
              file=sys.stderr)
        notify_console(title, body, priority)
        return "failed->console"
