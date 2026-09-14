#!/usr/bin/env python3
"""Read-only monitoring dashboard for the ECON 3895 pipeline (spec section 6).

WHY this exists: the failure mode that kills a data-collection paper is not a
crash -- a crash is loud and cron mails you. It is a collector that keeps
exiting 0 while writing nothing, or a closing window that quietly misses one
side of every primetime game. Both are invisible in the logs and obvious on a
chart. So the panels are ordered by how expensive the failure is to discover
late:

    1. freshness            -- is anything running at all?          (6.1)
    2. closing-line coverage-- is the deliverable actually paired?   (6.2)
    3. match review queue   -- which strings failed to resolve?      (6.3)
    4. volume trend         -- flat line = silent failure            (6.4)
    5. run log              -- the last 50 invocations               (6.5)

Two hard rules this module obeys:

* It opens the warehouse with read_only=True. A dashboard left open in a
  browser tab must never be able to take DuckDB's write lock away from a
  collector, and must never be able to corrupt the file it is reporting on.
* It renders on an EMPTY warehouse. On day one every table is empty and the
  file may not exist at all; the page says "no data yet" and stays up.

Every panel reads the warehouse only. logs/runs.csv reaches it through
normalize/load_runlog.py -> collector_runs, so there is exactly one source of
truth for "did it run".

usage:
    streamlit run dashboard/app.py                  # the actual dashboard
    streamlit run dashboard/app.py -- --db other.duckdb
    python -m dashboard.app --selftest              # headless: run every query
    python dashboard/app.py --help
"""
from __future__ import annotations

import argparse
import datetime as dt
import gzip
import json
import sys
from pathlib import Path

# Direct-path execution ("python dashboard/app.py", and streamlit's own runner,
# which puts dashboard/ on sys.path[0]) needs the repo root importable.
if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import duckdb  # noqa: E402
import pandas as pd  # noqa: E402

from pipeline import config, db  # noqa: E402
from pipeline.timeutil import now_utc  # noqa: E402

APP_TITLE = "ECON 3895 pipeline monitor"

# Which raw/<dir> each collector writes into. Kept next to the collector names
# rather than derived, because a collector is free to name its raw source
# differently from its module; if one ever does, fix it here.
RAW_SOURCE = {c: c for c in config.COLLECTORS}

# section 6.2: a settled game is "covered" when BOTH team sides carry a quote
# inside the closing window -- on both venues. 2 == the two markets of a game.
SIDES_PER_GAME = 2

# The NFL scheduling week runs Thursday -> Monday night, which straddles two
# ISO weeks. Shifting the game date back two days puts a Thu..Mon block inside
# one Monday-start ISO week. This is a display bucket, not the official week
# number (which is not in any payload we collect).
WEEK_SHIFT_DAYS = 2

_TABLES = ("collector_runs", "paired_closing", "game_crosswalk",
           "kalshi_settlements", "kalshi_markets", "odds_events",
           "book_quotes", "game_results")


# ==========================================================================
# Data layer -- pure functions, no streamlit calls, so --selftest can run them
# ==========================================================================

def now_naive_utc() -> dt.datetime:
    """UTC 'now' as a naive datetime.

    The warehouse columns are TIMESTAMP (not TIMESTAMPTZ), so they hold UTC
    wall-clock with no offset. Subtracting an aware datetime from those would
    raise, and -- worse -- handing DuckDB an aware datetime silently converts
    it to the machine's LOCAL time (verified: 19:30Z stored as 12:30 on a
    Pacific box). Everything crossing the DuckDB boundary is naive UTC.
    """
    return now_utc().replace(tzinfo=None)


class Warehouse:
    """A read-only handle plus the set of tables that actually exist.

    Opening read-only means db.connect() does NOT apply schema.sql, so a table
    referenced by a panel may legitimately be absent (nothing has written the
    warehouse yet). Every query therefore goes through .frame(), which returns
    an empty DataFrame instead of raising a Catalog error.
    """

    def __init__(self, path: Path) -> None:
        self.path = Path(path)
        self.con = None
        self.tables: set[str] = set()
        self.error: str | None = None
        if not self.path.exists():
            self.error = f"{self.path} does not exist yet"
            return
        try:
            self.con = db.connect(self.path, read_only=True)
        except duckdb.Error as exc:
            # A collector holding the write lock, or a half-created file. Report
            # it on the page; do not take the page down.
            self.error = f"cannot open {self.path} read-only: {exc}"
            return
        rows = self.con.execute(
            "SELECT table_name FROM information_schema.tables "
            "WHERE table_schema = 'main'").fetchall()
        self.tables = {r[0] for r in rows}

    def close(self) -> None:
        if self.con is not None:
            self.con.close()
            self.con = None

    def has(self, *tables: str) -> bool:
        return self.con is not None and all(t in self.tables for t in tables)

    def frame(self, sql: str, params: list | None = None, *,
              needs: tuple[str, ...] = ()) -> pd.DataFrame:
        if not self.has(*needs):
            return pd.DataFrame()
        return self.con.execute(sql, params or []).df()

    def count(self, table: str) -> int:
        if not self.has(table):
            return 0
        return int(self.con.execute(f"SELECT count(*) FROM {table}").fetchone()[0])


# ------------------------------------------------------------------ 6.1 ---
def raw_latest_utc(source: str) -> dt.datetime | None:
    """Newest raw file for a source, as naive UTC, straight off the filesystem.

    A cross-check on the run log rather than a replacement for it: it answers
    "did bytes actually land" even when nobody has loaded runs.csv yet. Only
    directory metadata is read -- no gzip is opened -- so it stays cheap.
    """
    base = config.RAW_DIR / source
    if not base.exists():
        return None
    newest = 0.0
    for day in base.iterdir():
        if not day.is_dir():
            continue
        for f in day.glob(f"{source}_*.jsonl.gz"):
            st_mtime = f.stat().st_mtime
            if st_mtime > newest:
                newest = st_mtime
    if not newest:
        return None
    return dt.datetime.fromtimestamp(newest, tz=config.UTC).replace(tzinfo=None)


def freshness(wh: Warehouse) -> pd.DataFrame:
    """One row per configured collector: minutes since its last SUCCESSFUL run.

    Successful means exit_code = 0. A collector that has been failing for an
    hour must look exactly as stale as one that has not been invoked at all,
    because for the sample they are the same thing.
    """
    # Read logs/runs.csv, NOT collector_runs. The warehouse table is refreshed
    # only by normalize/load_runlog.py inside the daily rebuild, so between
    # rebuilds it can be a full day stale -- it reported odds_snapshot as
    # "last ok 1197 min ago" while that collector was writing raw files in the
    # same minute. runs.csv is appended by every invocation and is the live
    # truth; the table stays for history and for the run-log panel.
    from pipeline.runlog import read_runs

    agg: dict[str, dict] = {}
    for r in read_runs():
        a = agg.setdefault(r["collector"], {
            "collector": r["collector"], "last_ok_utc": None,
            "last_run_utc": None, "runs_total": 0, "failures": 0})
        a["runs_total"] += 1
        try:
            code = int(r.get("exit_code") or 1)
        except ValueError:
            continue
        fin, start = r.get("finished_utc"), r.get("started_utc")
        if code == 0 and fin:
            a["last_ok_utc"] = max(a["last_ok_utc"] or fin, fin)
        else:
            a["failures"] += 1
        if start:
            a["last_run_utc"] = max(a["last_run_utc"] or start, start)
    for a in agg.values():
        for k in ("last_ok_utc", "last_run_utc"):
            if a[k]:
                a[k] = dt.datetime.strptime(a[k], "%Y-%m-%dT%H:%M:%SZ")
    by_collector = agg

    now = now_naive_utc()
    out = []
    for name in config.COLLECTORS:
        row = by_collector.get(name)
        last_ok = row["last_ok_utc"] if row is not None else None
        last_ok = None if pd.isna(last_ok) else last_ok
        last_run = row["last_run_utc"] if row is not None else None
        last_run = None if pd.isna(last_run) else last_run
        raw_ts = raw_latest_utc(RAW_SOURCE.get(name, name))
        threshold = config.FRESHNESS_RED_MIN.get(name)
        age = None if last_ok is None else (now - pd.Timestamp(last_ok).to_pydatetime()).total_seconds() / 60.0
        raw_age = None if raw_ts is None else (now - raw_ts).total_seconds() / 60.0
        out.append({
            "collector": name,
            "last_ok_utc": last_ok,
            "age_min": age,
            "threshold_min": threshold,
            # Unknown age counts as red: "we have no idea" is not reassuring.
            "red": True if age is None else (threshold is not None and age > threshold),
            "last_run_utc": last_run,
            "runs_total": int(row["runs_total"]) if row is not None else 0,
            "failures": int(row["failures"]) if row is not None else 0,
            "raw_latest_utc": raw_ts,
            "raw_age_min": raw_age,
        })
    return pd.DataFrame(out)


# ------------------------------------------------------------------ 6.2 ---
_PER_GAME_CTE = """
WITH per_game AS (
    SELECT game_uid,
           any_value(league)        AS league,
           any_value(game_date_et)  AS game_date_et,
           count(*)                 AS sides,
           count(kalshi_close_price) AS kalshi_sides,
           count(book_close_american) AS book_sides,
           count(outcome_win)       AS settled_sides
    FROM paired_closing
    WHERE closing_offset_min = ?
    GROUP BY game_uid
)
"""


def coverage_by_week(wh: Warehouse, offset_min: int) -> pd.DataFrame:
    """Closing-line coverage for SETTLED games, by league by week.

    This is the number that decides whether there is a paper: a settled game
    with a quote on only one side contributes nothing to a calibration curve.
    """
    df = wh.frame(
        _PER_GAME_CTE + f"""
        SELECT league,
               strftime(game_date_et - INTERVAL {WEEK_SHIFT_DAYS} DAY,
                        '%G-W%V')                            AS week_thu_mon,
               min(game_date_et)                             AS week_start,
               count(*)                                      AS settled_games,
               sum(CASE WHEN kalshi_sides >= {SIDES_PER_GAME}
                         AND book_sides  >= {SIDES_PER_GAME}
                        THEN 1 ELSE 0 END)                   AS both_venues,
               sum(CASE WHEN kalshi_sides >= {SIDES_PER_GAME}
                        THEN 1 ELSE 0 END)                   AS kalshi_ok,
               sum(CASE WHEN book_sides >= {SIDES_PER_GAME}
                        THEN 1 ELSE 0 END)                   AS book_ok
        FROM per_game
        WHERE settled_sides > 0
        GROUP BY league, week_thu_mon
        ORDER BY week_thu_mon, league
        """, [offset_min], needs=("paired_closing",))
    if df.empty:
        return df
    df["coverage_pct"] = 100.0 * df["both_venues"] / df["settled_games"]
    df["kalshi_pct"] = 100.0 * df["kalshi_ok"] / df["settled_games"]
    df["book_pct"] = 100.0 * df["book_ok"] / df["settled_games"]
    return df


def coverage_misses(wh: Warehouse, offset_min: int) -> pd.DataFrame:
    """Every settled game short of a quote, listed by name, side by side.

    A percentage tells you there is a problem; only the list tells you it is
    always the 8:15pm ET Monday game, which is a timezone bug, not bad luck.
    """
    return wh.frame(
        _PER_GAME_CTE + """
        SELECT p.game_date_et,
               p.league,
               p.game_uid,
               p.team_id,
               p.opponent_id,
               p.is_home,
               p.kalshi_ticker,
               p.kalshi_close_price,
               p.kalshi_close_ts,
               p.book_key,
               p.book_close_american,
               p.book_close_ts,
               p.match_tier,
               g.kalshi_sides,
               g.book_sides
        FROM paired_closing p
        JOIN per_game g USING (game_uid)
        WHERE p.closing_offset_min = ?
          AND g.settled_sides > 0
          AND (g.kalshi_sides < ? OR g.book_sides < ?)
        ORDER BY p.game_date_et DESC, p.game_uid, p.team_id
        """, [offset_min, offset_min, SIDES_PER_GAME, SIDES_PER_GAME],
        needs=("paired_closing",))


# ------------------------------------------------------------------ 6.3 ---
def review_queue(wh: Warehouse) -> pd.DataFrame:
    """Tier 3 (ambiguous) and tier 4 (unmatched) crosswalk rows.

    raw_kalshi / raw_odds are carried so the queue shows the strings that
    failed -- the fix is a teams.csv alias, and you cannot write one without
    seeing the literal text (section 3.2.4).
    """
    return wh.frame(
        "SELECT match_tier, unmatched_side, league, game_date_et, game_uid, "
        "       date_delta_days, kalshi_event_ticker, odds_event_id, "
        "       raw_kalshi, raw_odds, matched_at_utc "
        "FROM game_crosswalk WHERE match_tier >= 3 "
        "ORDER BY match_tier DESC, game_date_et DESC",
        needs=("game_crosswalk",))


# ------------------------------------------------------------------ 6.4 ---
def volume_trend(wh: Warehouse, days: int = 30) -> pd.DataFrame:
    """Rows written per collector per UTC day.

    Read the SHAPE, not the level: a flat line is a collector that runs and
    writes the same nothing every time, a cliff is an API change. Both exit 0.
    """
    return wh.frame(
        "SELECT CAST(started_utc AS DATE) AS day_utc, collector, "
        "       sum(COALESCE(records, 0)) AS records, "
        "       count(*) AS runs, "
        "       sum(CASE WHEN exit_code <> 0 THEN 1 ELSE 0 END) AS failures "
        "FROM collector_runs "
        "WHERE started_utc >= (CURRENT_DATE - (CAST(? AS INTEGER) * INTERVAL 1 DAY)) "
        "GROUP BY 1, 2 ORDER BY 1, 2",
        [days], needs=("collector_runs",))


# ------------------------------------------------------------------ 6.5 ---
def recent_runs(wh: Warehouse, limit: int = 50) -> pd.DataFrame:
    df = wh.frame(
        "SELECT started_utc, finished_utc, collector, exit_code, duration_s, "
        "       records, files, note "
        "FROM collector_runs ORDER BY started_utc DESC LIMIT ?",
        [limit], needs=("collector_runs",))
    if not df.empty:
        df.insert(0, "status", ["ok" if c == 0 else "FAIL" for c in df["exit_code"]])
    return df


# ------------------------------------------------------- odds API quota ---
_QUOTA_HINTS = ("requests-remaining", "requests_remaining",
                "requests-used", "requests_used",
                "requests-last", "requests_last",
                # names collectors/odds_snapshot.py actually writes
                "quota_remaining", "quota_used", "quota_last")


def _scan_quota(obj, depth: int = 0) -> dict:
    """Find quota-ish keys anywhere in an envelope, without assuming a shape.

    The odds collector is owned by another module and records the response
    headers wherever it sees fit; rather than couple to that choice, look for
    the Odds API's own header names (x-requests-remaining / -used / -last) at
    any depth. Missing is normal -- no key exists in this environment.
    """
    found: dict = {}
    if depth > 4 or not isinstance(obj, dict):
        return found
    for k, v in obj.items():
        norm = str(k).lower().lstrip("x-").replace("x_", "")
        if any(h in str(k).lower() for h in _QUOTA_HINTS) and not isinstance(v, (dict, list)):
            found[norm] = v
        elif isinstance(v, dict):
            found.update(_scan_quota(v, depth + 1))
    return found


# ------------------------------------------------------------------ 6.6 ---
def inventory(wh: Warehouse) -> pd.DataFrame:
    """Row counts plus the time span each table covers.

    "How much have we got, and of when" -- the two facts you need before
    deciding whether the sample is worth looking at.
    """
    spec = [
        ("paired_closing", "commence_utc", "THE DELIVERABLE: one row per game per side"),
        ("kalshi_candles", "period_start", "1-min bid/ask, the Kalshi closing source"),
        ("kalshi_quotes", "observed_utc", "5-min snapshot quotes (safety net)"),
        ("kalshi_markets", "last_seen_utc", "one row per market ticker"),
        ("kalshi_settlements", "settled_at_utc", "yes / no / scalar (tie)"),
        ("book_quotes", "observed_utc", "one row per book per side per capture"),
        ("odds_events", "commence_utc", "kickoff times -- authoritative"),
        ("game_results", "commence_utc", "independent settlement source"),
        ("game_crosswalk", "commence_utc", "every game, matched or queued"),
    ]
    rows = []
    for table, tcol, what in spec:
        if not wh.has(table):
            continue
        r = wh.frame(f"SELECT count(*) n, min({tcol}) lo, max({tcol}) hi "
                     f"FROM {table}", needs=(table,))
        if r.empty:
            continue
        rows.append({
            "table": table,
            "rows": int(r["n"].iloc[0]),
            "earliest": _fmt_ts(r["lo"].iloc[0]),
            "latest": _fmt_ts(r["hi"].iloc[0]),
            "what it is": what,
        })
    return pd.DataFrame(rows)


def paired_prices(wh: Warehouse) -> pd.DataFrame:
    """paired_closing rows that carry a price on BOTH venues.

    `edge` is Kalshi minus the de-vigged book probability -- the raw quantity
    the paper is about, before any binning or calibration fitting.
    """
    df = wh.frame(
        "SELECT game_uid, league, game_date_et, closing_offset_min, team_id, "
        "       opponent_id, is_home, "
        "       CAST(kalshi_close_price AS DOUBLE) kalshi_close_price, "
        "       CAST(kalshi_spread AS DOUBLE) kalshi_spread, "
        "       book_key, book_close_american, book_implied_devig, "
        "       book_overround, n_books, "
        "       CAST(outcome_win AS DOUBLE) outcome_win "
        "FROM paired_closing "
        "WHERE kalshi_close_price IS NOT NULL "
        "  AND book_implied_devig IS NOT NULL",
        needs=("paired_closing",))
    if not df.empty:
        df["edge"] = df["kalshi_close_price"] - df["book_implied_devig"]
    return df


def candle_markets(wh: Warehouse, limit: int = 300) -> pd.DataFrame:
    return wh.frame(
        "SELECT market_ticker, count(*) bars FROM kalshi_candles "
        "GROUP BY 1 ORDER BY bars DESC LIMIT ?", [limit],
        needs=("kalshi_candles",))


def candle_path(wh: Warehouse, ticker: str) -> pd.DataFrame:
    df = wh.frame(
        "SELECT period_start, "
        "       CAST(yes_bid_close AS DOUBLE) yes_bid_close, "
        "       CAST(yes_ask_close AS DOUBLE) yes_ask_close, "
        "       CAST(close_p AS DOUBLE) close_p, volume "
        "FROM kalshi_candles WHERE market_ticker = ? ORDER BY period_start",
        [ticker], needs=("kalshi_candles",))
    if not df.empty:
        df["mid"] = (df["yes_bid_close"] + df["yes_ask_close"]) / 2.0
    return df


def odds_quota_state() -> dict:
    """Authoritative quota reading, written by pipeline/odds_api.py on every call.

    Preferred over scanning raw envelopes: it is one small JSON file, it is
    updated even by calls that wrote no raw file (e.g. a failed fetch), and it
    does not depend on which key name the collector happened to use.
    """
    try:
        d = json.loads((config.LOG_DIR / "odds_quota.json").read_text("utf-8"))
    except (OSError, json.JSONDecodeError):
        return {}
    if not isinstance(d, dict) or d.get("remaining") is None:
        return {}
    return {"requests-remaining": d.get("remaining"),
            "requests-used": d.get("used"),
            "requests-last": d.get("last"),
            "_captured_utc": d.get("observed_utc", ""),
            "_file": "logs/odds_quota.json"}


def odds_quota(source: str = "odds_snapshot") -> dict:
    """Quota counters off the NEWEST odds raw envelope, or {} if unavailable.

    Only the newest file's first line is decompressed: the dashboard reloads on
    every page view and must not walk the whole raw tree. Raw files are renamed
    atomically by rawio, so any *.jsonl.gz on disk is complete.
    """
    base = config.RAW_DIR / source
    if not base.exists():
        return {}
    files = []
    for day in sorted((p for p in base.iterdir() if p.is_dir()), reverse=True):
        files = sorted(day.glob(f"{source}_*.jsonl.gz"), reverse=True)
        if files:
            break
    if not files:
        return {}
    newest = files[0]
    try:
        with gzip.open(newest, "rt", encoding="utf-8") as fh:
            line = fh.readline()
    except (OSError, EOFError, gzip.BadGzipFile) as exc:
        return {"_error": f"{newest.name}: {exc}"}
    if not line.strip():
        return {}
    try:
        env = json.loads(line)
    except json.JSONDecodeError as exc:
        return {"_error": f"{newest.name}: {exc}"}
    q = _scan_quota(env)
    if q:
        q["_file"] = newest.name
        q["_captured_utc"] = env.get("_captured_utc", "")
    return q


# ==========================================================================
# Render layer -- everything below talks to streamlit
# ==========================================================================

def _fmt_ts(v) -> str:
    if v is None or pd.isna(v):
        return "--"
    return pd.Timestamp(v).strftime("%Y-%m-%d %H:%M:%SZ")


def _fmt_age(mins) -> str:
    if mins is None or pd.isna(mins):
        return "n/a"
    if mins < 90:
        return f"{mins:.0f} min"
    if mins < 60 * 48:
        return f"{mins / 60:.1f} h"
    return f"{mins / 1440:.1f} d"


def _card(st, title: str, big: str, sub: str, red: bool) -> None:
    """A freshness tile. Inline colours because this is the one number on the
    page that must be unmissable, and st.metric cannot be made red."""
    colour = "#c62828" if red else "#2e7d32"
    st.markdown(
        f"""<div style="border:2px solid {colour};border-radius:8px;
                        padding:10px 12px;margin-bottom:6px;">
              <div style="font-size:0.85rem;opacity:0.75;">{title}</div>
              <div style="font-size:2.0rem;font-weight:700;color:{colour};
                          line-height:1.15;">{big}</div>
              <div style="font-size:0.75rem;opacity:0.7;">{sub}</div>
            </div>""",
        unsafe_allow_html=True)


def render(wh: Warehouse) -> None:
    import streamlit as st

    st.title(APP_TITLE)
    now = now_naive_utc()
    st.caption(
        f"Read-only view of `{wh.path}` -- generated "
        f"{now:%Y-%m-%d %H:%M:%S}Z "
        f"({now_utc().astimezone(config.ET):%Y-%m-%d %H:%M:%S} ET). "
        "Reload the page to refresh.")
    if st.button("Refresh now"):
        st.rerun()

    if wh.error:
        st.warning(
            f"No warehouse yet -- {wh.error}. This is the expected day-one "
            "state. Run `scripts/rebuild.ps1` (or `scripts/rebuild.sh`) once "
            "a collector has written into `raw/`.")

    # ---------------------------------------------------------- 6.1 ------
    st.header("1. Freshness")
    st.caption("Minutes since each collector last exited 0. Red = past "
               "config.FRESHNESS_RED_MIN.")
    fresh = freshness(wh)
    cols = st.columns(len(fresh) if len(fresh) else 1)
    for col, (_, r) in zip(cols, fresh.iterrows()):
        thr = ("no threshold" if pd.isna(r["threshold_min"])
               else f"red > {_fmt_age(r['threshold_min'])}")
        sub = (f"last ok {_fmt_ts(r['last_ok_utc'])} &middot; {thr}<br>"
               f"raw file {_fmt_age(r['raw_age_min'])} old &middot; "
               f"{r['runs_total']} runs, {r['failures']} failed")
        with col:
            _card(st, r["collector"], _fmt_age(r["age_min"]), sub, bool(r["red"]))

    if wh.count("collector_runs") == 0:
        pending = _runlog_csv_rows()
        if pending:
            st.info(f"`{config.RUNLOG_CSV.name}` holds {pending} row(s) that are "
                    "not in the warehouse yet -- run "
                    "`python -m normalize.load_runlog`.")
        else:
            st.info("No collector runs recorded yet.")

    quota = odds_quota_state() or odds_quota()
    if quota:
        st.subheader("Odds API quota")
        if "_error" in quota:
            st.warning(f"could not read the newest odds envelope: {quota['_error']}")
        qcols = st.columns(3)
        for i, k in enumerate(("requests-remaining", "requests-used", "requests-last")):
            val = quota.get(k, quota.get(k.replace("-", "_"), "--"))
            with qcols[i % 3]:
                st.metric(k, str(val), border=True)
        st.caption(f"from raw/{RAW_SOURCE.get('odds_snapshot')}/.../{quota.get('_file', '?')} "
                   f"captured {quota.get('_captured_utc', '?')}")
    else:
        st.caption("Odds API quota: not present in the raw envelopes "
                   "(no odds capture yet, or the collector does not record the "
                   "x-requests-remaining header).")

    # ---------------------------------------------------------- 6.2 ------
    st.header("2. Closing-line coverage")
    offsets = list(dict.fromkeys(
        (config.CLOSING_OFFSET_MIN, *config.SENSITIVITY_OFFSETS_MIN)))
    offset = st.selectbox(
        "Closing offset (minutes before commence_utc)", offsets, index=0,
        help="config.CLOSING_OFFSET_MIN is the primary; the others are the "
             "sensitivity offsets build_paired also materialises.")
    st.caption("Share of SETTLED games with a quote on BOTH team sides at "
               "BOTH venues inside the window. This is the metric that decides "
               "whether there is a paper.")

    cov = coverage_by_week(wh, int(offset))
    if cov.empty:
        st.info("No settled games in `paired_closing` yet -- no data yet. "
                f"(kalshi_settlements holds {wh.count('kalshi_settlements')} "
                f"row(s); paired_closing {wh.count('paired_closing')}.)")
    else:
        total = int(cov["settled_games"].sum())
        both = int(cov["both_venues"].sum())
        c1, c2, c3 = st.columns(3)
        c1.metric("settled games", total, border=True)
        c2.metric("both sides, both venues", both, border=True)
        c3.metric("coverage", f"{100.0 * both / total:.1f}%", border=True)
        st.dataframe(
            cov[["week_thu_mon", "league", "settled_games", "both_venues",
                 "coverage_pct", "kalshi_pct", "book_pct"]],
            width="stretch", hide_index=True)
        try:
            import altair as alt
            st.altair_chart(
                alt.Chart(cov).mark_line(point=True).encode(
                    x=alt.X("week_thu_mon:N", title="week (Thu-Mon bucket)"),
                    y=alt.Y("coverage_pct:Q", title="% both sides both venues",
                            scale=alt.Scale(domain=[0, 100])),
                    color=alt.Color("league:N"),
                    tooltip=["week_thu_mon", "league", "settled_games",
                             "both_venues", "coverage_pct"]),
                width="stretch")
        except ImportError:
            st.line_chart(cov, x="week_thu_mon", y="coverage_pct")

        misses = coverage_misses(wh, int(offset))
        st.subheader(f"Misses ({0 if misses.empty else misses['game_uid'].nunique()} games)")
        if misses.empty:
            st.success("Every settled game has both sides at both venues.")
        else:
            misses = misses.copy()
            misses.insert(3, "team", [_team_label(t, lg) for t, lg
                                      in zip(misses["team_id"], misses["league"])])
            misses.insert(4, "missing", [
                _missing_label(k, b) for k, b
                in zip(misses["kalshi_close_price"], misses["book_close_american"])])
            st.dataframe(misses, width="stretch", hide_index=True)

    # ---------------------------------------------------------- 6.3 ------
    st.header("3. Match review queue")
    st.caption("Tier 3 = ambiguous, tier 4 = unmatched. The raw strings are "
               "shown because the fix is a teams.csv alias.")
    q = review_queue(wh)
    if q.empty:
        if wh.has("game_crosswalk"):
            st.success("No tier 3/4 rows -- every game matched exactly.")
        else:
            st.info("No crosswalk built yet -- no data yet.")
    else:
        t3 = int((q["match_tier"] == 3).sum())
        t4 = int((q["match_tier"] == 4).sum())
        a, b = st.columns(2)
        a.metric("tier 3 (ambiguous)", t3, border=True)
        b.metric("tier 4 (unmatched)", t4, border=True)
        st.dataframe(q, width="stretch", hide_index=True)

    # ---------------------------------------------------------- 6.4 ------
    st.header("4. Volume trend")
    st.caption("Rows written per collector per UTC day. A flat line is a "
               "silent failure; a cliff is an API change.")
    vol = volume_trend(wh)
    if vol.empty:
        st.info("No runs recorded yet -- no data yet.")
    else:
        try:
            import altair as alt
            st.altair_chart(
                alt.Chart(vol).mark_line(point=True).encode(
                    x=alt.X("day_utc:T", title="UTC day"),
                    y=alt.Y("records:Q", title="rows written"),
                    color=alt.Color("collector:N"),
                    tooltip=["day_utc:T", "collector:N", "records:Q",
                             "runs:Q", "failures:Q"]),
                width="stretch")
        except ImportError:
            st.line_chart(vol, x="day_utc", y="records", color="collector")
        st.dataframe(vol, width="stretch", hide_index=True)

    # ---------------------------------------------------------- 6.5 ------
    st.header("5. Run log")
    runs = recent_runs(wh, 50)
    if runs.empty:
        st.info("No runs recorded yet -- no data yet.")
    else:
        st.dataframe(runs, width="stretch", hide_index=True)
        bad = runs[runs["exit_code"] != 0]
        if not bad.empty:
            st.error(f"{len(bad)} of the last {len(runs)} runs exited non-zero.")


    # ---------------------------------------------------------- 6.6 ------
    # Not in the spec's five panels. Those answer "is collection healthy?";
    # this one answers "what did we actually collect?", which is the question
    # you ask when deciding whether the sample is worth analysing yet.
    st.header("6. Market data")

    inv = inventory(wh)
    if inv.empty:
        st.info("Warehouse is empty -- no data yet.")
    else:
        st.caption("Everything currently in the warehouse. `paired_closing` is "
                   "the deliverable; the rest exists to make it trustworthy.")
        st.dataframe(inv, width="stretch", hide_index=True)

    prices = paired_prices(wh)
    st.subheader("Exchange vs. bookmaker, same game, same instant")
    if prices.empty:
        st.info("No paired rows yet -- no data yet.")
    else:
        st.caption(
            "Each point is one team in one game: Kalshi's contract price against "
            "the de-vigged bookmaker probability, both taken at the same cutoff. "
            "Points off the 45 degree line are where the two venues disagree -- "
            "and the systematic shape of that disagreement in the tails is the "
            "favorite-longshot question. Ties settle at 0.50 a side, so "
            "outcome_win is 1 / 0 / 0.5, never a boolean.")
        off = st.selectbox("Closing offset (minutes before kickoff)",
                           sorted(prices["closing_offset_min"].unique()),
                           key="mktdata_offset")
        sel = prices[prices["closing_offset_min"] == off]
        try:
            import altair as alt
            line = alt.Chart(pd.DataFrame({"x": [0, 1], "y": [0, 1]})).mark_line(
                strokeDash=[4, 4], color="#888").encode(x="x:Q", y="y:Q")
            pts = alt.Chart(sel).mark_circle(size=70, opacity=0.7).encode(
                x=alt.X("book_implied_devig:Q", title="bookmaker (de-vigged)",
                        scale=alt.Scale(domain=[0, 1])),
                y=alt.Y("kalshi_close_price:Q", title="Kalshi contract price",
                        scale=alt.Scale(domain=[0, 1])),
                color=alt.Color("league:N"),
                tooltip=["game_uid:N", "team_id:N", "book_key:N",
                         "book_close_american:Q", "kalshi_close_price:Q",
                         "book_implied_devig:Q", "edge:Q"])
            st.altair_chart((line + pts).properties(height=430), width="stretch")
        except ImportError:
            st.scatter_chart(sel, x="book_implied_devig", y="kalshi_close_price")

        c1, c2, c3 = st.columns(3)
        c1.metric("paired rows at this offset", len(sel))
        c2.metric("median |Kalshi - book|",
                  f"{sel['edge'].abs().median():.4f}" if len(sel) else "--")
        c3.metric("median book overround",
                  f"{sel['book_overround'].median():.3f}" if len(sel) else "--")
        st.dataframe(sel.sort_values("edge", key=abs, ascending=False).head(30),
                     width="stretch", hide_index=True)

    st.subheader("Kalshi price paths (1-minute candles)")
    mkts = candle_markets(wh)
    if mkts.empty:
        st.info("No candles loaded yet. Run collectors/kalshi_candles.py then "
                "normalize/load_candles.py.")
    else:
        st.caption(
            "Minute-resolution bid/ask, retrievable retroactively back to the "
            "market's open instant -- so the Kalshi closing price does not "
            "depend on how often the poller fired. It IS lost once the event "
            "ages out, which is why the backfill runs nightly.")
        pick = st.selectbox(
            "Market", mkts["market_ticker"].tolist(),
            format_func=lambda t: f"{t}  ({int(mkts.loc[mkts['market_ticker'] == t, 'bars'].iloc[0]):,} bars)",
            key="mktdata_candle")
        path = candle_path(wh, pick)
        if path.empty:
            st.info("No candles for that market.")
        else:
            try:
                import altair as alt
                base = alt.Chart(path).encode(
                    x=alt.X("period_start:T", title="UTC"))
                band = base.mark_area(opacity=0.25, color="#7aa6ff").encode(
                    y=alt.Y("yes_bid_close:Q", title="price ($)",
                            scale=alt.Scale(domain=[0, 1])),
                    y2="yes_ask_close:Q")
                mid = base.mark_line(color="#1f4fd8", strokeWidth=1.5).encode(
                    y="mid:Q",
                    tooltip=["period_start:T", "yes_bid_close:Q",
                             "yes_ask_close:Q", "close_p:Q", "volume:Q"])
                st.altair_chart((band + mid).properties(height=340),
                                width="stretch")
                st.caption("Shaded band is the bid-ask spread; the line is its "
                           "midpoint. A band that widens to the full 0-1 range "
                           "at the end is an expired market with an empty book, "
                           "not a real quote.")
            except ImportError:
                st.line_chart(path, x="period_start",
                              y=["yes_bid_close", "yes_ask_close"])


def _team_label(team_id, league) -> str:
    """Canonical id -> full name, falling back to the id itself.

    teams.get() raises on an unknown id by design; on a monitoring page an
    unresolvable id is information, not a reason to stop rendering.
    """
    from pipeline import teams
    try:
        return teams.get(str(team_id), str(league)).full_name
    except (teams.UnknownTeam, FileNotFoundError, ValueError):
        return str(team_id)


def _missing_label(kalshi_price, book_american) -> str:
    missing = []
    if kalshi_price is None or pd.isna(kalshi_price):
        missing.append("kalshi")
    if book_american is None or pd.isna(book_american):
        missing.append("book")
    return "+".join(missing) if missing else "-"


def _runlog_csv_rows() -> int:
    """How many rows sit in logs/runs.csv, for the 'not loaded yet' hint."""
    if not config.RUNLOG_CSV.exists():
        return 0
    with config.RUNLOG_CSV.open(encoding="utf-8") as fh:
        return max(0, sum(1 for _ in fh) - 1)


# ==========================================================================
# Entry points
# ==========================================================================

def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        prog="dashboard/app.py",
        description=("Read-only monitoring dashboard for the ECON 3895 "
                     "pipeline. Normally launched with "
                     "'streamlit run dashboard/app.py'; run directly for the "
                     "headless self-test."),
        epilog=("examples:\n"
                "  streamlit run dashboard/app.py\n"
                "  streamlit run dashboard/app.py -- --db C:/tmp/other.duckdb\n"
                "  python -m dashboard.app --selftest\n"),
        formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--db", default=str(config.WAREHOUSE), metavar="PATH",
                   help="warehouse to read (default: %(default)s). Always "
                        "opened read-only.")
    p.add_argument("--selftest", action="store_true",
                   help="run every panel query headlessly and print row "
                        "counts, then exit. Exercises the same code the page "
                        "renders, including the empty-warehouse path.")
    return p


def selftest(path: str) -> int:
    """Execute every panel query and report. Exit 0 even on an empty warehouse
    -- 'empty' is a valid state; only a broken query is a failure."""
    wh = Warehouse(Path(path))
    print(f"warehouse : {wh.path}")
    print(f"open      : {'no -- ' + wh.error if wh.error else 'yes (read-only)'}")
    print(f"tables    : {', '.join(sorted(wh.tables)) or '(none)'}")
    try:
        fresh = freshness(wh)
        print("\n[6.1] freshness")
        for _, r in fresh.iterrows():
            print(f"  {r['collector']:<16} age={_fmt_age(r['age_min']):<8} "
                  f"threshold={r['threshold_min']} red={bool(r['red'])} "
                  f"raw={_fmt_age(r['raw_age_min'])}")
        q = odds_quota_state() or odds_quota()
        print(f"  odds quota: {q or '(not present in raw envelopes)'}")

        for off in dict.fromkeys((config.CLOSING_OFFSET_MIN,
                                  *config.SENSITIVITY_OFFSETS_MIN)):
            cov = coverage_by_week(wh, off)
            miss = coverage_misses(wh, off)
            print(f"[6.2] coverage offset={off:<3} week-rows={len(cov)} "
                  f"miss-rows={len(miss)}")

        print(f"[6.3] review queue rows : {len(review_queue(wh))}")
        print(f"[6.4] volume trend rows : {len(volume_trend(wh))}")
        print(f"[6.5] recent runs rows  : {len(recent_runs(wh))}")
        for t in _TABLES:
            print(f"  count {t:<20} {wh.count(t)}")
    finally:
        wh.close()
    print("\nselftest OK")
    return 0


def _in_streamlit() -> bool:
    """True when a streamlit ScriptRunner is executing this file.

    Covers both 'streamlit run' and streamlit.testing.v1.AppTest; plain
    'python app.py' has no script-run context.
    """
    try:
        from streamlit.runtime.scriptrunner import get_script_run_ctx
    except ImportError:
        return False
    return get_script_run_ctx() is not None


def main(argv: list[str] | None = None) -> int:
    args, _unknown = build_parser().parse_known_args(argv)
    if args.selftest:
        return selftest(args.db)
    print(__doc__.strip().splitlines()[0])
    print("\nThis file is a Streamlit app. Launch it with:\n"
          "    streamlit run dashboard/app.py\n"
          "or run 'python -m dashboard.app --selftest' for the headless "
          "query check, or --help for the flags.")
    return 0


if _in_streamlit():
    import streamlit as st  # noqa: E402  (must precede any other st call)

    st.set_page_config(page_title=APP_TITLE, page_icon=None, layout="wide")
    _args, _ = build_parser().parse_known_args(sys.argv[1:])
    _wh = Warehouse(Path(_args.db))
    try:
        render(_wh)
    finally:
        _wh.close()
elif __name__ == "__main__":
    raise SystemExit(main())
