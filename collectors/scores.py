"""Independent settlement source -- The Odds API /v4/sports/{sport}/scores (§5).

WHY THIS COLLECTOR EXISTS. Kalshi already reports how every market settled, and
loading only that would be cheaper, simpler, and one API away. It would also
make the outcome column unfalsifiable: if Kalshi mis-settles, voids, or resolves
a market in a way the scoreboard does not support, a Kalshi-only pipeline has
no way to notice. This collector is the second, independent opinion, and its
whole job is to be *able to disagree*. Where the two disagree, the disagreement
is a data-quality finding to surface (paired_closing.settlement_agrees, §5) --
never something to quietly overwrite with whichever source is more convenient.

WHAT IT DOES NOT DO. It performs one HTTP call (or one file read) per league and
one immutable raw write, and nothing else. It does not decide who won. Scores
arrive as *strings* in the vendor payload, `scores` is null before kickoff,
`completed` can be false with a partial score attached, and ties are real --
IND vs NE on 2026-08-13 tied, and Kalshi settled both sides 'scalar' at $0.5000
(docs/VERIFIED_API.md). Turning any of that into game_results.outcome_win is
normalize/scores.py's problem; raw is captured verbatim (§0.1).

OFFLINE PATH. This environment has no ODDS_API_KEY, so --from-file replays a
recorded payload through the identical grouping and write path. That is how the
collector and its normalizer are exercised end to end here. Replayed raw is
stamped `_request.fixture = true` so fixture data can never be mistaken for a
live capture when the warehouse is rebuilt from raw/.

Schedule: daily 06:00 ET. By 06:00 ET every game from the previous slate has
finished and is comfortably inside a daysFrom window.
"""
from __future__ import annotations

import argparse
import gzip
import json
import sys
from collections import Counter
from pathlib import Path
from typing import Any, Callable, Iterable

# Running this file by path ('python collectors/scores.py') puts collectors/ on
# sys.path rather than the repo root, so 'pipeline' would not import. Prepend
# the root before the first pipeline import; under 'python -m collectors.scores'
# the root is already sys.path[0] and this is a no-op (§0.6: both entry points
# must work).
_ROOT = Path(__file__).resolve().parent.parent
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))

from pipeline import config, rawio, runlog  # noqa: E402
from pipeline.timeutil import game_date_et, parse_utc  # noqa: E402

# --------------------------------------------------------------------------
# §0 Constants
# --------------------------------------------------------------------------
COLLECTOR = "scores"
SOURCE = "scores"  # raw/scores/<utc-date>/scores_<stamp>_<uid>.jsonl.gz

# The vendor caps daysFrom at 3; 1..3 is the accepted range and anything else is
# rejected by the API. The consequence is the important part: there is NO scores
# backfill. A game whose result is not collected within three days is gone from
# this source permanently, which is why the run is daily and why a failure here
# must exit non-zero and be seen (§0.5) rather than be picked up "next time".
MAX_DAYS_FROM = 3
DEFAULT_DAYS_FROM = 3

# /scores is metered like the rest of the vendor's API and a request carrying
# daysFrom costs more quota than one without it (docs/quota.md). One call per
# league per day is this collector's entire budget -- do not loop it per game.

# Container keys the vendor (or a hand-recorded fixture) may wrap the event list
# in. Only the *container* is unwrapped; the event objects inside are never
# touched before they reach write_raw (§0.1).
_LIST_KEYS = ("data", "events", "scores", "results")


# --------------------------------------------------------------------------
# §1 Source resolution -- live vendor call
# --------------------------------------------------------------------------
def _load_get_scores() -> Callable[[str, int], Any]:
    """Resolve pipeline.odds_api.get_scores, or say exactly what is missing.

    pipeline/odds_api.py belongs to a different module group and is imported
    lazily, on purpose: --from-file has to keep working while that module does
    not exist yet, and a missing sibling must produce one sentence a human can
    act on rather than an AttributeError raised four frames deep (§0.5).
    """
    try:
        from pipeline import odds_api  # noqa: PLC0415 -- deliberate lazy import
    except ImportError as exc:
        raise RuntimeError(
            f"pipeline/odds_api.py is not importable ({exc}). The live scores "
            f"path needs it; run offline with "
            f"--from-file tests/fixtures/scores_sample.json instead."
        ) from exc

    fn = getattr(odds_api, "get_scores", None)
    if not callable(fn):
        have = ", ".join(sorted(n for n in dir(odds_api)
                                if not n.startswith("_"))) or "<nothing public>"
        raise RuntimeError(
            f"pipeline.odds_api exists but has no callable "
            f"get_scores(sport, days_from). It exports: {have}. This collector "
            f"is written against that exact name."
        )
    return fn


def _fetch_live(sport: str, days_from: int) -> list[dict]:
    """One metered GET /v4/sports/{sport}/scores?daysFrom=N."""
    # Ask for the key first so a missing key fails as "ODDS_API_KEY is not set"
    # (config.odds_api_key raises that) instead of as an opaque HTTP 401 from
    # inside the client. The key itself is never put in the raw envelope.
    config.odds_api_key()
    get_scores = _load_get_scores()
    payload = get_scores(sport, days_from)
    return _as_events(payload, where=f"odds_api.get_scores({sport!r}, {days_from})")


# --------------------------------------------------------------------------
# §2 Source resolution -- recorded payload (no API key in this environment)
# --------------------------------------------------------------------------
def _load_fixture(path: Path) -> list[dict]:
    """Load a recorded scores payload.

    Three shapes are accepted, because all three occur in practice:
      * a bare JSON array -- exactly what the vendor returns, and what
        tests/fixtures/scores_sample.json is;
      * a JSON object wrapping the array under one of _LIST_KEYS;
      * .jsonl / .jsonl.gz -- a replay of an actual raw/ capture, where each
        line is a rawio envelope and the vendor object sits under "payload".
    """
    if not path.exists():
        raise FileNotFoundError(f"--from-file {path} does not exist")

    name = path.name.lower()
    if name.endswith(".jsonl") or name.endswith(".jsonl.gz"):
        opener = gzip.open if name.endswith(".gz") else open
        out: list[dict] = []
        with opener(path, "rt", encoding="utf-8") as fh:  # type: ignore[operator]
            for lineno, line in enumerate(fh, 1):
                line = line.strip()
                if not line:
                    continue
                try:
                    rec = json.loads(line)
                except json.JSONDecodeError as exc:
                    raise RuntimeError(f"{path}:{lineno} is not valid JSON: {exc}") from exc
                # A rawio envelope carries the verbatim object under "payload";
                # a plain JSONL dump of events carries it directly.
                out.append(rec["payload"] if isinstance(rec, dict) and "payload" in rec
                           else rec)
        return _check_events(out, where=str(path))

    try:
        text = path.read_text(encoding="utf-8")
    except UnicodeDecodeError as exc:
        raise RuntimeError(
            f"--from-file {path} is not UTF-8 text ({exc}). A compressed raw "
            f"capture has to keep its .jsonl.gz name to be replayed.") from exc
    try:
        doc = json.loads(text)
    except json.JSONDecodeError as exc:
        raise RuntimeError(f"--from-file {path} is not valid JSON: {exc}") from exc
    return _as_events(doc, where=str(path))


def _as_events(payload: Any, *, where: str) -> list[dict]:
    """Unwrap the *container* only. Event objects are never modified (§0.1)."""
    if payload is None:
        # The explicit None case: an odds_api that returned nothing on a failed
        # request must not become "'NoneType' object is not iterable" later.
        raise RuntimeError(
            f"{where} returned None -- expected a list of score events. "
            f"Treat this as a failed fetch, not as an empty slate.")
    if isinstance(payload, list):
        return _check_events(payload, where=where)
    if isinstance(payload, dict):
        for key in _LIST_KEYS:
            if isinstance(payload.get(key), list):
                return _check_events(payload[key], where=f"{where}[{key!r}]")
        keys = ", ".join(sorted(payload)) or "<empty object>"
        raise RuntimeError(
            f"{where} returned a JSON object with no event list under any of "
            f"{list(_LIST_KEYS)}; its keys are: {keys}")
    raise RuntimeError(
        f"{where} returned {type(payload).__name__}, expected list or dict")


def _check_events(events: Iterable[Any], *, where: str) -> list[dict]:
    """Assert the shape we are about to persist is a list of objects."""
    out = list(events)
    bad = [i for i, e in enumerate(out) if not isinstance(e, dict)]
    if bad:
        raise RuntimeError(
            f"{where}: {len(bad)} of {len(out)} entries are not JSON objects "
            f"(first at index {bad[0]}: {type(out[bad[0]]).__name__})")
    return out


# --------------------------------------------------------------------------
# §3 League routing
# --------------------------------------------------------------------------
def _group_by_league(events: list[dict], *, only: str | None) -> dict[str, list[dict]]:
    """Split events by config.LEAGUES via their sport_key.

    An unmapped sport_key raises. Same reasoning as teams.py: an unresolvable
    identifier is a config gap to fix, not a game to silently drop. Filtering
    with --league is a different thing -- that is an explicit instruction, so
    other leagues are dropped without complaint.
    """
    sport_to_league = config.sport_to_league()
    groups: dict[str, list[dict]] = {}
    unknown: Counter[str] = Counter()
    for ev in events:
        sport = str(ev.get("sport_key") or "").strip()
        league = sport_to_league.get(sport)
        if league is None:
            unknown[sport or "<missing sport_key>"] += 1
            continue
        if only and league != only:
            continue
        groups.setdefault(league, []).append(ev)
    if unknown:
        detail = ", ".join(f"{k}={v}" for k, v in sorted(unknown.items()))
        raise RuntimeError(
            f"payload contains sport_key values not in config.LEAGUES: {detail}. "
            f"Add the league to pipeline/config.py rather than dropping the rows.")
    return groups


# --------------------------------------------------------------------------
# §4 Display-only summary
# --------------------------------------------------------------------------
def _summarise(events: list[dict]) -> dict[str, int | str]:
    """Counters printed for the operator. NOTHING here is stored.

    The raw file is the payload verbatim and every interpretation of it belongs
    to normalize/ (§0.1). This exists so the person reading the cron mail can
    see at a glance that finals, ties and still-running games all came through,
    which is precisely what the settlement cross-check depends on.
    """
    n_completed = n_running = n_scheduled = n_tie = 0
    dates: list[str] = []
    for ev in events:
        completed = bool(ev.get("completed"))
        vals = _scores_of(ev)
        if completed:
            n_completed += 1
            if len(vals) == 2 and vals[0] == vals[1]:
                n_tie += 1  # a real outcome (0.5 / 0.5), not an error
        elif vals:
            n_running += 1
        else:
            n_scheduled += 1
        commence = parse_utc(ev.get("commence_time"))
        if commence is not None:
            # ET only ever appears through game_date_et (§0.3); a 20:15 ET
            # kickoff is a UTC date later, and this label must not drift.
            dates.append(game_date_et(commence))
    return {
        "events": len(events),
        "completed": n_completed,
        "in_progress": n_running,
        "scheduled": n_scheduled,
        "ties": n_tie,
        "game_date_et": f"{min(dates)}..{max(dates)}" if dates else "-",
    }


def _scores_of(ev: dict) -> list[int]:
    """The numeric scores present on an event, if any.

    The vendor sends `scores: null` before kickoff and numbers as *strings*
    ("23"), so both must be tolerated. Anything unparseable is ignored here --
    this function only feeds the printed summary, never a stored value.
    """
    out: list[int] = []
    for entry in ev.get("scores") or []:
        if not isinstance(entry, dict):
            continue
        try:
            out.append(int(str(entry.get("score")).strip()))
        except (TypeError, ValueError):
            continue
    return out


# --------------------------------------------------------------------------
# §5 One league, one capture
# --------------------------------------------------------------------------
def _capture(league: str, events: list[dict], request: dict, *,
             dry_run: bool, stats: runlog.RunStats) -> None:
    summary = _summarise(events)
    head = " ".join(f"{k}={v}" for k, v in summary.items())
    if not events:
        # Deliberately no raw file. An empty window is a legitimate answer (no
        # games in the last three days), and a zero-line .jsonl.gz has no JSON
        # for DuckDB's read_json_auto to infer a schema from, which would break
        # the rebuild glob for the sake of recording nothing.
        print(f"  {league}: no events in window -- nothing written", flush=True)
        return
    if dry_run:
        print(f"  {league}: DRY RUN, would write {len(events)} events "
              f"to raw/{SOURCE}/  ({head})", flush=True)
        return
    path, n = rawio.write_raw(SOURCE, events, request=request)
    stats.records += n
    stats.files += 1
    print(f"  {league}: wrote {n} events -> {path}  ({head})", flush=True)


# --------------------------------------------------------------------------
# §6 CLI
# --------------------------------------------------------------------------
def _days_from(value: str) -> int:
    """argparse type: enforce the vendor's 1..3 cap before spending quota."""
    try:
        n = int(value)
    except ValueError:
        raise argparse.ArgumentTypeError(f"{value!r} is not an integer") from None
    if not 1 <= n <= MAX_DAYS_FROM:
        raise argparse.ArgumentTypeError(
            f"--days-from must be 1..{MAX_DAYS_FROM}; the vendor caps daysFrom "
            f"at {MAX_DAYS_FROM} and rejects anything else. Results older than "
            f"that cannot be backfilled from this source at all.")
    return n


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="collectors.scores",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        description=(
            "Collect final scores from The Odds API into immutable raw capture.\n"
            "This is the INDEPENDENT settlement source: it exists so that a "
            "Kalshi settlement can be contradicted rather than trusted (§5)."),
        epilog=(
            "examples:\n"
            "  python -m collectors.scores --days-from 3\n"
            "  python collectors/scores.py --league nfl --dry-run\n"
            "  python -m collectors.scores --from-file tests/fixtures/"
            "scores_sample.json\n\n"
            "exit codes: 0 ok, 1 collection failed, 2 bad arguments."),
    )
    parser.add_argument(
        "--days-from", type=_days_from, default=DEFAULT_DAYS_FROM,
        metavar="N",
        help=(f"How many days back to request results for (1..{MAX_DAYS_FROM}; "
              f"default {DEFAULT_DAYS_FROM}). The vendor caps this at "
              f"{MAX_DAYS_FROM}, so anything older is unrecoverable from this "
              f"source. Ignored with --from-file."))
    parser.add_argument(
        "--league", choices=sorted(config.LEAGUES), default=None,
        help=("Collect one league only. Default: every league in "
              f"config.ACTIVE_LEAGUES ({', '.join(config.ACTIVE_LEAGUES)}). "
              "With --from-file this filters the recorded payload."))
    parser.add_argument(
        "--from-file", type=Path, default=None, metavar="PATH",
        help=("Offline replay: read a recorded scores payload instead of "
              "calling the API, and write it through the identical raw path. "
              "Accepts a bare JSON array (the vendor's own shape), a JSON "
              "object wrapping one, or a .jsonl/.jsonl.gz replay of a raw "
              "capture. Needs no ODDS_API_KEY and spends no quota. Raw written "
              "this way is tagged _request.fixture=true."))
    parser.add_argument(
        "--dry-run", action="store_true",
        help=("Fetch (or read the file) and print what would be captured, but "
              "write no raw file. Still costs API quota on the live path, "
              "because the request is what costs."))
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)

    # §0.5 fail loud: everything below runs inside the run log, and any
    # exception is logged with its message and then re-raised, so the process
    # exits non-zero and cron/Task Scheduler reports it.
    with runlog.run(COLLECTOR) as stats:
        leagues = (args.league,) if args.league else tuple(config.ACTIVE_LEAGUES)

        if args.from_file is not None:
            path = args.from_file
            print(f"scores: offline replay of {path}", flush=True)
            events = _load_fixture(path)
            if not events:
                raise RuntimeError(
                    f"--from-file {path} contained no events; a fixture that "
                    f"replays nothing is a broken fixture, not an empty slate.")
            groups = _group_by_league(events, only=args.league)
            if not groups:
                print(f"WARN: {path} has no events for "
                      f"{args.league or 'any configured league'}", flush=True)
            for league in sorted(groups):
                _capture(league, groups[league], {
                    "collector": COLLECTOR,
                    "mode": "from-file",
                    "fixture": True,     # never confuse replay with a capture
                    "source_file": str(path),
                    "sport": config.LEAGUES[league]["odds_sport"],
                    "league": league,
                    "daysFrom": None,
                }, dry_run=args.dry_run, stats=stats)
            mode = "from-file"
        else:
            print(f"scores: live, leagues={','.join(leagues)} "
                  f"daysFrom={args.days_from}", flush=True)
            for league in leagues:
                sport = config.LEAGUES[league]["odds_sport"]
                events = _fetch_live(sport, args.days_from)
                # Guard against a client that ignores the sport argument: the
                # response must only contain the league we paid for.
                groups = _group_by_league(events, only=league)
                _capture(league, groups.get(league, []), {
                    "collector": COLLECTOR,
                    "mode": "live",
                    "fixture": False,
                    # The endpoint, not the URL actually sent: the apiKey query
                    # parameter is deliberately never written to raw/.
                    "endpoint": f"{config.ODDS_BASE}/sports/{sport}/scores",
                    "sport": sport,
                    "league": league,
                    "daysFrom": args.days_from,
                }, dry_run=args.dry_run, stats=stats)
            mode = "live"

        stats.note = (f"mode={mode} leagues={','.join(leagues)} "
                      f"files={stats.files} records={stats.records}"
                      + (" dry-run" if args.dry_run else ""))
        print(f"scores: {stats.note}", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
