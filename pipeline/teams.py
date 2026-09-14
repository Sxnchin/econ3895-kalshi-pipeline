"""Deterministic team identity and the canonical game key (§3.1, §3.2).

There is no fuzzy matching anywhere in this pipeline. A string either resolves
through config/teams.csv or it raises. That is the whole point: an unresolvable
string is a crosswalk gap to fix, not a game to drop.
"""
from __future__ import annotations

import csv
import functools
import unicodedata
from dataclasses import dataclass

from .config import TEAMS_CSV


class UnknownTeam(KeyError):
    """A team string with no teams.csv row. Fix the crosswalk (§3.2.4)."""


class AmbiguousTeam(KeyError):
    """A team string that maps to more than one team -- e.g. 'Los Angeles'."""


@dataclass(frozen=True)
class Team:
    canonical_id: str
    league: str
    full_name: str
    city: str
    nickname: str
    kalshi_codes: tuple[str, ...]
    odds_api_name: str
    aliases: tuple[str, ...]


def _norm(s: str) -> str:
    """Case/punctuation/whitespace-insensitive key. Deliberately NOT fuzzy."""
    s = unicodedata.normalize("NFKD", s or "")
    s = "".join(ch for ch in s if not unicodedata.combining(ch))
    return " ".join(s.lower().replace(".", " ").replace("-", " ").split())


@functools.lru_cache(maxsize=1)
def load_teams(path: str | None = None) -> tuple[Team, ...]:
    p = TEAMS_CSV if path is None else __import__("pathlib").Path(path)
    if not p.exists():
        raise FileNotFoundError(
            f"{p} not found. Run: python tools/build_teams_csv.py")
    out = []
    with p.open(newline="", encoding="utf-8") as fh:
        for row in csv.DictReader(fh):
            out.append(Team(
                canonical_id=row["canonical_id"].strip(),
                league=row["league"].strip(),
                full_name=row["full_name"].strip(),
                city=row["city"].strip(),
                nickname=row["nickname"].strip(),
                kalshi_codes=tuple(c for c in row["kalshi_codes"].split("|") if c),
                odds_api_name=row["odds_api_name"].strip(),
                aliases=tuple(a for a in row["aliases"].split("|") if a),
            ))
    if not out:
        raise ValueError(f"{p} has no rows")
    return tuple(out)


@functools.lru_cache(maxsize=1)
def _indexes() -> tuple[dict, dict, dict]:
    """(kalshi_code -> id, normalised-name -> id, id -> Team).

    Names that resolve to more than one team are mapped to None and raise
    AmbiguousTeam on lookup rather than silently picking one.
    """
    by_code: dict[tuple[str, str], str] = {}
    by_name: dict[tuple[str, str], str | None] = {}
    by_id: dict[tuple[str, str], Team] = {}
    for t in load_teams():
        by_id[(t.league, t.canonical_id)] = t
        for c in t.kalshi_codes:
            key = (t.league, c.upper())
            if key in by_code and by_code[key] != t.canonical_id:
                raise ValueError(
                    f"kalshi code {c!r} claimed by {by_code[key]} and "
                    f"{t.canonical_id}; teams.csv is inconsistent")
            by_code[key] = t.canonical_id
        for a in {t.full_name, t.odds_api_name, t.city, t.nickname,
                  *t.aliases, t.canonical_id}:
            key = (t.league, _norm(a))
            if key in by_name and by_name[key] != t.canonical_id:
                by_name[key] = None  # ambiguous: 'Los Angeles', 'New York'
            elif key not in by_name:
                by_name[key] = t.canonical_id
    return by_code, by_name, by_id


def from_kalshi_code(code: str, league: str = "nfl") -> str:
    """'LAR' -> 'LAR';  'LA' -> 'LAR' (2025 alias);  'JAC' -> 'JAX'."""
    by_code, _, _ = _indexes()
    try:
        return by_code[(league, (code or "").strip().upper())]
    except KeyError:
        raise UnknownTeam(
            f"kalshi code {code!r} (league={league}) is not in teams.csv. "
            f"Add it to tools/build_teams_csv.py NFL_SEED and regenerate."
        ) from None


def from_name(name: str, league: str = "nfl") -> str:
    """Resolve an Odds API team name (or any recorded alias) to canonical_id."""
    _, by_name, _ = _indexes()
    key = (league, _norm(name))
    if key not in by_name:
        raise UnknownTeam(
            f"team name {name!r} (league={league}) is not in teams.csv. "
            f"Add it as an alias and regenerate.")
    val = by_name[key]
    if val is None:
        raise AmbiguousTeam(
            f"team name {name!r} maps to multiple teams in {league}; "
            f"use the team code, not the display title (§3.2).")
    return val


def get(canonical_id: str, league: str = "nfl") -> Team:
    _, _, by_id = _indexes()
    try:
        return by_id[(league, canonical_id.upper())]
    except KeyError:
        raise UnknownTeam(f"{canonical_id!r} not in teams.csv") from None


def game_uid(league: str, game_date_et: str, team_a: str, team_b: str,
             game_no: int | None = None) -> str:
    """Canonical key (§3.1): sorted, unordered team pair. Never home/away order.

    game_no is the doubleheader ordinal (§3.5) -- omitted for NFL/NBA/NHL,
    required if MLB enters the sample.
    """
    if team_a == team_b:
        raise ValueError(f"a team cannot play itself: {team_a}")
    lo, hi = sorted([team_a.upper(), team_b.upper()])
    uid = f"{league}_{game_date_et}_{lo}-{hi}"
    return f"{uid}_g{game_no}" if game_no else uid
