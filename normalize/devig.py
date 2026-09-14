"""Odds conversion and de-vigging algebra (§4). Pure functions, no I/O.

WHY this is its own module rather than a few lines inside build_paired:

  1. The de-vig choice is a *research* decision, not a plumbing detail. The
     referee will ask "which method, and what does it do to a 95c favourite?"
     Keeping the algebra in one I/O-free file means the answer is a unit test,
     not an archaeology expedition through a builder.
  2. build_paired stores the multiplicative result (schema: `book_implied_devig`
     is documented as multiplicative, "Shin left to R"). The alternatives live
     here so the robustness table can be produced without re-collecting data --
     the same principle as §4's closing-offset sensitivity: vary the *analysis*
     knob, never the collection.

Vocabulary used throughout:

    q_i   raw implied probability of outcome i, still carrying the vig
          (q_i = 1 / decimal_odds_i)
    S     the booksum, S = sum_i q_i
    v     the overround (a.k.a. vig, juice), v = S - 1 >= 0 for a normal book
    p_i   the de-vigged / "fair" probability, with sum_i p_i = 1

Every method here takes the FULL set of raw implied probabilities for one game
(both moneyline sides for NFL/NBA/NHL; three for a sport with a draw) and
returns the normalised set plus the overround it removed. A method is never
handed a single side, because the vig is only defined across a complete market.

No third-party imports on purpose: the root-finders below are eight lines of
bisection each, and pulling scipy in for that would add a dependency that
requirements.txt does not carry.
"""
from __future__ import annotations

import math
from dataclasses import dataclass
from typing import Callable, Sequence

# Probabilities are compared and clipped against this. It is far tighter than
# any real quote (a +100000 longshot is still 1e-3) and far looser than float
# noise, so it separates "degenerate input" from "rounding".
EPS = 1e-12

# Bisection budget. 200 halvings of a unit interval is ~1e-60; the loop exits on
# tolerance long before, and the cap only exists so a pathological input cannot
# spin forever (§0.5: fail loud, never hang).
_MAX_ITER = 200
_TOL = 1e-12


# --------------------------------------------------------------------------
# Result container
# --------------------------------------------------------------------------
@dataclass(frozen=True)
class DevigResult:
    """One de-vigged market.

    method        : which estimator produced `probabilities`
    probabilities : fair probabilities, same order as the input, summing to 1
    overround     : S - 1, the vig that was removed. Reported, never discarded --
                    §5 stores it as `book_overround` because the spread between
                    Kalshi's fee-free price and the book's vig-laden one is half
                    the paper.
    parameter     : the estimator's free parameter, for the appendix table --
                    multiplicative: S; additive: the per-outcome margin;
                    power: the exponent k; shin: the insider fraction z.
    adjusted      : True when the closed form produced an out-of-range value and
                    a documented fallback was applied. Recorded, not hidden.
    note          : human-readable reason whenever adjusted is True.
    """

    method: str
    probabilities: tuple[float, ...]
    overround: float
    parameter: float | None = None
    adjusted: bool = False
    note: str = ""

    def as_dict(self) -> dict:
        """Flat form, for dumping a sensitivity table without importing this."""
        return {
            "method": self.method,
            "probabilities": list(self.probabilities),
            "overround": self.overround,
            "parameter": self.parameter,
            "adjusted": self.adjusted,
            "note": self.note,
        }


# --------------------------------------------------------------------------
# §4 Odds conversion
# --------------------------------------------------------------------------
def american_to_decimal(american: float | int) -> float:
    """American (moneyline) odds -> decimal odds.

    American odds are quoted against a 100-unit stake, in two branches:

        a >= +100 : stake 100, win `a`     -> return 100 + a  -> d = 1 + a/100
        a <= -100 : stake |a|, win 100     -> return |a| + 100 -> d = 1 + 100/|a|

    Both branches meet at |a| = 100 with d = 2.0 (even money), which is why the
    open interval (-100, +100) is not a legal quote: it would imply a payout
    below the stake. Feeds that emit 0 or +50 are corrupt, so this raises rather
    than guessing -- an unresolvable price is a data bug to fix (§3.2.4), not a
    row to silently drop.

    The Odds API is polled with oddsFormat=american (config.ODDS_ODDS_FORMAT)
    and the integer is stored raw in book_quotes.american; this is where it
    becomes a number the paper can use.
    """
    a = float(american)
    if not math.isfinite(a):
        raise ValueError(f"american odds must be finite, got {american!r}")
    if abs(a) < 100.0:
        raise ValueError(
            f"american odds {american!r} lie inside (-100, +100); no such quote "
            f"exists (|a| = 100 is even money). Check the feed, do not coerce.")
    return 1.0 + (a / 100.0 if a > 0 else 100.0 / -a)


def decimal_to_implied(decimal_odds: float) -> float:
    """Decimal odds -> raw implied probability, q = 1 / d.

    'Raw' because a book's quotes sum to S = 1 + v > 1: q is the break-even
    probability of the *offered price*, not the book's belief. De-vigging is
    the act of pulling the two apart.
    """
    d = float(decimal_odds)
    if not math.isfinite(d) or d <= 1.0:
        raise ValueError(
            f"decimal odds must be finite and > 1.0, got {decimal_odds!r}")
    return 1.0 / d


def american_to_implied(american: float | int) -> float:
    """Convenience composition, the form book_quotes.implied_raw is built from."""
    return decimal_to_implied(american_to_decimal(american))


def implied_to_decimal(p: float) -> float:
    """Inverse of decimal_to_implied, d = 1 / p. Used to price a fair line."""
    q = _check_prob(p, "implied probability")
    return 1.0 / q


def implied_to_american(p: float) -> float:
    """Fair probability -> the American price that would break even at it.

        p >= 0.5 (favourite) : a = -100 * p / (1 - p)
        p <  0.5 (underdog)  : a = +100 * (1 - p) / p

    Returned as a float, not rounded to an integer: rounding a de-vigged price
    to the nearest whole American number reintroduces up to ~0.3pp of error at
    short prices, which is the same order as the effect being measured.
    """
    q = _check_prob(p, "implied probability")
    return -100.0 * q / (1.0 - q) if q >= 0.5 else 100.0 * (1.0 - q) / q


def overround(implied: Sequence[float]) -> float:
    """v = S - 1, the fraction the book holds back. Negative means an arb."""
    return sum(_validate(implied)) - 1.0


def booksum(implied: Sequence[float]) -> float:
    """S = sum_i q_i. Kept separate from overround because the estimators below
    are written in terms of S and the paper reports v; conflating them is how
    off-by-one-in-the-vig bugs happen."""
    return sum(_validate(implied))


# --------------------------------------------------------------------------
# §4 De-vig estimators
# --------------------------------------------------------------------------
def multiplicative(implied: Sequence[float]) -> DevigResult:
    """Proportional / normalised de-vig. THE method stored by build_paired.

    Algebra
    -------
        S   = sum_j q_j
        p_i = q_i / S                       so that sum_i p_i = S / S = 1

    Equivalently the book is assumed to apply a constant multiplicative markup
    to every fair probability, q_i = (1 + v) * p_i, and dividing it out is exact
    under that assumption.

    Property that matters for a favourite-longshot paper: the *odds ratio*
    between any two outcomes is preserved,

        p_i / p_j = q_i / q_j

    so this method is by construction NEUTRAL about where the vig sits. It
    cannot create or destroy favourite-longshot bias; anything the paper finds
    is in the quotes, not in the de-vig. That neutrality is exactly why it is
    the baseline and why `additive` and `shin` are offered as robustness checks
    rather than replacements -- both deliberately tilt the vig across the price
    range, and a referee is entitled to see whether the result survives.
    """
    q = _validate(implied)
    s = sum(q)
    return DevigResult(
        method="multiplicative",
        probabilities=_renormalise(tuple(x / s for x in q)),
        overround=s - 1.0,
        parameter=s,
    )


def additive(implied: Sequence[float]) -> DevigResult:
    """Additive / "equal margin" de-vig: every outcome surrenders the same
    number of probability points.

    Algebra
    -------
        S   = sum_j q_j,   v = S - 1,   n = len(q)
        m   = v / n                      the per-outcome margin
        p_i = q_i - m                    so sum_i p_i = S - n * (v / n) = 1

    Contrast with multiplicative: there the deduction is proportional to q_i
    (a 90c favourite gives up nine times what a 10c longshot does); here it is
    flat. Flat deduction therefore takes proportionally MORE from longshots,
    which is precisely the axis a favourite-longshot study measures -- hence it
    is a robustness check, never the headline.

    Failure mode, handled explicitly: with a big overround and a long longshot,
    q_i - m can go <= 0 (a 2% longshot on a 6% three-way book). There is no fair
    probability to report in that case, so the result is clipped to EPS and
    re-normalised multiplicatively, and `adjusted` is set True with a note. The
    caller sees the degeneracy; it is never papered over (§0.5).
    """
    q = _validate(implied)
    n = len(q)
    s = sum(q)
    m = (s - 1.0) / n
    p = [x - m for x in q]
    if min(p) <= 0.0:
        clipped = [x if x > 0.0 else EPS for x in p]
        total = sum(clipped)
        return DevigResult(
            method="additive",
            probabilities=_renormalise(tuple(x / total for x in clipped)),
            overround=s - 1.0,
            parameter=m,
            adjusted=True,
            note=(f"equal margin {m:.6f} exceeded the smallest raw probability "
                  f"{min(q):.6f}; non-positive outcomes clipped to EPS and the "
                  f"set re-normalised multiplicatively"),
        )
    return DevigResult(
        method="additive",
        probabilities=_renormalise(tuple(p)),
        overround=s - 1.0,
        parameter=m,
    )


def power(implied: Sequence[float]) -> DevigResult:
    """Power de-vig (Strumbelj 2014): find the exponent that normalises.

    Algebra
    -------
    Solve for k > 0 in

        f(k) = sum_i q_i**k - 1 = 0        then    p_i = q_i**k

    Existence and uniqueness on our inputs: every q_i lies strictly in (0, 1),
    so q_i**k is strictly decreasing in k, hence f is strictly decreasing.
        f(0)      = n - 1 > 0        (n >= 2)
        f(1)      = S - 1 = v
        f(k -> oo) -> -1
    So for v > 0 the root is unique and lies in (1, oo); for v = 0, k = 1; for
    v < 0 (an arbitrage across books) it lies in (0, 1). Bisection is used
    rather than Newton because monotonicity guarantees it converges and there is
    no derivative to get wrong.

    Behaviour: k > 1 shrinks small q_i proportionally harder than large ones
    (0.9**1.05 loses ~0.5pp, 0.1**1.05 loses ~11% of itself), i.e. it removes
    MORE vig from longshots than multiplicative does. Same warning as
    `additive`: that is an assumption about the shape of the vig, so it belongs
    in the robustness column of the table, not in the headline estimate.
    """
    q = _validate(implied)
    s = sum(q)
    if abs(s - 1.0) <= _TOL:
        return DevigResult("power", _renormalise(tuple(q)), s - 1.0, 1.0)

    def f(k: float) -> float:
        return sum(x ** k for x in q) - 1.0

    lo, hi = (1.0, 2.0) if s > 1.0 else (0.0, 1.0)
    if s > 1.0:
        # Expand the bracket upward until f(hi) < 0. f -> -1, so this ends.
        for _ in range(64):
            if f(hi) < 0.0:
                break
            lo, hi = hi, hi * 2.0
        else:  # pragma: no cover - unreachable for q in (0,1)
            raise ArithmeticError(f"power de-vig failed to bracket a root for {q!r}")
    k = _bisect(f, lo, hi)
    return DevigResult(
        method="power",
        probabilities=_renormalise(tuple(x ** k for x in q)),
        overround=s - 1.0,
        parameter=k,
    )


def shin(implied: Sequence[float]) -> DevigResult:
    """Shin (1993) de-vig: the vig as compensation for informed traders.

    Model
    -----
    A fraction z of the money is insider money that always backs the winner;
    the remaining (1 - z) is noise. A book that breaks even against that mix
    posts quotes q_i related to the fair probabilities p_i by

        q_i = S * [ z * p_i**2 + (1 - z) * p_i ]                       (Shin)

    Inverting the quadratic in p_i and taking the positive root gives the form
    solved here (Strumbelj 2014, eq. 5):

                sqrt( z**2 + 4 * (1 - z) * q_i**2 / S ) - z
        p_i =  ---------------------------------------------
                              2 * (1 - z)

    with z chosen so that sum_i p_i = 1. Define g(z) = sum_i p_i(z) - 1:

        g(0)      = sqrt(S) - 1 >= 0           for S >= 1
        g(z -> 1) -> (sum_i q_i**2) / S - 1 < 0

    the second because sum q_i**2 < S * max(q_i) < S for q_i in (0, 1). g is
    continuous and decreasing on [0, 1), so a unique root exists and bisection
    finds it. z = 0 recovers no insiders; larger z means the book is pricing
    against sharper flow.

    Why the paper cares: Shin takes proportionally more vig out of LONGSHOTS,
    on the theory that the longshot price is padded against insiders. That is a
    structural, testable alternative to "punters overpay for longshots" -- so
    reporting the favourite-longshot slope under both multiplicative and Shin
    is how the paper distinguishes a preference story from a market-microstructure
    story. Left as an option here; the headline column stays multiplicative.

    Domain: requires S >= 1. A cross-book arbitrage (S < 1) has no Shin
    solution -- there is no insider fraction that inflates quotes downward -- so
    the multiplicative result is returned with adjusted=True and a note.
    """
    q = _validate(implied)
    s = sum(q)
    if s < 1.0 - _TOL:
        mult = multiplicative(q)
        return DevigResult(
            method="shin",
            probabilities=mult.probabilities,
            overround=s - 1.0,
            parameter=0.0,
            adjusted=True,
            note=(f"booksum {s:.6f} < 1 (an arbitrage); Shin has no solution "
                  f"for a negative overround, fell back to multiplicative"),
        )
    if abs(s - 1.0) <= _TOL:
        return DevigResult("shin", _renormalise(tuple(q)), s - 1.0, 0.0)

    def p_of(z: float) -> tuple[float, ...]:
        denom = 2.0 * (1.0 - z)
        return tuple(
            (math.sqrt(z * z + 4.0 * (1.0 - z) * x * x / s) - z) / denom
            for x in q
        )

    def g(z: float) -> float:
        return sum(p_of(z)) - 1.0

    # 1 - 1e-9 rather than 1: at z = 1 the expression is 0/0 analytically, and
    # the limit is approached smoothly from below.
    z = _bisect(g, 0.0, 1.0 - 1e-9)
    return DevigResult(
        method="shin",
        probabilities=_renormalise(p_of(z)),
        overround=s - 1.0,
        parameter=z,
    )


# The dispatch table doubles as the list of methods the robustness appendix may
# name on a command line, so it lives next to the functions it indexes.
METHODS: dict[str, Callable[[Sequence[float]], DevigResult]] = {
    "multiplicative": multiplicative,
    "additive": additive,
    "power": power,
    "shin": shin,
}

DEFAULT_METHOD = "multiplicative"


def devig(implied: Sequence[float], method: str = DEFAULT_METHOD) -> DevigResult:
    """Dispatch by name. Unknown names raise -- a typo must not silently pick
    the default and quietly change the paper's numbers."""
    try:
        fn = METHODS[method]
    except KeyError:
        raise ValueError(
            f"unknown de-vig method {method!r}; choose one of "
            f"{', '.join(sorted(METHODS))}") from None
    return fn(implied)


def devig_american(american: Sequence[float | int],
                   method: str = DEFAULT_METHOD) -> DevigResult:
    """American odds straight through to fair probabilities, one call."""
    return devig([american_to_implied(a) for a in american], method)


# --------------------------------------------------------------------------
# Internals
# --------------------------------------------------------------------------
def _check_prob(p: float, label: str) -> float:
    x = float(p)
    if not math.isfinite(x) or not (EPS <= x <= 1.0 - EPS):
        raise ValueError(f"{label} must be finite and strictly inside (0, 1), "
                         f"got {p!r}")
    return x


def _validate(implied: Sequence[float]) -> tuple[float, ...]:
    """A market is at least two outcomes, each a probability strictly in (0,1).

    Strict bounds are deliberate. q = 0 or q = 1 is not a price a book can post
    (it implies infinite or zero payout) and would divide by zero in every
    estimator below; it means the upstream row is corrupt, and the loud failure
    here is what makes that visible instead of producing a NaN that survives all
    the way into a regression.
    """
    q = tuple(float(x) for x in implied)
    if len(q) < 2:
        raise ValueError(
            f"de-vig needs the full market (>= 2 outcomes), got {len(q)}. "
            f"The vig is only defined across a complete set of quotes.")
    for x in q:
        _check_prob(x, "raw implied probability")
    return q


def _renormalise(p: tuple[float, ...]) -> tuple[float, ...]:
    """Divide out any residual float error so the set sums to 1 to machine
    precision.

    This is a numerical tidy-up of order 1e-16, NOT a modelling step: for
    multiplicative it is a no-op in exact arithmetic, and for power/shin it is
    smaller than the bisection tolerance. It exists because build_paired asserts
    "the de-vigged set sums to 1 per game" (§5) and that assertion should be
    testing the estimator, not the last bit of a double.
    """
    total = sum(p)
    if total <= 0.0:  # pragma: no cover - _validate makes this unreachable
        raise ArithmeticError(f"de-vigged probabilities sum to {total!r}")
    return tuple(x / total for x in p)


def _bisect(f: Callable[[float], float], lo: float, hi: float) -> float:
    """Root of a strictly decreasing f on [lo, hi]. Raises if not bracketed.

    Deliberately dependency-free (see module docstring) and deliberately loud:
    a bracket failure means the algebra above no longer describes the input, and
    silently returning an endpoint would put a wrong probability in the paper.
    """
    f_lo, f_hi = f(lo), f(hi)
    if not (f_lo >= 0.0 >= f_hi):
        if abs(f_lo) <= _TOL:
            return lo
        if abs(f_hi) <= _TOL:
            return hi
        raise ArithmeticError(
            f"root not bracketed: f({lo})={f_lo!r}, f({hi})={f_hi!r}")
    for _ in range(_MAX_ITER):
        mid = 0.5 * (lo + hi)
        val = f(mid)
        if abs(val) <= _TOL or (hi - lo) <= _TOL:
            return mid
        if val > 0.0:
            lo = mid
        else:
            hi = mid
    return 0.5 * (lo + hi)
