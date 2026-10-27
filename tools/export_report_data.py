#!/usr/bin/env python3
"""Export every number the shareable report renders, as one JSON blob.

Kept as a script rather than an ad-hoc query so the page can be regenerated
after any rebuild and the figures in it always trace to a warehouse state.
"""
from __future__ import annotations
import json, math, sys, datetime as dt, statistics as st
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from scipy import stats
from pipeline import db
U = dt.timezone.utc
ROOT = Path(__file__).resolve().parent.parent

def main() -> int:
    out = {}
    with db.session(read_only=True) as c:
        q = lambda s, p=[]: c.execute(s, p).fetchall()
        out["tables"] = {t: q(f"select count(*) from {t}")[0][0] for t in
            ("kalshi_markets","kalshi_quotes","kalshi_candles","kalshi_settlements",
             "odds_events","book_quotes","game_results","game_crosswalk","paired_closing")}
        out["tiers"] = {str(r[0]): r[1] for r in q("select match_tier,count(*) from game_crosswalk group by 1")}
        rows = q("""select league, cast(kalshi_close_price as double), book_implied_devig,
            cast(outcome_win as double), book_implied_raw, cast(kalshi_yes_ask as double),
            cast(kalshi_spread as double), game_uid, cast(kalshi_lag_min as double),
            cast(book_lag_min as double), kalshi_close_src, game_date_et
          from paired_closing where closing_offset_min=5 and outcome_win is not null
            and kalshi_close_price is not null and book_implied_devig is not null
            -- Quality gate: a "close" more than 60 min before the cutoff is not a
            -- closing line. Every row this removes (verified 2026-10-06) is a game
            -- where all books had pulled the moneyline before kickoff, and all are
            -- extreme longshots -- so they would contaminate exactly the tail the
            -- favorite-longshot test is about.
            and kalshi_lag_min <= 60 and book_lag_min <= 60""")
        out["excluded_pulled"] = q("""select count(distinct game_uid) from paired_closing
          where closing_offset_min=5 and outcome_win is not null
            and kalshi_close_price is not null and book_implied_devig is not null
            and (kalshi_lag_min > 60 or book_lag_min > 60)""")[0][0]
        out["n_obs"], out["n_games"] = len(rows), len(rows)//2
        out["by_league"] = {lg: {"obs": sum(1 for r in rows if r[0]==lg),
                                "games": sum(1 for r in rows if r[0]==lg)//2}
                            for lg in ("ncaaf","nfl")}
        out["span"] = {r[0]: {"lo": str(r[1]), "hi": str(r[2])} for r in q("""
          select league,min(game_date_et),max(game_date_et) from paired_closing
          where closing_offset_min=5 and outcome_win is not null group by 1""")}
        edges = [0,.05,.10,.20,.35,.50,.65,.80,.90,1.01]
        def buckets(idx):
            b = []
            for lo, hi in zip(edges, edges[1:]):
                v = [r for r in rows if lo <= r[idx] < hi]
                if len(v) < 5: continue
                b.append({"lo": lo, "hi": hi, "n": len(v),
                          "priced": round(sum(x[idx] for x in v)/len(v), 4),
                          "realized": round(sum(x[3] for x in v)/len(v), 4)})
            return b
        out["buckets_book"], out["buckets_kalshi"] = buckets(2), buckets(1)
        out["brier"] = {"kalshi": round(sum((r[1]-r[3])**2 for r in rows)/len(rows), 5),
                        "book": round(sum((r[2]-r[3])**2 for r in rows)/len(rows), 5)}
        out["hist"] = [{"lo": round(i/10, 2),
                        "ncaaf": sum(1 for r in rows if r[0]=="ncaaf" and i/10 <= r[2] < (i+1)/10+(0.001 if i==9 else 0)),
                        "nfl":   sum(1 for r in rows if r[0]=="nfl"   and i/10 <= r[2] < (i+1)/10+(0.001 if i==9 else 0))}
                       for i in range(10)]
        out["tail"] = {}
        for thr in (0.20, 0.10, 0.05):
            v = [r for r in rows if r[2] < thr]
            exp, obs = sum(x[2] for x in v), sum(x[3] for x in v)
            sd = math.sqrt(sum(x[2]*(1-x[2]) for x in v)) or 1
            out["tail"][str(thr)] = {"n": len(v),
                "ncaaf": sum(1 for r in v if r[0]=="ncaaf"), "nfl": sum(1 for r in v if r[0]=="nfl"),
                "expected": round(exp,2), "observed": int(round(obs)), "z": round((obs-exp)/sd,2),
                "p": round(stats.binomtest(int(round(obs)), len(v), exp/len(v)).pvalue, 3)}
        per = {}
        for r in rows: per.setdefault(r[7], []).append(r)
        ask = [sum(x[5] for x in v) for v in per.values() if len(v)==2 and all(x[5] is not None for x in v)]
        braw = [sum(x[4] for x in v) for v in per.values() if len(v)==2]
        out["cost"] = {"kalshi": round(st.median(ask)-1, 4), "book": round(st.median(braw)-1, 4),
                       "spread": round(st.median([r[6] for r in rows if r[6] is not None]), 4)}
        half = [r[1]-r[2] for r in rows][::2]
        t = stats.ttest_1samp(half, 0.0)
        out["edge"] = {"mean": round(sum(half)/len(half), 5), "t": round(t.statistic, 2),
                       "p": round(t.pvalue, 3), "n": len(half)}
        out["lag"] = {"kalshi": round(st.median([r[8] for r in rows if r[8] is not None]), 1),
                      "book": round(st.median([r[9] for r in rows if r[9] is not None]), 1)}
        # ---- progress series for the dashboard ---------------------------
        # One row per game (rows are mirrored pairs, so take the longshot
        # side), bucketed by the Monday of its ET week.
        games = {}
        for r in rows:
            g = games.setdefault(r[7], {"league": r[0], "date": r[11], "dog": None})
            if g["dog"] is None or r[2] < g["dog"][0]:
                g["dog"] = (r[2], r[3])
        def monday(d): return d - dt.timedelta(days=d.weekday())
        weeks = sorted({monday(g["date"]) for g in games.values()})
        cum = {"ncaaf": 0, "nfl": 0}
        out["weekly"], out["zpath"] = [], []
        for w in weeks:
            wk = [g for g in games.values() if monday(g["date"]) == w]
            for g in wk: cum[g["league"]] += 1
            upto = [g["dog"] for g in games.values() if monday(g["date"]) <= w and g["dog"][0] < 0.20]
            exp = sum(p for p, _ in upto); obs = sum(o for _, o in upto)
            sd = math.sqrt(sum(p*(1-p) for p, _ in upto)) or 1
            out["weekly"].append({"week": w.isoformat(),
                "ncaaf": sum(1 for g in wk if g["league"]=="ncaaf"),
                "nfl": sum(1 for g in wk if g["league"]=="nfl"),
                "cum": cum["ncaaf"] + cum["nfl"],
                "tail": sum(1 for g in wk if g["dog"][0] < 0.20)})
            out["zpath"].append({"week": w.isoformat(), "n": len(upto),
                                 "z": round((obs-exp)/sd, 2)})
        latest = max(g["date"] for g in games.values())
        out["games_last7"] = sum(1 for g in games.values() if g["date"] > latest - dt.timedelta(days=7))
        cov = q("""select count(*), sum(case when kalshi_close_price is not null
                   and book_implied_devig is not null then 1 else 0 end)
                   from paired_closing where closing_offset_min=5 and outcome_win is not null""")[0]
        out["coverage"] = {"settled_rows": cov[0], "both_priced": int(cov[1] or 0)}
        out["assertions"] = list(q("""select sum(case when passed then 1 else 0 end),count(*)
            from build_assertions where stage='paired_closing' and built_at_utc=
            (select max(built_at_utc) from build_assertions where stage='paired_closing')""")[0])
        out["agree"] = {str(r[0]): r[1] for r in q("""select settlement_agrees,count(*)
            from paired_closing where closing_offset_min=5 and outcome_win is not null group by 1""")}
    stamps = sorted(dt.datetime.fromtimestamp(f.stat().st_mtime, U)
                    for s in ("odds_snapshot","kalshi_markets")
                    for f in (ROOT/"raw"/s).rglob("*.jsonl.gz"))
    out["collection"] = {"first": stamps[0].strftime("%b %d"), "last": stamps[-1].strftime("%b %d"),
                         "days": round((stamps[-1]-stamps[0]).total_seconds()/86400, 1)}
    gaps = [(a, b, (b-a).total_seconds()/3600) for a, b in zip(stamps, stamps[1:])
            if (b-a).total_seconds()/3600 > 3]
    out["outages"] = [{"from": a.strftime("%b %d"), "to": b.strftime("%b %d"), "hours": round(h)}
                      for a, b, h in sorted(gaps, key=lambda x: -x[2])[:3]]
    out["raw_files"] = {s: sum(1 for _ in (ROOT/"raw"/s).rglob("*.jsonl.gz"))
                        for s in ("odds_snapshot","kalshi_markets","kalshi_candles","scores")}
    import csv
    tt = {}
    for r in csv.DictReader((ROOT/"config/teams.csv").open(encoding="utf-8")):
        tt[r["league"]] = tt.get(r["league"], 0) + 1
    out["teams"] = tt
    out["generated"] = dt.datetime.now(U).strftime("%Y-%m-%d %H:%M UTC")
    (ROOT/"logs/report_data.json").write_text(json.dumps(out, indent=1, default=str), encoding="utf-8")

    tpl = (ROOT/"report/calibration_report.template.html").read_text(encoding="utf-8")
    html = tpl.replace("__DATA__", json.dumps(out, separators=(",", ":"), default=str))
    (ROOT/"report/calibration_report.html").write_text(html, encoding="utf-8", newline="\n")
    print(f"n_obs={out['n_obs']} games={out['n_games']} "
          f"kalshi_lag={out['lag']['kalshi']} book_lag={out['lag']['book']}")
    print(f"wrote report/calibration_report.html ({len(html):,} bytes)")
    return 0

if __name__ == "__main__":
    raise SystemExit(main())
