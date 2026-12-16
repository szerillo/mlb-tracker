#!/usr/bin/env python3
"""Build data/results_strip_2026.json: per-game BARTOLO expected runs vs actual final score.

Inputs (repo only, no network):
  expected runs (away_runs, home_runs, away_wp, home_wp), two sources, never mixed within a day:
    data/archive/<date>/sheet_projections.json       -> "live-locked": the daily archive copy (Jul 2 on)
    data/sheet_projections_prefp_2026/<date>.json    -> "history-recovered": same sheet numbers, recovered
        from git history, per game the last version committed before first pitch (pre-July; see
        scripts/recover_sheet_projections_prefp_2026.py). Only used for days with no live-locked file.
  finals:
    data/finals_statsapi_2026/<date>.json  -> raw MLB statsapi schedule+linescore (primary; see
        scripts/fetch_finals_statsapi_2026.py)
    data/model_grades/<date>.json          -> stored grader finals (cross-check only). On Dec 16, 26 of
        842 disagreed with statsapi (mostly late West Coast games the grader stored mid-game); statsapi
        wins and every disagreement is listed in "finals.corrected_from_model_grades".
Join key: game_pk. A game counts only if, on the projection's own date, statsapi shows it Final (or
Completed Early) with officialDate == that date. Postponed / suspended / cancelled / not-on-that-date
games are listed in "excluded" with the reason; nothing is guessed. Ties are excluded too.
"""
import json, sys
from collections import Counter
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
DATA = ROOT / "data"
OUT = DATA / "results_strip_2026.json"
FINAL_STATES = {"Final", "Completed Early", "Game Over"}

ABBR = {
    "Arizona Diamondbacks": "ARI", "Athletics": "ATH", "Oakland Athletics": "ATH", "Atlanta Braves": "ATL",
    "Baltimore Orioles": "BAL", "Boston Red Sox": "BOS", "Chicago Cubs": "CHC", "Chicago White Sox": "CWS",
    "Cincinnati Reds": "CIN", "Cleveland Guardians": "CLE", "Colorado Rockies": "COL", "Detroit Tigers": "DET",
    "Houston Astros": "HOU", "Kansas City Royals": "KC", "Los Angeles Angels": "LAA", "Los Angeles Dodgers": "LAD",
    "Miami Marlins": "MIA", "Milwaukee Brewers": "MIL", "Minnesota Twins": "MIN", "New York Mets": "NYM",
    "New York Yankees": "NYY", "Philadelphia Phillies": "PHI", "Pittsburgh Pirates": "PIT", "San Diego Padres": "SD",
    "San Francisco Giants": "SF", "Seattle Mariners": "SEA", "St. Louis Cardinals": "STL", "Tampa Bay Rays": "TB",
    "Texas Rangers": "TEX", "Toronto Blue Jays": "TOR", "Washington Nationals": "WSH",
    "American League All-Stars": "AL", "National League All-Stars": "NL",
}
SOURCE_LABEL = {
    "live": "live-locked (daily archive copy of the sheet)",
    "recovered": "recovered from repo history (sheet value committed before first pitch)",
}


def abbr(name):
    if name not in ABBR:
        raise SystemExit(f"unknown team name: {name!r}")
    return ABBR[name]


def load_statsapi(d):
    f = DATA / "finals_statsapi_2026" / f"{d}.json"
    if not f.exists():
        return None
    raw = json.loads(f.read_text())["raw"]
    return {str(g["gamePk"]): g for x in raw.get("dates", []) for g in x["games"]}


def load_grades(d):
    f = DATA / "model_grades" / f"{d}.json"
    if not f.exists():
        return {}
    return {str(g.get("game_pk")): g for g in json.loads(f.read_text())["games"]}


def main():
    live = {p.parent.name: p for p in (DATA / "archive").glob("2026-*/sheet_projections.json")}
    rec = {p.stem: p for p in (DATA / "sheet_projections_prefp_2026").glob("2026-*.json") if p.stem not in live}
    srcs = {**{d: ("recovered", p) for d, p in rec.items()}, **{d: ("live", p) for d, p in live.items()}}
    days, excluded, fin_src, xcheck, corrected = [], [], Counter(), Counter(), []
    no_statsapi = []
    for d in sorted(srcs):
        kind, path = srcs[d]
        proj = json.loads(path.read_text())["games"]
        sa = load_statsapi(d)
        if sa is None:
            no_statsapi.append(d)
            continue
        grades = load_grades(d)
        games = []
        for pk, p in proj.items():
            if p.get("away_runs") is None or p.get("home_runs") is None:
                continue
            g = sa.get(pk)
            if g is None:
                excluded.append({"date": d, "pk": pk, "why": "not on MLB schedule for this date"})
                continue
            st = g["status"]["detailedState"]
            if st not in FINAL_STATES or g.get("officialDate") != d or "resumeDate" in g or "resumedFrom" in g:
                why = st if st not in FINAL_STATES else ("suspended/resumed" if ("resumeDate" in g or "resumedFrom" in g)
                                                         else f"played on {g.get('officialDate')}")
                excluded.append({"date": d, "pk": pk, "why": why})
                continue
            a, h = g["teams"]["away"].get("score"), g["teams"]["home"].get("score")
            if a is None or h is None:
                excluded.append({"date": d, "pk": pk, "why": "final without score"})
                continue
            if abbr(p["away_team"]) != abbr(g["teams"]["away"]["team"]["name"]) or \
               abbr(p["home_team"]) != abbr(g["teams"]["home"]["team"]["name"]):
                raise SystemExit(f"{d} {pk}: team mismatch between projection and statsapi")
            gr = (grades.get(pk) or {}).get("final")
            if gr:
                if gr != f"{a}-{h}":
                    corrected.append({"date": d, "pk": pk, "model_grades": gr, "statsapi": f"{a}-{h}"})
                    fin_src["statsapi (corrects model_grades)"] += 1
                else:
                    xcheck["agree"] += 1
                    fin_src["model_grades+statsapi agree"] += 1
            else:
                fin_src["statsapi only (new)"] += 1
            if a == h:
                excluded.append({"date": d, "pk": pk, "why": "tie"})
                continue
            if p.get("home_wp") is not None and p.get("away_wp") is not None:
                fav_home = p["home_wp"] > p["away_wp"]
            else:  # some rows carry runs but no win prob: expected winner = more expected runs
                fav_home = p["home_runs"] > p["away_runs"]
            row = {
                "pk": pk, "away": abbr(p["away_team"]), "home": abbr(p["home_team"]),
                "exp_away": round(p["away_runs"], 1), "exp_home": round(p["home_runs"], 1),
                "act_away": a, "act_home": h,
                "exp_winner": "home" if fav_home else "away",
                "hit": (h > a) == fav_home,
                "new_final": not gr,
                "corrected_final": bool(gr) and gr != f"{a}-{h}",
            }
            if st != "Final":
                row["note"] = st
            if g.get("gameType") != "R":
                row["game_type"] = g.get("gameType")
            games.append(row)
        if games:
            n = len(games)
            days.append({
                "date": d, "source": kind, "source_label": SOURCE_LABEL[kind],
                "n": n, "hits": sum(x["hit"] for x in games),
                "total_err": round(sum(abs((x["exp_away"] + x["exp_home"]) - (x["act_away"] + x["act_home"])) for x in games) / n, 2),
                "games": games,
            })

    def rate(ds):
        n = sum(x["n"] for x in ds)
        return {"n_days": len(ds), "n_games": n, "hits": sum(x["hits"] for x in ds),
                "hit_rate": round(sum(x["hits"] for x in ds) / n, 4) if n else None}

    out = {
        "season": 2026,
        "what": "BARTOLO pregame expected runs (Sean's sheet) vs actual final score, by game",
        "sources": SOURCE_LABEL,
        "first_day": days[0]["date"] if days else None, "last_day": days[-1]["date"] if days else None,
        "n_days": len(days), "n_games": sum(x["n"] for x in days),
        "by_source": {k: rate([x for x in days if x["source"] == k]) for k in SOURCE_LABEL},
        "all": rate(days),
        "finals": {"source": "MLB statsapi schedule+linescore (cached raw in data/finals_statsapi_2026/)",
                   "counts": dict(fin_src), "model_grades_agree": xcheck["agree"],
                   "corrected_from_model_grades": corrected},
        "excluded": excluded,
        "excluded_counts": dict(Counter(x["why"] for x in excluded)),
        "missing_days": {"projection_but_no_statsapi_cache": no_statsapi},
        "days": days[::-1],  # newest first for the strip
    }
    OUT.write_text(json.dumps(out, separators=(",", ":")))
    print(f"wrote {OUT.relative_to(ROOT)}: {out['n_days']} days, {out['n_games']} games; "
          f"by source {json.dumps(out['by_source'])}; finals {dict(fin_src)}; excluded {out['excluded_counts']}; "
          f"no statsapi cache: {no_statsapi}")


if __name__ == "__main__":
    sys.exit(main())
