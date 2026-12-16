#!/usr/bin/env python3
"""Build data/results_strip_2026.json: per-game BARTOLO expected runs vs actual final score
for every 2026 day where the repo holds BOTH the locked pregame projection and the graded final.

Inputs (repo only, no network):
  data/archive/<date>/sheet_projections.json  -> expected runs (away_runs, home_runs, away_wp, home_wp)
  data/model_grades/<date>.json               -> final score ("final": "away-home")
Join key: game_pk. Days missing either file are listed in "missing_days" so the gap is explicit.
"""
import json, sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
DATA = ROOT / "data"
OUT = DATA / "results_strip_2026.json"

ABBR = {
    "Arizona Diamondbacks": "ARI", "Athletics": "ATH", "Oakland Athletics": "ATH", "Atlanta Braves": "ATL",
    "Baltimore Orioles": "BAL", "Boston Red Sox": "BOS", "Chicago Cubs": "CHC", "Chicago White Sox": "CWS",
    "Cincinnati Reds": "CIN", "Cleveland Guardians": "CLE", "Colorado Rockies": "COL", "Detroit Tigers": "DET",
    "Houston Astros": "HOU", "Kansas City Royals": "KC", "Los Angeles Angels": "LAA", "Los Angeles Dodgers": "LAD",
    "Miami Marlins": "MIA", "Milwaukee Brewers": "MIL", "Minnesota Twins": "MIN", "New York Mets": "NYM",
    "New York Yankees": "NYY", "Philadelphia Phillies": "PHI", "Pittsburgh Pirates": "PIT", "San Diego Padres": "SD",
    "San Francisco Giants": "SF", "Seattle Mariners": "SEA", "St. Louis Cardinals": "STL", "Tampa Bay Rays": "TB",
    "Texas Rangers": "TEX", "Toronto Blue Jays": "TOR", "Washington Nationals": "WSH",
}


def abbr(name):
    if name not in ABBR:
        raise SystemExit(f"unknown team name: {name!r}")
    return ABBR[name]


def main():
    proj_days = {p.parent.name for p in (DATA / "archive").glob("2026-*/sheet_projections.json")}
    grade_days = {p.stem for p in (DATA / "model_grades").glob("2026-*.json")}
    both = sorted(proj_days & grade_days)
    days, skipped = [], 0
    for d in both:
        proj = json.loads((DATA / "archive" / d / "sheet_projections.json").read_text())["games"]
        grades = json.loads((DATA / "model_grades" / f"{d}.json").read_text())["games"]
        games = []
        for g in grades:
            pk, p = str(g.get("game_pk")), None
            p = proj.get(pk)
            fin = g.get("final")
            if not p or not fin or p.get("away_runs") is None or p.get("home_runs") is None:
                skipped += 1
                continue
            a, h = (int(x) for x in fin.split("-"))
            if abbr(p["away_team"]) != abbr(g["away"]) or abbr(p["home_team"]) != abbr(g["home"]):
                raise SystemExit(f"{d} {pk}: team mismatch between projection and grade")
            if a == h:
                skipped += 1
                continue
            if p.get("home_wp") is not None and p.get("away_wp") is not None:
                fav_home = p["home_wp"] > p["away_wp"]
            else:  # some rows carry runs but no win prob: expected winner = more expected runs
                fav_home = p["home_runs"] > p["away_runs"]
            games.append({
                "pk": pk, "away": abbr(p["away_team"]), "home": abbr(p["home_team"]),
                "exp_away": round(p["away_runs"], 1), "exp_home": round(p["home_runs"], 1),
                "act_away": a, "act_home": h,
                "exp_winner": "home" if fav_home else "away",
                "hit": (h > a) == fav_home,
            })
        if games:
            n = len(games)
            days.append({
                "date": d, "n": n, "hits": sum(x["hit"] for x in games),
                "total_err": round(sum(abs((x["exp_away"] + x["exp_home"]) - (x["act_away"] + x["act_home"])) for x in games) / n, 2),
                "games": games,
            })
    out = {
        "season": 2026,
        "what": "BARTOLO locked pregame expected runs vs actual final score, by game",
        "first_day": days[0]["date"] if days else None, "last_day": days[-1]["date"] if days else None,
        "n_days": len(days), "n_games": sum(x["n"] for x in days), "skipped_games": skipped,
        "missing_days": {
            "projection_but_no_final": sorted(proj_days - grade_days),
            "final_but_no_projection": sorted(grade_days - proj_days),
        },
        "days": days[::-1],  # newest first for the strip
    }
    OUT.write_text(json.dumps(out, separators=(",", ":")))
    print(f"wrote {OUT.relative_to(ROOT)}: {out['n_days']} days, {out['n_games']} games, skipped {skipped}, "
          f"{len(out['missing_days']['projection_but_no_final'])} days with projections but no stored final")


if __name__ == "__main__":
    sys.exit(main())
