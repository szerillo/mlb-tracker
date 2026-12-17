#!/usr/bin/env python3
"""Rebuild the win-total track-record data from Sean's POSTED preseason numbers (Dec 17 2026).

Sean's ruling (Dec 17): the record is the numbers he posted each spring, as recorded in his workbook.
2026 = the Mar 18 set (workbook tab '2026 Win Totals'), not the early-February tab the first staging build used.

Input:  data/track_posted.json  (season, team, posted number, posted line, final wins, games, posted date)
Output: data/track_summary.json (years, totals, biggest misses; 'other' kept), data/track_2026.json, data/track_teams.json
Scoring (same rules as before):
  lean = posted - line; |lean| < 0.05 -> no-call; final == line -> push (not counted); 3+ = |lean| >= 3.
  miss = |posted - final|. 2020 finals are scaled to 162 games and 2020 is shown but not counted.
No projection-system names anywhere in the output.
usage: python3 scripts/build_track_posted.py
"""
import json
import math
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
D = ROOT / "data"
P = json.loads((D / "track_posted.json").read_text())
F = P["fields"]
ROWS = [dict(zip(F, r)) for r in P["rows"]]
OLD26 = json.loads((D / "track_2026.json").read_text())
NAME = {t["team"]: t["name"] for t in OLD26["teams"]}
FINAL26 = {t["team"]: t["final_wins"] for t in OLD26["teams"]}  # re-checked vs statsapi.mlb.com Dec 17
MADE = "2026-12-17"


def final162(r):
    return r["final_wins"] * 162 / r["games"] if r["season"] == 2020 else r["final_wins"]


def score(rs):
    W = L = NC = PU = br = bw = 0
    for r in rs:
        a = final162(r)
        lean = round(r["posted"] - r["line"], 2)
        if abs(lean) < 0.05:
            NC += 1
            continue
        if a == r["line"]:
            PU += 1
            continue
        ok = (lean > 0) == (a > r["line"])
        W += ok
        L += not ok
        if abs(lean) >= 3:
            br += ok
            bw += not ok
    n = len(rs)
    return {"teams": n,
            "bartolo_mae": round(sum(abs(r["posted"] - final162(r)) for r in rs) / n, 2),
            "market_mae": round(sum(abs(r["line"] - final162(r)) for r in rs) / n, 2),
            "lean_right": W, "lean_wrong": L, "no_calls": NC, "pushes": PU, "big_right": br, "big_wrong": bw}


def fmt_w(x):
    return f"{x:.1f}" if x != int(x) else f"{int(x)}"


def misses(y):
    rs = [r for r in ROWS if r["season"] == y]
    by = sorted(rs, key=lambda r: -abs(r["posted"] - final162(r)))
    if y == 2020:
        big = "; ".join(f'{NAME[r["team"]]} {fmt_w(r["posted"])}, won {final162(r):.1f}' + (" per 162" if i == 0 else "")
                        for i, r in enumerate(by[:3]))
    else:
        big = "; ".join(f'{NAME[r["team"]]} {fmt_w(r["posted"])}, won {r["final_wins"]}' for r in by[:3])
    close = sorted(rs, key=lambda r: abs(r["posted"] - final162(r)))[:2]
    cl = ", ".join(f'{NAME[r["team"]]} ({abs(r["posted"] - final162(r)):.1f})' for r in close)
    return [y, big, cl]


def p_one_sided(k, n):
    return sum(math.comb(n, i) for i in range(k, n + 1)) / 2 ** n


def main():
    seasons = sorted({r["season"] for r in ROWS})
    assert seasons == list(range(2020, 2027)) and all(sum(r["season"] == y for r in ROWS) == 30 for y in seasons)
    for r in ROWS:
        if r["season"] == 2026:
            assert r["final_wins"] == FINAL26[r["team"]], f"2026 final mismatch {r['team']}"

    years = []
    for y in range(2026, 2019, -1):
        s = score([r for r in ROWS if r["season"] == y])
        assert s["pushes"] == 0
        years.append({"year": y, "whose": "BARTOLO", **{k: v for k, v in s.items() if k != "pushes"},
                      "counted": y != 2020,
                      "note": ("60-game season, finals scaled to 162; numbers were posted as whole wins, so some land exactly on the total"
                               "; shown, not in the six-season total") if y == 2020 else None})
    years.append({"year": 2019, "whose": "outside average", "counted": False,
                  "note": "Average of outside projections; not BARTOLO, not counted"})
    six = [r for r in ROWS if r["season"] >= 2021]
    tot = {k: v for k, v in score(six).items() if k != "pushes"}

    old = json.loads((D / "track_summary.json").read_text())
    summary = {
        "source": "Sean's posted preseason numbers as recorded in his workbook (data/track_posted.json; 2026 = Mar 18 set), "
                  "scored by scripts/build_track_posted.py",
        "made": MADE,
        "years": years,
        "totals": {"2021-26": tot},
        "p_value_2021_26": round(p_one_sided(tot["lean_right"], tot["lean_right"] + tot["lean_wrong"]), 3),
        "biggest_misses": [misses(y) for y in range(2026, 2019, -1)],
        "other": old.get("other", {}),
    }
    (D / "track_summary.json").write_text(json.dumps(summary, indent=1) + "\n")

    teams26 = []
    for r in sorted((r for r in ROWS if r["season"] == 2026), key=lambda r: r["team"]):
        g = round(r["final_wins"] - r["posted"], 1)
        sh, lab = ("up", "beat") if g > 2 else (("down", "short") if g < -2 else ("same", "about right"))
        teams26.append({"team": r["team"], "name": NAME[r["team"]], "bartolo_pre": r["posted"], "line": r["line"],
                        "final_wins": r["final_wins"], "gap": g, "shape": sh, "label": lab})
    mae26 = sum(abs(t["final_wins"] - t["bartolo_pre"]) for t in teams26) / 30
    assert round(mae26, 2) == years[0]["bartolo_mae"]
    (D / "track_2026.json").write_text(json.dumps({
        "title": "2026: BARTOLO preseason (as posted Mar 18) vs final",
        "source": "data/track_posted.json, season 2026: Sean's posted Mar 18 numbers and lines (workbook tab '2026 Win Totals')",
        "made": MADE,
        "checked": "Final wins re-checked by Kirk Dec 17 against statsapi.mlb.com 2026 regular-season standings: 30/30 match; "
                   f"average miss on 30 teams = {mae26:.2f}",
        "teams": teams26}, indent=1) + "\n")

    tt = []
    for code in sorted(NAME):
        rs = [r for r in six if r["team"] == code]
        s = score(rs)
        tt.append({"team": code, "right": s["lean_right"], "wrong": s["lean_wrong"], "no_calls": s["no_calls"],
                   "seasons": len(rs), "bartolo_mae": round(s["bartolo_mae"], 1),
                   "market_mae_reference_only": round(s["market_mae"], 1)})
    assert sum(t["right"] for t in tt) == tot["lean_right"] and sum(t["wrong"] for t in tt) == tot["lean_wrong"]
    assert sum(t["no_calls"] for t in tt) == tot["no_calls"]
    (D / "track_teams.json").write_text(json.dumps({
        "title": "BARTOLO vs the preseason win total by team, 2021-26",
        "source": "data/track_posted.json (Sean's posted numbers and lines), scored by scripts/build_track_posted.py",
        "made": MADE,
        "checked": f"Records sum {tot['lean_right']}-{tot['lean_wrong']} with {tot['no_calls']} no-call over {tot['teams']} "
                   "team-seasons = track_summary 2021-26 totals.",
        "note": "market_mae_reference_only is never shown on the site (Brief 6).",
        "teams": tt}, indent=1) + "\n")
    print("2021-26", tot, "p", summary["p_value_2021_26"])
    for y in years[:7]:
        print(y["year"], y["teams"], y["bartolo_mae"], y["market_mae"], f'{y["lean_right"]}-{y["lean_wrong"]}',
              y["no_calls"], f'{y["big_right"]}-{y["big_wrong"]}')


if __name__ == "__main__":
    main()
