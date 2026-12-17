#!/usr/bin/env python3
"""Build track-record.html: BARTOLO 2026 pregame expected runs vs actual final scores (Dec 16, 2026).

Input:  data/track_record_2026_xruns.json  (filled-in data from branch bartolo-strip-1216, commit e3a7df9d8:
        finals from the public MLB Stats API, pre-July days recovered from repo history, see README there).
Output: track-record.html (static, no JavaScript). Colorblind-safe: a hit is a blue filled circle plus the word HIT,
        a miss is an orange X plus the word MISS; never color alone.
The scrolling results strip stays on branch bartolo-strip-1216 for the 2027 season; this page is the offseason record.
usage: python3 scripts/build_track_record_2026.py
"""
import json
from collections import OrderedDict
from html import escape
from pathlib import Path

from track_season import build as build_season

ROOT = Path(__file__).resolve().parent.parent
DATA = ROOT / "data" / "track_record_2026_xruns.json"
OUT = ROOT / "track-record.html"
MONTHS = {"03": "March", "04": "April", "05": "May", "06": "June", "07": "July", "08": "August", "09": "September", "10": "October"}
GT = {"R": "", "F": "Wild Card", "D": "Division Series", "L": "LCS", "W": "World Series"}


def pct(h, n):
    return f"{100 * h / n:.1f}%" if n else "-"


def miss(g):
    return abs((g["exp_away"] + g["exp_home"]) - (g["act_away"] + g["act_home"]))


def mark(hit):
    if hit:
        return '<span class="mk hit"><span class="sh" aria-hidden="true">&#9679;</span> HIT</span>'
    return '<span class="mk miss"><span class="sh" aria-hidden="true">&#10005;</span> MISS</span>'


def fmt_date(iso):
    y, m, d = iso.split("-")
    return f"{MONTHS[m][:3]} {int(d)}"


def summarize(games):
    n = len(games)
    h = sum(1 for g in games if g["hit"])
    err = sum(miss(g) for g in games) / n if n else 0
    return n, h, err


def main():
    d = json.loads(DATA.read_text())
    days = sorted(d["days"], key=lambda x: x["date"])
    allg = [(day, g) for day in days for g in day["games"]]
    n_all, h_all, e_all = summarize([g for _, g in allg])
    assert n_all == d["all"]["n_games"] and h_all == d["all"]["hits"], "totals disagree with the data file"
    live = [g for day, g in allg if day["source"] == "live"]
    rec = [g for day, g in allg if day["source"] == "recovered"]
    post = [g for _, g in allg if g.get("game_type", "R") != "R"]

    months = OrderedDict()
    for day, g in allg:
        months.setdefault(day["date"][:7], []).append((day, g))

    mrows = []
    for ym, rows in months.items():
        n, h, e = summarize([g for _, g in rows])
        srcs = sorted({day["source"] for day, _ in rows})
        src = " + ".join("Locked" if s == "live" else "Recovered" for s in srcs)
        mrows.append(f'<tr><th scope="row">{MONTHS[ym[5:]]} {ym[:4]}</th><td>{len({day["date"] for day, _ in rows})}</td>'
                     f'<td>{n:,}</td><td>{h:,}</td><td>{pct(h, n)}</td><td>{e:.2f}</td><td>{src}</td></tr>')

    details = []
    for ym, rows in months.items():
        n, h, e = summarize([g for _, g in rows])
        trs = []
        for day, g in rows:
            ew = g["home"] if g["exp_winner"] == "home" else g["away"]
            gt = GT.get(g.get("game_type", "R"), "")
            src = "Locked" if day["source"] == "live" else "Recovered"
            trs.append(
                f'<tr><td data-l="Date">{fmt_date(day["date"])}</td>'
                f'<td data-l="Game">{escape(g["away"])} at {escape(g["home"])}{f" <small>{gt}</small>" if gt else ""}</td>'
                f'<td data-l="Expected runs" class="num">{g["exp_away"]:.1f} - {g["exp_home"]:.1f}</td>'
                f'<td data-l="Final" class="num">{g["act_away"]} - {g["act_home"]}</td>'
                f'<td data-l="Expected winner">{escape(ew)}</td>'
                f'<td data-l="Result">{mark(g["hit"])}</td>'
                f'<td data-l="Total-runs miss" class="num">{miss(g):.1f}</td>'
                f'<td data-l="Projection">{src}</td></tr>')
        details.append(
            f'<details><summary>{MONTHS[ym[5:]]} {ym[:4]}: {n:,} games, expected winner won {h:,} ({pct(h, n)})</summary>'
            f'<div class="scroll"><table class="games"><caption class="vh">Every game, {MONTHS[ym[5:]]} {ym[:4]}</caption>'
            f'<thead><tr><th scope="col">Date</th><th scope="col">Game (away at home)</th><th scope="col">Expected runs</th>'
            f'<th scope="col">Final</th><th scope="col">Expected winner</th><th scope="col">Result</th><th scope="col">Total-runs miss</th>'
            f'<th scope="col">Projection</th></tr></thead><tbody>{"".join(trs)}</tbody></table></div></details>')

    n_l, h_l, e_l = summarize(live)
    n_r, h_r, e_r = summarize(rec)
    n_p, h_p, e_p = summarize(post)
    exc = d.get("excluded_counts", {})
    corrected = len(d["finals"].get("corrected_from_model_grades", []))
    season_css, season_html = build_season()
    html = f"""<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<meta name="robots" content="noindex,nofollow">
<title>Track record | BARTOLO</title>
<meta name="description" content="Every BARTOLO preseason win projection since 2020 next to what happened, misses included, with outside systems shown for comparison.">
<link rel="stylesheet" href="https://fonts.googleapis.com/css2?family=Archivo+Narrow:wght@400;600;700&family=Libre+Franklin:wght@400;600;700&display=swap">
<style>
:root{{--bg:#0a0e13;--panel:#141a22;--line:#2a3542;--text:#e8edf2;--muted:#9fb0c0;--blue:#56B4E9;--orange:#E69F00}}
*{{box-sizing:border-box}}
body{{margin:0;background:var(--bg);color:var(--text);font:16px/1.5 "Libre Franklin",system-ui,sans-serif}}
a{{color:var(--blue)}}
.wrap{{max-width:1040px;margin:0 auto;padding:24px 18px 60px}}
.top a{{font:700 14px/1 "Archivo Narrow",sans-serif;letter-spacing:.08em;text-transform:uppercase;text-decoration:none}}
h1{{font:700 34px/1.1 "Archivo Narrow",sans-serif;letter-spacing:.02em;margin:14px 0 8px}}
h2{{font:700 22px/1.2 "Archivo Narrow",sans-serif;letter-spacing:.04em;text-transform:uppercase;margin:34px 0 10px;border-bottom:1px solid var(--line);padding-bottom:6px}}
p{{max-width:72ch}}
.lede{{font-size:18px;color:var(--text)}}
.kpis{{display:grid;grid-template-columns:repeat(auto-fit,minmax(180px,1fr));gap:10px;margin:18px 0}}
.kpis div{{background:var(--panel);border:1px solid var(--line);padding:12px 14px}}
.kpis b{{display:block;font:700 28px/1.1 "Archivo Narrow",sans-serif}}
.kpis span{{color:var(--muted);font-size:14px}}
table{{border-collapse:collapse;width:100%;font-size:15px}}
th,td{{text-align:left;padding:7px 10px 7px 0;border-bottom:1px solid var(--line);vertical-align:top}}
thead th{{font:700 13px/1.2 "Archivo Narrow",sans-serif;letter-spacing:.08em;text-transform:uppercase;color:var(--muted);border-bottom:2px solid var(--text)}}
td.num{{font-variant-numeric:tabular-nums;white-space:nowrap}}
small{{color:var(--muted)}}
.mk{{font-weight:700;white-space:nowrap}}
.mk.hit .sh{{color:var(--blue)}}
.mk.miss .sh{{color:var(--orange)}}
details{{background:var(--panel);border:1px solid var(--line);margin:8px 0}}
summary{{cursor:pointer;padding:12px 14px;font-weight:600;min-height:44px}}
.scroll{{overflow-x:auto;max-width:100%}}
details .scroll{{padding:0 14px 12px}}
html,body{{overflow-x:hidden}}
.vh{{position:absolute;width:1px;height:1px;overflow:hidden;clip:rect(0 0 0 0)}}
.note{{color:var(--muted);font-size:14px}}
.nav{{display:flex;flex-wrap:wrap;gap:6px 18px;align-items:center}}
.nav a{{min-height:44px;display:inline-flex;align-items:center}}
.nav .season{{margin-left:auto;font:700 12px/1 "Archivo Narrow",sans-serif;letter-spacing:.1em;text-transform:uppercase;color:var(--muted);border:1px solid var(--line);padding:6px 8px}}
h3{{font:700 17px/1.2 "Archivo Narrow",sans-serif;letter-spacing:.04em;text-transform:uppercase;margin:20px 0 8px}}
footer{{margin-top:40px;border-top:1px solid var(--line);padding-top:12px;color:var(--muted);font-size:14px}}
{season_css}
ul{{max-width:72ch}}
@media (max-width:640px){{
  .kpis{{grid-template-columns:1fr 1fr}}
  h1{{font-size:28px}}
  table{{font-size:13px}}
  table.games thead{{display:none}}
  table.games tr{{display:block;border-bottom:1px solid var(--line);padding:6px 0}}
  table.games td{{display:flex;gap:10px;border:0;padding:2px 0}}
  table.games td::before{{content:attr(data-l);color:var(--muted);min-width:9.5em;font-size:13px}}
}}
</style>
</head>
<body>
<main class="wrap" id="main">
<nav class="top nav" aria-label="BARTOLO"><a href="/">&larr; BARTOLO</a><a href="/track-record" aria-current="page">Track record</a><a href="/method">Method</a><span class="season">2026 preseason projection</span></nav>
<h1>Track record</h1>
{season_html}
<h2 id="games">2026 game by game</h2>
<p class="lede">Every pregame expected-runs projection from the 2026 season that is on file, next to the final score. {n_all:,} games from {fmt_date(days[0]["date"])} to {fmt_date(days[-1]["date"])}, regular season and postseason. Nothing is left out for looking bad.</p>
<div class="kpis" role="group" aria-label="2026 summary">
<div><b>{n_all:,}</b><span>Games graded</span></div>
<div><b>{h_all:,}</b><span>Expected winner won</span></div>
<div><b>{pct(h_all, n_all)}</b><span>Expected winner won, share</span></div>
<div><b>{e_all:.2f}</b><span>Average miss on total runs</span></div>
</div>
<p class="note">How to read it: a game counts as <b>HIT</b> (blue filled circle) when the team BARTOLO expected to score more runs won, and <b>MISS</b> (orange X) when it lost. &ldquo;Average miss on total runs&rdquo; is the gap between expected total runs and actual total runs, averaged over games.</p>

<h3>By month</h3>
<div class="scroll"><table>
<thead><tr><th scope="col">Month</th><th scope="col">Days</th><th scope="col">Games</th><th scope="col">Expected winner won</th><th scope="col">Share</th><th scope="col">Avg total-runs miss</th><th scope="col">Projection</th></tr></thead>
<tbody>{"".join(mrows)}</tbody>
<tfoot><tr><th scope="row">All 2026</th><td>{len(days)}</td><td>{n_all:,}</td><td>{h_all:,}</td><td>{pct(h_all, n_all)}</td><td>{e_all:.2f}</td><td></td></tr></tfoot>
</table></div>

<h3>Where the game projections come from</h3>
<ul>
<li><b>Locked ({n_l:,} games, {pct(h_l, n_l)}).</b> The daily archived copy of that day&rsquo;s projections, July 2 on.</li>
<li><b>Recovered ({n_r:,} games, {pct(h_r, n_r)}).</b> For June 3 to July 1, the last version of the projections saved to this site&rsquo;s history <i>before</i> each game&rsquo;s first pitch. Nothing was recomputed after the fact; anything saved after first pitch was thrown out.</li>
<li><b>Postseason.</b> {n_p} games, expected winner won {h_p} ({pct(h_p, n_p)}).</li>
</ul>
<p class="note">Known limits, stated up front: no game projections are stored for March 25 to June 2 or for most of June, so those games are not here. The locked daily copies were last saved after first pitch; a spot check of 72 games found 5 small edits after first pitch, none of which changed the expected winner. Final scores come from MLB&rsquo;s public stats feed; {corrected} finals that this site had stored before a game ended were corrected. Games left out: {exc.get("Postponed", 0)} postponed, {exc.get("Cancelled", 0)} cancelled, {exc.get("not on MLB schedule for this date", 0)} stale rows for games not played that day.</p>

<h3>Every game</h3>
<p class="note">Open a month to see each game. Expected runs and finals are away - home.</p>
{"".join(details)}

<h2>Data</h2>
<p><a href="data/track_record_2026_xruns.json" download>Download the full 2026 game record</a> (one row per game, in JSON), with every excluded game and every corrected final listed. Season numbers: <a href="data/track_summary.json" download>track_summary.json</a>, 2026 teams: <a href="data/track_2026.json" download>track_2026.json</a>, big calls: <a href="data/called_it.json" download>called_it.json</a>.</p>
<footer>Methods and data rules: see <a href="/method">Method</a>. Last updated: December 16, 2026.
<!-- TODO [Sean]: Duet footer also links FAQ; no /faq page exists yet (13.6 Brief 13), so the link is left out until it does. -->
</footer>
<p class="top"><a href="/">&larr; Back to BARTOLO</a></p>
</main>
</body>
</html>
"""
    OUT.write_text(html)
    print(f"wrote {OUT} games={n_all} hits={h_all} ({pct(h_all, n_all)}) months={len(months)}")


if __name__ == "__main__":
    main()
