#!/usr/bin/env python3
"""Season-level part of track-record.html (D4 staging, Dec 17 2026).

Copy: Duet W7 "Track record and Method page copy" (Dec 17), 13.6 Brief 11.
Data: data/track_summary.json (13.4 Summary), data/track_2026.json (13.4 Team detail 2026, finals re-checked vs MLB),
      data/called_it.json (34 calls, outcomes re-checked vs MLB standings).
Colorblind-safe: up = blue triangle + word, down = orange triangle + word, same = grey diamond + word. Never color alone.
Imported by scripts/build_track_record_2026.py; returns (css, html).
"""
import json
from html import escape
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent

CSS = """
.sub{color:var(--muted);font-size:14px;margin-top:-4px}
.defs{background:var(--panel);border:1px solid var(--line);padding:10px 16px;max-width:72ch}
.defs dt{font-weight:700;margin-top:6px}
.defs dd{margin:0 0 6px 0;color:var(--text)}
tr.total th,tr.total td{font-weight:700;border-top:2px solid var(--text)}
tr.aside th,tr.aside td{color:var(--muted)}
.shape{font-weight:700;white-space:nowrap}
.shape.up .sh{color:var(--blue)}
.shape.down .sh{color:var(--orange)}
.shape.same .sh{color:#9a9a9a}
.cmp{border:1px dashed var(--line);padding:4px 16px 12px;margin-top:10px}
.cmp .tag{display:inline-block;font:700 12px/1 "Archivo Narrow",sans-serif;letter-spacing:.1em;text-transform:uppercase;border:1px solid var(--muted);color:var(--muted);padding:4px 6px;margin-top:12px}
.calls li{margin:4px 0}
"""


def f2(x):
    return "&ndash;" if x is None else f"{x:.2f}"


def shape(s, label):
    if s == "up":
        return f'<span class="shape up"><span class="sh" aria-hidden="true">&#9650;</span> {label}</span>'
    if s == "down":
        return f'<span class="shape down"><span class="sh" aria-hidden="true">&#9660;</span> {label}</span>'
    if s == "same":
        return f'<span class="shape same"><span class="sh" aria-hidden="true">&#9670;</span> {label}</span>'
    return '<span class="shape">n/a</span>'


def rec(y):
    s = f'{y["lean_right"]}-{y["lean_wrong"]}'
    if y.get("no_calls"):
        s += f', {y["no_calls"]} no-call'
    return s


def build():
    S = json.loads((ROOT / "data" / "track_summary.json").read_text())
    T = json.loads((ROOT / "data" / "track_2026.json").read_text())
    C = json.loads((ROOT / "data" / "called_it.json").read_text())

    yrs = {y["year"]: y for y in S["years"]}
    tot = S["totals"]["2021-26"]
    # Duet build checks (13.6 Brief 11) enforced here so a bad data edit fails the build.
    assert (tot["teams"], tot["lean_right"], tot["lean_wrong"], tot["no_calls"]) == (178, 95, 82, 1)
    assert (tot["big_right"], tot["big_wrong"], tot["bartolo_mae"], tot["market_mae"]) == (29, 18, 7.94, 7.99)
    assert rec(yrs[2022]) == "19-10, 1 no-call"
    assert yrs[2019]["whose"] != "BARTOLO" and not yrs[2019]["counted"]
    counted = [y for y in S["years"] if y.get("counted")]
    assert sum(y["teams"] for y in counted) == tot["teams"]
    assert sum(y["lean_right"] for y in counted) == tot["lean_right"]

    rows = []
    for yr in (2026, 2025, 2024, 2023, 2022, 2021):
        y = yrs[yr]
        rows.append(f'<tr><th scope="row">{yr}</th><td class="num">{y["teams"]}</td><td class="num">{f2(y["bartolo_mae"])}</td>'
                    f'<td class="num">{f2(y["market_mae"])}</td><td class="num">{rec(y)}</td><td class="num">{y["big_right"]}-{y["big_wrong"]}</td></tr>')
    rows.append(f'<tr class="total"><th scope="row">2021-26</th><td class="num">{tot["teams"]}</td><td class="num">{f2(tot["bartolo_mae"])}</td>'
                f'<td class="num">{f2(tot["market_mae"])}</td><td class="num">{rec(tot)}</td><td class="num">{tot["big_right"]}-{tot["big_wrong"]}</td></tr>')
    y = yrs[2020]
    rows.append(f'<tr class="aside"><th scope="row">2020</th><td class="num">{y["teams"]}</td><td class="num">{f2(y["bartolo_mae"])}</td>'
                f'<td class="num">{f2(y["market_mae"])}</td><td class="num">{rec(y)}</td><td class="num">{y["big_right"]}-{y["big_wrong"]}</td></tr>')
    rows.append('<tr class="aside"><th scope="row">2019</th><td colspan="5">Not ours (outside average, not counted)</td></tr>')

    bm = "".join(f'<tr><th scope="row">{yr}</th><td>{escape(a)}</td><td>{escape(b)}</td></tr>' for yr, a, b in S["biggest_misses"])

    teams = T["teams"]
    trs = []
    for t in sorted(teams, key=lambda t: t["name"]):
        if t["bartolo_pre"] is None:
            trs.append(f'<tr><td data-l="Team">{escape(t["name"])}</td><td data-l="Our projection" class="num">&ndash;</td>'
                       f'<td data-l="Final wins" class="num">{t["final_wins"]}</td><td data-l="Gap" class="num">&ndash;</td>'
                       f'<td data-l="Result">Not counted (preseason cell unusable)</td></tr>')
        else:
            g = t["gap"]
            trs.append(f'<tr><td data-l="Team">{escape(t["name"])}</td><td data-l="Our projection" class="num">{t["bartolo_pre"]:.1f}</td>'
                       f'<td data-l="Final wins" class="num">{t["final_wins"]}</td><td data-l="Gap" class="num">{g:+.1f}</td>'
                       f'<td data-l="Result">{shape(t["shape"], t["label"])}</td></tr>')
    n_used = sum(1 for t in teams if t["bartolo_pre"] is not None)
    mae26 = sum(abs(t["gap"]) for t in teams if t["gap"] is not None) / n_used
    assert round(mae26, 2) == yrs[2026]["bartolo_mae"], "2026 team rows disagree with the summary"

    cmp_span = "".join(f'<tr><th scope="row">{escape(r["system"])}, {escape(r["years"])}</th><td class="num">{r["teams"]}</td>'
                       f'<td class="num">{f2(r["bartolo"])}</td><td class="num">{f2(r["outside"])}</td><td class="num">{f2(r["market"])}</td></tr>'
                       for r in S["compare"]["span"])
    cmp_year = "".join(f'<tr><th scope="row">{escape(r.get("label", str(r["year"])))}</th><td class="num">{f2(r["bartolo"])}</td>'
                       f'<td class="num">{f2(r["pecota"])}</td><td class="num">{f2(r["fangraphs"])}</td><td class="num">{f2(r["davenport"])}</td>'
                       f'<td class="num">{f2(r["market"])}</td></tr>' for r in S["compare"]["by_year"])

    calls = C["calls"]
    misses = [c for c in calls if not c[5]]
    hits = [c for c in calls if c[5]]
    assert len(calls) == 34 and len(hits) == 14 and len(misses) == 20

    def li(c, hit):
        m = ('<span class="mk hit"><span class="sh" aria-hidden="true">&#9679;</span> HIT</span>' if hit else
             '<span class="mk miss"><span class="sh" aria-hidden="true">&#10005;</span> MISS</span>')
        return f'<li>{m} <b>{escape(c[3])}</b> <small>({escape(c[1])})</small>. Result: {escape(c[4])}.</li>'

    html = f"""
<!-- D4 staging (Dec 17): season-level copy from Duet W7 TRM doc + 13.6 Brief 11. Numbers from the 13.4 Sheet via data/track_summary.json.
TODO [Sean]: whether the Called-it section stays on Track record (Duet: open for Sean).
TODO [Sean]: "Preseason win-total card, 2026: 12-5" held back; not checkable from repo data and the 2026 win-total calls in the called-it list go 9-4.
TODO: per-team rows for 2020-2025 (data/track_teams.json from the 13.4 Team detail tab) not built: the tab isn't in the repo yet. 2026 rows are in data/track_2026.json.
TODO: "Last updated" uses Duet's 13.4 read date (Dec 16 2026); swap to the Sheet export date when known. -->
<p class="lede">Every season BARTOLO has projected in full, next to what happened. We count every team, not just the good calls.</p>
<dl class="defs">
<dt>Two ways we score it</dt>
<dd><b>Miss:</b> the average gap, in wins, between our preseason projection and the final record. Lower is better.</dd>
<dd><b>Vs the total:</b> how often the team finished on our side of the preseason betting total. When our number and the total were within 0.05 wins, we call it a no-call and don&rsquo;t count it.</dd>
</dl>

<h2 id="record">The record</h2>
<div class="scroll"><table>
<caption class="vh">BARTOLO preseason win projections by season</caption>
<thead><tr><th scope="col">Year</th><th scope="col">Teams</th><th scope="col">Our miss</th><th scope="col">Market miss</th><th scope="col">Vs the total</th><th scope="col">Calls 3+ wins off the total</th></tr></thead>
<tbody>{"".join(rows)}</tbody>
</table></div>
<ul class="note">
<li>2020 was a 60-game season. The projections and totals were made for 162 games, so final records are scaled to 162. It&rsquo;s shown, but kept out of the six-season total.</li>
<li>2019 isn&rsquo;t BARTOLO. That year&rsquo;s numbers were an average of four outside systems, so we show the year for completeness and don&rsquo;t count it.</li>
<li>2026 counts 28 teams. Two preseason cells in the workbook (Athletics, Tigers) are unusable, so we leave them out rather than guess.</li>
</ul>

<h2>What this does and doesn&rsquo;t show</h2>
<p>Over six full seasons, BARTOLO and the betting market were about equally accurate: an average miss of 7.94 wins against the market&rsquo;s 7.99. Against the total, BARTOLO went 95-82 (54%). A coin would do that about 1 time in 5, so the six-year record is promising, not proven.</p>
<p>Almost all of the edge is 2026. That year BARTOLO missed by 6.63 wins against the market&rsquo;s 7.93, went 18-10 against the total, and 13-2 when it disagreed with the total by 3 or more wins. From 2021 to 2025, BARTOLO was slightly less accurate than the market every year, by 0.1 to 0.3 wins. 2023 was a losing year (14-16).</p>

<h2>Biggest misses, every year</h2>
<p>We list them because a track record without its misses isn&rsquo;t a track record.</p>
<div class="scroll"><table>
<thead><tr><th scope="col">Year</th><th scope="col">Biggest misses (our projection, final wins)</th><th scope="col">Closest calls</th></tr></thead>
<tbody>{bm}</tbody>
</table></div>

<details><summary>2026, every team: our preseason projection vs final wins ({n_used} counted, average miss {mae26:.2f})</summary>
<div class="scroll"><p class="note">Gap = final wins minus our projection. <b>&#9650; beat</b> = finished more than 2 wins above us, <b>&#9660; short</b> = more than 2 below, <b>&#9670; about right</b> = within 2.</p>
<table class="games"><caption class="vh">2026 preseason projection vs final, all 30 teams</caption>
<thead><tr><th scope="col">Team</th><th scope="col">Our projection</th><th scope="col">Final wins</th><th scope="col">Gap</th><th scope="col">Result</th></tr></thead>
<tbody>{"".join(trs)}</tbody></table></div></details>

<h2 id="compare">How we compare (for comparison only)</h2>
<div class="cmp">
<span class="tag">Comparison only, not ours</span>
<p>Outside projection systems are shown so you can judge BARTOLO against them. They are not ours and never count in our record. Each comparison uses only the teams where both numbers exist.</p>
<div class="scroll"><table>
<thead><tr><th scope="col">Years</th><th scope="col">Teams</th><th scope="col">BARTOLO miss</th><th scope="col">Outside system&rsquo;s miss</th><th scope="col">Market miss</th></tr></thead>
<tbody>{cmp_span}</tbody></table></div>
<p class="note">There is no PECOTA number for 2026 and no FanGraphs number for 2022 to 2024 in our records, so those years are left out of those comparisons.</p>
<h3>By year</h3>
<div class="scroll"><table>
<thead><tr><th scope="col">Year</th><th scope="col">BARTOLO</th><th scope="col">PECOTA</th><th scope="col">FanGraphs</th><th scope="col">Davenport</th><th scope="col">Market</th></tr></thead>
<tbody>{cmp_year}</tbody></table></div>
<p>Plain reading: BARTOLO&rsquo;s miss was lower than PECOTA&rsquo;s and Davenport&rsquo;s over the full span and about the same as FanGraphs&rsquo;. The betting market was the toughest benchmark: over 2021-2025 it beat everyone, BARTOLO included.</p>
</div>

<h2 id="called-it">Big calls, every one counted</h2>
<p>{len(calls)} calls, {len(hits)} hits and {len(misses)} misses. Misses first.</p>
<ul class="calls">{"".join(li(c, False) for c in misses)}{"".join(li(c, True) for c in hits)}</ul>
<p class="note">Outcomes checked against MLB&rsquo;s final regular-season standings for 2025 and 2026.</p>
"""
    return CSS, html
