#!/usr/bin/env python3
"""Build the six remaining BARTOLO staging pages (D4 staging, Dec 17 2026).

Copy: Duet W7 "BARTOLO page copy, remaining six pages" (Dec 17 ~12:30 AM), 13.6 Briefs 3, 6-10.
Writes: win-totals.html, teams.html, team/<CODE>.html (30), players.html, playoff-odds.html, awards.html,
        and the offseason "What BARTOLO is" block inside index.html (between BARTOLO-HOME markers) + noindex on index.html.
Rules: noindex on every page; anything marked [2027 run] in the copy is not shown (before-the-run copy only);
       [Sean] lines stay in HTML comments; no projection-system names; numbers come from repo data files:
       data/track_summary.json (Home line), data/track_2026.json (2026 cards + header strip; Sean's posted Mar 18 numbers since Dec 17),
       data/track_teams.json (2021-26 record per team), data/_fg_ytd.json (2026 final player lines).
Colorblind-safe marks: blue triangle up + word, orange triangle down + word, grey diamond + word.
usage: python3 scripts/build_d4_pages.py
"""
import codecs
import json
import re
from html import escape
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
D = ROOT / "data"
BANNED = re.compile("|".join(codecs.decode(n, "rot13") for n in ("fgrnzre", "bbcfl", "mvcf", r"\ongp\o", r"gur ong\o")), re.I)

SUM = json.loads((D / "track_summary.json").read_text())
T26 = json.loads((D / "track_2026.json").read_text())
TT = {t["team"]: t for t in json.loads((D / "track_teams.json").read_text())["teams"]}
MADE = SUM["made"]


def ent(s):
    return escape(s, quote=False).replace("'", "&rsquo;")


CSS = """
:root{--bg:#0a0e13;--panel:#141a22;--line:#2a3542;--text:#e8edf2;--muted:#9fb0c0;--blue:#56B4E9;--orange:#E69F00}
*{box-sizing:border-box}
html,body{overflow-x:hidden}
body{margin:0;background:var(--bg);color:var(--text);font:17px/1.6 "Libre Franklin",system-ui,sans-serif}
a{color:var(--blue)}
.wrap{max-width:900px;margin:0 auto;padding:24px 18px 60px}
.nav{display:flex;flex-wrap:wrap;gap:0 16px;align-items:center}
.nav a{font:700 14px/1 "Archivo Narrow",sans-serif;letter-spacing:.08em;text-transform:uppercase;text-decoration:none;min-height:44px;display:inline-flex;align-items:center}
.nav a[aria-current]{color:var(--text);border-bottom:3px solid var(--blue)}
.strip{display:flex;flex-wrap:wrap;gap:6px 10px;align-items:center;margin:8px 0 0;padding:8px 0;border-top:1px solid var(--line);border-bottom:1px solid var(--line);font:700 13px/1 "Archivo Narrow",sans-serif;letter-spacing:.08em;text-transform:uppercase}
.strip .season{color:var(--muted);border:1px solid var(--line);padding:6px 8px}
.chip{border:1px solid var(--line);padding:6px 8px;white-space:nowrap}
h1{font:700 34px/1.1 "Archivo Narrow",sans-serif;letter-spacing:.02em;margin:18px 0 8px}
h2{font:700 22px/1.2 "Archivo Narrow",sans-serif;letter-spacing:.04em;text-transform:uppercase;margin:34px 0 10px;border-bottom:1px solid var(--line);padding-bottom:6px}
.lede{font-size:19px}
.empty{background:var(--panel);border:1px dashed var(--line);padding:14px 16px;color:var(--muted)}
.btn{display:inline-flex;align-items:center;min-height:44px;padding:0 14px;border:2px solid var(--blue);font:700 14px/1 "Archivo Narrow",sans-serif;letter-spacing:.08em;text-transform:uppercase;text-decoration:none;margin:4px 8px 4px 0}
.sh-up{color:var(--blue)} .sh-down{color:var(--orange)} .sh-same{color:#9a9a9a}
.mark{font-weight:700;white-space:nowrap}
.cards{display:grid;grid-template-columns:repeat(auto-fill,minmax(200px,1fr));gap:0;border-top:2px solid var(--text);border-left:1px solid var(--line)}
.card{border-right:1px solid var(--line);border-bottom:1px solid var(--line);padding:10px 12px;text-decoration:none;color:var(--text);display:block;min-height:44px}
.card .code{font:700 22px/1 "Archivo Narrow",sans-serif;letter-spacing:.06em;color:var(--blue)}
.card .nm{color:var(--muted);font-size:14px}
.card .l2{font-variant-numeric:tabular-nums}
table{border-collapse:collapse;width:100%;font-variant-numeric:tabular-nums;font-size:15px}
th,td{padding:6px 8px;border-bottom:1px solid var(--line);text-align:right;white-space:nowrap}
th:first-child,td:first-child{text-align:left;position:sticky;left:0;background:var(--bg)}
th{font:700 13px/1.2 "Archivo Narrow",sans-serif;letter-spacing:.06em;text-transform:uppercase;color:var(--muted);border-bottom:2px solid var(--text)}
.scroll{overflow-x:auto}
input[type=search]{width:100%;min-height:44px;font:inherit;background:var(--panel);color:var(--text);border:1px solid var(--line);padding:8px 12px}
footer{margin-top:40px;border-top:1px solid var(--line);padding-top:12px;color:var(--muted);font-size:15px}
footer a{margin-right:14px}
@media (max-width:640px){h1{font-size:28px}}
"""

NAV = [("/", "&larr; BARTOLO"), ("/win-totals", "Win totals"), ("/teams", "Teams"), ("/players", "Players"),
       ("/playoff-odds", "Playoff odds"), ("/awards", "Awards"), ("/track-record", "Track record"), ("/method", "Method")]

MARK = {"up": ("sh-up", "&#9650;"), "down": ("sh-down", "&#9660;"), "same": ("sh-same", "&#9670;")}


def strip():
    from collections import Counter
    c = Counter(t["shape"] for t in T26["teams"])
    return (f'<div class="strip" aria-label="2026 preseason projection vs final"><span class="season">2026 preseason projection</span>'
            f'<span class="chip"><span class="sh-up">&#9650;</span> {c["up"]} beat ours by more than 2 W</span>'
            f'<span class="chip"><span class="sh-down">&#9660;</span> {c["down"]} short by more than 2 W</span>'
            f'<span class="chip"><span class="sh-same">&#9670;</span> {c["same"]} within 2 W</span>'
            + (f'<span class="chip">{c[None]} no preseason number</span>' if c[None] else "") + '</div>')


def page(path, title, desc, current, body, depth=""):
    nav = "".join(f'<a href="{h}"' + (' aria-current="page"' if h == current else "") + f">{t}</a>" for h, t in NAV)
    html = f"""<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<meta name="robots" content="noindex,nofollow">
<title>{title}</title>
<meta name="description" content="{escape(desc)}">
<link rel="stylesheet" href="https://fonts.googleapis.com/css2?family=Archivo+Narrow:wght@400;600;700&family=Libre+Franklin:wght@400;600;700&display=swap">
<style>{CSS}</style>
</head>
<body>
<main class="wrap" id="main">
<nav class="nav" aria-label="BARTOLO">{nav}</nav>
{strip()}
{body}
<footer><a href="/method">Method</a><a href="/track-record">Track record</a><span>Data made {MADE}</span>
<!-- TODO: Duet footer also lists FAQ and Model card; those pages don't exist yet (13.6 Brief 13), so no links until they do. Data-made time: date only (track_summary.json has no time). --></footer>
</main>
</body>
</html>
"""
    check(path, html)
    p = ROOT / path
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(html)
    return html


def check(path, html):
    assert not BANNED.search(html), f"projection-system name in {path}"
    visible = re.sub(r"<!--.*?-->", "", html, flags=re.S)
    assert "[Sean" not in visible and "[2027 run]" not in visible, f"flag leaked into reader text: {path}"


def mark_words(t):
    if t["shape"] is None:
        return '<span class="mark">no preseason number</span>'
    cls, sym = MARK[t["shape"]]
    g = t["gap"]
    if t["shape"] == "up":
        w = f"beat by {g:.1f} W"
    elif t["shape"] == "down":
        w = f"short by {abs(g):.1f} W"
    else:
        w = f"about right ({'+' if g >= 0 else '&minus;'}{abs(g):.1f} W)"
    return f'<span class="mark"><span class="{cls}" aria-hidden="true">{sym}</span> {w}</span>'


def rec(tt):
    r = f'{tt["right"]}-{tt["wrong"]}'
    return r + (f' with {tt["no_calls"]} no-call' if tt["no_calls"] else "")


# ---------- Win totals ----------
def win_totals():
    body = """<h1>2027 win totals</h1>
<p class="lede">BARTOLO&rsquo;s 2027 win totals arrive in January. Last season&rsquo;s are on the <a href="/track-record">Track record</a> page.</p>
<!-- [2027 run] after-the-run lede + table (Team / BARTOLO "97.4 W" / Last change / When; sort by wins) hidden until the 2027 run posts. -->
<h2>How it updates</h2>
<p>Win totals move only when rosters move. When a team announces a signing or trade, BARTOLO reruns every team in the move and logs the change.</p>
<!-- TODO [Sean] held back until sign-off (13.1 row C6): "Rumors and reported deals don't count; a move counts once the team announces it." + the date the log starts. -->
<p>Teams not involved in a move can still shift by a few hundredths of a win from simulation noise. We only log changes of 0.1 wins or more.</p>
<h2>Change log (newest first)</h2>
<p class="empty">No changes yet. The first entry comes with the first announced move after the 2027 run.</p>
<!-- Build note: trigger = FOL wire.json official-transactions feed with the 6-EE dedupe rule (Brief 8). Log rows never edited; corrections are new rows. -->"""
    page("win-totals.html", "2027 win totals | BARTOLO", "BARTOLO's 2027 MLB win totals, with every change logged by the move that caused it.", "/win-totals", body)


# ---------- Teams + team pages ----------
def teams():
    cards = []
    for t in T26["teams"]:
        ours = "n/a" if t["bartolo_pre"] is None else f'{t["bartolo_pre"]:.1f}'
        cards.append(f'<a class="card" href="/team/{t["team"]}"><div class="code">{t["team"]}</div><div class="nm">{ent(t["name"])}</div>'
                     f'<div class="l2">2026: {ours} &rarr; {t["final_wins"]}</div><div>{mark_words(t)}</div></a>')
    body = f"""<h1>Teams</h1>
<p class="lede">Every club, with how BARTOLO&rsquo;s 2026 preseason number compared with the final record. 2027 numbers arrive in January.</p>
<!-- [2027 run] after-the-run lede and card ("2027: [wins] W &middot; playoffs [x]%" + one reason) hidden until the run. -->
<p class="sub" style="color:var(--muted);font-size:15px">Each card: our 2026 preseason wins &rarr; final wins. &#9650; the team beat our number by more than 2 wins, &#9660; fell short by more than 2, &#9670; within 2.</p>
<div class="cards">{"".join(cards)}</div>"""
    page("teams.html", "Teams | BARTOLO", "BARTOLO's projection for all 30 MLB teams and the reasons behind each number.", "/teams", body)
    for t in T26["teams"]:
        tt = TT[t["team"]]
        ours = "n/a" if t["bartolo_pre"] is None else f'{t["bartolo_pre"]:.1f}'
        yrs = "2021-26" if tt["seasons"] == 6 else "2021-26 (five seasons; no usable 2026 preseason number)"
        b = f"""<h1>{ent(t["name"])}</h1>
<p class="lede">BARTOLO on the {ent(t["name"])}, {yrs}: {rec(tt)} against the win total, average miss {tt["bartolo_mae"]:.1f} wins.</p>
<h2>2027 lineup and rotation</h2>
<p class="empty">2027 lineup and rotation come with the January run.</p>
<h2>Last 5 changes</h2>
<p class="empty">No changes yet. The first entry comes with the first announced move after the 2027 run.</p>
<h2>2026</h2>
<p>Preseason projection {ours} W &rarr; won {t["final_wins"]}. {mark_words(t)}</p>
<!-- TODO: year-by-year 2019-2026 rows (Duet: from data/track_teams.json) not in the repo yet; only the 2021-26 total and 2026 are shown. -->
<p><a href="/teams">All 30 teams</a></p>"""
        page(f"team/{t['team']}.html", f"{ent(t['name'])} | BARTOLO", f"BARTOLO's projection and track record for the {t['name']}.", "/teams", b)


# ---------- Players ----------
def players():
    Y = json.loads((D / "_fg_ytd.json").read_text())
    bat = [[r["PlayerName"], r["Team"], r["PA"], r["AVG"], r["OBP"], r["SLG"], r["HR"], r["wRC+"], r["WAR"]] for r in Y["bat"] if r.get("PA")]
    pit = [[r["PlayerName"], r["Team"], r["IP"], r["ERA"], r["FIP"], r["SO"], r["WAR"]] for r in Y["pit"] if r.get("IP")]
    bat.sort(key=lambda r: -r[2]); pit.sort(key=lambda r: -r[2])
    data = json.dumps({"bat": bat, "pit": pit}, separators=(",", ":"))
    body = f"""<h1>Players</h1>
<p class="lede">2026 final lines for every hitter and pitcher. 2027 projections come in January.</p>
<!-- [2027 run] "2027 BARTOLO" lines + ranges hidden. TODO [Sean] ranges depend on the C2 ranges brief. -->
<input type="search" id="q" placeholder="Search a player" aria-label="Search a player">
<h2>Hitters <small style="color:var(--muted);font-size:14px">2026 final</small></h2>
<div class="scroll"><table id="tb"><thead><tr><th>Player</th><th>Team</th><th>PA</th><th>AVG/OBP/SLG</th><th>HR</th><th>wRC+</th><th>WAR</th></tr></thead><tbody></tbody></table></div>
<h2>Pitchers <small style="color:var(--muted);font-size:14px">2026 final</small></h2>
<div class="scroll"><table id="tp"><thead><tr><th>Player</th><th>Team</th><th>IP</th><th>ERA</th><th>FIP</th><th>Strikeouts</th><th>WAR</th></tr></thead><tbody></tbody></table></div>
<!-- TODO: copy asks for pitcher K%; repo 2026 file has strikeouts but no batters faced, so strikeouts shown instead. Lists show the top 60 by PA / IP until searched. -->
<p style="color:var(--muted);font-size:15px">2026 regular season, data as of {Y["generated_at"][:10]}. Hitters sorted by plate appearances, pitchers by innings; search to find anyone.</p>
<script>
const P={data};
const f3=x=>x.toFixed(3).replace(/^0/,''),f1=x=>x.toFixed(1),f2=x=>x.toFixed(2);
const esc=s=>s.replace(/[&<>]/g,c=>({{'&':'&amp;','<':'&lt;','>':'&gt;'}})[c]);
function draw(){{const q=document.getElementById('q').value.trim().toLowerCase();
const fb=P.bat.filter(r=>!q||r[0].toLowerCase().includes(q)).slice(0,q?200:60);
const fp=P.pit.filter(r=>!q||r[0].toLowerCase().includes(q)).slice(0,q?200:60);
document.querySelector('#tb tbody').innerHTML=fb.map(r=>`<tr><td>${{esc(r[0])}}</td><td>${{r[1]}}</td><td>${{r[2]}}</td><td>${{f3(r[3])}}/${{f3(r[4])}}/${{f3(r[5])}}</td><td>${{r[6]}}</td><td>${{Math.round(r[7])}}</td><td>${{f1(r[8])}}</td></tr>`).join('');
document.querySelector('#tp tbody').innerHTML=fp.map(r=>`<tr><td>${{esc(r[0])}}</td><td>${{r[1]}}</td><td>${{r[2]}}</td><td>${{f2(r[3])}}</td><td>${{f2(r[4])}}</td><td>${{r[5]}}</td><td>${{f1(r[6])}}</td></tr>`).join('');}}
document.getElementById('q').addEventListener('input',draw);draw();
</script>"""
    page("players.html", "Players | BARTOLO", "BARTOLO projections for every MLB hitter and pitcher, with a range.", "/players", body)


def playoff_odds():
    body = """<h1>Playoff odds</h1>
<p class="lede">Playoff odds come with the 2027 projections in January.</p>
<!-- [2027 run] table (Division / Wild card / Playoffs / Pennant / World Series %, [N] sims from data/playoff_odds.json) hidden; Brief 9: show nothing else before the run. -->"""
    page("playoff-odds.html", "Playoff odds | BARTOLO", "Each MLB team's chance to make the playoffs, win the pennant and the World Series.", "/playoff-odds", body)


def awards():
    body = """<h1>Awards</h1>
<p class="lede">Award chances come in February.</p>
<!-- [2027 run] MVP / Cy Young / Rookie of the Year, AL and NL top 8 hidden; Brief 10: show nothing else before February.
TODO [Sean] the preseason award scripts were lost and need rebuilding from the A1 award-sim commit list before February (Brief 10). -->"""
    page("awards.html", "Awards | BARTOLO", "BARTOLO's chances for MVP, Cy Young and Rookie of the Year.", "/awards", body)


# ---------- Home block in index.html ----------
def home():
    t = SUM["totals"]["2021-26"]
    block = f"""<!-- BARTOLO-HOME start (built by scripts/build_d4_pages.py; Duet W7 Home copy, D4 staging) -->
<section id="bartolo-about" aria-label="What BARTOLO is" style="max-width:900px;margin:10px auto 14px;padding:12px 16px;border:1px solid var(--border);border-left:4px solid #56B4E9;background:var(--panel);font-family:'Libre Franklin',sans-serif;line-height:1.55">
<h2 style="font:700 20px/1.2 'Archivo Narrow',sans-serif;letter-spacing:.06em;text-transform:uppercase;margin:0 0 6px">What BARTOLO is</h2>
<p style="margin:0 0 8px">BARTOLO is a baseball projection model built by Sean Zerillo. It projects every player, then every game, then every season: runs, wins, playoff odds and awards. It has projected full seasons since 2020, and this site shows every one of those projections next to what happened, misses included.</p>
<p style="margin:0 0 10px"><a href="/track-record" style="display:inline-flex;align-items:center;min-height:44px;padding:0 12px;border:2px solid #56B4E9;font:700 14px/1 'Archivo Narrow',sans-serif;letter-spacing:.08em;text-transform:uppercase;text-decoration:none">See how it did, 2020 to 2026</a></p>
<h2 style="font:700 20px/1.2 'Archivo Narrow',sans-serif;letter-spacing:.06em;text-transform:uppercase;margin:10px 0 6px">2027 projections</h2>
<p style="margin:0 0 6px">2027 numbers arrive in January, after rosters settle. Until then, here&rsquo;s how 2026 went.</p>
<!-- [2027 run] "BARTOLO's 2027 numbers, last changed [date] after [move]." hidden until the run. -->
<p style="margin:0 0 10px"><a href="/win-totals" style="margin-right:16px">Win totals</a><a href="/playoff-odds" style="margin-right:16px">Playoff odds</a><a href="/awards" style="margin-right:16px">Awards</a><a href="/teams" style="margin-right:16px">Teams</a><a href="/players">Players</a></p>
<h2 style="font:700 20px/1.2 'Archivo Narrow',sans-serif;letter-spacing:.06em;text-transform:uppercase;margin:10px 0 6px">Track record in one line</h2>
<p style="margin:0 0 6px">From 2021 through 2026, BARTOLO&rsquo;s preseason win totals finished on the right side of the betting total for {t["lean_right"]} teams and the wrong side for {t["lean_wrong"]}, with {"one team" if t["no_calls"] == 1 else str(t["no_calls"]) + " teams"} where our number matched the total. On its strongest opinions, 3 wins or more off the total, it went {t["big_right"]}-{t["big_wrong"]}. Average miss: {t["bartolo_mae"]:.2f} wins, about the same as the market&rsquo;s {t["market_mae"]:.2f}.</p>
<p style="margin:0"><a href="/track-record">Every team, every year</a> &middot; <a href="/method">Method</a> &middot; <span style="color:var(--muted)">Data made {MADE}</span></p>
</section>
<!-- BARTOLO-HOME end -->
"""
    check("index-block", block)
    p = ROOT / "index.html"
    s = p.read_text()
    s = re.sub(r"<!-- BARTOLO-HOME start.*?<!-- BARTOLO-HOME end -->\n", "", s, flags=re.S)
    anchor = '  <div class="tabs" role="tablist">'
    assert s.count(anchor) == 1
    s = s.replace(anchor, block + anchor)
    if 'name="robots"' not in s[:3000]:
        s = s.replace('<meta charset="utf-8">', '<meta charset="utf-8">\n<meta name="robots" content="noindex,nofollow"><!-- D4 staging: remove noindex only when Sean OKs the new Home -->', 1)
    p.write_text(s)


if __name__ == "__main__":
    win_totals(); teams(); players(); playoff_odds(); awards(); home()
    print("built: win-totals, teams (+30 team pages), players, playoff-odds, awards, index.html home block")
