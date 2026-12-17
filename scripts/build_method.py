#!/usr/bin/env python3
"""Build method.html (/method): how BARTOLO works (D4 staging, Dec 17 2026).

Copy: Duet W7 "Track record and Method page copy" (Dec 17), 13.6 Brief 12.
Rules: plain English first; "Show the details" lines render only when data/method.json marks them signed_off (Sean);
unsigned lines render nothing (no placeholder). No exact constants, blend weights or outside-system names in served copy.
usage: python3 scripts/build_method.py
"""
import codecs
import json
import re
from html import escape
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
OUT = ROOT / "method.html"

PLAIN = [
    "BARTOLO starts with players. For each one, it looks at the last few seasons, weights the recent ones more, and pulls the numbers toward league average when the sample is small. It adjusts for age and for the parks a player played in.",
    "Players add up to a lineup and a pitching staff. Those become runs scored and runs allowed per game, and runs become wins. That's the season projection.",
    "For a single game, BARTOLO adds what's known that day: the lineups, the starting pitchers, how tired each bullpen is, the weather and the park.",
]
RULES = [
    ("We test before we use.", "A change goes into BARTOLO only after it beats the old version on seasons it hasn't seen. We write down the test and the bar before looking at the answer."),
    ("We publish the misses.", 'The <a href="/track-record">Track record</a> page shows every team, every year, including the ones we got badly wrong.'),
]
DOESNT = [
    "It doesn't know about injuries, trades or call-ups until they happen.",
    "It doesn't claim to beat the betting market over the long run. Over six seasons it has been about as accurate as the market, with a clearly better 2026.",
]
# Names kept rot13-encoded so this file itself never contains them (live site grep must stay at 0).
BANNED = re.compile("|".join(codecs.decode(n, "rot13") for n in ("fgrnzre", "bbcfl", "mvcf", r"\ongp\o", r"gur ong\o")), re.I)


def ent(s):
    return escape(s, quote=False).replace("'", "&rsquo;")


def main():
    M = json.loads((ROOT / "data" / "method.json").read_text())
    signed = [l for l in M["lines"] if l.get("signed_off")]
    pending = [l for l in M["lines"] if not l.get("signed_off")]
    details = ""
    if signed:
        items = "".join(f'<dt>{ent(l["head"])}</dt><dd>{ent(l["text"])}</dd>' for l in signed)
        details = (f'<h2 id="details">The details</h2><details><summary>Show the details</summary>'
                   f'<dl class="defs">{items}</dl></details>')
    todo = "\n".join(f'TODO [Sean] {l["head"]}: not signed off yet, hidden.' + (f' Flag: {l["sean_flag"]}' if l.get("sean_flag") else "")
                     for l in pending)

    html = f"""<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<meta name="robots" content="noindex,nofollow">
<title>How BARTOLO works | BARTOLO</title>
<meta name="description" content="How BARTOLO works, in plain English first and in detail below, including how every change is tested before it's used.">
<link rel="stylesheet" href="https://fonts.googleapis.com/css2?family=Archivo+Narrow:wght@400;600;700&family=Libre+Franklin:wght@400;600;700&display=swap">
<style>
:root{{--bg:#0a0e13;--panel:#141a22;--line:#2a3542;--text:#e8edf2;--muted:#9fb0c0;--blue:#56B4E9;--orange:#E69F00}}
*{{box-sizing:border-box}}
html,body{{overflow-x:hidden}}
body{{margin:0;background:var(--bg);color:var(--text);font:17px/1.6 "Libre Franklin",system-ui,sans-serif}}
a{{color:var(--blue)}}
.wrap{{max-width:780px;margin:0 auto;padding:24px 18px 60px}}
.nav{{display:flex;flex-wrap:wrap;gap:6px 18px;align-items:center}}
.nav a{{font:700 14px/1 "Archivo Narrow",sans-serif;letter-spacing:.08em;text-transform:uppercase;text-decoration:none;min-height:44px;display:inline-flex;align-items:center}}
.nav .season{{margin-left:auto;font:700 12px/1 "Archivo Narrow",sans-serif;letter-spacing:.1em;text-transform:uppercase;color:var(--muted);border:1px solid var(--line);padding:6px 8px}}
h1{{font:700 34px/1.1 "Archivo Narrow",sans-serif;letter-spacing:.02em;margin:14px 0 8px}}
h2{{font:700 22px/1.2 "Archivo Narrow",sans-serif;letter-spacing:.04em;text-transform:uppercase;margin:34px 0 10px;border-bottom:1px solid var(--line);padding-bottom:6px}}
.rules{{list-style:none;padding:0}}
.rules li{{background:var(--panel);border:1px solid var(--line);border-left:4px solid var(--blue);padding:10px 14px;margin:8px 0}}
.defs dt{{font-weight:700;margin-top:8px}}
.defs dd{{margin:0 0 8px 0}}
details{{background:var(--panel);border:1px solid var(--line);margin:8px 0;padding:0 14px}}
summary{{cursor:pointer;padding:12px 0;font-weight:600;min-height:44px}}
footer{{margin-top:40px;border-top:1px solid var(--line);padding-top:12px;color:var(--muted);font-size:15px}}
@media (max-width:640px){{h1{{font-size:28px}}}}
</style>
</head>
<body>
<main class="wrap" id="main">
<nav class="nav" aria-label="BARTOLO"><a href="/">&larr; BARTOLO</a><a href="/track-record">Track record</a><a href="/method" aria-current="page">Method</a><span class="season">2026 preseason projection</span></nav>
<h1>How BARTOLO works</h1>

<h2>In plain English</h2>
{"".join(f"<p>{ent(p)}</p>" for p in PLAIN)}
<p>Two rules sit on top of everything:</p>
<ul class="rules">{"".join(f"<li><b>{ent(h)}</b> {t.replace(chr(39), '&rsquo;')}</li>" for h, t in RULES)}</ul>

<h2>What BARTOLO doesn&rsquo;t do</h2>
<!-- TODO [Sean] CONFLICT, held back: Duet's first line "It doesn't use another system's projections inside its numbers. Outside systems appear only on the
Track record page, for comparison." The repo disagrees: live methodology.html says the win totals are a blend of several public systems alongside Sean's own,
and data/team_projections.json lists outside sources. Repo data wins until Sean says which is true for BARTOLO going forward. -->
<ul>{"".join(f"<li>{ent(x)}</li>" for x in DOESNT)}</ul>
{details}
<!-- Details section ("Show the details", 13.6 Brief 12): renders only lines Sean has signed off in data/method.json.
{todo} -->

<footer><a href="/track-record">Track record</a>
<!-- TODO: Duet footer also lists FAQ and Model card; those pages don't exist yet (13.6 Brief 13), so no links until they do. -->
</footer>
</main>
</body>
</html>
"""
    visible = re.sub(r"<!--.*?-->", "", html, flags=re.S)
    assert not BANNED.search(html), "projection-system name in method.html"
    assert "methodology index coming" not in visible.lower()
    assert "[Sean" not in visible, "[Sean] flag leaked into reader text"
    OUT.write_text(html)
    print(f"wrote {OUT} signed={len(signed)} pending={len(pending)}")


if __name__ == "__main__":
    main()
