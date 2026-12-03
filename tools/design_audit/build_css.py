"""Builds assets/retro.css: a hand-written base (fonts, palette, rules, tables) plus per-selector overrides generated
from the audit (every in-scope selector with 6px+ corners, pills, drop shadows, glows/blur, decorative gradients)."""
import json, re
SCOPE = {"index.html", "playoff_futures.html", "props_dashboard.html", "sides_dashboard.html", "bet_tracker.html", "tracker.html", "methodology.html"}
KEEP_GRADIENT = {".tcmp-track"}   # diverging scale legend: encodes values, kept
rows = [r for r in json.load(open("/home/claude/design_audit/instances.json")) if r["page"] in SCOPE and not r["selector"].startswith(("inline", "<link", "emoji"))]
def clean(sel):
    sel = re.sub(r"/\*.*?\*/", "", sel, flags=re.S)
    sel = sel.split("*/")[-1]
    return " ".join(sel.split()).strip(" ;")
buckets = {"radius": set(), "shadow": set(), "glow": set(), "grad": set()}
for r in rows:
    s = clean(r["selector"])
    if not s or s.startswith("@") or s in (":root", "body", "html, body", "*"): continue
    if r["tell"] in ("rounded corner 6px+", "pill shape") and "50%" not in r["decl"]: buckets["radius"].add(s)
    elif r["tell"] == "drop shadow": buckets["shadow"].add(s)
    elif r["tell"] == "glow / blur": buckets["glow"].add(s)
    elif r["tell"] == "soft gradient" and s not in KEEP_GRADIENT: buckets["grad"].add(s)
base = open("/home/claude/design_audit/retro_base.css").read()
gen = ["", "/* ---- generated from the design audit: every flagged in-scope selector ---- */"]
def emit(sels, decl):
    sels = sorted(sels)
    for i in range(0, len(sels), 12): gen.append(",\n".join(sels[i:i + 12]) + " { " + decl + " }")
emit(buckets["radius"], "border-radius: 2px !important;")
emit(buckets["shadow"], "box-shadow: none !important;")
emit(buckets["glow"], "text-shadow: none !important; backdrop-filter: none !important;")
emit(buckets["grad"], "background-image: none !important;")
open("/home/claude/mlb-tracker/assets/retro.css", "w").write(base + "\n".join(gen) + "\n")
print({k: len(v) for k, v in buckets.items()})
