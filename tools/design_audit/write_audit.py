import json, re, collections
R = json.load(open("/home/claude/design_audit/instances.json"))
SCOPE = {"index.html", "playoff_futures.html", "props_dashboard.html", "sides_dashboard.html", "bet_tracker.html", "tracker.html", "methodology.html"}
OUT = {"sim.html": "out of scope: Kentucky Derby sim (separate product)", "embed.html": "out of scope: internal embed builder (Sean only)",
       "pf_embtool/embed.html": "out of scope: internal embed builder (Sean only)", "hr_derby_2026_odds_board.html": "out of scope: July HR Derby archive page",
       "hr_derby_2026_r1_props.html": "out of scope: July HR Derby archive page", "hr_derby_2026_exacta_grid.html": "out of scope: July HR Derby archive page"}
SHOT = {"index.html": "before_index_desk.png", "playoff_futures.html": "before_playoff_futures_desk.png", "props_dashboard.html": "before_props_dashboard_desk.png",
        "sides_dashboard.html": "before_sides_dashboard_desk.png", "bet_tracker.html": "before_bet_tracker_desk.png", "tracker.html": "before_tracker_desk.png",
        "methodology.html": "before_methodology_desk.png", "sim.html": "before_sim_desk.png", "embed.html": "before_embed_desk.png",
        "hr_derby_2026_odds_board.html": "before_hr_derby_2026_odds_board_desk.png", "hr_derby_2026_r1_props.html": "before_hr_derby_2026_r1_props_desk.png", "hr_derby_2026_exacta_grid.html": "before_hr_derby_2026_exacta_grid_desk.png", "pf_embtool/embed.html": "before_pf_embtool_embed_desk.png"}
GLYPH = set("✓✗✕★⚠")
css = open("/home/claude/mlb-tracker/assets/retro.css").read()
def status(r):
    p, t, s = r["page"], r["tell"], r["selector"]
    if p not in SCOPE: return OUT[p]
    if t == "emoji icon":
        chars = set(re.sub(r"[\ufe0f ]", "", r["decl"].split(" | ")[0]))
        return "kept: typographic glyph (check, cross, star, warning), period-correct" if chars <= GLYPH else "not CSS: emoji in markup/JS, parked (POST_LAUNCH.md)"
    if t == "webfont load": return "fixed: font request swapped" if r["line"] < 20 else "kept: Inter for Action PRO export cards (inline styles), parked"
    if s.startswith("inline"): return "not CSS-reachable: inline style, parked"
    if ".tcmp-track" in s: return "kept: diverging scale legend encodes values"
    if t in ("rounded corner 6px+", "pill shape") and "50%" in r["decl"]: return "kept: status dot / logo circle"
    if t == "font: Inter/system-ui stack":
        if p == "index.html" and ".apx" in s: return "kept: Action PRO export cards, parked"
        return "fixed: retro.css body/display fonts"
    if t == "purple/blue default accent": return "fixed: retro.css period inks"
    return "fixed: retro.css override"
lines = ["# BARTOLO design audit: generic-AI tells (Dec 2 2026)", "",
 "Rule (Sean, Dec 2): nothing shipped should look typical AI/Claude-coded; target a tasteful 90s / early-2000s look (agate box scores,",
 "scoreboard, early-00s sports web) that stays fast, responsive and accessible. Scan: design_audit/instances.py over every public page",
 "(CSS rules in <style>, inline styles, font requests, emoji). Screenshots: before_<page>_desk.png / _mob.png per page (live site, Dec 2-3).", "",
 "Not found anywhere: centered hero with pill badge (header is left-aligned logo + wordmark). Filler microcopy: one line,",
 "index.html line 2753 \"Full methodology index coming — ping @SeanZerillo with questions\" (copy change, parked).", "",
 "## Summary by page and tell", "", "| page | tell | count | fixed | kept on purpose | parked / out of scope | screenshot |", "|---|---|---|---|---|---|---|"]
c = collections.defaultdict(lambda: [0, 0, 0, 0])
for r in R:
    st = status(r); k = (r["page"], r["tell"]); c[k][0] += 1
    c[k][1 if st.startswith("fixed") else 2 if st.startswith("kept") else 3] += 1
for (p, t), v in sorted(c.items()): lines.append(f"| {p} | {t} | {v[0]} | {v[1]} | {v[2]} | {v[3]} | {SHOT.get(p, SHOT['embed.html'])} |")
tot = [sum(v[i] for v in c.values()) for i in range(4)]
lines += [f"| **all** | | **{tot[0]}** | **{tot[1]}** | **{tot[2]}** | **{tot[3]}** | |", "", "## Every instance", "",
          "| page | line | selector | tell | declaration / text | status |", "|---|---|---|---|---|---|"]
esc = lambda x: x.replace("|", "\\|").replace("\n", " ")
for r in sorted(R, key=lambda r: (r["page"], r["line"])):
    lines.append(f"| {r['page']} | {r['line']} | `{esc(r['selector'][:70])}` | {r['tell']} | {esc(r['decl'][:70])} | {status(r)} |")
open("/home/claude/mlb-tracker/DESIGN_AUDIT_2026-12-02.md", "w").write("\n".join(lines) + "\n")
print(tot)
