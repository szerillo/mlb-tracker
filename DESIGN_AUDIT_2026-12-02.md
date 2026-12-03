# BARTOLO design audit: generic-AI tells (Dec 2 2026)

Rule (Sean, Dec 2): nothing shipped should look typical AI/Claude-coded; target a tasteful 90s / early-2000s look (agate box scores,
scoreboard, early-00s sports web) that stays fast, responsive and accessible. Scan: design_audit/instances.py over every public page
(CSS rules in <style>, inline styles, font requests, emoji). Screenshots: before_<page>_desk.png / _mob.png per page (live site, Dec 2-3).

Not found anywhere: centered hero with pill badge (header is left-aligned logo + wordmark). Filler microcopy: one line,
index.html line 2753 "Full methodology index coming — ping @SeanZerillo with questions" (copy change, parked).

## Summary by page and tell

| page | tell | count | fixed | kept on purpose | parked / out of scope | screenshot |
|---|---|---|---|---|---|---|
| bet_tracker.html | emoji icon | 1 | 0 | 1 | 0 | before_bet_tracker_desk.png |
| bet_tracker.html | rounded corner 6px+ | 5 | 5 | 0 | 0 | before_bet_tracker_desk.png |
| embed.html | emoji icon | 16 | 0 | 0 | 16 | before_embed_desk.png |
| embed.html | font: Inter/system-ui stack | 1 | 0 | 0 | 1 | before_embed_desk.png |
| embed.html | rounded corner 6px+ | 10 | 0 | 0 | 10 | before_embed_desk.png |
| hr_derby_2026_exacta_grid.html | drop shadow | 1 | 0 | 0 | 1 | before_hr_derby_2026_exacta_grid_desk.png |
| hr_derby_2026_exacta_grid.html | font: Inter/system-ui stack | 1 | 0 | 0 | 1 | before_hr_derby_2026_exacta_grid_desk.png |
| hr_derby_2026_exacta_grid.html | pill shape | 1 | 0 | 0 | 1 | before_hr_derby_2026_exacta_grid_desk.png |
| hr_derby_2026_exacta_grid.html | rounded corner 6px+ | 1 | 0 | 0 | 1 | before_hr_derby_2026_exacta_grid_desk.png |
| hr_derby_2026_exacta_grid.html | soft gradient | 1 | 0 | 0 | 1 | before_hr_derby_2026_exacta_grid_desk.png |
| hr_derby_2026_odds_board.html | drop shadow | 1 | 0 | 0 | 1 | before_hr_derby_2026_odds_board_desk.png |
| hr_derby_2026_odds_board.html | font: Inter/system-ui stack | 1 | 0 | 0 | 1 | before_hr_derby_2026_odds_board_desk.png |
| hr_derby_2026_odds_board.html | pill shape | 2 | 0 | 0 | 2 | before_hr_derby_2026_odds_board_desk.png |
| hr_derby_2026_odds_board.html | rounded corner 6px+ | 2 | 0 | 0 | 2 | before_hr_derby_2026_odds_board_desk.png |
| hr_derby_2026_odds_board.html | soft gradient | 1 | 0 | 0 | 1 | before_hr_derby_2026_odds_board_desk.png |
| hr_derby_2026_r1_props.html | drop shadow | 1 | 0 | 0 | 1 | before_hr_derby_2026_r1_props_desk.png |
| hr_derby_2026_r1_props.html | font: Inter/system-ui stack | 1 | 0 | 0 | 1 | before_hr_derby_2026_r1_props_desk.png |
| hr_derby_2026_r1_props.html | pill shape | 1 | 0 | 0 | 1 | before_hr_derby_2026_r1_props_desk.png |
| hr_derby_2026_r1_props.html | rounded corner 6px+ | 1 | 0 | 0 | 1 | before_hr_derby_2026_r1_props_desk.png |
| hr_derby_2026_r1_props.html | soft gradient | 1 | 0 | 0 | 1 | before_hr_derby_2026_r1_props_desk.png |
| index.html | drop shadow | 9 | 9 | 0 | 0 | before_index_desk.png |
| index.html | emoji icon | 16 | 0 | 10 | 6 | before_index_desk.png |
| index.html | font: Inter/system-ui stack | 3 | 1 | 1 | 1 | before_index_desk.png |
| index.html | glow / blur | 4 | 4 | 0 | 0 | before_index_desk.png |
| index.html | pill shape | 15 | 11 | 3 | 1 | before_index_desk.png |
| index.html | purple/blue default accent | 5 | 5 | 0 | 0 | before_index_desk.png |
| index.html | rounded corner 6px+ | 64 | 61 | 1 | 2 | before_index_desk.png |
| index.html | soft gradient | 2 | 1 | 1 | 0 | before_index_desk.png |
| index.html | webfont load | 2 | 1 | 1 | 0 | before_index_desk.png |
| methodology.html | emoji icon | 1 | 0 | 1 | 0 | before_methodology_desk.png |
| methodology.html | font: Inter/system-ui stack | 1 | 1 | 0 | 0 | before_methodology_desk.png |
| methodology.html | purple/blue default accent | 1 | 1 | 0 | 0 | before_methodology_desk.png |
| methodology.html | rounded corner 6px+ | 1 | 1 | 0 | 0 | before_methodology_desk.png |
| pf_embtool/embed.html | emoji icon | 14 | 0 | 0 | 14 | before_pf_embtool_embed_desk.png |
| pf_embtool/embed.html | font: Inter/system-ui stack | 1 | 0 | 0 | 1 | before_pf_embtool_embed_desk.png |
| pf_embtool/embed.html | rounded corner 6px+ | 10 | 0 | 0 | 10 | before_pf_embtool_embed_desk.png |
| playoff_futures.html | drop shadow | 2 | 2 | 0 | 0 | before_playoff_futures_desk.png |
| playoff_futures.html | emoji icon | 8 | 0 | 8 | 0 | before_playoff_futures_desk.png |
| playoff_futures.html | font: Inter/system-ui stack | 1 | 1 | 0 | 0 | before_playoff_futures_desk.png |
| playoff_futures.html | pill shape | 1 | 0 | 1 | 0 | before_playoff_futures_desk.png |
| playoff_futures.html | rounded corner 6px+ | 8 | 8 | 0 | 0 | before_playoff_futures_desk.png |
| playoff_futures.html | soft gradient | 3 | 3 | 0 | 0 | before_playoff_futures_desk.png |
| props_dashboard.html | drop shadow | 3 | 3 | 0 | 0 | before_props_dashboard_desk.png |
| props_dashboard.html | pill shape | 3 | 3 | 0 | 0 | before_props_dashboard_desk.png |
| props_dashboard.html | purple/blue default accent | 3 | 3 | 0 | 0 | before_props_dashboard_desk.png |
| props_dashboard.html | rounded corner 6px+ | 10 | 10 | 0 | 0 | before_props_dashboard_desk.png |
| sides_dashboard.html | drop shadow | 1 | 1 | 0 | 0 | before_sides_dashboard_desk.png |
| sides_dashboard.html | pill shape | 2 | 2 | 0 | 0 | before_sides_dashboard_desk.png |
| sides_dashboard.html | purple/blue default accent | 3 | 3 | 0 | 0 | before_sides_dashboard_desk.png |
| sides_dashboard.html | rounded corner 6px+ | 7 | 7 | 0 | 0 | before_sides_dashboard_desk.png |
| sim.html | drop shadow | 2 | 0 | 0 | 2 | before_sim_desk.png |
| sim.html | emoji icon | 1 | 0 | 0 | 1 | before_sim_desk.png |
| sim.html | font: Inter/system-ui stack | 4 | 0 | 0 | 4 | before_sim_desk.png |
| sim.html | pill shape | 1 | 0 | 0 | 1 | before_sim_desk.png |
| sim.html | rounded corner 6px+ | 5 | 0 | 0 | 5 | before_sim_desk.png |
| tracker.html | pill shape | 1 | 1 | 0 | 0 | before_tracker_desk.png |
| tracker.html | rounded corner 6px+ | 10 | 10 | 0 | 0 | before_tracker_desk.png |
| tracker.html | webfont load | 1 | 1 | 0 | 0 | before_tracker_desk.png |
| **all** | | **279** | **159** | **28** | **92** | |

## Every instance

| page | line | selector | tell | declaration / text | status |
|---|---|---|---|---|---|
| bet_tracker.html | 15 | `.card` | rounded corner 6px+ | border-radius:10px | fixed: retro.css override |
| bet_tracker.html | 17 | `.controls` | rounded corner 6px+ | border-radius:10px | fixed: retro.css override |
| bet_tracker.html | 19 | `select,input[type=date],input[type=text]` | rounded corner 6px+ | border-radius:6px | fixed: retro.css override |
| bet_tracker.html | 20 | `.btn` | rounded corner 6px+ | border-radius:6px | fixed: retro.css override |
| bet_tracker.html | 21 | `.sec` | rounded corner 6px+ | border-radius:12px | fixed: retro.css override |
| bet_tracker.html | 113 | `emoji in markup/JS string` | emoji icon | ✓✗ \| slice.map(r=>`<tr><td class="l">${esc(r.date)}</td><td class | kept: typographic glyph (check, cross, star, warning), period-correct |
| embed.html | 9 | `body` | font: Inter/system-ui stack | font-family:Inter,system-ui,Arial,sans-serif | out of scope: internal embed builder (Sean only) |
| embed.html | 13 | `input[type=date],input[type=number]` | rounded corner 6px+ | border-radius:8px | out of scope: internal embed builder (Sean only) |
| embed.html | 15 | `.copy` | rounded corner 6px+ | border-radius:7px | out of scope: internal embed builder (Sean only) |
| embed.html | 18 | `.card` | rounded corner 6px+ | border-radius:10px | out of scope: internal embed builder (Sean only) |
| embed.html | 23 | `select` | rounded corner 6px+ | border-radius:6px | out of scope: internal embed builder (Sean only) |
| embed.html | 25 | `pre` | rounded corner 6px+ | border-radius:8px | out of scope: internal embed builder (Sean only) |
| embed.html | 30 | `.mview` | rounded corner 6px+ | border-radius:7px | out of scope: internal embed builder (Sean only) |
| embed.html | 36 | `.shot-chip` | rounded corner 6px+ | border-radius:7px | out of scope: internal embed builder (Sean only) |
| embed.html | 38 | `.shot-frame` | rounded corner 6px+ | border-radius:10px | out of scope: internal embed builder (Sean only) |
| embed.html | 44 | `emoji in markup/JS string` | emoji icon | 📱 \| <div class="sub">Pick a date, then hit <b>Copy</b> on the fu | out of scope: internal embed builder (Sean only) |
| embed.html | 68 | `emoji in markup/JS string` | emoji icon | 📋 \| <div><div class="m">📋 Full slate scoreboard</div><div class= | out of scope: internal embed builder (Sean only) |
| embed.html | 70 | `emoji in markup/JS string` | emoji icon | 📱 \| <a class="mview" id="slateMobile" target="_blank" rel="noope | out of scope: internal embed builder (Sean only) |
| embed.html | 77 | `emoji in markup/JS string` | emoji icon | 🏆 \| <div class="note">🏆 Player Futures — award models (one embed | out of scope: internal embed builder (Sean only) |
| embed.html | 150 | `inline <div class=bartolo-embed>` | rounded corner 6px+ | position:relative;z-index:2147483647;isolation:isolate;background:#0d1 | out of scope: internal embed builder (Sean only) |
| embed.html | 154 | `inline <div class=bartolo-embed>` | rounded corner 6px+ | position:relative;z-index:2147483647;isolation:isolate;background:#0d1 | out of scope: internal embed builder (Sean only) |
| embed.html | 181 | `emoji in markup/JS string` | emoji icon | ✓ \| const old=btn.textContent; btn.textContent='Copied ✓'; btn.c | out of scope: internal embed builder (Sean only) |
| embed.html | 209 | `emoji in markup/JS string` | emoji icon | 📱 \| <a class="mview" target="_blank" rel="noopener" href="${BASE | out of scope: internal embed builder (Sean only) |
| embed.html | 223 | `emoji in markup/JS string` | emoji icon | 🏆 \| <div><div class="m">🏆 ${m[1]}</div><div class="meta">award m | out of scope: internal embed builder (Sean only) |
| embed.html | 225 | `emoji in markup/JS string` | emoji icon | 📱 \| <a class="mview" target="_blank" rel="noopener" href="${BASE | out of scope: internal embed builder (Sean only) |
| embed.html | 233 | `emoji in markup/JS string` | emoji icon | 🏆 \| {label:"🏆 Full playoff board", meta:"bracket + series + reac | out of scope: internal embed builder (Sean only) |
| embed.html | 234 | `emoji in markup/JS string` | emoji icon | 📊 \| {label:"📊 Series win-prob row", meta:"current-round series c | out of scope: internal embed builder (Sean only) |
| embed.html | 235 | `emoji in markup/JS string` | emoji icon | 🗺 \| {label:"🗺️ Bracket only", meta:"bracket + reach % tables (no | out of scope: internal embed builder (Sean only) |
| embed.html | 236 | `emoji in markup/JS string` | emoji icon | 🎯 \| {label:"🎯 Edges", meta:"model vs market — pennant + World Se | out of scope: internal embed builder (Sean only) |
| embed.html | 237 | `emoji in markup/JS string` | emoji icon | 🧊 \| {label:"🧊 Pre-playoff board (frozen)", meta:"original pre-pl | out of scope: internal embed builder (Sean only) |
| embed.html | 238 | `emoji in markup/JS string` | emoji icon | 🧊 \| {label:"🧊 Pre-playoff bracket only (frozen)", meta:"frozen S | out of scope: internal embed builder (Sean only) |
| embed.html | 245 | `emoji in markup/JS string` | emoji icon | 📱 \| <a class="mview" target="_blank" rel="noopener" href="${o.sr | out of scope: internal embed builder (Sean only) |
| embed.html | 261 | `emoji in markup/JS string` | emoji icon | 📱 \| <a class="mview" target="_blank" rel="noopener" href="${PO_P | out of scope: internal embed builder (Sean only) |
| hr_derby_2026_exacta_grid.html | 22 | `html, body` | font: Inter/system-ui stack | font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, "H | out of scope: July HR Derby archive page |
| hr_derby_2026_exacta_grid.html | 26 | `.ff-widget` | drop shadow | box-shadow: 0 1px 3px rgba(0,0,0,0.04) | out of scope: July HR Derby archive page |
| hr_derby_2026_exacta_grid.html | 26 | `.ff-widget` | rounded corner 6px+ | border-radius: 8px | out of scope: July HR Derby archive page |
| hr_derby_2026_exacta_grid.html | 28 | `.ff-header` | soft gradient | background: linear-gradient(135deg, var(--header-bg) 0%, var(--header- | out of scope: July HR Derby archive page |
| hr_derby_2026_exacta_grid.html | 36 | `.ff-brand-check` | pill shape | border-radius:50% | out of scope: July HR Derby archive page |
| hr_derby_2026_odds_board.html | 25 | `html, body` | font: Inter/system-ui stack | font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, "H | out of scope: July HR Derby archive page |
| hr_derby_2026_odds_board.html | 29 | `.ff-widget` | drop shadow | box-shadow: 0 1px 3px rgba(0,0,0,0.04) | out of scope: July HR Derby archive page |
| hr_derby_2026_odds_board.html | 29 | `.ff-widget` | rounded corner 6px+ | border-radius: 8px | out of scope: July HR Derby archive page |
| hr_derby_2026_odds_board.html | 31 | `/* ---- Header ---- */ .ff-header` | soft gradient | background: linear-gradient(135deg, var(--header-bg) 0%, var(--header- | out of scope: July HR Derby archive page |
| hr_derby_2026_odds_board.html | 39 | `.ff-odds-status` | rounded corner 6px+ | border-radius:12px | out of scope: July HR Derby archive page |
| hr_derby_2026_odds_board.html | 42 | `.ff-odds-status .dot` | pill shape | border-radius:50% | out of scope: July HR Derby archive page |
| hr_derby_2026_odds_board.html | 47 | `.ff-brand-check` | pill shape | border-radius:50% | out of scope: July HR Derby archive page |
| hr_derby_2026_r1_props.html | 25 | `html, body` | font: Inter/system-ui stack | font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, "H | out of scope: July HR Derby archive page |
| hr_derby_2026_r1_props.html | 29 | `.ff-widget` | drop shadow | box-shadow: 0 1px 3px rgba(0,0,0,0.04) | out of scope: July HR Derby archive page |
| hr_derby_2026_r1_props.html | 29 | `.ff-widget` | rounded corner 6px+ | border-radius: 8px | out of scope: July HR Derby archive page |
| hr_derby_2026_r1_props.html | 31 | `.ff-header` | soft gradient | background: linear-gradient(135deg, var(--header-bg) 0%, var(--header- | out of scope: July HR Derby archive page |
| hr_derby_2026_r1_props.html | 39 | `.ff-brand-check` | pill shape | border-radius:50% | out of scope: July HR Derby archive page |
| index.html | 9 | `<link> Google Fonts` | webfont load | family=Inter:wght@400;500;600;700&family=JetBrains+Mono:wght@500;600;7 | fixed: font request swapped |
| index.html | 46 | `/ dark theme toggle button — sits inline at the right end of the sub-l` | pill shape | border-radius: 999px | fixed: retro.css override |
| index.html | 56 | `/* ── Stat glossary overlay ──────────────────────────────────────────` | rounded corner 6px+ | border-radius:6px | fixed: retro.css override |
| index.html | 66 | `.gloss-modal` | font: Inter/system-ui stack | font-family:'Inter',var(--sans),system-ui,sans-serif | fixed: retro.css body/display fonts |
| index.html | 66 | `.gloss-modal` | drop shadow | box-shadow:0 20px 60px rgba(0,0,0,.5) | fixed: retro.css override |
| index.html | 66 | `.gloss-modal` | rounded corner 6px+ | border-radius:12px | fixed: retro.css override |
| index.html | 125 | `.ft-stars` | glow / blur | text-shadow: 0 0 4px rgba(255,210,77,0.25) | fixed: retro.css override |
| index.html | 149 | `.panel` | rounded corner 6px+ | border-radius: 8px | fixed: retro.css override |
| index.html | 151 | `Ump ==================================================================` | rounded corner 6px+ | border-radius: 8px | fixed: retro.css override |
| index.html | 211 | `/* Rank chips — SP + team bullpen rank shown on scoreboard & pitcher t` | pill shape | border-radius: 999px | fixed: retro.css override |
| index.html | 231 | `overlay, and the rankings tables. Tier color matches existing tier-* p` | pill shape | border-radius: 999px | fixed: retro.css override |
| index.html | 307 | `.sb-pg-wp.pg-strong` | glow / blur | text-shadow: 0 0 6px rgba(110,168,255,0.35) | fixed: retro.css override |
| index.html | 313 | `.clv-sumcard` | rounded corner 6px+ | border-radius:10px | fixed: retro.css override |
| index.html | 319 | `.clv-datebar select` | rounded corner 6px+ | border-radius:6px | fixed: retro.css override |
| index.html | 424 | `.pt-sp-card` | rounded corner 6px+ | border-radius: 8px | fixed: retro.css override |
| index.html | 462 | `.pt-stat-group` | rounded corner 6px+ | border-radius: 6px | fixed: retro.css override |
| index.html | 501 | `.pt-bp-card` | rounded corner 6px+ | border-radius: 8px | fixed: retro.css override |
| index.html | 515 | `.sc-table` | rounded corner 6px+ | border-radius: 8px | fixed: retro.css override |
| index.html | 554 | `.env-box` | rounded corner 6px+ | border-radius: 6px | fixed: retro.css override |
| index.html | 600 | `/* Lineups tab: view toggle (Projections / Statcast %) */ .lu-view-tog` | rounded corner 6px+ | border-radius: 6px | fixed: retro.css override |
| index.html | 613 | `/* Lineups tab: SP overlay above each team's lineup — quick-scan card ` | soft gradient | background: linear-gradient(90deg, rgba(78, 168, 222, 0.05), rgba(255, | fixed: retro.css override |
| index.html | 660 | `.lu-tbd` | rounded corner 6px+ | border-radius: 6px | fixed: retro.css override |
| index.html | 881 | `.modal` | rounded corner 6px+ | border-radius: 10px | fixed: retro.css override |
| index.html | 899 | `ered 1080px modal on wide screens; clamp to the screen edges on narrow` | glow / blur | backdrop-filter: blur(2px) | fixed: retro.css override |
| index.html | 899 | `ered 1080px modal on wide screens; clamp to the screen edges on narrow` | rounded corner 6px+ | border-radius: 6px | fixed: retro.css override |
| index.html | 931 | `.modal-gamestrip .mgs-chip` | rounded corner 6px+ | border-radius: 8px | fixed: retro.css override |
| index.html | 935 | `.modal-gamestrip .mgs-chip.mgs-cur` | drop shadow | box-shadow: 0 0 0 1px var(--accent) inset | fixed: retro.css override |
| index.html | 944 | `.m-matchup-bar` | rounded corner 6px+ | border-radius: 10px | fixed: retro.css override |
| index.html | 964 | `.m-center-box` | rounded corner 6px+ | border-radius: 8px | fixed: retro.css override |
| index.html | 976 | `.m-venue-badge` | rounded corner 6px+ | border-radius: 20px | fixed: retro.css override |
| index.html | 976 | `.m-venue-badge` | pill shape | border-radius: 20px | fixed: retro.css override |
| index.html | 995 | `.m-odds-cell` | rounded corner 6px+ | border-radius: 6px | fixed: retro.css override |
| index.html | 1009 | `.m-sp-box` | rounded corner 6px+ | border-radius: 8px | fixed: retro.css override |
| index.html | 1066 | `/* Pre-Game Model detail block (modal) — closes #205 */ .pg-grid` | rounded corner 6px+ | border-radius: 6px | fixed: retro.css override |
| index.html | 1093 | `.proj-sub-btn` | rounded corner 6px+ | border-radius: 6px | fixed: retro.css override |
| index.html | 1100 | `.bt-intro` | rounded corner 6px+ | border-radius: 6px | fixed: retro.css override |
| index.html | 1111 | `.bt-stat` | rounded corner 6px+ | border-radius: 6px | fixed: retro.css override |
| index.html | 1160 | `.wp-teamcol` | rounded corner 6px+ | border-radius: 8px | fixed: retro.css override |
| index.html | 1181 | `.m-bp-box, .m-ump-box, .m-wx-box, .m-park-box, .m-lineup-box` | rounded corner 6px+ | border-radius: 8px | fixed: retro.css override |
| index.html | 1243 | `.asg-role.sp` | purple/blue default accent | color: #60a5fa | fixed: retro.css period inks |
| index.html | 1244 | `.asg-role.rp` | purple/blue default accent | color: #a78bfa | fixed: retro.css period inks |
| index.html | 1299 | `.error` | rounded corner 6px+ | border-radius: 6px | fixed: retro.css override |
| index.html | 1305 | `.rk-box` | rounded corner 6px+ | border-radius: 10px | fixed: retro.css override |
| index.html | 1343 | `.rk-mode-toggle button` | pill shape | border-radius: 999px | fixed: retro.css override |
| index.html | 1373 | `.rk-filter button` | pill shape | border-radius: 999px | fixed: retro.css override |
| index.html | 1384 | `.wp-game-card` | rounded corner 6px+ | border-radius: 8px | fixed: retro.css override |
| index.html | 1394 | `.wp-game-card.selected` | drop shadow | box-shadow: inset 0 0 0 1px var(--accent) | fixed: retro.css override |
| index.html | 1401 | `.wp-date-select` | rounded corner 6px+ | border-radius: 7px | fixed: retro.css override |
| index.html | 1405 | `.wp-detail` | rounded corner 6px+ | border-radius: 10px | fixed: retro.css override |
| index.html | 1429 | `.wp-luck-banner` | rounded corner 6px+ | border-radius: 8px | fixed: retro.css override |
| index.html | 1432 | `.wp-game-card.wp-lucky` | drop shadow | box-shadow: inset 3px 0 0 rgba(212,175,55,0.8) | fixed: retro.css override |
| index.html | 1439 | `.wp-metric` | rounded corner 6px+ | border-radius: 6px | fixed: retro.css override |
| index.html | 1445 | `.wp-histogram` | rounded corner 6px+ | border-radius: 6px | fixed: retro.css override |
| index.html | 1475 | `.wp-edge-pill` | pill shape | border-radius: 999px | fixed: retro.css override |
| index.html | 1497 | `.apx-toggle` | rounded corner 6px+ | border-radius:6px | fixed: retro.css override |
| index.html | 1499 | `segmented switch — bigger + more obvious than the Compact/Detailed tog` | rounded corner 6px+ | border-radius:9px | fixed: retro.css override |
| index.html | 1502 | `.apx-modeseg-btn` | rounded corner 6px+ | border-radius:7px | fixed: retro.css override |
| index.html | 1504 | `.apx-modeseg-btn.active` | drop shadow | box-shadow:0 1px 6px rgba(0,0,0,.25) | fixed: retro.css override |
| index.html | 1512 | `.apx-card-f5` | drop shadow | box-shadow:inset 0 2px 0 rgba(93,173,226,.55) | fixed: retro.css override |
| index.html | 1525 | `.apx-card,.apx-toolbar,.se-table,.se-score,.apx-park,.apx-info2,#apx-e` | font: Inter/system-ui stack | font-family:'Inter',var(--sans),system-ui,-apple-system,sans-serif | kept: Action PRO export cards, parked |
| index.html | 1532 | `.apx-card` | rounded corner 6px+ | border-radius:12px | fixed: retro.css override |
| index.html | 1549 | `.cf-tabs button` | rounded corner 6px+ | border-radius:8px | fixed: retro.css override |
| index.html | 1575 | `.apx-pill` | pill shape | border-radius:999px | fixed: retro.css override |
| index.html | 1589 | `.apx-lu` | pill shape | border-radius:999px | fixed: retro.css override |
| index.html | 1644 | `/* Action Network PRO projections banner above scoreboard */ .an-proj-` | rounded corner 6px+ | border-radius: 8px | fixed: retro.css override |
| index.html | 1663 | `/* Scoreboard Final-game WP link */ .sb-wp-link` | pill shape | border-radius: 999px | fixed: retro.css override |
| index.html | 1670 | `/* ─── Win Prob backtest sub-section ─── */ .wp-backtest` | rounded corner 6px+ | border-radius: 10px | fixed: retro.css override |
| index.html | 1682 | `.wpb-stat` | rounded corner 6px+ | border-radius: 6px | fixed: retro.css override |
| index.html | 1709 | `.wpb-thpill` | pill shape | border-radius: 999px | fixed: retro.css override |
| index.html | 1722 | `.wpb-spark` | rounded corner 6px+ | border-radius: 6px | fixed: retro.css override |
| index.html | 1757 | `.tcmp-chip` | rounded corner 6px+ | border-radius:6px | fixed: retro.css override |
| index.html | 1762 | `.tcmp-dot` | pill shape | border-radius:50% | kept: status dot / logo circle |
| index.html | 1768 | `.tcmp-track` | soft gradient | background:linear-gradient(90deg,#3b6bc4 0%,#9db4d6 27%,#eceff3 50%,#e | kept: diverging scale legend encodes values |
| index.html | 1768 | `.tcmp-track` | rounded corner 6px+ | border-radius:11px | kept: diverging scale legend encodes values |
| index.html | 1771 | `.tcmp-bub` | drop shadow | box-shadow:0 1px 4px rgba(0,0,0,.3) | fixed: retro.css override |
| index.html | 1771 | `.tcmp-bub` | pill shape | border-radius:50% | kept: status dot / logo circle |
| index.html | 1799 | `.tcmp-viewtog button:first-child` | rounded corner 6px+ | border-radius:6px 0 0 6px | fixed: retro.css override |
| index.html | 1803 | `.tcmp-panel` | rounded corner 6px+ | border-radius:8px | fixed: retro.css override |
| index.html | 1807 | `.sp-spark-cell` | rounded corner 6px+ | border-radius:6px | fixed: retro.css override |
| index.html | 1815 | `.sp-bigchart` | rounded corner 6px+ | border-radius:6px | fixed: retro.css override |
| index.html | 1861 | `.pf-section` | rounded corner 6px+ | border-radius: 8px | fixed: retro.css override |
| index.html | 1875 | `.wsmvp-tbl .bar` | purple/blue default accent | background: #3b82f6 | fixed: retro.css period inks |
| index.html | 1877 | `.wsmvp-tog` | rounded corner 6px+ | border-radius: 6px | fixed: retro.css override |
| index.html | 1912 | `th Team and Player Futures so the tier signal reads identical across m` | glow / blur | text-shadow: 0 0 4px rgba(255,210,77,0.25) | fixed: retro.css override |
| index.html | 1922 | `.pfx-seg` | rounded corner 6px+ | border-radius:8px | fixed: retro.css override |
| index.html | 1929 | `.pfx-card` | rounded corner 6px+ | border-radius:9px | fixed: retro.css override |
| index.html | 1945 | `.pfx-mets.fin .pfx-p.mkt` | purple/blue default accent | color:#60a5fa | fixed: retro.css period inks |
| index.html | 1952 | `.pfx-hdr .pfx-mets.fin > span.mkt` | purple/blue default accent | color:#60a5fa | fixed: retro.css period inks |
| index.html | 1972 | `.pfx-trk` | rounded corner 6px+ | border-radius:6px | fixed: retro.css override |
| index.html | 1974 | `.pfx-fill` | rounded corner 6px+ | border-radius:6px | fixed: retro.css override |
| index.html | 1975 | `.pfx-dot` | drop shadow | box-shadow:0 0 0 2px var(--panel) | fixed: retro.css override |
| index.html | 1975 | `.pfx-dot` | pill shape | border-radius:50% | kept: status dot / logo circle |
| index.html | 2023 | `.po-col` | rounded corner 6px+ | border-radius:10px | fixed: retro.css override |
| index.html | 2026 | `.po-byewrap` | rounded corner 6px+ | border-radius:8px | fixed: retro.css override |
| index.html | 2032 | `.po-team` | rounded corner 6px+ | border-radius:9px | fixed: retro.css override |
| index.html | 2413 | `body.embed-mode .modal-bg.active .modal` | drop shadow | box-shadow: none !important | fixed: retro.css override |
| index.html | 2413 | `body.embed-mode .modal-bg.active .modal` | rounded corner 6px+ | border-radius: 8px | fixed: retro.css override |
| index.html | 2442 | `body.embed-mode .modal-bg.active .modal` | rounded corner 6px+ | border-radius: 6px | fixed: retro.css override |
| index.html | 2493 | `<link> Google Fonts` | webfont load | family=Inter:ital,wght@0,400;0,500;0,600;0,700;0,800;0,900;1,800&displ | kept: Inter for Action PRO export cards (inline styles), parked |
| index.html | 2561 | `emoji in markup/JS string` | emoji icon | 🌗 \| title="Toggle light / dark theme">🌗</button> | not CSS: emoji in markup/JS, parked (POST_LAUNCH.md) |
| index.html | 3844 | `inline <span>` | pill shape | display:inline-flex;width:18px;height:18px;border-radius:50%;backgroun | not CSS-reachable: inline style, parked |
| index.html | 4172 | `emoji in markup/JS string` | emoji icon | ⚠ \| ${pg.confirmed ? '' : '<div class="pg-flag">⚠ projected line | kept: typographic glyph (check, cross, star, warning), period-correct |
| index.html | 6216 | `emoji in markup/JS string` | emoji icon | ⚠ \| title="${String(p.flag).replace(/"/g,'&quot;')}">⚠</span>` : | kept: typographic glyph (check, cross, star, warning), period-correct |
| index.html | 6352 | `emoji in markup/JS string` | emoji icon | ⚠ \| html += `<div style="color:var(--projected);font-size:0.78re | kept: typographic glyph (check, cross, star, warning), period-correct |
| index.html | 7096 | `emoji in markup/JS string` | emoji icon | 🏟 \| <div class="wx-headline"><b>🏟 Retractable roof</b> — roof st | not CSS: emoji in markup/JS, parked (POST_LAUNCH.md) |
| index.html | 7105 | `emoji in markup/JS string` | emoji icon | 🏟 \| if (wx.roof_state === 'closed (manual)') return `<div style= | not CSS: emoji in markup/JS, parked (POST_LAUNCH.md) |
| index.html | 7106 | `emoji in markup/JS string` | emoji icon | 🏟 \| return `<div style="color:var(--muted);">🏟 Dome / retractabl | not CSS: emoji in markup/JS, parked (POST_LAUNCH.md) |
| index.html | 9881 | `emoji in markup/JS string` | emoji icon | 🍀 \| <div class="wpg-matchup">${away} @ ${home}${lucky ? ` <span  | not CSS: emoji in markup/JS, parked (POST_LAUNCH.md) |
| index.html | 10002 | `emoji in markup/JS string` | emoji icon | 🍀 \| luckBanner = `<div class="wp-luck-banner">🍀 <b>Lucky win.</b | not CSS: emoji in markup/JS, parked (POST_LAUNCH.md) |
| index.html | 10367 | `emoji in markup/JS string` | emoji icon | ✓✗ \| const dirIcon = d => d === 'correct' ? '<span class="clv-ok" | kept: typographic glyph (check, cross, star, warning), period-correct |
| index.html | 10437 | `emoji in markup/JS string` | emoji icon | ✓✗ \| <td class="${mlCls}">${g.ml_correct ? '✓' : '✗'}</td> | kept: typographic glyph (check, cross, star, warning), period-correct |
| index.html | 10728 | `emoji in markup/JS string` | emoji icon | ★★★ \| const row=x=>{ const e=x.edge_pts, cls=e==null?'neg':(e>0?'p | kept: typographic glyph (check, cross, star, warning), period-correct |
| index.html | 10861 | `emoji in markup/JS string` | emoji icon | ✓ \| '<td class="po-tm">'+teamLogoByAbbr(t.abbr,18)+' '+t.abbr+(c | kept: typographic glyph (check, cross, star, warning), period-correct |
| index.html | 10894 | `inline <div class=po-src-toggle>` | rounded corner 6px+ | display:inline-flex;border:1px solid var(--border,#2a3441);border-radi | not CSS-reachable: inline style, parked |
| index.html | 11053 | `emoji in markup/JS string` | emoji icon | ★ \| // can shed the magnitude and match Division/Playoff/WS shap | kept: typographic glyph (check, cross, star, warning), period-correct |
| index.html | 11176 | `inline <div class=ft-src-toggle>` | rounded corner 6px+ | display:inline-flex;border:1px solid var(--border,#2a3441);border-radi | not CSS-reachable: inline style, parked |
| index.html | 11403 | `inline <div>` | font: Inter/system-ui stack | padding:1rem;color:#a33;text-align:center;font-family:system-ui,sans-s | not CSS-reachable: inline style, parked |
| index.html | 11436 | `.pm-pill` | rounded corner 6px+ | border-radius:6px | fixed: retro.css override |
| index.html | 11493 | `emoji in markup/JS string` | emoji icon | ✓ \| document.querySelectorAll('#pm-toggle,.pm-modal-toggle').for | kept: typographic glyph (check, cross, star, warning), period-correct |
| index.html | 11511 | `emoji in markup/JS string` | emoji icon | ✓ \| document.querySelectorAll('#pm-toggle,.pm-modal-toggle').for | kept: typographic glyph (check, cross, star, warning), period-correct |
| methodology.html | 9 | `body` | font: Inter/system-ui stack | font-family:Inter,-apple-system,BlinkMacSystemFont,"Segoe UI",Roboto,H | fixed: retro.css body/display fonts |
| methodology.html | 16 | `.card` | rounded corner 6px+ | border-radius:12px | fixed: retro.css override |
| methodology.html | 19 | `.tag.gs` | purple/blue default accent | background:#a78bfa | fixed: retro.css period inks |
| methodology.html | 65 | `emoji in markup/JS string` | emoji icon | ★ \| <b>Edge</b><span>Model % minus market %. Positive means the  | kept: typographic glyph (check, cross, star, warning), period-correct |
| pf_embtool/embed.html | 9 | `body` | font: Inter/system-ui stack | font-family:Inter,system-ui,Arial,sans-serif | out of scope: internal embed builder (Sean only) |
| pf_embtool/embed.html | 13 | `input[type=date],input[type=number]` | rounded corner 6px+ | border-radius:8px | out of scope: internal embed builder (Sean only) |
| pf_embtool/embed.html | 15 | `.copy` | rounded corner 6px+ | border-radius:7px | out of scope: internal embed builder (Sean only) |
| pf_embtool/embed.html | 18 | `.card` | rounded corner 6px+ | border-radius:10px | out of scope: internal embed builder (Sean only) |
| pf_embtool/embed.html | 23 | `select` | rounded corner 6px+ | border-radius:6px | out of scope: internal embed builder (Sean only) |
| pf_embtool/embed.html | 25 | `pre` | rounded corner 6px+ | border-radius:8px | out of scope: internal embed builder (Sean only) |
| pf_embtool/embed.html | 30 | `.mview` | rounded corner 6px+ | border-radius:7px | out of scope: internal embed builder (Sean only) |
| pf_embtool/embed.html | 36 | `.shot-chip` | rounded corner 6px+ | border-radius:7px | out of scope: internal embed builder (Sean only) |
| pf_embtool/embed.html | 38 | `.shot-frame` | rounded corner 6px+ | border-radius:10px | out of scope: internal embed builder (Sean only) |
| pf_embtool/embed.html | 44 | `emoji in markup/JS string` | emoji icon | 📱 \| <div class="sub">Pick a date, then hit <b>Copy</b> on the fu | out of scope: internal embed builder (Sean only) |
| pf_embtool/embed.html | 68 | `emoji in markup/JS string` | emoji icon | 📋 \| <div><div class="m">📋 Full slate scoreboard</div><div class= | out of scope: internal embed builder (Sean only) |
| pf_embtool/embed.html | 70 | `emoji in markup/JS string` | emoji icon | 📱 \| <a class="mview" id="slateMobile" target="_blank" rel="noope | out of scope: internal embed builder (Sean only) |
| pf_embtool/embed.html | 77 | `emoji in markup/JS string` | emoji icon | 🏆 \| <div class="note">🏆 Player Futures — award models (one embed | out of scope: internal embed builder (Sean only) |
| pf_embtool/embed.html | 150 | `inline <div class=bartolo-embed>` | rounded corner 6px+ | position:relative;z-index:2147483647;isolation:isolate;background:#0d1 | out of scope: internal embed builder (Sean only) |
| pf_embtool/embed.html | 154 | `inline <div class=bartolo-embed>` | rounded corner 6px+ | position:relative;z-index:2147483647;isolation:isolate;background:#0d1 | out of scope: internal embed builder (Sean only) |
| pf_embtool/embed.html | 181 | `emoji in markup/JS string` | emoji icon | ✓ \| const old=btn.textContent; btn.textContent='Copied ✓'; btn.c | out of scope: internal embed builder (Sean only) |
| pf_embtool/embed.html | 209 | `emoji in markup/JS string` | emoji icon | 📱 \| <a class="mview" target="_blank" rel="noopener" href="${BASE | out of scope: internal embed builder (Sean only) |
| pf_embtool/embed.html | 222 | `emoji in markup/JS string` | emoji icon | 🏆 \| <div><div class="m">🏆 ${m[1]}</div><div class="meta">award m | out of scope: internal embed builder (Sean only) |
| pf_embtool/embed.html | 224 | `emoji in markup/JS string` | emoji icon | 📱 \| <a class="mview" target="_blank" rel="noopener" href="${BASE | out of scope: internal embed builder (Sean only) |
| pf_embtool/embed.html | 232 | `emoji in markup/JS string` | emoji icon | 🏆 \| {label:"🏆 Full playoff board", meta:"bracket + series + reac | out of scope: internal embed builder (Sean only) |
| pf_embtool/embed.html | 233 | `emoji in markup/JS string` | emoji icon | 📊 \| {label:"📊 Series win-prob row", meta:"current-round series c | out of scope: internal embed builder (Sean only) |
| pf_embtool/embed.html | 234 | `emoji in markup/JS string` | emoji icon | 🗺 \| {label:"🗺️ Bracket only", meta:"bracket + reach % tables (no | out of scope: internal embed builder (Sean only) |
| pf_embtool/embed.html | 235 | `emoji in markup/JS string` | emoji icon | 🎯 \| {label:"🎯 Edges", meta:"model vs market — pennant + World Se | out of scope: internal embed builder (Sean only) |
| pf_embtool/embed.html | 242 | `emoji in markup/JS string` | emoji icon | 📱 \| <a class="mview" target="_blank" rel="noopener" href="${o.sr | out of scope: internal embed builder (Sean only) |
| pf_embtool/embed.html | 258 | `emoji in markup/JS string` | emoji icon | 📱 \| <a class="mview" target="_blank" rel="noopener" href="${PO_P | out of scope: internal embed builder (Sean only) |
| playoff_futures.html | 11 | `body` | font: Inter/system-ui stack | font-family:Inter,system-ui,Arial,sans-serif | fixed: retro.css body/display fonts |
| playoff_futures.html | 20 | `.seg` | rounded corner 6px+ | border-radius:8px | fixed: retro.css override |
| playoff_futures.html | 27 | `.lg` | rounded corner 6px+ | border-radius:10px | fixed: retro.css override |
| playoff_futures.html | 32 | `.dot` | pill shape | border-radius:50% | kept: status dot / logo circle |
| playoff_futures.html | 46 | `td.b .fill` | soft gradient | background:linear-gradient(90deg,var(--fillA),var(--fillB)) | fixed: retro.css override |
| playoff_futures.html | 81 | `.chip` | rounded corner 6px+ | border-radius:8px | fixed: retro.css override |
| playoff_futures.html | 103 | `.brktip` | drop shadow | box-shadow:0 8px 22px rgba(0,0,0,.55) | fixed: retro.css override |
| playoff_futures.html | 103 | `.brktip` | rounded corner 6px+ | border-radius:8px | fixed: retro.css override |
| playoff_futures.html | 109 | `.methbox` | drop shadow | box-shadow:0 18px 50px rgba(0,0,0,.6) | fixed: retro.css override |
| playoff_futures.html | 109 | `.methbox` | rounded corner 6px+ | border-radius:12px | fixed: retro.css override |
| playoff_futures.html | 124 | `.scard` | rounded corner 6px+ | border-radius:10px | fixed: retro.css override |
| playoff_futures.html | 146 | `.sbar` | soft gradient | background:linear-gradient(90deg,#2b5a9e,#6aa9ff) | fixed: retro.css override |
| playoff_futures.html | 153 | `.sbgame iframe` | rounded corner 6px+ | border-radius:8px | fixed: retro.css override |
| playoff_futures.html | 204 | `.slegend .lgbar` | soft gradient | background:linear-gradient(90deg,#2b5a9e,#6aa9ff) | fixed: retro.css override |
| playoff_futures.html | 220 | `/* ── WS exacta ── */ .exwrap` | rounded corner 6px+ | border-radius:10px | fixed: retro.css override |
| playoff_futures.html | 399 | `emoji in markup/JS string` | emoji icon | ★★★★★★ \| const star=(e!=null&&e>=4)?'★★★':(e!=null&&e>=2)?'★★':(e!=nu | kept: typographic glyph (check, cross, star, warning), period-correct |
| playoff_futures.html | 461 | `emoji in markup/JS string` | emoji icon | ★★★ \| const star = edge!=null&&edge>=4?'★★':edge!=null&&edge>=2?'★ | kept: typographic glyph (check, cross, star, warning), period-correct |
| playoff_futures.html | 758 | `emoji in markup/JS string` | emoji icon | ★ \| +'★ marks bigger edges · tap a column to sort.'; | kept: typographic glyph (check, cross, star, warning), period-correct |
| playoff_futures.html | 817 | `emoji in markup/JS string` | emoji icon | ★★★★★★ \| const star=e>=4?'★★★':e>=2?'★★':e>=0.5?'★':''; | kept: typographic glyph (check, cross, star, warning), period-correct |
| playoff_futures.html | 894 | `emoji in markup/JS string` | emoji icon | ✕ \| const tail=mark==='out'?'<span class="pct x">✕</span>':(mark | kept: typographic glyph (check, cross, star, warning), period-correct |
| playoff_futures.html | 897 | `emoji in markup/JS string` | emoji icon | ✓ \| `<span class="ab">${ab}</span>${mark==='adv'?'<span class="c | kept: typographic glyph (check, cross, star, warning), period-correct |
| playoff_futures.html | 946 | `emoji in markup/JS string` | emoji icon | ✓ \| // Full bracket stays on screen all October: losers stay in  | kept: typographic glyph (check, cross, star, warning), period-correct |
| playoff_futures.html | 949 | `emoji in markup/JS string` | emoji icon | ✓✕ \| // a finished series is greyed out so the live round pops; i | kept: typographic glyph (check, cross, star, warning), period-correct |
| props_dashboard.html | 7 | `:root` | purple/blue default accent | --lead:#60a5fa | fixed: retro.css period inks |
| props_dashboard.html | 7 | `:root` | purple/blue default accent | --lean:#38bdf8 | fixed: retro.css period inks |
| props_dashboard.html | 7 | `:root` | purple/blue default accent | --watch:#a78bfa | fixed: retro.css period inks |
| props_dashboard.html | 16 | `.pill` | pill shape | border-radius:999px | fixed: retro.css override |
| props_dashboard.html | 20 | `.sum` | rounded corner 6px+ | border-radius:10px | fixed: retro.css override |
| props_dashboard.html | 24 | `.seg` | rounded corner 6px+ | border-radius:8px | fixed: retro.css override |
| props_dashboard.html | 26 | `.seg button.on` | drop shadow | box-shadow:inset 0 -2px 0 var(--accent) | fixed: retro.css override |
| props_dashboard.html | 28 | `.banner` | rounded corner 6px+ | border-radius:8px | fixed: retro.css override |
| props_dashboard.html | 30 | `.sec` | rounded corner 6px+ | border-radius:12px | fixed: retro.css override |
| props_dashboard.html | 37 | `.play` | rounded corner 6px+ | border-radius:6px | fixed: retro.css override |
| props_dashboard.html | 42 | `.badge` | rounded corner 6px+ | border-radius:6px | fixed: retro.css override |
| props_dashboard.html | 46 | `.chip` | pill shape | border-radius:999px | fixed: retro.css override |
| props_dashboard.html | 49 | `.why` | rounded corner 6px+ | border-radius:8px | fixed: retro.css override |
| props_dashboard.html | 52 | `.hot` | drop shadow | box-shadow:inset 3px 0 0 var(--warn) | fixed: retro.css override |
| props_dashboard.html | 79 | `.help` | rounded corner 6px+ | border-radius:10px | fixed: retro.css override |
| props_dashboard.html | 81 | `.card` | rounded corner 6px+ | border-radius:12px | fixed: retro.css override |
| props_dashboard.html | 89 | `.subtabs button` | pill shape | border-radius:999px | fixed: retro.css override |
| props_dashboard.html | 110 | `.gtab` | rounded corner 6px+ | border-radius:10px | fixed: retro.css override |
| props_dashboard.html | 111 | `.gtab.on` | drop shadow | box-shadow:inset 0 -2px 0 var(--accent) | fixed: retro.css override |
| sides_dashboard.html | 7 | `:root` | purple/blue default accent | --lean:#38bdf8 | fixed: retro.css period inks |
| sides_dashboard.html | 7 | `:root` | purple/blue default accent | --lead:#60a5fa | fixed: retro.css period inks |
| sides_dashboard.html | 7 | `:root` | purple/blue default accent | --watch:#a78bfa | fixed: retro.css period inks |
| sides_dashboard.html | 15 | `.pill` | pill shape | border-radius:999px | fixed: retro.css override |
| sides_dashboard.html | 19 | `.sum` | rounded corner 6px+ | border-radius:10px | fixed: retro.css override |
| sides_dashboard.html | 23 | `.seg` | rounded corner 6px+ | border-radius:8px | fixed: retro.css override |
| sides_dashboard.html | 25 | `.seg button.on` | drop shadow | box-shadow:inset 0 -2px 0 var(--accent) | fixed: retro.css override |
| sides_dashboard.html | 27 | `.banner` | rounded corner 6px+ | border-radius:8px | fixed: retro.css override |
| sides_dashboard.html | 29 | `.sec` | rounded corner 6px+ | border-radius:12px | fixed: retro.css override |
| sides_dashboard.html | 36 | `.play` | rounded corner 6px+ | border-radius:6px | fixed: retro.css override |
| sides_dashboard.html | 39 | `.badge` | rounded corner 6px+ | border-radius:6px | fixed: retro.css override |
| sides_dashboard.html | 42 | `.chip` | pill shape | border-radius:999px | fixed: retro.css override |
| sides_dashboard.html | 45 | `.why` | rounded corner 6px+ | border-radius:8px | fixed: retro.css override |
| sim.html | 15 | `.sim-doc-header` | rounded corner 6px+ | border-radius: 8px 8px 0 0 | out of scope: Kentucky Derby sim (separate product) |
| sim.html | 32 | `.action-brand-check` | pill shape | border-radius: 50% | out of scope: Kentucky Derby sim (separate product) |
| sim.html | 57 | `.dt-stage` | rounded corner 6px+ | border-radius: 8px | out of scope: Kentucky Derby sim (separate product) |
| sim.html | 68 | `.dt-play-btn` | font: Inter/system-ui stack | font-family: 'Helvetica Neue', Arial, sans-serif | out of scope: Kentucky Derby sim (separate product) |
| sim.html | 73 | `.dt-replay-btn` | font: Inter/system-ui stack | font-family: 'Helvetica Neue', Arial, sans-serif | out of scope: Kentucky Derby sim (separate product) |
| sim.html | 97 | `.race-script` | font: Inter/system-ui stack | font-family: 'Helvetica Neue', Arial, sans-serif | out of scope: Kentucky Derby sim (separate product) |
| sim.html | 115 | `.winner-flash` | rounded corner 6px+ | border-radius: 6px | out of scope: Kentucky Derby sim (separate product) |
| sim.html | 119 | `0%, 100%` | drop shadow | box-shadow: 0 0 0 rgba(255,212,0,0) | out of scope: Kentucky Derby sim (separate product) |
| sim.html | 119 | `50%` | drop shadow | box-shadow: 0 0 20px rgba(255,212,0,0.4) | out of scope: Kentucky Derby sim (separate product) |
| sim.html | 123 | `.horse-tooltip` | rounded corner 6px+ | border-radius: 6px | out of scope: Kentucky Derby sim (separate product) |
| sim.html | 129 | `.tb` | font: Inter/system-ui stack | font-family: 'Helvetica Neue', Arial, sans-serif | out of scope: Kentucky Derby sim (separate product) |
| sim.html | 129 | `.tb` | rounded corner 6px+ | border-radius: 6px | out of scope: Kentucky Derby sim (separate product) |
| sim.html | 363 | `emoji in markup/JS string` | emoji icon | 🌹 \| <span class="winner-emoji">🌹</span> | out of scope: Kentucky Derby sim (separate product) |
| tracker.html | 8 | `<link> Google Fonts` | webfont load | family=Inter:wght@400;500;600;700&family=Space+Grotesk:wght@500;600;70 | fixed: font request swapped |
| tracker.html | 23 | `.back` | rounded corner 6px+ | border-radius:8px | fixed: retro.css override |
| tracker.html | 26 | `.subtab` | rounded corner 6px+ | border-radius:9px | fixed: retro.css override |
| tracker.html | 29 | `.controls` | rounded corner 6px+ | border-radius:12px | fixed: retro.css override |
| tracker.html | 32 | `select` | rounded corner 6px+ | border-radius:7px | fixed: retro.css override |
| tracker.html | 33 | `.seg` | rounded corner 6px+ | border-radius:8px | fixed: retro.css override |
| tracker.html | 38 | `.card` | rounded corner 6px+ | border-radius:12px | fixed: retro.css override |
| tracker.html | 42 | `.chartbox` | rounded corner 6px+ | border-radius:14px | fixed: retro.css override |
| tracker.html | 46 | `.note` | rounded corner 6px+ | border-radius:10px | fixed: retro.css override |
| tracker.html | 48 | `.placeholder` | rounded corner 6px+ | border-radius:12px | fixed: retro.css override |
| tracker.html | 51 | `.pill` | rounded corner 6px+ | border-radius:20px | fixed: retro.css override |
| tracker.html | 51 | `.pill` | pill shape | border-radius:20px | fixed: retro.css override |
