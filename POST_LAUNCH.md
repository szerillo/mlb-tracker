# BARTOLO post-launch design items (from the Dec 2 2026 design audit)

These are generic-AI tells the CSS-only retro pass (assets/retro.css) could not fix, because each needs a markup, script or
copy change. The full audit, with every instance, is in DESIGN_AUDIT_2026-12-02.md. None of them is launch-blocking.

1. **Emoji icons in index.html (6).** Theme toggle 🌗 (line 2561), roof notes 🏟 (lines 7096, 7105, 7106), lucky-win
   marks 🍀 (lines 9881, 10002). Replace with text or period glyphs, for example "DARK/LIGHT" on the toggle, "ROOF" as a
   small caps tag and "LUCKY" as a tag. The typographic glyphs (✓ ✗ ✕ ★ ⚠) stay: they read as box-score marks.
2. **Action PRO export cards (.apx-*, html2canvas stage in index.html around lines 3836-3947).** The exported images set
   their own inline font (Inter), background (#0d1117) and colors in script, so CSS cannot reach them. A retro version
   needs the inline styles moved to classes. Once that is done, drop the second Google Fonts request (Inter, around line 2493).
3. **Placeholder copy (index.html line 2753).** "Full methodology index coming — ping @SeanZerillo with questions."
   Replace with a link to the methodology page, or cut the line.
4. **Inline style on the load-error message (index.html line 11403).** It uses system-ui; move it to a class.
5. **Pages outside this pass.** Kentucky Derby sim (sim.html), the July HR Derby pages (hr_derby_2026_*), and the two
   embed builders (embed.html, pf_embtool/embed.html, internal tools). Each still has the tells listed in the audit.
   Decide per page whether to restyle, retire, or leave as an archive.
