"""Zero-value-diff check for a CSS-only change: on the same live page load, record the DOM text (textContent, which CSS
cannot change), every number in it, the page height and horizontal overflow; inject the retro CSS; record again."""
import asyncio, json, re, sys, hashlib
from playwright.async_api import async_playwright
BASE = "https://mlb-tracker-256.pages.dev/"; CSS = open(sys.argv[1]).read(); SPECS = sys.argv[2:]
JS = "() => ({t: document.body.textContent, h: document.documentElement.scrollHeight, over: document.documentElement.scrollWidth - window.innerWidth})"
async def main():
    out = []
    async with async_playwright() as p:
        b = await p.chromium.launch(executable_path="/usr/bin/google-chrome", args=["--no-sandbox"])
        for spec in SPECS:
            url, _, tab = spec.partition("#tab=")
            for w in (1366, 390):
                ctx = await b.new_context(viewport={"width": w, "height": 900}); pg = await ctx.new_page()
                await pg.goto(BASE + url, wait_until="networkidle", timeout=60000); await pg.wait_for_timeout(4000)
                if tab: await pg.click(f'.tab[data-tab="{tab}"]', timeout=15000); await pg.wait_for_timeout(6000)
                a = await pg.evaluate(JS); await pg.add_style_tag(content=CSS); await pg.wait_for_timeout(2500); c = await pg.evaluate(JS)
                nums = lambda t: re.findall(r"[-+]?\d[\d,.]*%?", t)
                r = dict(page=spec or "index", width=w, text_identical=a["t"] == c["t"], numbers=len(nums(a["t"])), numbers_identical=nums(a["t"]) == nums(c["t"]),
                         text_sha=hashlib.sha256(a["t"].encode()).hexdigest()[:12], height_before=a["h"], height_after=c["h"], hscroll_before=a["over"], hscroll_after=c["over"])
                out.append(r); print(json.dumps(r), flush=True); json.dump(out, open("/home/claude/design_audit/valuecheck.json", "w"), indent=1); await ctx.close()
        await b.close()
    json.dump(out, open("/home/claude/design_audit/valuecheck.json", "w"), indent=1)
asyncio.run(main())
