import asyncio, os, json, sys
from playwright.async_api import async_playwright
BASE = os.environ.get("BASE", "https://mlb-tracker-256.pages.dev/"); W = int(os.environ.get("W", "1366")); OUT = os.environ.get("OUT", "")
async def main():
    async with async_playwright() as p:
        b = await p.chromium.launch(executable_path="/usr/bin/google-chrome", args=["--no-sandbox"])
        ctx = await b.new_context(viewport={"width": W, "height": 900}); pg = await ctx.new_page()
        logs, fails = [], []
        pg.on("console", lambda m: logs.append(f"[{m.type}] {m.text[:300]}"))
        pg.on("pageerror", lambda e: logs.append(f"[pageerror] {str(e)[:400]}"))
        pg.on("requestfailed", lambda r: fails.append(f"FAILED {r.url[:160]} {r.failure}"))
        pg.on("response", lambda r: fails.append(f"HTTP {r.status} {r.url[:160]}") if r.status >= 400 else None)
        await pg.goto(BASE, wait_until="networkidle", timeout=60000); await pg.wait_for_timeout(3000)
        D = os.environ.get("DATE")
        if D:
            await pg.evaluate("d=>{const e=document.getElementById('datePicker'); e.value=d; e.dispatchEvent(new Event('change'));}", D); await pg.wait_for_timeout(12000)
        n0 = 0
        await pg.click('.tab[data-tab="team-compare"]'); await pg.wait_for_timeout(15000)
        txt = await pg.evaluate("(document.querySelector('#team-compare, [id*=tcmp], [id*=team-compare]')||document.body).innerText.slice(0,400)")
        if OUT: await pg.screenshot(path=OUT)
        errs=[l for l in logs if l.startswith(("[error]","[pageerror]"))]; print("--- console errors (whole session):", len(errs)); [print(e) for e in errs]
        print("--- all console lines:", len(logs)); [print(l) for l in logs]
        print("--- failed/4xx-5xx requests:"); [print(f) for f in fails]
        print("--- panel text:", txt.replace("\n", " | ")[:400])
        await b.close()
asyncio.run(main())
