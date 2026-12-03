import sys, asyncio, json
from playwright.async_api import async_playwright
import os; BASE = os.environ.get("BASE", "https://mlb-tracker-256.pages.dev/")
PAGES = sys.argv[2:]; tag = sys.argv[1]; css = None
if tag == "preview": tag = "after"
elif tag != "before": css = open(tag).read(); tag = "after"
async def main():
    async with async_playwright() as p:
        b = await p.chromium.launch(executable_path="/usr/bin/google-chrome", args=["--no-sandbox"])
        for pg in PAGES:
            for w, nm in ((1366, "desk"), (390, "mob")):
                ctx = await b.new_context(viewport={"width": w, "height": 900}, device_scale_factor=1)
                page = await ctx.new_page()
                url, _, tab = pg.partition("#tab=")
                light0 = url.endswith("@light"); url = url.replace("@light", "")
                try: await page.goto(BASE + url, wait_until="networkidle", timeout=60000)
                except Exception as e: print("goto", pg, e)
                await page.wait_for_timeout(4000)
                light = tab.endswith("@light") or light0
                tab = tab.replace("@light", ""); 
                if light:
                    try: await page.click("#theme-toggle", timeout=8000); await page.wait_for_timeout(1500)
                    except Exception as e: print("light", e)
                if tab:
                    try: await page.click(f'.tab[data-tab="{tab}"]', timeout=10000); await page.wait_for_timeout(9000)
                    except Exception as e: print("tab", tab, e)
                if css: await page.add_style_tag(content=css); await page.wait_for_timeout(800)
                name = (pg.replace("/", "_").replace(".html", "").replace("#tab=", "_").replace("@light", "_light") or "index")
                await page.screenshot(path=f"/home/claude/design_audit/shots/{tag}_{name}_{nm}.png", full_page=False)
                if nm == "desk":
                    txt = await page.evaluate("document.body.innerText")
                    open(f"/home/claude/design_audit/shots/{tag}_{name}.txt", "w").write(txt)
                await ctx.close()
            print("ok", pg)
        await b.close()
asyncio.run(main())
