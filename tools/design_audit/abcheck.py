"""Live main vs preview, same moment: DOM textContent per page/tab at desktop and mobile. Clock strings are masked.
Reports every changed token (difflib on whitespace tokens) so each change can be classified."""
import asyncio, json, re, sys, difflib
from playwright.async_api import async_playwright
A, B = "https://mlb-tracker-256.pages.dev/", "https://fix-odds-teamcompare.mlb-tracker-256.pages.dev/"
SPECS = sys.argv[1:]
CLOCK = re.compile(r"\b\d{1,2}:\d{2}(:\d{2})?\s?(AM|PM)?\b|\b20\d\d-\d\d-\d\dT[\d:.]+Z?|cb=\d+")
async def grab(b, base, spec, w):
    url, _, tab = spec.partition("#tab=")
    ctx = await b.new_context(viewport={"width": w, "height": 900}); pg = await ctx.new_page()
    await pg.goto(base + url, wait_until="networkidle", timeout=60000); await pg.wait_for_timeout(4000)
    if tab: await pg.click(f'.tab[data-tab="{tab}"]', timeout=15000); await pg.wait_for_timeout(9000)
    t = await pg.evaluate("""()=>{const w=document.createTreeWalker(document.body,NodeFilter.SHOW_TEXT,{acceptNode:n=>{let p=n.parentElement;while(p){if(p.tagName==='SCRIPT'||p.tagName==='STYLE'||p.tagName==='NOSCRIPT')return NodeFilter.FILTER_REJECT;p=p.parentElement;}return NodeFilter.FILTER_ACCEPT;}});let s=[];while(w.nextNode())s.push(w.currentNode.nodeValue);return s.join(' ');}"""); await ctx.close(); return CLOCK.sub("<T>", t)
async def main():
    out = []
    async with async_playwright() as p:
        b = await p.chromium.launch(executable_path="/usr/bin/google-chrome", args=["--no-sandbox"])
        for spec in SPECS:
            for w in (1366, 390):
                ta, tb = await asyncio.gather(grab(b, A, spec, w), grab(b, B, spec, w))
                xa, xb = ta.split(), tb.split(); ch = []
                for op, i1, i2, j1, j2 in difflib.SequenceMatcher(None, xa, xb, autojunk=False).get_opcodes():
                    if op != "equal": ch.append([" ".join(xa[i1:i2])[:160], " ".join(xb[j1:j2])[:160]])
                nums = lambda x: re.findall(r"[-+]?\d[\d,.]*%?", x)
                r = dict(page=spec or "index", width=w, identical=ta == tb, n_numbers=len(nums(ta)), changes=ch)
                out.append(r); print(json.dumps(r)[:900], flush=True)
                json.dump(out, open("/home/claude/design_audit/abcheck.json", "w"), indent=1)
        await b.close()
asyncio.run(main())
