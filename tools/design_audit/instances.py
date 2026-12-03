"""Every generic-AI tell per page, with selector and line. CSS rules from <style> blocks; inline style attrs by line;
emoji by line (markup or JS string that renders into the page); Google Fonts families."""
import re, sys, json
TELLS = [
 ("font: Inter/system-ui stack", r"font-family\s*:[^;}]*(Inter\b|system-ui|-apple-system|Segoe UI|Helvetica Neue)"),
 ("soft gradient", r"(linear|radial|conic)-gradient\("),
 ("drop shadow", r"box-shadow\s*:\s*(?!none)"),
 ("glow / blur", r"text-shadow\s*:\s*(?!none)|filter\s*:\s*blur|backdrop-filter"),
 ("rounded corner 6px+", r"border-radius\s*:\s*(?:[6-9]|[1-9]\d)px|border-radius\s*:\s*[\d.]+(rem|em)"),
 ("pill shape", r"border-radius\s*:\s*(999|9999|50%|100px|[2-9]\dpx)"),
 ("purple/blue default accent", r"#(6366f1|8b5cf6|7c3aed|a855f7|818cf8|4f46e5|6d28d9|a78bfa|c4b5fd|3b82f6|2563eb|60a5fa|1d4ed8|0ea5e9|38bdf8|93c5fd|58a6ff|1f6feb)\b"),
]
EMO = re.compile(r"[\U0001F300-\U0001FAFF☀-➿⭐✅❌]")
rows = []
for page in sys.argv[1:]:
    h = open(page, encoding="utf-8", errors="ignore").read()
    lineof = lambda pos: h.count("\n", 0, pos) + 1
    for m in re.finditer(r"<style[^>]*>(.*?)</style>", h, re.S | re.I):
        base = m.start(1)
        for r in re.finditer(r"([^{}]+)\{([^{}]*)\}", m.group(1)):
            sel = " ".join(r.group(1).split())[-90:]
            for name, p in TELLS:
                for d in re.finditer(p, r.group(2), re.I):
                    decl = r.group(2)[max(0, r.group(2).rfind(";", 0, d.start()) + 1):].split(";")[0].strip()[:80]
                    rows.append(dict(page=page, line=lineof(base + r.start()), selector=sel, tell=name, decl=decl))
    for m in re.finditer(r'<([a-zA-Z0-9]+)([^>]*?)style="([^"]*)"', h):
        for name, p in TELLS:
            if re.search(p, m.group(3), re.I):
                idc = re.search(r'(id|class)="([^"]*)"', m.group(2))
                rows.append(dict(page=page, line=lineof(m.start()), selector=f"inline <{m.group(1)}{(' ' + idc.group(1) + '=' + idc.group(2)) if idc else ''}>", tell=name, decl=m.group(3)[:80]))
    for m in re.finditer(r"fonts\.googleapis\.com/css2?\?([^\"'>]+)", h):
        rows.append(dict(page=page, line=lineof(m.start()), selector="<link> Google Fonts", tell="webfont load", decl=m.group(1)[:80]))
    for i, ln in enumerate(h.split("\n"), 1):
        es = EMO.findall(ln)
        if es: rows.append(dict(page=page, line=i, selector="emoji in markup/JS string", tell="emoji icon", decl="".join(es)[:20] + " | " + ln.strip()[:60]))
json.dump(rows, open("/home/claude/design_audit/instances.json", "w"), indent=1)
import collections
c = collections.Counter((r["page"], r["tell"]) for r in rows)
for k, v in sorted(c.items()): print(k, v)
print("total", len(rows))
