"""Certainty-band guard test for every probability -> American odds call site (Dec 3 2026).
Each site is pulled from its source file (JS run under node, Python via ast) and evaluated at
p in {0, 0.0005, 0.5, 0.9995, 1}. Pass = every output is either the dash/None label or a finite number with |odds| <= 100000.
Display formatters that receive precomputed odds are also fed +/-99999900. Run: python3 tests/test_odds_guard.py"""
import ast, json, math, re, subprocess, sys, os
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
PS = [0, 0.0005, 0.5, 0.9995, 1]
LABELS = {None, "—", "–", ""}
def line_of(path, needle):
    for i, l in enumerate(open(os.path.join(ROOT, path), encoding="utf-8"), 1):
        if needle in l: return i
    raise SystemExit(f"call site not found: {path}: {needle}")
def stmt(path, start, end_marker=";\n"):
    s = open(os.path.join(ROOT, path), encoding="utf-8").read(); i = s.index(start); j = s.index(end_marker, i); return s[i:j + 1] + ";\n"
JS = [  # (file, anchor, js that defines fn F, arg scale)
 ("playoff_futures.html", "const pctToAmerican=p=>{", stmt("playoff_futures.html", "const pctToAmerican=p=>{", "};\n") + "const F=p=>pctToAmerican(p*100);", "prob"),
 ("playoff_futures.html", "const am=q=>(!Number.isFinite(q)", "const F=" + stmt("playoff_futures.html", "const am=q=>(!Number.isFinite(q)")[len("const am="):], "prob"),
 ("index.html", "const _am = q => (!Number.isFinite(q)", "const F=" + stmt("index.html", "const _am = q => (!Number.isFinite(q)")[len("const _am = "):], "prob"),
 ("index.html", "function _pfP2Odds(p){", stmt("index.html", "function _pfP2Odds(p){", "}\n") + "const F=_pfP2Odds;", "prob"),
 ("props_dashboard.html", "const toAm=p=>p==null", "const F=" + stmt("props_dashboard.html", "const toAm=p=>p==null")[len("const toAm="):], "prob"),
 ("sides_dashboard.html", "toAm=p=>p==null", "const F=" + re.search(r"toAm=(p=>p==null.*?:Math\.round\(100\*\(1-p\)/p\)\))", open(os.path.join(ROOT, "sides_dashboard.html"), encoding="utf-8").read()).group(1) + ";", "prob"),
 # display formatters that render precomputed odds from JSON
 ("playoff_futures.html", "const fmtAm=o=>", stmt("playoff_futures.html", "const AM_CAP=99900") + stmt("playoff_futures.html", "const fmtAm=o=>") + "const F=fmtAm;", "odds"),
 ("playoff_futures.html", "const fmtOdds=o=>", stmt("playoff_futures.html", "const AM_CAP=99900") + stmt("playoff_futures.html", "const fmtOdds=o=>") + "const F=fmtOdds;", "odds"),
 ("index.html", "function _pfOddsStr(o){", stmt("index.html", "function _pfOddsStr(o){", "}\n") + "const F=_pfOddsStr;", "odds"),
 ("index.html", "const am=o=>(o==null||!Number", "const F=" + stmt("index.html", "const am=o=>(o==null||!Number", ", pc=")[len("const am="):].rstrip(";\n")[:-1] + ";", "odds"),
]
ODDS_IN = [None, 99999900, -99999900, 112260, -150, 250]
fails, report = [], []
def check(site, inp, out):
    ok = out in LABELS or (isinstance(out, (int, float)) and math.isfinite(out) and abs(out) <= 100000) or \
         (isinstance(out, str) and re.fullmatch(r"[+-]?\d+", out) and abs(int(out)) <= 100000)
    if not ok: fails.append((site, inp, out))
    return ok
for path, anchor, src, kind in JS:
    ins = PS if kind == "prob" else ODDS_IN
    js = src + f"\nconsole.log(JSON.stringify({json.dumps(ins)}.map(x=>{{const r=F(x);return (typeof r==='number'&&!Number.isFinite(r))?String(r):r;}})))"
    out = json.loads(subprocess.run(["node", "-e", js], capture_output=True, text=True, check=True).stdout)
    site = f"{path}:{line_of(path, anchor)}"
    oks = [check(site, i, o) for i, o in zip(ins, out)]
    report.append((site, kind, list(zip(ins, out)), all(oks)))
PY = [("scripts/run_lane2_bracket.py", "_american"), ("scripts/refresh_series_live.py", "american"), ("scripts/refresh_series_odds.py", "_american"),
      ("scripts/build_bet_tracker.py", "to_am"), ("scripts/sides_board.py", "to_am"), ("scripts/props_board_archive.py", "to_am"),
      ("scripts/refresh_ws_mvp.py", "am"), ("scripts/prop_scan.py", "am"), ("prop_scan.py", "am")]
for path, name in PY:
    tree = ast.parse(open(os.path.join(ROOT, path), encoding="utf-8").read())
    node = next(n for n in tree.body if (isinstance(n, ast.FunctionDef) and n.name == name) or
                (isinstance(n, ast.Assign) and any(getattr(t, "id", None) == name for t in n.targets)))
    ns = {}; exec(compile(ast.Module([node], []), path, "exec"), ns)
    outs = []
    for p in PS:
        try: o = ns[name](p)
        except Exception as e: o = f"ERROR {type(e).__name__}"
        outs.append(o)
    site = f"{path}:{node.lineno}"; oks = [check(site, p, o) for p, o in zip(PS, outs)]
    report.append((site, "prob", list(zip(PS, outs)), all(oks)))
for site, kind, pairs, ok in report: print(("PASS" if ok else "FAIL"), site, kind, pairs)
print(f"{len(report)} call sites, {len(fails)} failures")
sys.exit(1 if fails else 0)
