"""Diagnostic for the sides-board layer: the logit shrink k (0.68 today) was set on r = 8 output. Refit k on the first half
for each r, score the second half. Pooled lines 2.5-5.5, same rows as fit_r.py."""
import json, math, datetime
import numpy as np
from scipy.stats import nbinom
from scipy.optimize import minimize_scalar
exec(open(__file__.replace("shrink_check.py", "fit_r.py")).read().split("# ---- out-of-sample calibration")[0].split("res = {}")[0])
import glob, os
F = json.load(open(os.path.join(HERE, "finals_2026.json"))); rows = []
for f in sorted(glob.glob(os.path.join(ROOT, "data/archive/2026-*/pregame_inputs.json"))):
    for pk, g in json.load(open(f)).get("games", {}).items():
        m = g.get("model") or {}; fin = F.get(str(pk))
        if fin and m.get("away_runs") is not None and m.get("home_runs") is not None:
            rows.append((fin["date"], m["away_runs"] + .2, fin["away_runs"])); rows.append((fin["date"], m["home_runs"] + .2, fin["home_runs"]))
def P(rs, r): 
    mu = np.array([x[1] for x in rs]); y = np.array([x[2] for x in rs])
    p = np.concatenate([nbinom.sf(math.floor(L), r, r / (r + mu)) for L in (2.5, 3.5, 4.5, 5.5)]); o = np.concatenate([(y > L) for L in (2.5, 3.5, 4.5, 5.5)]).astype(float)
    return np.clip(p, 1e-4, 1 - 1e-4), o
def ls(p, o): return float(-np.mean(o * np.log(p) + (1 - o) * np.log(1 - p))), float(np.mean((p - o) ** 2))
sh = lambda p, k: 1 / (1 + np.exp(-k * np.log(p / (1 - p))))
tr = [x for x in rows if x[0] < "2026-07-01"]; te = [x for x in rows if x[0] >= "2026-07-01"]; out = {}
for r in (8.0, 3.601068193768043):
    ptr, otr = P(tr, r); k = minimize_scalar(lambda k: ls(sh(ptr, k), otr)[0], bounds=(0.2, 2.0), method="bounded").x
    pte, ote = P(te, r)
    out[f"r={r:.3f}"] = dict(k_fit_first_half=k, test_logloss_k068=ls(sh(pte, .68), ote)[0], test_brier_k068=ls(sh(pte, .68), ote)[1],
                            test_logloss_kfit=ls(sh(pte, k), ote)[0], test_brier_kfit=ls(sh(pte, k), ote)[1], test_logloss_raw=ls(pte, ote)[0], test_brier_raw=ls(pte, ote)[1])
print(json.dumps(out, indent=1)); json.dump(out, open(os.path.join(HERE, "shrink_check_result.json"), "w"), indent=1)
