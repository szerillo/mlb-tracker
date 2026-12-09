"""NB-JOINT-1 scorer (registered in PREREG_nb_joint.md before any scored run).
Shipped team-total probability: p = shrink(NB.sf(floor(L), r, r/(r+mu)), k), mu = projected team runs + 0.20,
shrink(p, k) = 1/(1+exp(-k*logit p)). Lines L in {2.5, 3.5, 4.5, 5.5} for every team-game.
Fit (r, k) jointly on games dated before 2026-07-01 by minimizing pooled log loss; score games from 2026-07-01.
Usage: python3 joint_refit.py OUT.json [--scramble]   (--scramble: outcomes shuffled within date; dry run only)
Inputs: data/archive/2026-*/pregame_inputs.json (model.away_runs, model.home_runs, model.home_wp) and
tools/nb_joint/finals_2026.json (sha256 48c35003...). Deterministic: no random draws except the fixed-seed scramble."""
import json, glob, os, math, sys, datetime, hashlib
import numpy as np
from scipy.stats import nbinom
from scipy.optimize import minimize
print("start", datetime.datetime.now(datetime.UTC).isoformat(), flush=True)
HERE = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.dirname(os.path.dirname(HERE))
OUT = sys.argv[1]; SCRAMBLE = "--scramble" in sys.argv
FIN = os.path.join(HERE, "finals_2026.json")
assert hashlib.sha256(open(FIN, "rb").read()).hexdigest().startswith("48c35003"), "finals file changed"
F = json.load(open(FIN)); LINES = (2.5, 3.5, 4.5, 5.5); CUT = "2026-07-01"; R0, K0 = 8.0, 0.68
rows = []
for f in sorted(glob.glob(os.path.join(ROOT, "data/archive/2026-*/pregame_inputs.json"))):
    for pk in sorted(json.load(open(f)).get("games", {})):
        g = json.load(open(f))["games"][pk]; m = g.get("model") or {}; fin = F.get(str(pk))
        if not fin or m.get("away_runs") is None or m.get("home_runs") is None: continue
        rows.append(dict(pk=str(pk), date=fin["date"], mu_a=m["away_runs"] + 0.20, mu_h=m["home_runs"] + 0.20, ya=fin["away_runs"], yh=fin["home_runs"], wp=m.get("home_wp")))
rows.sort(key=lambda r: (r["date"], r["pk"]))
if SCRAMBLE:
    rng = np.random.default_rng(1); byd = {}
    for r in rows: byd.setdefault(r["date"], []).append(r)
    for d, rs in byd.items():
        ys = [(r["ya"], r["yh"]) for r in rs]; perm = rng.permutation(len(ys))
        for r, j in zip(rs, perm): r["ya"], r["yh"] = ys[j]
tr = [r for r in rows if r["date"] < CUT]; te = [r for r in rows if r["date"] >= CUT]
def team(rs): return np.array([v for r in rs for v in (r["mu_a"], r["mu_h"])]), np.array([v for r in rs for v in (r["ya"], r["yh"])])
def raw(mu, r): return np.concatenate([nbinom.sf(math.floor(L), r, r / (r + mu)) for L in LINES])
def outc(y): return np.concatenate([(y > L) for L in LINES]).astype(float)
def shrink(p, k): p = np.clip(p, 1e-4, 1 - 1e-4); return 1 / (1 + np.exp(-k * np.log(p / (1 - p))))
def brier_ll(p, o): p = np.clip(p, 1e-6, 1 - 1e-6); return float(np.mean((p - o) ** 2)), float(-np.mean(o * np.log(p) + (1 - o) * np.log(1 - p)))
mtr, ytr = team(tr); mte, yte = team(te); otr, ote = outc(ytr), outc(yte)
obj = lambda th: brier_ll(shrink(raw(mtr, math.exp(th[0])), th[1]), otr)[1] if 0.2 <= th[1] <= 2.0 and 0 <= th[0] <= math.log(200) else 9.0
# registered search: grid over log r in [ln 1, ln 200] x k in [0.2, 2.0], then Nelder-Mead from the best grid point
G = [(lr, k) for lr in np.linspace(0, math.log(200), 61) for k in np.linspace(0.2, 2.0, 46)]
best = min(G, key=obj); res = minimize(obj, np.array(best), method="Nelder-Mead", options=dict(xatol=1e-6, fatol=1e-9, maxiter=4000))
r_hat, k_hat = float(math.exp(res.x[0])), float(res.x[1])
def wp(ma, mh, r, kmax=30):
    k = np.arange(kmax + 1); pa = nbinom.pmf(k, r, r / (r + ma)); ph = nbinom.pmf(k, r, r / (r + mh))
    return float((ph[1:] * np.cumsum(pa)[:-1]).sum() + 0.5 * (pa * ph).sum())
def score(r, k):
    p_raw = raw(mte, r); b_s, l_s = brier_ll(shrink(p_raw, k), ote); b_r, l_r = brier_ll(p_raw, ote)
    pw = np.array([wp(x["mu_a"], x["mu_h"], r) for x in te]); ow = np.array([1.0 if x["yh"] > x["ya"] else 0.0 for x in te])
    b_w, l_w = brier_ll(pw, ow)
    return dict(r=r, k=k, shipped_brier=b_s, shipped_logloss=l_s, raw_brier=b_r, raw_logloss=l_r,
                full_dist_logscore=float(nbinom.logpmf(yte, r, r / (r + mte)).mean()), nb_winprob_brier=b_w, nb_winprob_logloss=l_w,
                shutout_pred=float(nbinom.pmf(0, r, r / (r + mte)).mean()))
cur = score(R0, K0); new = score(r_hat, k_hat)
sw = [x for x in te if x["wp"] is not None]; bw, lw = brier_ll(np.array([x["wp"] for x in sw]), np.array([1.0 if x["yh"] > x["ya"] else 0.0 for x in sw]))
out = dict(scramble=SCRAMBLE, n_train_games=len(tr), n_test_games=len(te), n_test_team_games=int(len(yte)), fit=dict(r=r_hat, k=k_hat, train_logloss=float(res.fun), grid_start=[math.exp(best[0]), best[1]]),
           current_r8_k068=cur, joint_refit=new, shutout_actual_test=float((yte == 0).mean()),
           posted_winprob=dict(n=len(sw), brier=bw, logloss=lw, uses_r_or_k=False, note="Pythagorean home_wp from the archive; identical under both settings by construction"),
           projection_bias=dict(all=dict(mean_mu=float(np.concatenate([mtr, mte]).mean()), mean_runs=float(np.concatenate([ytr, yte]).mean())),
                                train=dict(mean_mu=float(mtr.mean()), mean_runs=float(ytr.mean())), test=dict(mean_mu=float(mte.mean()), mean_runs=float(yte.mean()))))
out["pass"] = dict(brier_ok=new["shipped_brier"] <= cur["shipped_brier"], logloss_ok=new["shipped_logloss"] <= cur["shipped_logloss"], posted_winprob_unchanged=True)
out["pass"]["PASS"] = all(out["pass"].values())
json.dump(out, open(OUT, "w"), indent=1, sort_keys=True); print(json.dumps(out, indent=1, sort_keys=True))
