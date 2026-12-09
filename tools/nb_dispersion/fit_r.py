"""Fit the negative binomial dispersion r for BARTOLO team-game runs (2026 regular season) and compare r=8 (old default)
with the fit. Two fits:
  pooled      : every 2026 team-game (Stats API finals), one mean, r by MLE (the dispersion of runs around the league mean)
  conditional : team-games with an archived pregame BARTOLO projection, mean_i = projected team runs + 0.20 (exactly
                what pgPOverTeam / p_over_tt use), r by MLE. This is the r the functions need.
CIs: profile likelihood (chi2 1 df) and a game-blocked bootstrap (1,000 draws). Calibration is out of sample: r fit on
games before 2026-07-01, scored on games from 2026-07-01, against r = 8."""
import json, glob, os, math, datetime, sys
import numpy as np
from scipy.stats import nbinom, chi2
from scipy.optimize import minimize_scalar
print("start", datetime.datetime.now(datetime.UTC).isoformat())
HERE = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.dirname(os.path.dirname(HERE))
F = json.load(open(os.path.join(HERE, "finals_2026.json")))
rng = np.random.default_rng(20261209)
def ll(r, y, mu): return float(nbinom.logpmf(y, r, r / (r + mu)).sum())
def mle(y, mu):
    res = minimize_scalar(lambda lr: -ll(math.exp(lr), y, mu), bounds=(math.log(0.3), math.log(500)), method="bounded")
    return math.exp(res.x), -res.fun
def profile_ci(y, mu, r_hat, l_hat):
    crit = chi2.ppf(0.95, 1) / 2
    grid = np.exp(np.linspace(math.log(r_hat / 4), math.log(r_hat * 4), 801))
    ok = [r for r in grid if l_hat - ll(r, y, mu) <= crit]
    return min(ok), max(ok)
def boot_ci(y, mu, gid, B=1000):
    games = np.unique(gid); idx = {g: np.where(gid == g)[0] for g in games}; rs = []
    for _ in range(B):
        pick = np.concatenate([idx[g] for g in rng.choice(games, len(games))]); rs.append(mle(y[pick], mu[pick])[0])
    return float(np.percentile(rs, 2.5)), float(np.percentile(rs, 97.5))
res = {}
# ---- pooled fit on every 2026 team-game
y_all = np.array([v[k] for v in F.values() for k in ("away_runs", "home_runs")]); gid_all = np.repeat(np.arange(len(F)), 2)
m_all = np.full(len(y_all), y_all.mean())
r, l = mle(y_all, m_all)
res["pooled"] = dict(n_team_games=int(len(y_all)), n_games=len(F), mean_runs=float(y_all.mean()), var_runs=float(y_all.var()), r=r,
                     r_ci_profile=profile_ci(y_all, m_all, r, l), r_ci_boot=boot_ci(y_all, m_all, gid_all),
                     shutout_actual=float((y_all == 0).mean()), shutout_pred_fit=float(nbinom.pmf(0, r, r / (r + y_all.mean()))),
                     shutout_pred_r8=float(nbinom.pmf(0, 8, 8 / (8 + y_all.mean()))))
# ---- conditional fit on archived BARTOLO projections
rows = []
for f in sorted(glob.glob(os.path.join(ROOT, "data/archive/2026-*/pregame_inputs.json"))):
    d = json.load(open(f))
    for pk, g in d.get("games", {}).items():
        m = g.get("model") or {}; fin = F.get(str(pk))
        if not fin or m.get("away_runs") is None or m.get("home_runs") is None: continue
        rows.append(dict(pk=str(pk), date=fin["date"], mu_a=m["away_runs"] + 0.20, mu_h=m["home_runs"] + 0.20, ya=fin["away_runs"], yh=fin["home_runs"], wp=m.get("home_wp")))
print("games with archived projection + final:", len(rows))
def arrays(rs):
    y = np.array([v for r_ in rs for v in (r_["ya"], r_["yh"])]); mu = np.array([v for r_ in rs for v in (r_["mu_a"], r_["mu_h"])])
    return y, mu, np.repeat(np.arange(len(rs)), 2)
y, mu, gid = arrays(rows)
r_c, l_c = mle(y, mu)
res["conditional"] = dict(n_games=len(rows), n_team_games=int(len(y)), first=rows and min(r_["date"] for r_ in rows), last=max(r_["date"] for r_ in rows),
                          mean_mu=float(mu.mean()), mean_runs=float(y.mean()), r=r_c, r_ci_profile=profile_ci(y, mu, r_c, l_c), r_ci_boot=boot_ci(y, mu, gid),
                          shutout_actual=float((y == 0).mean()), shutout_pred_fit=float(nbinom.pmf(0, r_c, r_c / (r_c + mu)).mean()),
                          shutout_pred_r8=float(nbinom.pmf(0, 8, 8 / (8 + mu)).mean()), shutout_pred_r35=float(nbinom.pmf(0, 3.5, 3.5 / (3.5 + mu)).mean()),
                          loglik_fit=l_c, loglik_r8=ll(8, y, mu))
# ---- out-of-sample calibration: fit before 2026-07-01, score from 2026-07-01
tr = [r_ for r_ in rows if r_["date"] < "2026-07-01"]; te = [r_ for r_ in rows if r_["date"] >= "2026-07-01"]
ytr, mutr, _ = arrays(tr); r_tr, _ = mle(ytr, mutr); yte, mute, _ = arrays(te)
def p_over(line, m, r): return nbinom.sf(math.floor(line), r, r / (r + m))
def shrink(p, k=0.68):
    p = np.clip(p, 1e-4, 1 - 1e-4); return 1 / (1 + np.exp(-k * np.log(p / (1 - p))))
def scores(p, o):
    p = np.clip(p, 1e-6, 1 - 1e-6); return float(np.mean((p - o) ** 2)), float(-np.mean(o * np.log(p) + (1 - o) * np.log(1 - p)))
def wp(ma, mh, r, kmax=30):
    k = np.arange(kmax + 1); pa = nbinom.pmf(k, r, r / (r + ma)); ph = nbinom.pmf(k, r, r / (r + mh))
    ca = np.cumsum(pa); win = float((ph[1:] * ca[:-1]).sum()); tie = float((pa * ph).sum()); return win + 0.5 * tie
cal = dict(r_fit_first_half=r_tr, n_test_games=len(te), n_test_team_games=int(len(yte)), team_totals={}, team_totals_sides_board={}, win_prob={})
for name, rr in (("r8_old", 8.0), ("r_fit", r_tr)):
    for line in (2.5, 3.5, 4.5, 5.5):
        p = p_over(line, mute, rr); o = (yte > line).astype(float)
        b, lg = scores(p, o); bs, lgs = scores(shrink(p), o)
        cal["team_totals"].setdefault(str(line), {})[name] = dict(brier=b, logloss=lg, mean_p=float(p.mean()), freq=float(o.mean()))
        cal["team_totals_sides_board"].setdefault(str(line), {})[name] = dict(brier=bs, logloss=lgs, mean_p=float(shrink(p).mean()))
    allp = np.concatenate([p_over(L, mute, rr) for L in (2.5, 3.5, 4.5, 5.5)]); allo = np.concatenate([(yte > L).astype(float) for L in (2.5, 3.5, 4.5, 5.5)])
    b, lg = scores(allp, allo); bs, lgs = scores(shrink(allp), allo)
    cal["team_totals"].setdefault("pooled_4_lines", {})[name] = dict(brier=b, logloss=lg)
    cal["team_totals_sides_board"].setdefault("pooled_4_lines", {})[name] = dict(brier=bs, logloss=lgs)
    cal.setdefault("pmf_logscore_per_team_game", {})[name] = float(nbinom.logpmf(yte, rr, rr / (rr + mute)).mean())
    pw = np.array([wp(r_["mu_a"], r_["mu_h"], rr) for r_ in te]); ow = np.array([1.0 if r_["yh"] > r_["ya"] else 0.0 for r_ in te])
    b, lg = scores(pw, ow); cal["win_prob"][name] = dict(brier=b, logloss=lg, mean_p_home=float(pw.mean()), home_win_rate=float(ow.mean()))
sw = np.array([r_["wp"] for r_ in te if r_["wp"] is not None]); so = np.array([1.0 if r_["yh"] > r_["ya"] else 0.0 for r_ in te if r_["wp"] is not None])
b, lg = scores(sw, so); cal["win_prob"]["site_posted_wp_reference"] = dict(brier=b, logloss=lg, n=int(len(sw)), note="site win prob is Pythagorean, does not use r")
cal["shutout_test"] = dict(actual=float((yte == 0).mean()), pred_r8=float(nbinom.pmf(0, 8, 8 / (8 + mute)).mean()), pred_fit=float(nbinom.pmf(0, r_tr, r_tr / (r_tr + mute)).mean()))
# distribution table, test half
tab = {}
for k in list(range(0, 11)) + ["11+"]:
    o = (yte >= 11) if k == "11+" else (yte == k)
    f = lambda rr: float((nbinom.sf(10, rr, rr / (rr + mute)) if k == "11+" else nbinom.pmf(k, rr, rr / (rr + mute))).mean())
    tab[str(k)] = dict(actual=float(o.mean()), r8=f(8.0), fit=f(r_tr))
cal["runs_distribution_test_half"] = tab
res["calibration_out_of_sample"] = cal
json.dump(res, open(os.path.join(HERE, "fit_r_result.json"), "w"), indent=1)
print(json.dumps(res, indent=1)[:6000])
