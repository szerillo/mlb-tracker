# Team-total run distribution: dispersion r (Dec 9 2026)

Issue (Sean, Dec 9): `pgPOverTeam` (index.html) and `p_over_tt` (scripts/sides_board.py) document r = 3.5 but run with the
default r = 8.0, and no caller passes r. Found by the box-score build (r = 8 predicts 2.9% shutouts vs 6.4% actual).

Scripts: `fetch_finals.py` (2026 regular-season finals from the Stats API, 2,429 games), `fit_r.py` (fits and calibration),
`shrink_check.py` (sides-board shrink diagnostic). Outputs: `finals_2026.json`, `fit_r_result.json`, `shrink_check_result.json`,
logs `fit_r.log`, `shrink_check.log`.

## Fit (negative binomial, MLE of r; mean = projected team runs + 0.20, as both functions use)
| fit | team-games | r | 95% CI (profile) | 95% CI (game bootstrap) |
|---|---|---|---|---|
| conditional on BARTOLO's archived pregame projection (May 30 - Sep 27) | 3,174 | **3.42** | 3.13-3.74 | 3.10-3.77 |
| pooled, all 2026 team-games around the league mean (4.48 runs) | 4,858 | 3.36 | 3.13-3.61 | 3.11-3.59 |
| conditional, games before Jul 1 only (used for the out-of-sample test) | 852 | 3.60 | | |

Wired default: r = 3.4. Note: the projections run low in this sample (mean mu + 0.20 = 4.22 vs 4.53 actual).

## Shutout rate (P(0 runs))
| sample | actual | r = 8 | r fit |
|---|---|---|---|
| all 2026 team-games (pooled mean) | 6.2% | 2.8% | 5.8% |
| projected team-games, full | 5.9% | 3.6% | 6.7% (r 3.42) |
| projected team-games, test half (Jul 1+) | 6.5% | 3.6% | 6.4% (r 3.60) |

## Out-of-sample calibration (r fit before Jul 1, scored on 1,161 games / 2,322 team-games from Jul 1)
Lower is better. Raw = the negative binomial probability. Sides board = raw then the 0.68 logit shrink in `p_over_tt`.

| quantity | r = 8 Brier | r fit Brier | r = 8 log loss | r fit log loss |
|---|---|---|---|---|
| team total over 2.5, raw | 0.2125 | 0.2121 | 0.6162 | 0.6148 |
| team total over 3.5, raw | 0.2453 | 0.2460 | 0.6838 | 0.6851 |
| team total over 4.5, raw | 0.2452 | 0.2454 | 0.6839 | 0.6842 |
| team total over 5.5, raw | 0.2207 | 0.2193 | 0.6362 | 0.6318 |
| **team totals pooled (4 lines), raw** | 0.2309 | **0.2307** | 0.6550 | **0.6540** |
| **team totals pooled, sides board (k = 0.68)** | **0.2295** | 0.2310 | **0.6511** | 0.6543 |
| team totals pooled, shrink refit on first half (k 0.80 / 0.88) | **0.2294** | 0.2303 | **0.6509** | 0.6529 |
| full run distribution, log score per team-game | | | -2.505 | **-2.465** |
| win probability from the two NB distributions | **0.2431** | 0.2436 | **0.6791** | 0.6801 |
| site's posted win probability (Pythagorean, does not use r), reference | 0.2430 | | 0.6789 | |

Runs distribution, test half (actual / r = 8 / r fit): 0 runs 6.5 / 3.6 / 6.4%; 3 runs 13.9 / 16.6 / 14.8%; 4 runs 12.2 / 15.5 /
13.1%; 11+ runs 4.7 / 2.2 / 4.2%.

## Reading
- r = 3.4 is the right shape for the run distribution: shutouts, blowouts and the full log score all improve a lot.
- The bettable team-total probability is not raw: `p_over_tt` shrinks it (logit x 0.68) and the index edge pill blends it with
  the market (lambda 0.28). Both were tuned on r = 8 output. With r = 3.4 the shipped sides-board probability gets worse out of
  sample (log loss 0.6511 to 0.6543), and refitting the shrink does not recover it (0.6529). Win probability from the NB is also
  slightly worse; the site's posted win probability does not use r.
- So calibration is not equal or better on the shipped team-total path. The r = 3.4 default sits on branch fix/nb-dispersion,
  not merged. A joint refit of r, the shrink and the market blend is a calibration ruling (Fable).
