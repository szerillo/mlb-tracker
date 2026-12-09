# NB-JOINT-1 results: joint refit of team-total r and shrink k (Dec 9 2026)

Registration: PREREG_nb_joint.md, commit f10d4ea (2026-12-09 23:26:07 UTC). Scrambled dry run started 23:26:13, the one
registered run started 23:26:21 (logs: dryrun_scramble.log, nb_joint_run.log). Raw output nb_joint_result.json, commit 7249de3.
A clean rerun from a fresh clone of 7249de3 reproduced nb_joint_result.json byte for byte (sha256 6081b509...).

## Fit (games before 2026-07-01, pooled log loss over lines 2.5-5.5)
r = 200.0 (the upper search bound: near Poisson), k = 0.660. The grid's best point was already at the r bound. The search did not
find an interior optimum: r and k both flatten the probabilities, so on binary over/under outcomes they trade off, and the fit
moved all of the flattening into k.

## Before/after on the 1,161 test games from 2026-07-01 (2,322 team-games, 9,288 line outcomes). Lower is better.
| quantity | r = 8, k = 0.68 (shipped) | r = 200, k = 0.660 (fit) |
|---|---|---|
| **shipped team totals, Brier (bar)** | 0.229481 | **0.229433** |
| **shipped team totals, log loss (bar)** | 0.651063 | **0.651003** |
| raw team totals (no shrink), Brier | **0.230906** | 0.234472 |
| raw team totals, log loss | **0.655044** | 0.665507 |
| full run distribution, log score per team-game (higher is better) | **-2.5053** | -2.6707 |
| win probability from the two NB distributions, Brier | 0.243134 | **0.243012** |
| win probability from the two NB distributions, log loss | 0.679104 | **0.678730** |
| posted win probability (Pythagorean, uses neither r nor k), Brier / log loss | 0.243027 / 0.678851 | unchanged |
| shutouts predicted vs 6.5% actual | 3.6% | 1.8% |

Wired on the branch as r = 200, k = 0.66 (rounded): 0.229434 / 0.651007, still within the bar.

## Verdict against the registered bar: PASS
Shipped Brier and log loss are both lower, and the posted win probability is unchanged. Margins are small: Brier -0.000048,
log loss -0.000060.

## Caveats that travel with the PASS
- The fit sits on the search bound (r = 200, effectively Poisson). It is not an interior estimate of r.
- It makes the run distribution worse: shutouts 1.8% predicted vs 6.5% actual, and the full-distribution log score falls from
  -2.505 to -2.671. Anything that reads the distribution itself (shutout or exact-runs displays) would get worse.
- The gain on the bar (6e-5 log loss) is smaller than the gain from refitting k alone at r = 8 seen in the Dec 9 diagnostic
  (k 0.796: 0.650922 / 0.229383, disclosed in the registration). That variant is not registered here and was not run in this round.
- The 28% market blend is computed in `_apxEdgeBarTT` but unused; no team-total odds exist before July, so it was not fit.

## Projection bias (reported, not fixed this round)
Mean projected team runs + 0.20 vs actual: all rows 4.22 vs 4.53 (-0.31); train 4.23 vs 4.71 (-0.48); test 4.22 vs 4.46
(-0.25). BARTOLO's pregame team-run projection ran low in 2026 on these games.

## Status
Branch fix/nb-joint-refit carries the wired fit. Not merged: Kirk/Sean merge. Main ships r = 8, k = 0.68 (comment corrected
in 7f6aed0).
