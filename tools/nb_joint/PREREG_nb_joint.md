# PREREG NB-JOINT-1: joint refit of the team-total dispersion r and shrink k (registered Dec 9 2026, before any scored run)

Request: Kirk for Sean, Dec 9. Runs on Opus. Branch fix/nb-joint-refit (from main 7f6aed0). No merge by me: on PASS, Kirk/Sean merge.

## Shipped probability being refit
Both team-total paths ship p = shrink(NB_over(line, mu + 0.20, r), k) with r = 8 and k = 0.68:
- index.html `_apxEdgeBarTT`: `pv = pgPOverTeam(line, mu)` (r default 8), then `pc = 1/(1+exp(-0.68*logit pv))`; the pill's edge uses pc.
- scripts/sides_board.py `p_over_tt(line, mu, r=8.0)`: same NB, then the same 0.68 logit shrink.

## The 28% market blend (deviation from the request, disclosed)
Kirk asked for r, the shrink and the edge-pill market blend to be fit together. The blend (TT=mucal_lam28_v1) is computed in
`_apxEdgeBarTT` as `_pt` but is not used: the pill's probability and edge use `pc` (shrink of the raw NB), and sides_board has no
blend. Also, archived team-total market odds exist only from August 2026 (603 games, none before July 1), so a blend cannot be fit
on the registered training window. The blend is therefore not a parameter here. Its dead code is reported, not changed.

## Hypothesis
Fitting (r, k) together on games before July 1 gives a shipped team-total probability at least as well calibrated on the July 1+
games as the current r = 8, k = 0.68.

## Data
- Projections: data/archive/2026-*/pregame_inputs.json, `model.away_runs` / `model.home_runs` (BARTOLO pregame), `model.home_wp`.
- Outcomes: tools/nb_joint/finals_2026.json (Stats API 2026 regular-season finals, 2,429 games, sha256 48c35003bbee806c...).
- Rows: every archived game with a projection and a final (1,587 games). Train: dates before 2026-07-01. Test: dates from
  2026-07-01 (1,161 games, 2,322 team-games).

## Metric and fit
- For each team-game and each line L in {2.5, 3.5, 4.5, 5.5}: p = shrink(NB.sf(floor(L), r, r/(r + mu)), k), outcome = runs > L.
- Fit: minimize pooled log loss on train over log r in [ln 1, ln 200] and k in [0.2, 2.0]: a 61 x 46 grid, then Nelder-Mead from
  the best grid point. Deterministic.
- Scored on test: Brier and log loss of the shipped p (the bar); raw NB p (report); full-distribution log score per team-game
  (report); win probability from the two NB distributions (report); predicted vs actual shutout rate (report).

## Pass bar (set now)
PASS only if all three hold on the test games:
1. shipped team-total Brier (fitted r, k) <= Brier at r = 8, k = 0.68;
2. shipped team-total log loss (fitted r, k) <= log loss at r = 8, k = 0.68;
3. the posted win probability is unchanged. It is the Pythagorean `home_wp`, which uses neither r nor k; the script reports its
   Brier and log loss and asserts it does not depend on the refit.
FAIL: keep r = 8 and k = 0.68, write the result into the RESULTS file, stop. No other variants after the score.

## Reported, not a bar
Projection bias: mean projected team runs + 0.20 vs actual runs (all rows, train, test). Not fixed in this round.

## What was already seen (disclosure)
This is not blind. The Dec 9 diagnostic (branch fix/nb-dispersion, tools/nb_dispersion) used these same rows and test games:
- r alone by maximum likelihood: 3.42 (all rows) and 3.60 (train). The current setup scored test log loss 0.651063 and Brier
  0.229481 (shipped, r = 8, k = 0.68). r = 3.60 with k = 0.68 scored 0.654303 / 0.230983.
- k refit on train with r fixed: r = 8 gave k 0.796, test log loss 0.650922 and Brier 0.229383. r = 3.60 gave k 0.883, test
  0.652885 and 0.230289.
So a joint optimum near r = 8 with k near 0.8 would be expected to pass narrowly. The bar and the fit were not changed after
seeing these. Power is not formally stated: the bar is a point non-inferiority check on 9,288 test line-outcomes.

## Checks
- Scrambled dry run first (`--scramble`: outcomes shuffled within date, seed 1), to confirm the script runs end to end; those
  numbers are not used.
- Then one real run, raw output committed before the write-up.
- A clean rerun from a fresh clone of the committed inputs must reproduce the output file byte for byte.

Scoring script committed with this file: tools/nb_joint/joint_refit.py.
