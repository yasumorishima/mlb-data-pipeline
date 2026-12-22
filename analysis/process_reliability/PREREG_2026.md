# Pre-registration: do the "result vs process" claims hold on 2025 -> 2026?

Written on 2026-12-22, before any 2026 ERA or wOBA was read for this test.

## Construct

`dbt/README.md` says that last season's process numbers (FIP, xERA, K-BB%;
xwOBA) predict next season's result (ERA; wOBA) with a smaller error than last
season's result does. Those statements were scored on pairs starting in 2023
and 2024. This test asks whether they hold, with the same fits, on the one
season of pairs they were not scored on: 2025 -> 2026.

A do-nothing arm is kept: `const`, which predicts the same number for everyone.
It cannot win here by construction of the claims: every primary comparison is
against last season's result, and `const` is reported next to it.

## Data

- Code of the build: `master` at `7a36029e01fd2b24e0c1d4eeaa88aa67ae61fe65` (`dbt/` directory).
- Raw data: HF `yasumorishima/mlb-stats` at
  `97fd997f6b4987cabc121062e55c8b6d948c3435` (after the 2026-12-21 refresh).
  2026 is `is_partial = false` there (868 pitcher and 662 batter rows).
- Pitchers: 100+ batters faced in both seasons, a Statcast xERA in both.
  Batters: 100+ PA in the first season and 300+ PA in the next.
- Fit: pairs whose first season is 2015-2022 (2,576 pitcher pairs, 1,685
  batter pairs). Unchanged from the README; 2023-2025 are not added.
- Test: pairs whose first season is 2025: 359 pitcher pairs, 231 batter pairs
  (counts only were read).

## Models and metric

Weighted least squares of next season's ERA (wOBA) on last season's number(s),
weights = next season's BF (PA). Metric: absolute error of the prediction,
averaged with the same weights (wMAE). Comparisons are paired: the same player,
the same season, the difference of the two absolute errors.

## Primary comparisons (five, corrected together)

| key | claim in dbt/README.md | comparison |
| --- | --- | --- |
| P1 | FIP predicts next ERA better than ERA does | fip - era |
| P2 | xERA does | xera - era |
| P3 | K-BB% does | kbb - era |
| B1 | xwOBA predicts next wOBA better than wOBA does | xwoba - woba |
| B2 | wOBA and xwOBA together do | both - woba |

- Interval: 95 %, 10,000 resamples of players, seed 20261222.
- p: two-sided from the same resamples; Holm over the five.
- Reading, fixed now: **better** if Holm p < 0.05 and the difference is below
  0; **worse** if Holm p < 0.05 and it is above 0; otherwise
  **indistinguishable**. "Indistinguishable" is not "no difference", and the
  sign of the estimate is not evidence on its own. The printed 95 % interval is
  not corrected, so it can exclude 0 while the reading is indistinguishable.

## Resolution, stated before the run

One season is a small test. The same procedure on 2023 pairs alone and on 2024
pairs alone (`dev_2026.json`) gave these 95 % half-widths; the last column is
the README's estimate (2023 and 2024 pairs together).

| key | half-width, one season | README estimate |
| --- | ---: | ---: |
| P1 | 0.021 to 0.025 | -0.026 |
| P2 | 0.025 to 0.026 | -0.032 |
| P3 | 0.034 to 0.036 | -0.040 |
| B1 | 0.0010 | -0.00074 |
| B2 | 0.0008 | -0.00083 |

The half-widths are uncorrected. At Holm's first step (p < 0.01) the smallest
readable difference is about 1.3 times larger: P1 0.028 to 0.032, P2 0.033, P3
0.044 to 0.047, B1 0.0013, B2 0.0010; the later steps are easier. So a true
effect of the README's size is at or below what one season can show for all
five, clearly below for B1. In the rehearsal only 1 of 5 (2023)
and 2 of 5 (2024) readings were "better" although the pooled ones all are. An
indistinguishable reading here therefore does not overturn a README claim; a
"worse" reading would contradict it.

## Also reported, whatever they show (descriptive, no reading)

- wMAE of every model, including `const` and wOBA + xwOBA + sprint speed.
- The other pairs of models (each against `const`; fip-xera, kbb-fip, kbb-xera;
  both-xwoba; adding sprint speed), with 95 % intervals.
- The five comparisons by first-season sample size (100-199, 200-399, 400-599,
  600+ BF / PA).
- The 2023 + 2024 numbers on the same build. They equal the README's up to the
  last printed digit (xwoba - woba is -0.00075 here, -0.00074 there).

There is no pooled 2023-2025 figure: it would mix seen and unseen seasons.

## What was already seen

- 2026 outcomes were read in aggregate by `analysis/decision_pairs` and
  `analysis/decision_pairs_batters` (2025 -> 2026 as pairwise
  decisions on the same metrics, HF revision `e006cbe`, with per-group results;
  the pitchers are the same 359, the batters a wider set with 100+ PA in both
  seasons) and by the 2026 team-wins scoring. In them
  FIP, xERA and K-BB% were indistinguishable from ERA, and xwOBA was better
  than wOBA. So this test is held out from the fit, not unseen by the owner or
  by the author of this file, and it is not independent of those two.
- The published reliability marts have included the 2025 -> 2026 pairs since
  2026 became a finished season, as correlations per bin. They were not opened
  for this test.
- On 2026-12-22 `pitcher_heldout.py`, whose test set has no upper bound, was
  run by mistake on the scoring build, which includes 2026. Its output went to
  `/dev/null` and was not read.

## Gate, passed before this file was written (cloud, 2026-12-22)

- `pitcher_heldout.py` on the 2026-09-29 build (code
  `fe15ff447c5daee03b412c1ebfd9a0e9a3256d1f`, HF
  `6a5ee3dc15882f480a726df0e37c1012360ffb9e`): 696 pairs, 457 pitchers, wMAE const 0.9137, era 0.8968, fip
  0.8713, xera 0.8644, kbb 0.8568, as recorded.
- `batter_heldout.py` (rewritten from the README text; the original was lost)
  on the build the README figures came from (code
  `3e66f56b39354720e6c0b29c84b543971a240c5a`, HF
  `db8224fa05bbc1be59395f4b3641223ef500bcbd`):
  509 pairs, 335 batters, const 0.02768, wOBA 0.02454, xwOBA 0.02380, both
  0.02371, with sprint speed 0.02383, as in the README. Its bootstrap interval
  ends differ from the README's by up to 0.00002 (other random draws). On the
  build after that day's refresh xwOBA is 0.02379.

## Run

`python heldout_2026.py <duckdb file> --score`, once. The script stops if a
result file exists, if a file below differs from its md5, or if the build does
not give `dev_2026.json` again. If it stops before writing a result, the cause
goes into an "Amendments" section here before it is run again. The result is reported whatever it is, in
`RESULTS_2026.md`, with numbers written by a script, and next to the
old claims `dbt/README.md` gets one added item per role that gives every one of
its readings with the interval, and the wMAE of `const`; the old claims are not
rewritten.

## Frozen files (md5)

`pproc.duckdb` is the scoring build (not in the repository).

759d6dd1fe6b7573ed6f30e5e36ab657  heldout_2026.py
22a1de5dc0b955449c2cf10e5d854fcf  pitcher_heldout.py
9fd19ea974ce3584ea0e95af0cc5bb33  batter_heldout.py
fac9c9ccba32e58742dcc570e7a39804  dev_2026.json
d0aff788885ae9023640429ddbaa0aa3  pproc.duckdb
