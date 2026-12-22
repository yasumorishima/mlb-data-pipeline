# Results: the "result vs process" claims on 2025 -> 2026

Rules: `PREREG_2026.md` (merged as `959a008` before the run). Scored once in the
cloud on 2026-12-22. Written by `report_2026.py` from `results_2026.json` (md5
`528429e42f229148722b29bc981969c5`).

## Primary comparisons

Difference in weighted mean absolute error of next season's ERA / wOBA; below 0
means the first number predicted better. Intervals are not corrected; the
reading uses the Holm-corrected p.

| key | comparison | 2025 -> 2026 | 95 % interval | Holm p | reading | 2023 and 2024 pairs, same build |
| --- | --- | ---: | ---: | ---: | --- | ---: |
| P1 | FIP - last ERA | -0.012 | -0.036 to +0.011 | 1.00 | indistinguishable | -0.026 |
| P2 | xERA - last ERA | -0.019 | -0.044 to +0.005 | 0.60 | indistinguishable | -0.032 |
| P3 | K-BB% - last ERA | +0.002 | -0.033 to +0.037 | 1.00 | indistinguishable | -0.040 |
| B1 | last xwOBA - last wOBA | -0.00036 | -0.00145 to +0.00070 | 1.00 | indistinguishable | -0.00075 |
| B2 | wOBA + xwOBA - last wOBA | -0.00036 | -0.00115 to +0.00042 | 1.00 | indistinguishable | -0.00083 |

Readings: 5 indistinguishable of five.

"Indistinguishable" is not "no difference". The registration said before the run
that effects of the README's size are at or below what one season can show, so
this neither confirms nor overturns the README claims.

The README's estimate lies inside this season's interval for P1, P2, B1, B2 and outside it for P3.
That is a description, not a registered test: the README's estimate has its own
interval.

## Error of every model (descriptive)

Pitchers: 359 pairs, fitted on 2,576.

| model | 2025 -> 2026 | 2023 and 2024 pairs |
| --- | ---: | ---: |
| constant | 0.919 | 0.914 |
| last ERA | 0.903 | 0.897 |
| FIP | 0.891 | 0.871 |
| xERA | 0.883 | 0.864 |
| K-BB% | 0.905 | 0.857 |

| other comparison | difference | 95 % interval |
| --- | ---: | ---: |
| last ERA - constant | -0.017 | -0.040 to +0.007 |
| FIP - constant | -0.029 | -0.059 to +0.001 |
| xERA - constant | -0.036 | -0.067 to -0.005 |
| K-BB% - constant | -0.014 | -0.054 to +0.024 |
| FIP - xERA | +0.007 | -0.015 to +0.029 |
| K-BB% - FIP | +0.014 | -0.012 to +0.041 |
| K-BB% - xERA | +0.021 | -0.006 to +0.048 |

Batters: 231 pairs, fitted on 1,685.

| model | 2025 -> 2026 | 2023 and 2024 pairs |
| --- | ---: | ---: |
| constant | 0.02465 | 0.02768 |
| last wOBA | 0.02295 | 0.02454 |
| last xwOBA | 0.02258 | 0.02380 |
| wOBA + xwOBA | 0.02258 | 0.02371 |
| wOBA + xwOBA + sprint speed | 0.02276 | 0.02383 |

| other comparison | difference | 95 % interval |
| --- | ---: | ---: |
| last wOBA - constant | -0.00170 | -0.00338 to -0.00003 |
| last xwOBA - constant | -0.00206 | -0.00385 to -0.00032 |
| wOBA + xwOBA - constant | -0.00206 | -0.00387 to -0.00027 |
| wOBA + xwOBA - last xwOBA | +0.00000 | -0.00035 to +0.00035 |
| wOBA + xwOBA + sprint speed - wOBA + xwOBA | +0.00018 | -0.00010 to +0.00045 |

## By first-season sample size (descriptive)

Twenty cells and no correction, so an interval that excludes 0 here is not a finding.

| BF in 2025 | pairs | FIP - last ERA | xERA - last ERA | K-BB% - last ERA |
| --- | ---: | ---: | ---: | ---: |
| 100-199 | 87 | +0.014 (-0.066 to +0.090) | +0.020 (-0.044 to +0.083) | -0.026 (-0.127 to +0.074) |
| 200-399 | 154 | -0.002 (-0.038 to +0.033) | -0.014 (-0.055 to +0.028) | +0.005 (-0.055 to +0.067) |
| 400-599 | 46 | -0.002 (-0.057 to +0.052) | -0.012 (-0.075 to +0.054) | +0.024 (-0.067 to +0.113) |
| 600+ | 72 | -0.044 (-0.080 to -0.008) | -0.051 (-0.090 to -0.013) | +0.004 (-0.048 to +0.056) |

| PA in 2025 | pairs | last xwOBA - last wOBA | wOBA + xwOBA - last wOBA |
| --- | ---: | ---: | ---: |
| 100-199 | 14 | -0.00346 (-0.00970 to +0.00168) | -0.00269 (-0.00743 to +0.00157) |
| 200-399 | 52 | -0.00156 (-0.00419 to +0.00106) | -0.00135 (-0.00310 to +0.00036) |
| 400-599 | 101 | +0.00055 (-0.00106 to +0.00210) | +0.00038 (-0.00082 to +0.00151) |
| 600+ | 64 | -0.00032 (-0.00203 to +0.00142) | -0.00035 (-0.00164 to +0.00094) |
