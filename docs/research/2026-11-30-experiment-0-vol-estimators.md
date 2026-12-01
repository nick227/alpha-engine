# Experiment #0: better price ranges from volatility estimators we can already compute

**Conclusion.** None of the four OHLC volatility estimators, nor their average, beats `price_range/v2`'s interval score with statistical confidence. The average of all four comes closest: 0.3% better at 5 sessions (t −1.98) and 0.2% at 21 (t −1.27). The intraday-range estimators do fix v2's under-coverage in the calmest stocks. v2 is kept. This is worth retesting once the holdout and a longer history are available, but it isn't a winner now.

## Setup

- **Data:** `pit_v2`, which is `pit_v1` plus four estimator columns from pit.db OHLC (`pit_features.ohlc_vols`). Content hash `e32419fc…`. Survivorship-free, 1,000 names per session.
- **Estimators:** close-to-close, Parkinson, Garman-Klass and Yang-Zhang. Each uses the same form as v2, √(½·e₆₃² + ½·e₂₅₂²), with the same data-break filter, so only the estimator differs. A fifth scenario is the equal-weight average of the four.
- **Method:** `scale`. The estimator × √h sets each stock's scale, and the 80% interval uses the training folds' pooled 10%/90% standardized-move quantiles. The baseline is the identical procedure with `sigma_v2`. The sanity scenario `vol_v2check_*` reproduces the baseline exactly (difference 0.00000).
- **Walk-forward:** 3 fixed folds, test blocks 2025-08-28 → 2026-05-27, 187 test dates and about 187,000 forecasts per method. The last 6 months (from 2026-05-28) are locked and **were not opened**.
- **Scoring:** the 80% interval score (width + 10 × miss distance, in return units; lower is better). It's compared per date against v2, with a Newey–West t on independent dates: 38 at 5 sessions, 9 at 21.
- **Reproduce:** `python -m app.research.lab run vol_* --full --dataset pit_v2`, then `PYTHONPATH=. python research/experiments/exp0_breakdown.py`.

## Results

| Method | 5 sessions: score (vs v2, t) | coverage | width | 21 sessions: score (vs v2, t) | coverage | width |
|---|---|---|---|---|---|---|
| v2 (baseline) | 0.21879 | 76.0% | 10.9% | 0.45445 | 75.5% | 23.4% |
| close-to-close | 0.21877 (−0.00003, −0.35) | 76.6% | 11.0% | 0.45488 (+0.00043, +1.62) | 75.6% | 23.4% |
| Parkinson | 0.21820 (−0.00059, −0.98) | 77.1% | 11.0% | 0.45375 (−0.00070, −1.40) | 76.0% | 23.5% |
| Garman-Klass | 0.21829 (−0.00051, −0.86) | 77.3% | 11.1% | 0.45403 (−0.00043, −1.11) | 76.2% | 23.5% |
| Yang-Zhang | 0.21864 (−0.00015, −0.87) | 76.7% | 11.0% | 0.45525 (+0.00080, +0.56) | 75.4% | 23.3% |
| **average of 4** | **0.21814 (−0.00065, −1.98)** | 76.9% | 11.0% | **0.45370 (−0.00075, −1.27)** | 75.7% | 23.4% |

The ledger counts 14 trials in family `vol_estimators`: 12 scenarios and 2 noise runs. No result clears |t| ≥ 2 even before accounting for the number of trials.

### By volatility quintile (5 sessions; quintiles of v2 sigma within each date)

| Method | Coverage Q1 (calm) | Q2 | Q3 | Q4 | Q5 (volatile) | Score Q1 | Score Q5 |
|---|---|---|---|---|---|---|---|
| v2 | 74.6% | 76.0% | 76.2% | 76.4% | 76.9% | 0.1123 | 0.3987 |
| Parkinson | 79.4% | 78.2% | 76.9% | 75.2% | 75.9% | 0.1112 | 0.3979 |
| Garman-Klass | 79.9% | 78.5% | 77.1% | 75.2% | 75.9% | 0.1114 | 0.3981 |
| Yang-Zhang | 77.0% | 77.1% | 76.6% | 76.2% | 76.5% | 0.1117 | 0.3991 |
| average of 4 | 77.7% | 77.4% | 76.9% | 76.0% | 76.4% | 0.1113 | 0.3980 |

The 21-session pattern is the same (calm-quintile coverage: v2 74.1%, Garman-Klass 78.9%).

### By year (5 sessions)

| Method | 2025 score / coverage | 2026 score / coverage |
|---|---|---|
| v2 | 0.1988 / 79.4% | 0.2362 / 73.1% |
| average of 4 | 0.1981 / 80.1% | 0.2355 / 74.0% |
| Parkinson | 0.1980 / 80.3% | 0.2358 / 74.3% |

Every method under-covers in 2026 (73–74% against 80%). The miss is shared calibration drift, since the interval quantiles come from earlier folds; no estimator causes it.

## How to read the noise run

`lab noise vol_avg_range5` (labels shuffled within each date) shows the average estimator beating v2 by 0.0019 (t −8.8); at 21 sessions it's 0.0050 (t −12.0). This isn't luck. When the inputs carry no information about each stock, a scale that varies less across stocks scores better, and averaging four estimators reduces that variation. For range targets the noise run therefore measures this "flattening" reward and isn't a null distribution for t. On real data the average's gain (0.00065) is about a third of the pure flattening reward, so the per-stock information in v2's sigma still matters. A range idea should beat the baseline by clearly more than its noise-run gain before it's believed.

## Limits

- Three folds and nine months of tests. At 21 sessions there are only 9 independent dates.
- Coverage drift (2026) dominates all estimator differences. Recalibrating the quantiles more often is a separate, probably larger, lever. It's untested here.
- pit.db OHLC is split-adjusted only. Intraday-range estimators ignore overnight gaps by construction. Yang-Zhang includes them but is noisier at 63 sessions.
