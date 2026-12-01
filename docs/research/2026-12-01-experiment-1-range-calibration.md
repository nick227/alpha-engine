# Experiment #1: recalibrating price ranges as the market changes

**Conclusion.** No recalibration method beats `price_range/v2` on the 80% interval score. Adaptive conformal inference (ACI) and the running correction raise 2026 coverage from 73% to about 77%. They pay for it with wider ranges, and the score barely moves. The best result is ACI with γ = 0.005 at 5 sessions: 0.13% better, t −1.88, below the |t| ≥ 2 bar and before allowing for 11 trials. v2 is kept. The diagnosis below matters more than the board. Most of the coverage shortfall isn't slow drift that recalibration can follow. It comes from market-wide moves on particular days, which no method that waits h sessions for outcomes can see in time. The holdout was not opened.

## Setup

- **Data:** `pit_v2` (hash `e32419fc…`), the same dataset, folds and test dates as experiment #0: 3 folds, 187 test dates from 2025-08-28 to 2026-05-27.
- **Scale:** every scenario uses v2's own sigma (`method: scale`, input `sigma_v2`), so only the calibration differs from the baseline.
- **Methods** (`app/research/calibration.py`, `params.calibration`), with settings fixed before any run:

| Method | What it does | Setting |
|---|---|---|
| static | training-fold 10%/90% quantiles (v2's procedure; sanity check) | — |
| rolling | quantiles of the last 63 sessions of matured outcomes | window 63 |
| running | static interval × EWMA of the multiplier each matured session needed for exactly 80% | half-life 10 sessions |
| aci | adaptive conformal inference (Gibbs & Candès 2021): level a ← a + γ(0.2 − session miss rate) | γ 0.005 and 0.05 |
| by_vol | static quantiles per volatility quintile (within each session) | 5 groups |

- **No look-ahead:** a forecast at session i uses only outcomes of sessions ≤ i − h, which are known at that close. The tests perturb every not-yet-known outcome for each method and check that the interval doesn't change (`tests/test_research_calibration.py`). Sessions in the purge gap are forecast and fed back like any other session, but they aren't scored.
- **Winner rule:** the lowest 80% interval score, with coverage reported. A method can't win by widening, because width is part of the score.

## Results (family `calibration`, 11 trials)

| Method | 5s score (vs v2, t) | 5s coverage | 5s width | 21s score (vs v2, t) | 21s coverage | 21s width |
|---|---|---|---|---|---|---|
| v2 (baseline) | 0.21879 | 76.0% | 10.9% | 0.45445 | 75.5% | 23.4% |
| static (check) | 0.21879 (0.00000) | 76.0% | 10.9% | — | — | — |
| rolling 63 | 0.21933 (+0.00053, +0.01) | 77.4% | 11.4% | 0.46271 (+0.00826, +1.51) | 76.0% | 24.5% |
| running hl10 | 0.21828 (−0.00051, −1.15) | 78.0% | 11.5% | 0.45469 (+0.00024, −0.23) | 77.6% | 24.7% |
| ACI γ 0.005 | **0.21851 (−0.00028, −1.88)** | 76.4% | 11.0% | **0.45410 (−0.00035, −0.59)** | 75.9% | 23.7% |
| ACI γ 0.05 | 0.21850 (−0.00029, −0.91) | 78.4% | 11.6% | 0.46229 (+0.00784, +1.66) | 78.7% | 25.7% |
| by_vol | 0.21898 (+0.00018, +0.37) | 76.0% | 10.9% | 0.45650 (+0.00205, −0.12) | 75.1% | 23.6% |

### Coverage by year and for calm stocks (5 sessions)

| Method | 2025 | 2026 | calmest fifth |
|---|---|---|---|
| v2 / static | 79.4% | 73.1% | 74.6% |
| ACI γ 0.05 | 79.5% | 77.5% | 77.1% |
| running | 79.3% | 76.8% | 76.6% |
| rolling | 77.6% | 77.3% | 76.3% |
| by_vol | 79.4% | 73.0% | 76.6% |

The faster methods do fix most of the 2026 coverage gap. But they widen every range to do it, including on calm days, so the interval score doesn't improve. At 21 sessions the feedback arrives 21 sessions late and the faster methods overshoot (ACI γ 0.05: 78.7% coverage, 10% wider, worse score).

## Why recalibration can't close the gap

From v2's out-of-sample forecasts at 5 sessions:

- **Coverage depends on what the market does next.** Coverage is 80.1% on the half of dates where the cross-section's average move over the horizon is small and 71.8% where it is large. On high versus low cross-sectional dispersion it is 71.5% versus 80.5%. Per-date coverage has a correlation of −0.57 with the size of the average move. These splits use realized outcomes, so they describe the misses and can't be used as a forecast.
- **The pattern changes faster than outcomes arrive.** Autocorrelation of per-date coverage is 0.72 at lag 1, 0.26 at lag 5 (the feedback delay) and −0.12 at lag 10. When a session's misses become known, the conditions that caused them have mostly passed.
- **Misses are spread out, not a handful of crashes.** The worst 10% of dates hold 17% of misses, and dropping them only lifts coverage to 77.9%.

So the shortfall is a **market-volatility-state** problem, not a calibration-drift problem. v2's per-stock sigma comes from 63/252-session history and doesn't respond to the current market regime. Any fix has to use information known *at the forecast date*: VIX level and term structure, recent index realized volatility, or the cross-sectional dispersion of the last few days. That belongs in the scale, not in the quantiles.

## Proposed next experiment (not run)

Experiment #2 (`family: market_vol_scale`): scale = sigma_v2 × f(market state at t), where f is fit on the training folds from 2–3 pre-declared inputs (VIX/VIX3M, 21-day SPY realized volatility vs its 252-day level, 5-day cross-sectional dispersion). Calibration is static, so any gain comes from the scale. pit_v2 already holds these inputs (`mac_VIXCLS`, the `xa_SPY_*` returns), so no new data is needed.

## Limits

- Three folds and nine months of tests; 9 independent dates at 21 sessions.
- The ACI here applies one level to every stock on a date (batch ACI). It keeps the coverage guarantee across dates, not per stock.
- No noise run. Shuffling labels within a date keeps each date's miss rate, which is the only thing these methods react to, so it wouldn't test anything.

## Reproduce

```
python -m app.research.lab run cal_static_range5 cal_rolling_range5 cal_rolling_range21 cal_running_range5 \
  cal_running_range21 cal_aci005_range5 cal_aci005_range21 cal_aci05_range5 cal_aci05_range21 \
  cal_byvol_range5 cal_byvol_range21 --full --dataset pit_v2
```
