# Research results: survivorship-free panel (2026-11-29)

No pre-registered directional or magnitude method is supported (0 of 16 after Holm adjustment); the price range is calibrated out of universe and its v2 volatility estimate is now in production. These are research results: none of them qualifies a recommendation, and every one is served by the research APIs regardless.

## Dataset

- Polygon grouped daily (split-adjusted, not dividend-adjusted); 500 sessions 2024-11-29 → 2026-11-27 (21 holidays), 10,503–12,854 bars per session; no session missing against an independent calendar.
- Survivorship: 1,133 common stocks delisted inside the window, 1,119 with bars, 0 bars after a delisting date; no ticker symbol reused.
- Accuracy: daily-return correlation >= 0.998 on SPY, AAPL, NVDA, JPM, XOM; largest gaps on ex-dividend days. Not dividend-adjusted: labels understate total return on ex-dividend days.
- Point in time: panel rebuilt from data truncated at 2026-03-02: identical universe and features.
- Panel: top 1,000 common stocks by median 20-session dollar volume (≥ $5, ≥ 60 sessions), chosen per date; 441 dates 2025-02-27 → 2026-11-27; 2.8% of rows are stocks that later delisted.

## Pre-registered hypotheses (all 16)

Registered in `config/research_hypotheses.yaml` (commit f7eaa23) before the panel existed. Target: forward return minus the date's universe mean. IC t: Newey–West on non-overlapping dates. MDE: smallest rank IC detectable at 80% power.

| ID | Hypothesis | h | Non-overlap dates | Rank IC | t | Holm p | MDE | Top−bottom decile [95%] | Hit vs median | Halves IC | OOS R² | Brier skill |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| H01 | short-term reversal (5d) | 5 | 88 | +0.018 | +0.94 | 1.00 | 0.054 | +0.52% [-0.45%, +1.71%] | 50.8% | +0.015 / +0.017 | — | — |
| H02 | 1-day reversal | 5 | 88 | +0.007 | +0.32 | 1.00 | 0.064 | +0.09% [-0.93%, +1.28%] | 50.3% | +0.009 / +0.013 | — | — |
| H03 | 1-month reversal | 21 | 20 | -0.027 | -0.89 | 1.00 | 0.084 | -0.93% [-3.93%, +1.23%] | 48.6% | -0.028 / +0.014 | — | — |
| H04 | 12-1 momentum | 21 | 11 | +0.000 | +0.00 | 1.00 | 0.185 | +1.29% [-6.04%, +9.14%] | 50.4% | +0.107 / -0.124 | — | — |
| H05 | 6-month momentum | 21 | 17 | +0.011 | +0.24 | 1.00 | 0.123 | +1.45% [-2.59%, +6.56%] | 50.4% | +0.050 / -0.041 | — | — |
| H06 | low volatility | 21 | 20 | -0.027 | -0.55 | 1.00 | 0.136 | -2.20% [-7.37%, +1.37%] | 48.9% | -0.107 / +0.070 | — | — |
| H07 | low idiosyncratic volatility | 21 | 20 | +0.001 | +0.03 | 1.00 | 0.110 | -1.33% [-6.07%, +1.56%] | 49.9% | -0.083 / +0.068 | — | — |
| H08 | lottery (MAX) effect | 21 | 20 | -0.028 | -0.64 | 1.00 | 0.123 | -1.28% [-5.82%, +2.45%] | 48.5% | -0.093 / +0.059 | — | — |
| H09 | low beta | 21 | 20 | -0.023 | -0.37 | 1.00 | 0.174 | -2.20% [-8.74%, +2.33%] | 48.8% | -0.109 / +0.083 | — | — |
| H10 | RSI(14) mean reversion | 21 | 20 | -0.029 | -0.95 | 1.00 | 0.087 | -1.05% [-3.45%, +1.35%] | 48.9% | -0.022 / +0.011 | — | — |
| H11 | proximity to 126-day high | 21 | 20 | +0.013 | +0.38 | 1.00 | 0.098 | -0.35% [-4.23%, +2.84%] | 50.5% | -0.019 / +0.029 | — | — |
| H12 | defensive + reversal composite | 21 | 20 | -0.027 | -0.54 | 1.00 | 0.139 | -1.95% [-6.05%, +1.25%] | 49.0% | -0.120 / +0.066 | — | — |
| H13 | ridge on within-date ranks | 5 | 36 | +0.011 | +0.29 | 1.00 | 0.107 | +0.32% [-1.73%, +2.32%] | 50.2% | +0.010 / +0.007 | -0.0021 | -0.0042 |
| H14 | ridge on within-date ranks | 21 | 7 | -0.068 | -0.76 | 1.00 | 0.252 | -1.01% [-8.19%, +3.86%] | 48.3% | -0.071 / -0.072 | -0.0224 | -0.0338 |
| H15 | gradient boosting on within-date ranks | 5 | 36 | -0.005 | -0.18 | 1.00 | 0.086 | -0.01% [-1.84%, +1.57%] | 49.7% | -0.015 / -0.005 | -0.0066 | -0.0149 |
| H16 | gradient boosting on within-date ranks | 21 | 7 | -0.067 | -0.96 | 1.00 | 0.194 | -1.17% [-9.23%, +1.12%] | 47.3% | -0.096 / -0.048 | -0.0416 | -0.0589 |

Reading: two years give 88 non-overlapping 5-session dates and ~20 at 21 sessions, so only rank ICs above ~0.05 (5 sessions) and ~0.09–0.25 (21 sessions) were detectable; typical published equity factor ICs are 0.01–0.04. These are absences of evidence for small effects, and evidence against large ones. The models (H13–H16) are clearer negatives: OOS R² and Brier skill are below zero — their magnitudes and probabilities are worse than predicting the universe mean and the base rate. Most 21-session factors change sign between halves (regime dependence). H01 (5-session reversal) is the only one positive in both halves and is served as an experimental tilt, not a qualified signal.

## Price range out of universe (price_range/v1 on the panel)

| Breakdown | 5 sessions: 80% coverage / median width | 21 sessions |
|---|---|---|
| All (73,914 / 15,942 forecasts) | 79.1% [76.9%, 81.2%] / 11.7% | 79.0% [75.7%, 82.4%] / 25.6% |
| 50% range coverage | 47.8% | 46.4% |
| Below / above the 80% range | 10.6% / 10.3% | 10.6% / 10.4% |
| volatility quintile: Q1 lowest vol | 74.4% / 6.5% | 71.4% / 14.1% |
| volatility quintile: Q2 | 77.9% / 9.0% | 78.1% / 19.7% |
| volatility quintile: Q3 | 79.7% / 11.7% | 79.5% / 25.6% |
| volatility quintile: Q4 | 81.2% / 15.7% | 82.5% / 34.2% |
| volatility quintile: Q5 highest vol | 82.1% / 24.4% | 83.3% / 53.1% |
| price: $5-10 | 79.5% / 23.6% | 76.0% / 51.5% |
| price: $10-25 | 79.2% / 17.1% | 81.2% / 37.4% |
| price: $25-100 | 79.3% / 11.7% | 79.9% / 25.6% |
| price: >$100 | 78.9% / 10.9% | 77.9% / 23.7% |
| liquidity: least liquid third | 79.7% / 11.9% | 79.4% / 26.0% |
| liquidity: middle | 79.0% / 11.6% | 78.8% / 25.5% |
| liquidity: most liquid third | 78.5% / 11.5% | 78.8% / 25.1% |
| market volatility: calm market | 77.8% / 10.9% | 78.8% / 25.5% |
| market volatility: normal | 80.6% / 11.8% | 74.4% / 24.8% |
| market volatility: volatile market | 78.9% / 12.3% | 83.8% / 26.3% |
| market trend: SPY down 21d | 79.8% / 12.2% | 84.3% / 26.6% |
| market trend: SPY up 21d | 78.9% / 11.5% | 77.2% / 25.1% |
| Per stock: share inside the calibrated binomial band (95% expected) | 95.1% of 1,172 | 96.1% of 770 |
| By quarter (5 sessions) | 2025Q2 93%, 2025Q3 80%, 2025Q4 75%, 2026Q1 76%, 2026Q2 79%, 2026Q3 84%, 2026Q4 73% | |

## Range variants (interval score, a proper scoring rule; lower is better)

| Variant | 5 sessions: coverage, vol-quintile spread, width, score Δ vs v1 (t) | 21 sessions |
|---|---|---|
| v1 production (63-session vol) | 79.3%, 0.061, 11.7%, — | 79.5%, 0.098, 25.9%, — |
| per-quintile calibration | 79.9%, 0.025, 11.7%, +0.0006 (+0.9) | 78.6%, 0.031, 25.7%, +0.0047 (+0.8) |
| vol shrunk toward 252-session (now price_range/v2) | 79.2%, 0.028, 11.6%, -0.0018 (-4.7) | 79.5%, 0.072, 25.5%, -0.0045 (-3.2) |
| both | 79.4%, 0.020, 11.5%, -0.0007 (-0.8) | 78.4%, 0.035, 25.3%, +0.0018 (+0.3) |

v3 was selected from three variants (not pre-registered); its improvement survives correcting for those three comparisons.

## Forecast figures each method supports

| Method | Reference price | Timeframe | Projected range | Directional signal | Historical reliability | Served at |
|---|---|---|---|---|---|---|
| **price_range/v2** (production) | close of the latest session | 5 and 21 sessions | 80% and 50% price ranges; median = historical drift | none (no validated skill) | 80% coverage 79.1% (5) / 79.0% (21) on 1,000 names; production universe 80.2% / 76.8%; per-stock calibration within binomial expectation | `/api/console/forecasts` |
| H01 short-term reversal (experimental) | close of the latest session | 5 sessions | — | relative tilt vs the universe median (bottom third of 5-session returns → above median; top third → below) | hit 50.8% vs 50%, rank IC +0.018, t 0.94, Holm p 1.00: **not supported** | `experimental_direction` on 5-session forecast rows |
| Daily technical rules (RSI, Bollinger, breakout, vol-crush, relative strength) | entry price at publication | 1 / 5 / 21 sessions | — | up / down | no validated skill (assessment 2026-11-29; forward evidence accumulating) | `/api/console/predictions`, summary |
| ML factor model | — | 7 days | — | — | inactive: no model passes out-of-sample validation | — |

Not produced by any method: price targets and confidence scores. A range's reliability is its measured coverage.
