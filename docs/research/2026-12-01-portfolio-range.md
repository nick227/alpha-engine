# Portfolio "normal week": how the range is built, how honest it is, and its fixed constants

**Summary.** The portfolio page's normal-week range (`POST /api/portfolio/risk`) uses **method C**. Portfolio volatility comes from the market state on the day (portfolio beta × VIX) plus the diversified stock-specific part, and the 80% range uses two calibration constants measured on past random portfolios. In testing these ranges held **76.9%** of the time (target 80%). That's 77.8% when VIX was high on the forecast day and 76.1% when it was low, and fewer in weeks that turned out to have sharp market moves (68.4%). The honesty line shown to users says exactly that.

## How C was chosen

**C was selected after comparing two candidates (A and B) on the same test dates.** The comparison used the dates it was scored on, so 76.9% is the selected method's result, not an independent hold-out estimate. The locked last 6 months of the panel were not opened for this check and remain available for one.

| Method | Portfolio volatility | Calibration | Coverage | VIX high / low | Big-move weeks (hindsight) | Interval score vs A |
|---|---|---|---|---|---|---|
| A, as first specified | v2 sigma per stock × Ledoit–Wolf correlation (63 sessions) | v2's pooled single-stock z-quantiles | 70.7% | 67.7% / 73.7% | 60.0% | — |
| B | same as A | quantiles of past portfolio outcomes | 71.1% | 69.4% / 72.8% | 61.2% | −0.0000 (t −0.1) |
| **C** | √(β_p² · VIX_d² + Σ w_i² · idio_i²) | quantiles of past portfolio outcomes | **76.9%** | **77.8% / 76.1%** | 68.4% | −0.0015 (t −1.3) |

Setup:
- **Panel and holdout:** `pit_v4` (survivorship-free, about 1,000 stocks a day, ticker-reuse and jump handling applied); the holdout was locked throughout.
- **Portfolios:** on each of 187 test dates (2025-08-28 to 2026-05-27), 1,000 random 5–15 stock portfolios with random weights.
- **Calibration windows:** only portfolios whose outcome was known by the date were used.
- **Inputs:** β_p = Σ w_i·β_i; VIX_d = previous-session VIX / 100 / √252; β and idiosyncratic volatility measured against SPY over the 63 sessions ending at the date.

Why A falls short: diversification cancels each stock's own surprises, but a 63-day correlation underestimates how much stocks move together when the market lurches. A diversified portfolio behaves more like an index fund than a single stock, and for index funds the market state is what matters (experiment #2).

"Big-move weeks" are picked after the fact by the size of the market's move, so every calibrated range under-covers them. The split known in advance (VIX on the forecast day) is the fair test, and C is even across it.

## Fixed calibration constants (served from `app/research/findings_data/pit_findings.json`, key `portfolio_range_corrections.constants`)

| | Value |
|---|---|
| method | `portfolio_range/C-market/v1` |
| z10 | −0.91330 |
| z90 | +1.14064 |
| sample | 246,000 random portfolios formed 2025-05-29 … 2026-05-20 (every portfolio whose 5-session outcome ended before the locked holdout) |
| **as of** | **2026-05-20** |
| dataset | `pit_v4` (`02c70098414e`) |

**Range formula:** `[z10, z90] × σ_p × √5`. The interval isn't symmetric (z90 > |z10|) because it follows how portfolios actually moved over the sample. It describes spread, not direction. In the walk-forward test the quantiles were re-estimated at each date from earlier portfolios only; the shipped constants use the whole pre-holdout sample.

**Look-ahead note:** for past sessions before 2026-05-20, the endpoint still uses these constants, which were measured on data up to that date. Every other input (bars, betas, VIX, values) is strictly as of the session.

## Keeping it honest: monthly check

`research/experiments/monthly_portfolio_check.sh` (local research box, free data only, monthly cron):
1. Extends `pit.db` with new sessions at the free Polygon pace.
2. Reruns the ticker-reuse and jump checks.
3. Rebuilds a dated dataset (last 6 months locked) and reruns the pre-declared check.
4. Writes `~/alpha-research/reports/portfolio-range-YYYYMM.md`.

It **never changes the constants**. They change only through the lab: rerun `portfolio_range_corrections.py`, review the report, update the findings file in a PR with that report. If coverage leaves 74–86%, the report says so before the next release.

## Reproduce

```
PYTHONPATH=. python research/experiments/portfolio_range_check.py        # method A as specified
PYTHONPATH=. python research/experiments/portfolio_range_corrections.py  # A, B, C + constants
```
