# Portfolio "normal week": how the range is built, how honest it is, and its fixed constant

**Summary.** The portfolio page's normal-week range (`POST /api/portfolio/risk`) uses **method C**. Portfolio volatility comes from the market state on the day (portfolio beta × VIX) plus the diversified stock-specific part, and the 80% range is **symmetric**: ±q × portfolio volatility × √5, with one constant q measured on past random portfolios. In testing these ranges held **77.9%** of the time (target 80%). That's 78.4% when VIX was high on the forecast day and 77.4% when it was low, 80.5% in down weeks and 75.8% in up weeks, and fewer in weeks that turned out to have sharp market moves (69.4%). The honesty line shown to users says exactly that ("about 78%").

## How C was chosen

**C was selected after comparing two candidates (A and B) on the same test dates.** C-sym, its symmetric form, was then added at your request to remove drift. All comparisons used the dates they were scored on, so 77.9% is the selected method's result, not an independent hold-out estimate. The locked last 6 months of the panel were not opened for this check and remain available for one.

| Method | Portfolio volatility | Calibration | Coverage | VIX high / low | Big-move weeks (hindsight) | Interval score vs A |
|---|---|---|---|---|---|---|
| A, as first specified | v2 sigma per stock × Ledoit–Wolf correlation (63 sessions) | v2's pooled single-stock z-quantiles | 70.7% | 67.7% / 73.7% | 60.0% | — |
| B | same as A | quantiles of past portfolio outcomes | 71.1% | 69.4% / 72.8% | 61.2% | −0.0000 (t −0.1) |
| C | √(β_p² · VIX_d² + Σ w_i² · idio_i²) | 10%/90% quantiles of past portfolio outcomes | 76.9% | 77.8% / 76.1% | 68.4% | −0.0015 (t −1.3) |
| **C-sym (served)** | same as C | ± 80th percentile of past \|portfolio outcomes\| | **77.9%** | **78.4% / 77.4%** | 69.4% | −0.0014 (t −1.9) |

Setup:
- **Panel and holdout:** `pit_v4` (survivorship-free, about 1,000 stocks a day, ticker-reuse and jump handling applied); the holdout was locked throughout.
- **Portfolios:** on each of 187 test dates (2025-08-28 to 2026-05-27), 1,000 random 5–15 stock portfolios with random weights.
- **Calibration windows:** only portfolios whose outcome was known by the date were used.
- **Inputs:** β_p = Σ w_i·β_i; VIX_d = previous-session VIX / 100 / √252; β and idiosyncratic volatility measured against SPY over the 63 sessions ending at the date.

Why A falls short: diversification cancels each stock's own surprises, but a 63-day correlation underestimates how much stocks move together when the market lurches. A diversified portfolio behaves more like an index fund than a single stock, and for index funds the market state is what matters (experiment #2).

"Big-move weeks" are picked after the fact by the size of the market's move, so every calibrated range under-covers them. The split known in advance (VIX on the forecast day) is the fair test, and C is even across it.

## Why symmetric

C's quantiles were asymmetric (z10 −0.913, z90 +1.141; mean standardized move +0.12). They carried the sample's upward drift into the range, which is a small directional tilt the product shouldn't make. It also showed in the misses: C covered only 73.4% of down weeks but 79.9% of up weeks. C-sym uses the 80th percentile of the absolute standardized move, so the range is centred on zero: 80.5% of down weeks and 75.8% of up weeks (9.0% of outcomes fall below the range, 13.1% above, because the test period rose). The interval score is unchanged.

**The same tilt exists in price_range/v2's per-stock ranges (not changed here).** Its pooled z-quantiles are skewed up: production z10 −1.165 / z90 +1.284 at 5 sessions (+0.12) and −1.153 / +1.435 at 21 (+0.28); the survivorship-free panel shows +0.10 and +0.23. For a stock with 2% daily volatility that shifts the 5-session range up by about 0.1% of price and the 21-session range by about 0.6%. v2's median is documented as historical drift, but the bounds carry it too. A symmetric v2 variant is a production method change and should go through a lab comparison (interval score and down/up coverage) first.

## Fixed calibration constants (served from `app/research/findings_data/pit_findings.json`, key `portfolio_range_corrections.constants`)

| | Value |
|---|---|
| method | `portfolio_range/C-market-sym/v1` |
| q (80th percentile of \|standardized 5-session move\|) | 1.03768 (range ±q) |
| sample | 246,000 random portfolios formed 2025-05-29 … 2026-05-20 (every portfolio whose 5-session outcome ended before the locked holdout) |
| **as of** | **2026-05-20** |
| dataset | `pit_v4` (`02c70098414e`) |

**Range formula:** `±q × σ_p × √5`. It describes spread, not direction. In the walk-forward test q was re-estimated at each date from earlier portfolios only; the shipped constant uses the whole pre-holdout sample. The asymmetric pair (z10 −0.913, z90 +1.141) is kept in the findings file for reference, not served.

**Look-ahead note:** for past sessions before 2026-05-20, the endpoint still uses this constant, which were measured on data up to that date. Every other input (bars, betas, VIX, values) is strictly as of the session.

## Keeping it honest: monthly check

`research/experiments/monthly_portfolio_check.sh` (local research box, free data only, monthly cron):
1. Extends `pit.db` with new sessions at the free Polygon pace.
2. Reruns the ticker-reuse and jump checks.
3. Rebuilds a dated dataset (last 6 months locked) and reruns the pre-declared check.
4. Writes `~/alpha-research/reports/portfolio-range-YYYYMM.md`.

It **never changes the constant**. They change only through the lab: rerun `portfolio_range_corrections.py`, review the report, update the findings file in a PR with that report. If coverage leaves 74–86%, the report says so before the next release.

## Reproduce

```
PYTHONPATH=. python research/experiments/portfolio_range_check.py        # method A as specified
PYTHONPATH=. python research/experiments/portfolio_range_corrections.py  # A, B, C, C-sym + constant
```
