# ETF range promotion: thresholds fixed before evaluation (2026-12-22)

Applies to the two shadow methods in `app/forecast/range_shadow.py`:
- `price_range/v2-etf-shadow/v1`: v2's own sigma, calibrated on the ETFs;
- `price_range/twopart-shadow/v1`: market part from VIX × beta plus a fund-specific part.

OUTPUTS.md §5 requires the minimum independent periods and the score margins to be fixed **before** an evaluation
starts. This document fixes them. It changes no code and serves nothing. Both methods stay `shadow` until a decision
is recorded under the rules below.

## What has already been seen

Disclosed so the thresholds can't be read as tuned to it. Through 2026-12-21, 8 forecast sessions have matured at 5
sessions (2026-12-02 → 2026-12-11), all 13 ETFs. Nearly all of it falls in one market drawdown.

| Method | inside 80% | inside 50% | forecasts |
|---|---|---|---|
| v2-etf-shadow | 46% | 21% | 104 |
| two-part | 48% | 22% | 104 |

None of the thresholds below was chosen with these numbers in mind. These forecasts were frozen before their
outcomes, so they count in the evaluation like every later one.

## Scope

- **Primary set:** SPY, QQQ, IWM. These are the only ETFs a product shows. The decision is made on this set alone.
- **Primary horizon:** 5 sessions. 21 sessions is reported but does not decide.
- **Secondary:** all 13 shadow ETFs, reported every time, never used to rescue a primary failure.
- **Evaluation window:** forecasts with `feature_session` from 2026-12-02 onward.

## Independence and the decision date

- The unit of independence is the **non-overlapping 5-session window**: one forecast session in every 5, the same
  phase for all three tickers. The three tickers in one window count as **one** period, because they are close to
  perfectly correlated.
- **Decision date:** the first nightly run after **24 non-overlapping windows** have matured, about 120 sessions or
  mid-2027. No promotion decision is made before then. A monthly status may be reported, labelled
  `interim, not a decision`.
- Intervals come from a block bootstrap over windows: 10,000 resamples, 95% two-sided, seed recorded.

## Baselines (reported every time)

1. **Unconditional historical band:** for each forecast, the 10th/90th and 25th/75th percentiles of the ticker's
   own 5-session close-to-close moves over its trailing 250 sessions (overlapping windows), applied to the
   forecast close. This is what TradeLoom shows today as "history, not a forecast". Promotion has to beat what users
   already see.
2. **Current production method:** v2 serves no ETFs, so for the two-part method the production stand-in is
   `v2-etf-shadow`. For `v2-etf-shadow` itself, baseline 1 is the comparison.

## Criteria (all must pass, SPY/QQQ/IWM pooled, 5 sessions)

| # | Dimension | Pass rule |
|---|---|---|
| 1 | Calibration | 95% interval of coverage80 contains 0.80 **and** that of coverage50 contains 0.50 |
| 2 | Overall skill | Mean interval (Winkler) score at 80%, minus baseline 1's, is below 0, and its 95% interval excludes 0 |
| 3 | Sharpness | Mean 80% width (% of price) ≤ 1.10 × baseline 1's width. Wider is acceptable only with criterion 1 passing and baseline 1 failing it |
| 4 | Regime split | Split forecasts by VIX on the forecast day, above or below its trailing-252-session median. Each half needs ≥ 6 windows and coverage80 ≥ 0.70 |
| 5 | Stability | No two consecutive calendar months with pooled coverage80 < 0.65 |
| 6 | Not carried by one episode | Criterion 2 still holds (point estimate < 0) with the worst calendar month removed |

**Choosing between the two methods** (only if both pass): pick two-part only if its Winkler score minus
`v2-etf-shadow`'s is below 0 with a 95% interval excluding 0. Otherwise pick `v2-etf-shadow`, which is the simpler,
already-production sigma.

**Then:** owner approval, recorded as a promotion in the models contract (§2, "recorded promotion").

## If it fails

- Both stay `shadow`. TradeLoom keeps showing measured history.
- **One** re-evaluation is allowed, at **48** windows, with these same rules.
- **Freeze:** method code and parameters (windows, calibration pool, VIX lag) stay fixed during the evaluation. Any
  change starts a new evaluation with a new start date, and forecasts made before the change don't count for the
  changed method.

## Reproduce (at decision time)

Forecasts and outcomes are in `price_range_forecasts`: `method`, `feature_session`, `horizon_sessions = 5`,
`inside80`, `inside50`, `realized_close`. Baseline 1 needs only daily closes (`session_bars`, tenant `default`).
The scoring script is written at decision time to these rules. The rules may not be edited after today. Additions
must be dated and must not change any threshold.
