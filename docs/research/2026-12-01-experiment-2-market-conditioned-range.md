# Experiment #2: price ranges conditioned on the market's volatility state

**Conclusion.** On individual stocks, conditioning ranges on VIX and index volatility does **not** beat `price_range/v2`. All three methods score slightly worse on the 2-year survivorship-free panel (t from +0.8 to +1.9). On index and sector ETFs, the same idea **does** help over 2010–2026: about 5% better interval scores at 5 sessions and 3% at 21 (t −2.4 to −3.3, walk-forward), with most of the gain in volatile years such as 2020. The reason is that market risk is most of an ETF's movement but a minor part of a single stock's. Recommendation: don't ship it for stock ranges. It's a reasonable, separately tested candidate for the few index and ETF tickers production forecasts. The holdout was not opened. No paid data was used.

## Data

- **Stock panel `pit_v4`** (hash `02c70098…`, commit 3ff881a, clean): pit_v3 plus VIX3M (FRED `VXVCLS`) and SPY realized volatility over 21, 63 and 252 sessions. The ticker-reuse and jump handling below is applied. It covers 2025-02 to 2026-11, with 1,000 names per session, survivorship-free.
- **ETF long-history check:** 13 ETFs (SPY QQQ IWM DIA XLE XLF XLK XLV XLY XLP XLI XLU XLB) from yfinance, split- and dividend-adjusted, 2008-2026. The cached bars have sha256 `da17702e…`. This is ETF-only: these funds don't delist, so free history carries no survivorship bias. Conclusions about stocks come only from pit_v4.

## Data-quality handling (recorded per symbol in the pit_v4 manifest, `identity_splits.actions`)

- **Reused symbols (6, split into separate companies)**, confirmed by Polygon point-in-time CIK/name on each side of a break. Only symbols that ever enter the universe were checked: 31 candidates, 62 lookups on the free plan.

  | Symbol | Before | After |
  |---|---|---|
  | B | Barnes Group | Barrick Mining |
  | BNY | BlackRock NY Municipal Income Trust | BNY Mellon |
  | FIG | Simplify Macro Strategy ETF | Figma |
  | GOLD | Barrick Gold | Gold.com |
  | PARA | Paramount Global | Banzai International |
  | SPCX | SPAC and New Issue ETF | SpaceX |

- **Same-company 3× jumps (21 on 17 symbols)** on stocks in the universe within 252 sessions. None matched a split in Polygon's splits reference. Examples: MLTX trial failure (×0.10), WOLF restructuring (×18), CTVA spin-off (×0.16), SBET/BMNR crypto-treasury moves. Each stock stays continuous and in the universe. Only the price-ratio features whose window spans the jump are set to missing: r1–r126, mom_12_1, dist_high126, gap21, z20 and rsi14 (the last for 63 sessions, until its exponential smoothing has forgotten the jump). Volatility features already drop daily moves over 50%, and labels spanning the jump are masked. Compared with breaking the series at each jump, this keeps **289 more universe stock-days** for those 17 symbols (1,717 vs 1,428).
- **Not handled:** a company that changes ticker (Barrick: GOLD → B) starts a new series. History isn't linked across symbol changes, which costs warm-up only, not correctness.
- **VIX history (ETF check only):** ALFRED's first vintages are 2010 (VIX) and 2014 (VIX3M), so a strict vintage read would hide 2008. VIX levels are exchange closes and are never revised, so each day's level is used from the next session, the stock panel's rule.

## Methods (pre-declared; same inputs on stocks and ETFs)

| Scenario | Scale |
|---|---|
| v2 (baseline) / `mkt_v2check_*` | v2 sigma; sanity check reproduces the baseline exactly |
| `mkt_mstate_ridge_*` | v2 × exp(ridge on log VIX/VIX3M, log VIX-implied vs SPY 252-day vol, log SPY 21- vs 252-day vol) |
| `mkt_twopart_scale_*` | √(β63² · VIX_daily² + idio63²): market part from VIX × the stock's beta, stock part from its residual volatility |
| `mkt_twopart_ridge_*` | ridge on the market-state inputs + log(two-part / v2) |

All use static training-fold calibration, so any gain comes from the scale. They're scored by the 80% interval score against v2, with coverage reported. Explicit tests check that beta63 and idio63 equal a hand computation over the 63 returns ending at the forecast session, and move only with data on or before it.

## Results: stocks (pit_v4, 3 folds, 187 test dates)

| Method | 5s score (vs v2, t) | 5s coverage | 21s score (vs v2, t) | 21s coverage |
|---|---|---|---|---|
| v2 | 0.21875 | 76.0% | 0.45442 | 75.5% |
| market-state ridge | 0.22612 (+0.0074, +1.46) | 74.7% | 0.46797 (+0.0136, +1.87) | 71.2% |
| two-part | 0.22018 (+0.0014, +0.78) | 78.8% | 0.45913 (+0.0047, +0.92) | 78.1% |
| two-part + ridge | 0.22383 (+0.0051, +1.24) | 76.7% | 0.46203 (+0.0076, +1.56) | 73.9% |

Lower is better; positive means worse than v2. Ledger family `market_vol_scale` has 8 runs (6 candidates + 2 sanity checks).

**By window (5 sessions, score / coverage):**

| Window | v2 | two-part | market-state ridge |
|---|---|---|---|
| 2025 | 0.1987 / 79.4% | 0.2009 / 80.9% | 0.2114 / 70.2% |
| 2026 | 0.2362 / 73.1% | 0.2369 / 76.9% | 0.2389 / 78.6% |
| VIX high on forecast day | 0.2234 / 74.9% | 0.2247 / 79.5% | 0.2328 / 76.1% |
| VIX low | 0.2142 / 77.1% | 0.2157 / 78.1% | 0.2195 / 73.2% |
| big market move (realized) | 0.2382 / 71.9% | **0.2369** / 75.5% | 0.2477 / 70.5% |
| calm market move (realized) | **0.1994** / 80.1% | 0.2036 / 82.0% | 0.2047 / 78.8% |

The two-part range does what it was meant to: higher coverage in 2026 and in big-move windows, and a slightly better score there. But it widens calm-period ranges by more than that gain, so overall it loses. The ridge methods learn the market relationship from training folds that cover only one or two volatility regimes. In 2025 its coverage collapses to 70%.

## Results: ETFs, 2008–2026 (ETF-only)

Walk-forward (train on all earlier years, test each year 2010–2026); difference vs v2, t (Newey–West on independent dates):

| | 5 sessions | 21 sessions |
|---|---|---|
| v2 score / coverage | 0.0907 / 78.3% | 0.1794 / 77.3% |
| market-state ridge | **−0.0044 (−4.9%), t −2.46** | **−0.0059 (−3.3%), t −3.09** |
| two-part | **−0.0041 (−4.5%), t −3.29** | **−0.0066 (−3.7%), t −2.77** |
| two-part + ridge | −0.0047 (−5.2%), t −2.49 | −0.0060 (−3.3%), t −2.42 |

| Year (5s, walk-forward) | v2 score | two-part diff (t) | market-state diff (t) |
|---|---|---|---|
| 2008 (leave-one-year-out) | 0.1735 | −0.0068 (−1.05) | −0.0033 (−0.45) |
| 2020 | 0.1856 | −0.0203 (−2.63) | −0.0231 (−1.81) |
| 2022 | 0.1318 | −0.0025 (−0.77) | −0.0047 (−0.93) |
| 2025 | 0.0946 | −0.0059 (−2.02) | −0.0060 (−1.75) |

The gain is in 14 or 15 of 17 years and largest in 2020. It's small and not significant in 2008 and 2022, where the stress built up over months and v2's own trailing volatility caught up. Leave-one-year-out gives the same picture (5s two-part −4.9%, t −3.76).

## Why stocks and ETFs differ

For an ETF, market variance is nearly all of its variance, so knowing the market's state on the forecast day narrows the forecast error. For a single stock, the stock-specific part dominates: median residual volatility is 2.0% a day against 1.1% for β·VIX_daily, so the market accounts for a median 21% of a stock's variance, so the market adjustment shifts every stock's range in the same direction by an amount that is small relative to its own uncertainty. The 2-year stock panel also has too few regimes to fit the market-state weights reliably. The two-part formula needs no fitting, and it's the only stock method close to v2.

## Recommendation

- **Stock ranges:** keep v2. Market conditioning doesn't beat it on survivorship-free stock data, and the stock panel is too short to show more.
- **Index and ETF ranges:** the two-part formula is a good candidate. It's simple, needs no fitting, and is about 4–5% better over 17 years. Production forecasts only a few such tickers (SPY, QQQ among about 140). Before shipping, I'd shadow-run it for those tickers next to v2 in production, which uses the existing forecast store and changes no served numbers. I'd decide after about 3 months of matured shadow forecasts.
- **Revisit stocks** when production and the ApeWisdom collector have added another year of history.

## Reproduce

```
python -m app.research.pit_identity confirm        # reused symbols (universe only), free pace
python -m app.research.pit_identity jumps          # same-company 3x jumps: split-adjust or mask
python -m app.research.pit_features build-dataset --name pit_v4 --snapshot <snap.db>
python -m app.research.lab run mkt_v2check_range5 mkt_v2check_range21 mkt_mstate_ridge_range5 \
  mkt_mstate_ridge_range21 mkt_twopart_scale_range5 mkt_twopart_scale_range21 mkt_twopart_ridge_range5 \
  mkt_twopart_ridge_range21 --full --dataset pit_v4
PYTHONPATH=. python research/experiments/exp2_breakdown.py --dataset pit_v4
PYTHONPATH=. python research/experiments/exp2_etf_longrun.py     # ETF-only; results in ~/alpha-research/warehouse/etf/
PYTHONPATH=. python research/experiments/jump_policy_count.py
```
