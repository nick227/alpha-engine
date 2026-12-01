# Foundation-model ranges (Chronos-Bolt, zero-shot) vs price_range/v2

**Result.** A zero-shot time-series foundation model does **not** improve stock price ranges. On its own it's clearly worse than v2: interval score +1.43% at 5 sessions (t +2.86) and +2.36% at 21 (t +11.3). A ridge blend, where the training folds decide how much to trust it, learns to give it almost no weight (+0.04%, t −0.53). An equal-weight average with v2 is −0.08% at 5 sessions and +0.44% at 21. v2 stays as is.

## Model and leakage check
- `amazon/chronos-bolt-small`: 48M parameters, Apache-2.0, released 2024-11-26. Its weights predate the test window (2025-08..2026-05) and the locked holdout, so they can't contain those prices.
- Excluded: Chronos-2 (released 2025-10, inside the window) and TimesFM 2.0 (quantile heads described by Google as "experimental, not calibrated"; TimesFM 3.0 weights are non-commercial).
- **Inputs:** each stock's own identity-split, split-adjusted closes up to the session only; context ≤ 512 sessions, at least 60. **Output:** 10/50/90% forecasts of the close 5 and 21 sessions ahead.
- **Cost:** CPU only, about 20 sessions a minute for ~1,000 stocks (500 sessions in about 25 minutes). It runs in a separate venv (`~/alpha-research/fm-venv`, 1.5 GB). Production doesn't depend on torch.

## Lab
Derived dataset `pit_v4_fm` = pit_v4 + fm_lo/hi{5,21} (hash `34193825…`; the manifest records the parent hash, model and forecasts file). Pre-declared family `fm_zero_shot`, committed before results (b281ff8). Same folds and 187 test dates as before; holdout not opened.

| Scenario | 5 sessions vs v2 | 21 sessions vs v2 |
|---|---|---|
| `fm_scale` (Chronos 10–90% spread as the scale, static calibration) | +0.00312 (+1.43%), t +2.86; coverage 77.0% | +0.01074 (+2.36%), t +11.29; coverage 76.9% |
| `fm_blend` (ridge on log(Chronos spread ÷ v2 spread)) | +0.00009 (+0.04%), t −0.53 | +0.00021 (+0.05%), t +2.82 |
| combine: fm_scale + v2 (equal-weight intervals) | 0.21857 vs 0.21875 (−0.08%) | 0.45641 vs 0.45442 (+0.44%) |

## Reading
For daily stock returns, a model that only sees one stock's own price path can't do better than a well-calibrated volatility estimate, and v2 already is one. Chronos's ranges are wider and noisier from stock to stock. The model's strengths (seasonality, trend, level shifts in operational series) don't exist in returns. It may still have value on series with structure (rates, commodities), which is what the long-history sandbox is for.

## Reproduce
```
.venv/bin/python research/experiments/fm_chronos.py export
~/alpha-research/fm-venv/bin/python research/experiments/fm_chronos.py forecast
.venv/bin/python research/experiments/fm_chronos.py join
python -m app.research.lab run fm_scale_range5 fm_scale_range21 fm_blend_range5 fm_blend_range21 --full --dataset pit_v4_fm
python -m app.research.lab combine --target range_5s --members fm_scale_range5,mkt_v2check_range5
```
