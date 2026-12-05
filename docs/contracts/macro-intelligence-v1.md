# Macroeconomic Intelligence Contract (`alpha-engine-macro-intelligence/v1`)

Point-in-time ALFRED vintage macroeconomic regime analysis and cross-asset sensitivity matrices (`app/research/macro_intelligence.py`, `app/research/findings_data/macro_intelligence.json`).

## Endpoint

- `GET /api/research/macro` (requires `X-Internal-Key`, read-only)
- Query parameters:
  - `regime_type`: `monetary_policy | yield_curve | inflation_real_rates | credit_and_labor`
  - `asset`: `SPY | QQQ | IWM | XLF | XLK | XLE | XLU | CMD_WTI | FX_DOLLAR`
  - `horizon`: `21 | 63`

## Point-in-Time & Scientific Controls

1. **ALFRED `available_at < session` (`strict=True`):** Uses `app.research.observations.asof()` so historical revisions or future release vintages never leak back.
2. **Pre-Holdout Bound:** All regime buckets, episode-thinned `21s`/`63s` contrasts, and `21s` factor regressions execute strictly before `sandbox_v1` holdout (`2023-12-01`).
3. **Multiple-Testing Control:** Holm-Bonferroni (`p_holm`) adjusts across all regime contrast tests; weak unadjusted signals remain explicitly `tentative` or `not_supported`.
