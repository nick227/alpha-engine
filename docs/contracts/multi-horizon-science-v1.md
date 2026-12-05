# Multi-Horizon Science Contract (`alpha-engine-multi-horizon-science/v1`)

Empirical return scaling, range calibration, and distributional behavior across daily (`1s`), weekly (`5s`), monthly (`21s`), and quarterly (`63s`) trading horizons (`app/research/multi_horizon.py`, `app/research/findings_data/multi_horizon_science.json`).

## Endpoint

- `GET /api/research/horizons` (requires `X-Internal-Key`, read-only)
- Query parameters:
  - `horizon`: `1 | 5 | 21 | 63`
  - `asset_class`: `equity_index | sector_etf | commodity | fx`
  - `entity`: ticker symbol filter (e.g. `SPY`, `XLF`, `CMD_WTI`)

## Metrics & Controls

- **Zero Holdout Exposure:** All computations strictly pre-holdout (`sandbox_v1 < 2023-12-01`, `pit_v4 < 2026-05-28`), and every non-overlapping `h`-session window completes strictly before holdout.
- **Lo-MacKinlay Variance Ratio (`VR(h)`):** Tests `Var(r_h) / (h * Var(r_1))` against `1.0` with Holm-Bonferroni (`vr_p_holm`) adjustment across tested entities/horizons.
- **Walk-Forward Range Calibration (`1s..63s`):** Expanding-window standardized quantile range on `sigma_v2 * sqrt(h)` reporting `coverage80`, `median_width`, and Winkler `interval_score`.
- **Sample Sufficiency Honesty:** Any dataset/horizon with `< 10` non-overlapping windows (e.g., `pit_v4` `63s` quarters) is flagged `sample_sufficiency: "insufficient_independent_episodes"`.
- **Lab Target Expansion:** Backward-compatibly adds `range_1s`, `range_63s`, and `rank_21s` to `app.research.lab.TARGETS`.
