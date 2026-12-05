# Research Discovery Engine Contract (`alpha-engine-research-discoveries/v1`)

Automated, strictly pre-holdout quantitative discovery scan across five research categories (`app/research/discovery_engine.py`, packaged artifact `app/research/findings_data/discovery_findings.json`).

## Endpoint

- `GET /api/research/discoveries` (requires `X-Internal-Key`, read-only)
- Query parameters:
  - `category`: `volatility_structure | sector_behavior | economic_relationships | cross_asset_dependencies | stock_panel_behavior`
  - `verdict`: `supported | tentative | not_supported`
  - `lane`: `macro | stock | cross_asset`
  - `limit`: `1..200` (default `100`)

## Methodology & Statistical Controls

1. **Zero Holdout Exposure:** Runs strictly on pre-holdout observations (`sandbox_v1 < 2023-12-01` and `pit_v4 < 2026-05-28`).
2. **Episode Thinning & HAC Inference:** Reuses `app/research/evaluation.py` to thin dates to non-overlapping windows (`>= horizon_sessions`), compute Newey-West `t_nw`, and apply Holm-Bonferroni (`p_holm`) and Benjamini-Hochberg (`p_bh`) corrections across all tested hypotheses.
3. **Split-Half Stability & Negative Results:** `verdict = "supported"` requires `p_holm < 0.05`, `independent_episodes >= 30`, and consistent split-half effects (`|t| >= 1.5` in both halves with identical sign). Negative (`not_supported`) results are explicitly preserved alongside supported discoveries.
4. **Cross-Asset Correlation Regimes:** Exposes pre-holdout correlation matrices across equities, sectors, commodities, and FX under calm (`VIX < 15`) and stressed (`VIX > 25`) regimes.
