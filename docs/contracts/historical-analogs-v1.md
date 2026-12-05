# Historical Analog Intelligence Contract (`alpha-engine-historical-analogs/v1`)

Descriptive historical analog comparisons strictly bounded before locked holdout periods (`app/research/analogs.py`).

## Endpoint

- `GET /api/research/analogs` (requires `X-Internal-Key`, read-only)
- Query parameters:
  - `ticker`: Equity or ETF symbol (default `SPY`)
  - `as_of`: optional `YYYY-MM-DD` query session (defaults to latest bar date in `price_bars`)
  - `horizon`: `5 | 21 | 63` sessions (default `21`)
  - `top_k`: `5..30` matched episodes (default `20`)
  - `mode`: `"ticker"` (canonical `session_bars` strictly `< min(as_of, LOCK_FROM)`) or `"macro"` (matches live `SPY`/`^VIX`/`^VIX3M` against the 18-year `sandbox_v1` pre-holdout archive `macro_analog_states.json`, `< 2023-12-01`)

## Statistical & Governance Controls

1. **Strict Holdout Exclusion:** Candidate analog dates and their full `horizon`-session observed outcome windows must complete strictly before `LOCK_FROM` (`2026-05-28` for `ticker`, `2023-12-01` for `macro`).
2. **Episode Thinning:** Matched analogs are separated by at least `max(21, horizon)` sessions so adjacent overlapping days do not inflate sample counts.
3. **Descriptive Distributions Only:** Reports `pct_positive`, `mean`, `median`, `p10`, `p25`, `p75`, `p90`, `iqr`, `spread_ratio_vs_unconditional`, `sample_quality` (`sufficient` when `n >= 15`, else `small_sample`), and `descriptive_not_forecast: true`.
