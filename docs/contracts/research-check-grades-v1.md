# Research Check Grades Contract (`alpha-engine-check-grades/v1`)

Stateless, read-only quantitative grading service for structured TradeLoom expectation checks, aligned with TradeLoom `docs/RESEARCH_EXPECTATION_GRADING.md`.

## Endpoint

- `POST /api/research/grade-checks` (requires `X-Internal-Key`)
- Implementation: `app/research/check_grading.py` (`app/internal_read_v1/api_routes.py`)
- Properties:
  - **Stateless & read-only**: never creates tables, never inserts/updates/deletes rows, and never persists TradeLoom agent state.
  - **Canonical data sources**: uses `app.market_data.bars_store.session_bars` (`price_bars`), official NYSE calendar `app/market_data/contracts/xnys_2020_2028_v1.json`, non-synthesizing `simulation_observations_v1` receipts, and stored `price_range_forecasts` (excluding `SHADOW_METHODS`).
  - **Holdout governance preserved**: `holdoutUsed: false`, `agentHoldoutAccess: "forbidden"` (`LOCK_FROM = "2026-05-28"`).

## Request Schema

```json
{
  "checks": [
    {
      "id": "<opaque-id>",
      "symbol": "ORCL",
      "metric": "close_within_range",
      "anchorSession": "2026-12-09",
      "anchorBasis": "confirmed",
      "horizonSessions": 5,
      "lower": 87.03,
      "upper": 109.22,
      "nominalCoverage": 0.8
    }
  ]
}
```

- `checks`: required non-empty array, max `100` items; duplicate `id` values in one batch return `422`.
- `symbol`: valid ticker (`^[A-Z0-9.\-^]{1,16}$`), uppercased.
- `metric`: one of:
  - `"close_within_range"` (`0 < lower < upper`)
  - `"relative_return_within_range"` (`lower < upper`, optional `benchmarkSymbol`, default `"SPY"`)
  - `"vix_within_range"` (`0 < lower < upper`, checked against `^VIX`)
  - `"vix_term_structure_state"` (`expectedState` in `"contango" | "flat" | "inverted"`, optional `predictedProbability` in `(0, 1)`, default `0.75`; graded with proper **Brier score** vs historical pre-anchor base rate)
  - `"realized_vol_within_range"` (`0 < lower < upper`, annualized 21-session realized vol vs `rv_persistence_80_v1` baseline)
  - `"fundamental_metric_within_range"` (`lower < upper`, `fundamentalMetric` in `"revenue" | "operating_margin" | "net_margin" | "eps_diluted" | "revenue_yoy_pct"`, optional `deadlineSession` `YYYY-MM-DD`, checked strictly against first subsequent SEC EDGAR filing `filed > anchorSession`)
- `anchorSession`: `YYYY-MM-DD`.
- `anchorBasis` (optional, default `"unspecified"`): `"confirmed" | "estimated" | "unspecified"`.
- `horizonSessions`: integer in `1..63`.
- `lower`, `upper`: required for all interval metrics (omitted for `vix_term_structure_state`).
- `nominalCoverage` (optional, default `0.80`): finite float in `(0, 1)`.

## Calendar & Settlement Semantics

- Uses NYSE official sessions from `xnys_2020_2028_v1`.
- If `anchorSession` is an NYSE trading session: `anchorSessionUsed = anchorSession`, `anchorAdjusted = false`, `calendarAdjustmentRule = "exact_session"`.
- If `anchorSession` falls on a weekend or NYSE holiday: `anchorSessionUsed` resolves deterministically to the **next** NYSE trading session (`calendarAdjustmentRule = "next_trading_session"`, `anchorAdjusted = true`), while preserving `anchorSessionRequested`.
- `expectedObservedSession` is the session exactly `horizonSessions` NYSE trading sessions after `anchorSessionUsed`.

## Status, Corporate-Action Comparability & `source_ref`

- `pending`:
  - `reason: "horizon_not_yet_matured"` when `expectedObservedSession > latestMarketSession` (with `pendingProgress`).
  - `reason: "observed_session_bar_pending"` when `expectedObservedSession == latestMarketSession` and the prior session bar exists but today's bar is not yet persisted.
- `void` (`result: null`), with explicit `reason` and `comparability`:
  - `outside_calendar_range` / `horizon_outside_calendar_range`
  - `price_bars_unavailable` / `unknown_symbol`
  - `missing_observed_session_bar` / `missing_anchor_session_bar` / `missing_intermediate_sessions`
  - `invalid_bar_data`
  - `corporate_action_discontinuity`: any single-session close move in `(anchorSessionUsed .. expectedObservedSession]` exceeding `MAX_DAILY_MOVE` (`0.40`, matching `app/forecast/price_range.py`).
- `graded`:
  - `result`: `"pass"` if `lower <= observedClose <= upper`, else `"fail"`.
  - `intervalEvaluation`: coverage, dollar/percent width, realized return, relative position inside interval, miss direction/distance, and Winkler proper **interval score** in return space matching `app/research/lab.py`:
    `(r_hi - r_lo) + (2 / alpha) * (max(r_lo - r_obs, 0) + max(r_obs - r_hi, 0))` where `alpha = 1 - nominalCoverage`.
  - `baselineComparison`: compared against stored `price_range/v2` in `price_range_forecasts` for `(symbol, anchorSessionUsed, horizonSessions)` when present; otherwise falls back to point-in-time `normal_vol_scaled_80_v1` computed strictly from clean daily returns `<= anchorSessionUsed`. Negative `intervalScoreDiff` means the agent interval outperformed the baseline.
- `source_ref`: deterministic `alpha-engine:check-grade:<sha256>` computed from canonical JSON of the normalized check, contract/calendar version, outcome status/result/reason, resolved sessions, and canonical `bars_fingerprint`.
- `aggregate`: batch summary including `byAnchorBasis` (`confirmed`, `estimated`, `unspecified`) so estimated anchors never silently contaminate confirmed-event calibration.

## Market-State Deterministic Research Facts (`GET /api/market/research-context`)

`marketState` in `alpha-engine-market-research/v1.2` now includes deterministic, non-defaulted `interpretations` and `researchFacts` when underlying macro bars exist:

- `volatilityLevel` (when `vixClose` exists): `calm` (`< 20`), `elevated` (`20..30`), `stressed` (`>= 30`) plus base-rate bucket (`<15`, `15-25`, `>25`).
- `termStructure` (when `vixToVix3m` exists): `contango` (`< 0.98`), `flat` (`0.98..1.02`), `inverted` (`> 1.02`) plus explicit ratio interpretation so consumers never invert `VIX/VIX3M`.
- `impliedVsRealized` (when both `vixClose` and `spyRealizedVol21` exist): spread in vol points (`implied_above_realized` at `>= +3.0`, `realized_above_implied` at `<= -3.0`, `aligned` within `±3.0`).
