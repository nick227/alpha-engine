# Alpha Engine forecasts (`alpha-engine-forecasts/v1`)

`GET /api/console/forecasts` — stock-specific price-range forecasts (`price_range/v2` since 2026-11-29; `v1` rows are kept), the one
forecasting method validated out of sample (assessment 2026-11-29). Research-console envelope
(`section: "forecasts"`). Code: `app/forecast/price_range.py`, `app/internal_read_v1/research_console/forecasts.py`.

**For TradeLoom (Cursor):** add `'forecasts'` (and `'summary'`) to `CONSOLE_SECTIONS` in
`server/src/services/alphaEngineConsole.js`. No admin-only fields.

Query: `ticker` (adds `history`), `horizon` (`5` or `21` sessions, `5d` accepted), `limit` ≤ 100, `offset`.

## What is forecast — and what is not

For each active-universe ticker at the close of the latest session T, for h = 5 and 21 sessions:

| Field | Meaning |
|---|---|
| `lower80`, `upper80` | 80% price range for the close h sessions after T |
| `lower50`, `upper50` | 50% price range |
| `median`, `median_move_pct` | historical median drift over h sessions — **not a directional view** |
| `width80_pct`, `width50_pct`, `lower80_move_pct`, `upper80_move_pct` | the ranges as % of the close |
| `sigma_daily` | daily volatility used to scale the range: v2 = sqrt(0.5·s63² + 0.5·s252²) |
| `method` | `price_range/v2` (rows of earlier methods stay stored; the section serves the current method) |
| `experimental_direction` (5-session rows) | **research signal, not a forecast of direction**: H01 short-term reversal — `tilt` relative to the universe median (`above the universe median` / `below the universe median` / `no tilt (middle third)`), `percentile`, `return_5_sessions`, `qualified: false`, and `historical_reliability` (hit vs median 50.8%, rank IC +0.018, t 0.94, Holm p 1.0, `supported: false`). Show it labelled "experimental, not supported"; never as the stock's direction |
| `outcome` (history) | `realized_session`, `realized_close`, `inside80`, `inside50` once matured |

`method.not_forecast` states it explicitly: no direction (no validated skill), no price target, no
confidence number. The range's measured coverage *is* its reliability. Show the range as a band around
the close, the median as "typical drift", and the coverage next to it.

## Reliability

`research_lab` — the survivorship-free out-of-universe test (1,000 names, 2025-02 → 2026-11, later-delisted
stocks included): coverage and width by volatility quintile, price, liquidity, market volatility and trend,
quarter, per-stock calibration; the variant comparison that selected v2; dataset quality checks.
Full write-up: `docs/research/2026-11-29-survivorship-free-results.md`.

`calibration.historical_simulation[]` — the method's own walk-forward test over the last year of stored
history, recomputed every run: `coverage80` with a date-clustered 95% interval, `coverage50`, mean widths,
`status` (`calibrated` when the interval contains 80%, else `too_narrow` / `too_wide`).

`calibration.forward[]` — matured forecasts only, same statistics; `status` is
`insufficient_forward_history (n < 20 forecast dates)` until 20 forecast dates have matured.

Production values on 2026-11-27 (139 tickers): 5 sessions — 80.5% coverage [77.3%, 84.0%], 50% range
50.7%, mean 80% width 12.6% of price; 21 sessions — 77.3% [73.6%, 83.6%], width 27.3%.

```jsonc
{
  "forecasts_contract": "alpha-engine-forecasts/v1",
  "method": {"method": "price_range/v1", "range": "…", "quantiles": [0.1, 0.25, 0.5, 0.75, 0.9],
             "median": "…", "not_forecast": {"direction": "…", "price_target": "…", "confidence": "…"}},
  "dataset_status": "current",
  "latest": {"as_of": "2026-11-27", "total": 278, "limit": 25, "offset": 0, "rows": [
    {"ticker": "NVDA", "horizon_sessions": 5, "feature_session": "2026-11-27", "close": 150.49,
     "lower80": 130.26, "lower50": 140.71, "median": 150.92, "upper50": 161.50, "upper80": 172.64,
     "median_move_pct": 0.0029, "lower80_move_pct": -0.134, "upper80_move_pct": 0.147,
     "width80_pct": 0.282, "width50_pct": 0.138, "sigma_daily": 0.0508, "evidence": "forward", "outcome": null}]},
  "calibration": {"historical_simulation": [{"horizon_sessions": 5, "coverage80": 0.805,
                    "coverage80_ci95": [0.773, 0.840], "coverage50": 0.507, "mean_width80_pct": 0.126,
                    "status": "calibrated", "test_window": ["…", "…"], "forecasts": 6819}],
                  "forward": []},
  "history": [/* only with ?ticker=: past forecasts newest first, with outcome */]
}
```

The research summary also carries `price_range_forecasts` (both calibration blocks) and a finding line.
