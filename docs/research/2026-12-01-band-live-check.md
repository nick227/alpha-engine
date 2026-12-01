# Pre-declared live check: band-adjusted 5-session range vs price_range/v2 (declared before any live data)

Declared 2026-12-01, before the served method (`price_range/v2-cluster/v1`) produced its first forecast. Nothing below may change once live data exists.

- **What's compared:** the served 5-session range (`price_range/v2-cluster/v1`) and `price_range/v2`, which is still written and scored every day for the same tickers and sessions. Only pairs (ticker, feature session) present for both methods count.
- **Rows:** matured forecasts (`inside80` set) whose feature session is on or after the first served session.
- **Bands** (fixed): today's |return / sigma_v2| at the forecast session (`state_json.move1`, recorded with every row): **< 1σ, 1–2.5σ, ≥ 2.5σ**.
- **When:** once the matured served feature sessions contain **12 independent weeks** (sessions thinned to ≥ 5 apart). At the current calendar that's early March 2027.
- **Score:** worst band |coverage80 − 80%|. Over-coverage counts as error.
- **Decision:** if the served range's worst-band gap is **not smaller** than v2's, **revert to v2** (`range_band.SERVED_METHOD` → `price_range/v2`; one line, no data migration). Otherwise keep it.
- **Recorded either way** in the lab ledger (family `live_checks`, stage `decision`), with both methods' per-band rows and coverage.
- **Script:** `research/experiments/band_live_check.py --db <read-only copy of production alpha.db>`. Before 12 independent weeks it reports "waiting" and records nothing.
