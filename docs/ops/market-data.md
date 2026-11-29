# Research market data (Railway)

`app.jobs.market_data` keeps research inputs current on Railway. It is separate from
`app.jobs.live_bars`, whose 10-symbol live universe feeds signed research publications and
bar-sync fingerprints and stays unchanged.

| Tier | Symbols | Window | Purpose |
|---|---|---|---|
| `macro` | concrete price inputs of `config/factors.yaml` + VIX/VIX3M, index and sector ETFs (25) | 1,100 d | ML factors, regime gates |
| `active` | target stocks ∪ consumer 150 ∪ admitted candidates (~140) | 400 d | technical predictions, consumer pages |
| `broad` | stored tickers with bars since 2026-03-01, median 20-session close ≥ $10 and ADV ≥ $5M (~2,300, cap 3,000) | 400 d | discovery cross-section |

FRED: every series referenced by `config/factors.yaml` plus `VIXCLS`, from the keyless CSV
endpoint, stored in `macro_series`. The last 120 days are re-read on every run (FRED revises).

Behaviour: shared single-writer lock with the live and pipeline jobs; commits per 100-symbol
request; incremental fetch (last bar − 10 days) with a full-window reconcile every 7 days for
split/dividend re-adjustments; never deletes rows. Before writing, each tier's projected new
bars × measured bytes/bar (SQLite `dbstat`) must fit above
`max(ALPHA_PIPELINE_MIN_FREE_MB, 1024) + 256 MB` free; otherwise the tier is skipped and recorded.

Measured (2026-11-29, local run against real providers): all three tiers + FRED in ~3.5 min,
240 MB peak RSS; 2,241/2,288 broad tickers fetched (47 delisted/renamed). Railway price_bars
measure 81 bytes/bar: the April→November gap for the broad tier is ≈ 30 MB; steady state ≈ 100 MB/year.

Freshness (`GET /api/research-data/freshness`, `app.market_data.freshness.require_fresh`):
symbols are stale when more than 2 *stored SPY/QQQ sessions* behind the market reference
(holidays never count); the reference must be within 4 business days of today; 24/7 symbols use
calendar days; FRED uses per-frequency limits. Required coverage: macro 100%, active 95%, broad 90%.

Run once: `python -m app.jobs.market_data --once [--tiers macro] [--no-fred]`.
Daily: `ALPHA_MARKET_DATA_ENABLED=true` (after `ALPHA_MARKET_DATA_UTC_HOUR`, default 22). Status:
`<data dir>/market-data-status.json`, also under `GET /api/research-data/processes`.
