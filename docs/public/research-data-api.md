# Research data API (`research-data/v1`)

Read-only access to Alpha Engine's research tables for TradeLoom and coding agents. Every request
runs on a `mode=ro` SQLite connection with `PRAGMA query_only`, so these routes cannot change data.
Authentication is the read API's usual `X-Internal-Key` header.

| Route | Purpose |
|---|---|
| `GET /api/research-data/catalog` | The declared tables: filters, required filters, defaults, keyset order, heavy columns, evidence basis |
| `GET /api/research-data/inventory` | Per table: `present`, `rows`, `date_range`, `tenants`, `evidence` split. Cached 5 min (`cached`, `compute_seconds`) |
| `GET /api/research-data/tables/{table}` | Rows, newest first, keyset-paginated |
| `GET /api/research-data/freshness` | Per-tier and FRED freshness against the market reference (see `docs/ops/market-data.md`) |
| `GET /api/research-data/processes` | Scheduler flags, last price refresh, pipeline lock/last run, latest publication, cutover state, storage |

## Paging and filters

```
GET /api/research-data/tables/predictions?strategy_id=ml-factor-v1&evidence=backtest&from=2026-01-01&limit=200
→ {"items": [...], "count": 200, "has_more": true, "next_cursor": "WyIyMDI2LTA0..."}
GET /api/research-data/tables/predictions?strategy_id=ml-factor-v1&evidence=backtest&from=2026-01-01&limit=200&cursor=WyIyMDI2LTA0...
```

- Filters are exact-match query parameters, limited to the table's declared `filters`; anything else is a 422.
- `from` / `to` bound the table's `date_column`, inclusive. A bare `YYYY-MM-DD` for `to` includes that whole day.
- `limit` is 1–500 (default 100). Keep every other parameter the same when you pass `next_cursor`.
- `price_bars` requires `ticker` and defaults to `tenant_id=default`, `timeframe=1d`. `feature_snapshot` requires `symbol`.
- Heavy JSON columns (model weights, feature snapshots, payloads) are left out and listed in `omitted_columns`; add `include_heavy=true` to get them.

## Evidence kinds

Every row carries `evidence_kind`, and `evidence=` filters on it.

| Kind | Meaning |
|---|---|
| `forward` | Produced before the outcome was known (live, published, paper or discovery modes; discovery rows written within 3 days of their as-of date) |
| `backtest` | Produced over past data (`mode=backtest`; discovery rows written more than 3 days after their as-of date) |
| `replay` | A labelled historical replay (`replay`, `historical_replay`) |
| `evaluation` | Outcomes, scores and aggregates about other rows |
| `model` / `market` / `reference` | Trained models / price and feature data / configuration and job records |
| `unclassified` | No reliable basis (e.g. consensus, rankings, series derived from mixed sources, unknown modes) |

The classification rule for each table is in `evidence_basis`. Never present `backtest` or `replay`
rows as a forward track record.
