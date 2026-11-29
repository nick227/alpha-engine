# Research console read API (v1)

Contract id: `research-console-read-v1`.

Read-only JSON for the TradeLoom `/alpha-engine` console. TradeLoom calls these routes with `X-Internal-Key` and sets `admin=1` only when the signed-in role is `admin`. There are no operational-control routes on this surface.

## Routes

| Method | Path |
|---|---|
| GET | `/api/console/brief` |
| GET | `/api/console/summary` | consolidated summary — contract `alpha-engine-summary/v1`, see `alpha-engine-summary-v1.md` |
| GET | `/api/console/foundation` |
| GET | `/api/console/market` |
| GET | `/api/console/discovery` |
| GET | `/api/console/events` |
| GET | `/api/console/predictions` |
| GET | `/api/console/strategies` |
| GET | `/api/console/consensus` |
| GET | `/api/console/ml` |
| GET | `/api/console/tasks` |
| GET | `/api/console/tasks/{task_id}` |

`/tasks` lists lifecycle stages from `research_runs`, the research publisher's stored publications, and the existing daily pipeline, live bars, and runtime loop status. `daily_pipeline` and `live_bars` accept an admin `POST` with `{"enabled": true|false}` because those schedulers already read `ALPHA_SCHEDULER_ENABLED` and `ALPHA_LIVE_BARS_ENABLED`. Other tasks stay read-only. `/tasks/{task_id}` is that task's stored execution history. `admin=1` adds host, pid, database path, storage fields, publisher key id, and heartbeat `notes`.

Shared query parameters: `tenant_id` (default `default`), `limit` (1–100, default 25), `offset`, `ticker`, `timeframe`, `strategy`, `symbol`, `as_of`, `run_id`, `horizon`, `track`, `status`, plus `offset_outcomes`, `offset_scored`, `offset_mra`, `offset_runs`, `offset_scores`, `offset_performance`, `offset_evolution`, `offset_rankings`, `offset_recommendations`. `admin=1` adds infrastructure fields on foundation and heartbeat `notes`.

## Envelope

```json
{
  "contract": "research-console-read-v1",
  "section": "foundation",
  "generated_at": "2026-11-29T00:00:00+00:00"
}
```

Field names match the sqlite columns (`strategy_type`, `as_of_date`, `p_final`, `mra_score`, `passed_gate`). Dataset state is `dataset_status`: `current`, `stale`, `empty`, `inactive`, or `unavailable`.

Paged objects:

```json
{ "dataset_status": "empty", "as_of": null, "total": 0, "limit": 25, "offset": 0, "rows": [] }
```

## Section bodies

- `brief`: the latest accepted publication (`direction`, `horizon`, `confidence` from holdout precision, `verdict`, `holdout`, ranked `calls`), the latest discovery win rates for one horizon, stored `strategy_performance`, and stored `prediction_scores`. A call includes `predicted_return` only when that stored value is non-zero, and `momentum` only when the publication stored it. `verdict` is `no_proven_edge`, `edge_not_out_of_sample`, `beat_baseline`, or `not_evaluated`.
- `foundation`: `health`, `heartbeats`, `tables` (row counts and freshness), `sqlite_table_count`, `coverage` (`timeframes`, `months`), `infrastructure` (`database_path`, `profile_directory`, `pipeline_sentinel`) or `null`.
- `market`: `prices`, `timeframes`, `bars`, `selected_ticker`, `selected_timeframe`.
- `discovery`: all seven registry strategies (`realness_repricer`, `narrative_lag`, `silent_compounder`, `ownership_vacuum`, `balance_sheet_survivor`, `sniper_coil`, `volatility_breakout`) plus `candidates`, `outcomes`, `stats`. Candidate `metadata_json` is parsed.
- `events`: `raw_events`, `scored_events` (`raw_event_id`), `mra_outcomes` (`scored_event_id`, `primary_ticker`).
- `predictions`: `records` (with `outcome`), `runs`, `series` (`predicted`, `actual`), `scores`.
- `strategies`: `definitions` (`config_json`, per-row `dataset_status` `inactive` when `active = 0`), `performance`, `regimes`, `stability`, `evolution` (`promotion_events`).
- `consensus`: `signals` (`ws`, `wq`, `agreement_bonus`, `p_final`), `rankings`, `recommendations`.
- `ml`: `models` with `train_start`, `train_end`, `weights_json`, `feature_importance_json`, `operational_status`. `scaler_json` and `clip_params_json` are omitted.

Stale windows are in `app/internal_read_v1/research_console/common.py` (`STALE_HOURS`). A missing table is `unavailable`. A known loop with no heartbeat is `inactive`.

## Reconciliation with the autonomous research lifecycle

- Every row of `predictions.records`, `discovery.candidates`, `discovery.outcomes` and `consensus.signals`
  carries `evidence_kind` (`forward`, `backtest`, `replay`, `evaluation`, `unclassified`), computed with the
  same rule as `/api/research-data` (`app/internal_read_v1/research_data.py`). Nothing is filtered out:
  research results are shown whether or not their strategy qualifies for recommendations.
- `strategies.forward_performance`: `strategy_forward_performance` rows (n, hit rate, Wilson interval,
  baseline, `validated_edge`, `reason`). Qualification is a label, not a visibility filter. Paging: `offset_forward`.
- `strategies.definitions` orders by `id` (the table has no `created_at`; ordering by it made the page `unavailable`).
- `ml`: when the requested tenant has no models, models are read from the training tenant
  (`ML_MODEL_TENANT`, default `ml_train`, where every trained model is stored); `model_tenant` says which.

- Tasks (`/api/console/tasks/{task_id}` for `market_data`, `discovery`, `predictions`, `evaluation`): each
  `research_runs` row in `runs.rows` also carries `records` — the rows that attempt produced, found by the run id
  its stage returned (`predictions` or `discovery_candidates`, counted by strategy) — and the response carries
  `status_file`, the stage's own latest status file. Both are read from what the lifecycle already stores;
  there is no separate task log.
