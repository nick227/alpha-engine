# Session record (alpha-engine-session/v1)

The canonical account of what Alpha Engine did for one market session. It is the engine-health source
and the data behind the output console's **Sessions** view.

**Code:** `app/sessions/record.py`. **Tests:** `tests/test_session_record.py`.

## Endpoints

| Endpoint | Returns |
|---|---|
| `GET /api/sessions?limit=20&before=YYYY-MM-DD` | Recorded sessions, newest first, with `next_before` for paging back |
| `GET /api/sessions/latest` | The full record of the newest recorded session |
| `GET /api/sessions/{YYYY-MM-DD}` | The full record of any recorded session (404 if none; 422 if malformed) |

All three are read-only and sit behind the internal key.

## Record

| Field | Meaning |
|---|---|
| `status` | `complete` (all lifecycle stages succeeded), `running`, `failed` (a stage failed, was blocked or used up its attempts), or `incomplete` (stages still due) |
| `reasons` | One line per stage that did not succeed, with the specific reason |
| `stages[]` | Per stage: `state`, `reason`, `attempts`, `run_id`, `duration_seconds` (the successful attempt), `total_seconds`, `failures[]` and every attempt in `history[]` |
| `run_days[]` | The UTC days whose runs belong to the session (see below) |
| `calculations[]` | Per output: `class`, `status` (production, shadow, experimental, internal), `method`, `method_recorded`, `run_id`, `provenance`, `processed_securities`, `counts`, `counts_source` |
| `evaluations` | Forward evaluations: range forecasts that resolved at this session (coverage by method and horizon) and strategy outcomes scored |
| `freshness` | `latest_market_session`, `sessions_behind_market`, `is_latest`, the market-data tiers and stale FRED series |
| `artifacts` | Reference datasets from the research build, with the build time. They are **not** produced by sessions |
| `service` | The API process: `initializing`, `ready` or `failed`, plus boot time, pre-flight outcome and the last failed start |
| `previous_session`, `next_session` | For stepping through history |

### Run days

A lifecycle cycle runs every evening, including weekends. Each run day is classified:

| `kind` | Meaning |
|---|---|
| `session_run` | New market data produced this session, and its stages ran |
| `weekend_recheck` | Saturday or Sunday run that found no newer session. Market data may still correct or backfill bars (`bars_written`), but no calculation runs |
| `recheck` | The same on a weekday (holiday, or data not yet published) |

**How runs are attributed:**
- **Session stages** carry their session.
- **A market-data run** belongs to the session whose stages ran on the same UTC day. Live bars for the new
  session can arrive while it runs, so it is sometimes logged against the previous session.

### Provenance

| Value | Meaning |
|---|---|
| `generated` | Written by this session's run (`forecasts_this_run`, `inserted`, …) |
| `existing` | Stored for this session, but by an earlier run (`forecasts_other_runs`, duplicates ignored) |
| `not_produced` | The stage did not produce it for this session |
| `none_resolved` | A forward evaluation ran, but no earlier output resolved at this session |
| `on_request` | Computed when requested, not stored per session (regime) |
| `not_recorded` | The run did not record this count. Lifecycle runs before P1 kept no bar or macro write counts |
| `artifact` | Research-build reference dataset |

### Count sources

Every count names its source:
- `table:<name>`: read from stored rows;
- `run`: recorded in `research_runs.summary_json` (`counts` from P1 on);
- `status_file`: the stage's latest status file, used only when it was written by the same run;
- `not_recorded`.

## Health
- **`/health`:** reports `service` and `lifecycle` (latest session status) from this record.
  - Its `pipeline_*` fields describe the retired daily pipeline and are labelled `pipeline_scope: legacy_pipeline`.
- **`/api/predictions/runs/latest` and `/api/system/data-health`:** score the retired pipeline. They are marked
  `deprecated`, with `superseded_by: /api/sessions/latest`.
  - Their values are unchanged, because legacy rankings still read them.

## Initialization vs failure
- **Pre-flight:** before serving, the process verifies the database. This takes several minutes on the
  production volume.
- **During that time:** the port answers `503 {"status": "initializing", "phase": "preflight", ...}` instead of
  refusing connections.
- **If the pre-flight refuses to start:**
  - the failure is recorded in `service-status.json` beside the database;
  - the process exits as before, and Railway restarts it;
  - the next successful boot reports it as `service.last_failed_start`.
- **Telling the states apart:**

  | Caller sees | Meaning |
  |---|---|
  | Connection refused | Process down or restarting |
  | 503 initializing | Starting up |
  | 200 | Ready |

## Readiness (P4)

`readiness` in a session record says, per output, whether it is available for that session. It is derived from the
output's `schedule` in the inventory:

| Schedule | State |
|---|---|
| `lifecycle:<stage>` | `ready` when the stage succeeded for the session; `pending` (with the dependency it waits for) or `failed` (with the reason) otherwise |
| `live_bars` | `ready` when rows exist for the session |
| `on_request` | `on_request` once its source stage succeeded (`market_regime` and `expectation_grades` need `market_data`) |
| `research_build` | `artifact`: not bound to a session; `build_generated_at` gives the build date |
| other (publisher) | `not_tracked`: produced by a separate service |

- **What is covered:** legacy and internal outputs are omitted. `summary` lists the outputs by state.
- **Consumers own requirements:** each consumer decides which outputs it requires. For example, Trading Platform's
  research workflows gate on their declared requirements. Alpha Engine only states availability.
