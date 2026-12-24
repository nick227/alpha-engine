# MR 7 Explore API contracts

CadenceDesk Explore talks only to `/api/research`. The local Research API on `127.0.0.1:8091` stays private.

Local development uses proxy mode. Railway POC uses queue mode: CadenceDesk stores compact metadata in MySQL and a local worker polls outbound.

## Modes

| Mode | When | Execution |
|---|---|---|
| `proxy` | Local Antigravity work. Default. | CadenceDesk forwards to `RESEARCH_URL` with `X-Internal-Key` and `X-Research-User`. |
| `queue` | Railway Hobby POC. `RESEARCH_MODE=queue`. | CadenceDesk MySQL queue. Local worker claims jobs with `RESEARCH_WORKER_KEY`. |

`GET /api/research/status` reports `worker: online|offline|local` and a queued or unavailable message.

## User endpoints

All require a verified CadenceDesk session. Ownership comes from the session. Client `owner_id` and `X-Research-User` are ignored.

| Method | Path | Role |
|---|---|---|
| GET | `/api/research/status` | Worker and queue state |
| GET | `/api/research/datasets` | Catalog plus caller private datasets |
| GET | `/api/research/datasets/{id}` | Coverage and eligibility |
| GET | `/api/research/datasets/{id}/preview` | Observation sample |
| POST | `/api/research/datasets/preview` | Upload preview and mapping proposal |
| POST | `/api/research/datasets` | Confirm import |
| PATCH/PUT/DELETE | `/api/research/datasets/{id}` | Rename, replace, delete |
| POST | `/api/research/jobs` | Submit Compare or Discover |
| GET | `/api/research/jobs` | Caller jobs |
| GET | `/api/research/jobs/{id}` | Status and progress |
| POST | `/api/research/jobs/{id}/cancel` | Cancel queued or running jobs |
| GET | `/api/research/results/{id}` | `research_result/v1` |
| DELETE | `/api/research/results/{id}` | Delete a private result |
| GET/POST | `/api/research/saved` | Saved research |
| GET/PATCH/DELETE | `/api/research/saved/{id}` | Reopen, edit, delete |
| GET | `/api/research/examples` | Starter catalog |
| GET | `/api/research/examples/{id}` | Example result and editable configuration |

## Worker endpoints

Authenticated with `X-Research-Worker-Key`. Not a user session.

| Method | Path | Role |
|---|---|---|
| POST | `/api/internal/research/heartbeat` | Mark worker online |
| POST | `/api/internal/research/catalog` | Publish compact catalog snapshot |
| POST | `/api/internal/research/examples` | Publish starter examples |
| POST | `/api/internal/research/tasks/claim` | Claim upload, rename, replace, delete |
| POST | `/api/internal/research/tasks/{id}/complete` | Return preview, metadata, errors |
| POST | `/api/internal/research/jobs/claim` | Claim one Compare or Discover job |
| GET | `/api/internal/research/jobs/{id}` | Read cancellation |
| POST | `/api/internal/research/jobs/{id}/progress` | Heartbeat and progress |
| POST | `/api/internal/research/jobs/{id}/complete` | Compact result, failure, or cancel |

## Request and response examples

Submit Compare:

```json
POST /api/research/jobs
{
  "operation": "compare",
  "configuration": {
    "left": {"dataset_id": "alfred:DCOILWTICO", "transform": "pct_change"},
    "right": {"dataset_id": "etf:XLE", "transform": "pct_change"},
    "research_period": {"start": "2011-04-07", "end": "2023-11-30"},
    "methods": ["pearson", "spearman"],
    "lags": [0, 1, 5]
  }
}
```

Queued job:

```json
{
  "job_id": "job_ab12",
  "operation": "compare",
  "status": "queued",
  "progress": {"phase": "queued"},
  "result_id": null,
  "error": null,
  "methodology": "correlation/v2",
  "contract": "research_job/v1",
  "cancel_requested": false,
  "service": {
    "mode": "queue",
    "worker": "offline",
    "message": "Research jobs stay queued until the local research worker is online. Completed results and starter examples remain available."
  }
}
```

Upload preview:

```json
POST /api/research/datasets/preview
{"filename": "rainfall.csv", "content": "date,value\n2018-01-02,1\n", "pasted": true}
```

## `research_result/v1`

See `docs/research/RESULT_CONTRACT.md`. Claim levels: `descriptive`, `exploratory`, `independently_validated`, `validated_estimated_timing`. Dataset metadata includes `availability_basis` and `value_basis`. Relationship `validation_status`: `supported`, `not_supported`, `insufficient_sample`, `exploratory`.

Queue mode stores downsampled charts, at most 80 points, and rejects payloads over 1.5 MB.

## Dataset metadata and preview

Catalog list rows include `dataset_id`, `name`, `frequency`, `transform`, `knowable`, `eligible`, `reason`, `visibility`.

Inspect adds coverage, `n`, `start`, `end`. Preview returns `preview_rows` with `applies_at`, `available_at`, `value`. Entity datasets require an entity before a panel preview.

## Import validation and mapping

Preview proposes `applies_at`, optional `available_at`, numeric `values`, optional entity, geography and category. Ambiguous mappings and unknown availability require `confirm: true`. Validation rejects unparseable dates, non-numeric values and duplicates. Unknown availability is descriptive only.

Upload limit: 10 MB decoded, 250,000 rows, 40 MB uncompressed xlsx.

## Job progress and errors

Statuses: `queued`, `running`, `completed`, `failed`, `cancelled`.

Progress phases include `queued`, `running`, `load`, `align`, `correlate`, `pair`, `multiple_testing`, `validate`, `write`, `cancelled`.

HTTP errors: 400 invalid spec or import, 401 unauthenticated, 403 immutable example, 404 missing or cross-owner resource, 413 upload or result too large, 429 quota, 503 research service unavailable.

## Saved research and examples

Saved records use `saved_research/v1` and reopen an editable exploratory configuration. Starter examples: `wti_xle_v2`, `wti_brent_v1`, `spy_unrate_v1`, `unrate_icsa_v1`. Examples remain readable when the worker is offline.

## Fixtures

`research/fixtures/explore/`: `supported.json`, `unsupported.json`, `descriptive.json`, `exploratory.json`, `insufficient_sample.json`, `failed_job.json`.

## Local startup

```bash
# terminal 1 — private Research API
cd alpha-engine
INTERNAL_READ_KEY=dev-research-key .venv/bin/python -m app.research.research_api

# terminal 2 — local job worker for proxy mode
INTERNAL_READ_KEY=dev-research-key .venv/bin/python -m app.research.research_worker

# terminal 3 — CadenceDesk API, proxy mode
cd tp-v2/server
INTERNAL_READ_KEY=dev-research-key RESEARCH_URL=http://127.0.0.1:8091 npm run dev
```

Queue-mode local rehearsal:

```bash
# CadenceDesk
RESEARCH_MODE=queue RESEARCH_STORE=memory RESEARCH_WORKER_KEY=dev-worker-key npm run dev

# outbound worker
CADENCE_DESK_URL=http://127.0.0.1:3000 RESEARCH_WORKER_KEY=dev-worker-key \
  .venv/bin/python -m app.research.desk_worker
```

Memory store is for local rehearsal only. Railway uses MySQL after the `research_explore_queue` migration.
