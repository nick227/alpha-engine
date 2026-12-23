# MR 6 API and execution jobs

MR 5 prepares the seam. MR 6 implements the HTTP API. CadenceDesk UI stays later.

## Jobs

Local jobs live under `~/alpha-research/warehouse/jobs/` or `private/<owner>/jobs/`.

```
python -m app.research.research_jobs submit --kind discover --spec discover_wti_catalog_v1
python -m app.research.research_jobs run --job job_...
```

Kinds: `compare`, `discover`, `catalog_discover`, `event_analysis`.

A job records `queued`, `running`, `succeeded` or `failed`, execution time, and the Finding hash.

## API shape for MR 6

Owner identity comes from authentication. Request bodies do not confer ownership.

| Method | Path | Role |
|---|---|---|
| GET | `/research/catalog` | Eligible datasets, names, coverage, exclusion reasons |
| POST | `/research/jobs` | Submit Compare, Discover or event analysis |
| GET | `/research/jobs/{id}` | Job status |
| GET | `/research/results/{id}` | `research_result/v1` |
| POST | `/research/datasets/preview` | Private import preview |
| POST | `/research/datasets` | Confirm import |

Private results never enter shared catalog responses.

## Execution

Research stays local. Jobs read the warehouse and write Findings plus `result.json`. They do not fetch sources and do not write trading state.
