# MR 6 API and execution jobs

Research HTTP API and persistent jobs. CadenceDesk UI stays later.

## Runtime

- Research API: `python -m app.research.research_api` on `127.0.0.1:8091`
- Worker: `python -m app.research.research_worker`
- CadenceDesk authenticates the user and proxies `/api/research` with `X-Internal-Key` and `X-Research-User`
- Warehouse, private uploads, jobs and results stay on the local research host

The Railway read API on port 8090 continues to serve compact Findings. The 3.4 GB research warehouse is not attached to that service.

## Identity

Owner identity comes from `X-Research-User`. Request bodies do not confer ownership. CadenceDesk user ids are mapped onto private owner ids. Cross-owner access returns 404.

## Resources

| Method | Path | Role |
|---|---|---|
| GET | `/research/v1/datasets` | Catalog and caller private datasets |
| GET | `/research/v1/datasets/{id}` | Inspect coverage and eligibility |
| GET | `/research/v1/datasets/{id}/preview` | Observation sample |
| POST | `/research/v1/datasets/preview` | Upload preview |
| POST | `/research/v1/datasets` | Confirm import |
| PATCH/PUT/DELETE | `/research/v1/datasets/{id}` | Rename, replace, delete |
| POST | `/research/v1/jobs` | Submit Compare or Discover |
| GET | `/research/v1/jobs/{id}` | Status and progress |
| POST | `/research/v1/jobs/{id}/cancel` | Cancel queued or running jobs |
| GET | `/research/v1/results/{id}` | `research_result/v1` |
| GET/POST | `/research/v1/saved` | Saved research |
| GET | `/research/v1/examples` | Starter catalog comparisons |

## Jobs

Persistent queue: `~/alpha-research/warehouse/jobs.db`.

Statuses: `queued`, `running`, `completed`, `failed`, `cancelled`.

Duplicate queued or running requests reuse the existing job. Completed results are reused only when inputs, methodology, permissions and dataset versions match.

Per-user limits: 1 running job, 3 queued jobs. Discover runs one at a time.

On restart, stale `running` jobs return to `queued` unless cancellation was requested.

## Starter examples

Committed under `research/examples/`: `wti_xle_v2`, `wti_brent_v1`, `spy_unrate_v1`, `unrate_icsa_v1`. Synthetic fixtures are excluded. Reopening an example returns an editable exploratory Compare configuration.

## Deployment

Keep interactive Compare and Discover on the local research worker. Keep historical backfills and warehouse rebuilds off the interactive read API. Railway POC placement is in `docs/research/MR7_HOBBY_POC.md`: CadenceDesk stores compact metadata; a local worker polls outbound. Do not attach the 3.4 GB warehouse to Railway.

