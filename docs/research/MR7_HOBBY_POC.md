# MR 7 Hobby POC placement

Railway stays the CadenceDesk application and compact-result store. The 3.4 GB warehouse, private files, acquisition and research execution stay on the local research host.

## Measured Railway usage (staging, last hour on 2026-12-23)

| Resource | Measured | Provisioned |
|---|---|---|
| MySQL volume | 978 MB | 5,000 MB |
| alpha-engine volume | 1,773 MB | 5,000 MB |
| research-publisher volume | 36 MB | 1,024 MB |
| Volume backups | 0 B | none observed |
| tradeloom-api memory | ~210 MB | 8 GB limit |
| MySQL memory | ~1.75 GB | 8 GB limit |
| alpha-engine memory | ~1.35 GB | 8 GB limit |
| CPU | all under 0.02 cores | |

Hobby billing this period: usage $36.03 so far, projected about $111. No extra services or volumes are required for this POC.

## What Railway stores

- Dataset catalog snapshot: about 76 KB
- Starter examples, compacted: under 600 KB
- Job status and progress
- Saved configurations
- Compact results: Compare examples 27–293 KB; Discover about 0.6 MB after 80-point charts
- Private dataset metadata and 20-row previews
- Temporary upload bodies until the worker imports them, then discarded

## What stays local

Raw observations, original uploads, full snapshots, bootstrap samples, acquisition, complete reproducibility artifacts.

## Proposed limits

| Limit | Value |
|---|---|
| Upload | 10 MB |
| Private datasets per user | 20 |
| Private metadata quota | 50 MB |
| Queued jobs per user | 3 |
| Running jobs per user | 1 |
| Global running jobs | 1 |
| Compare timeout | 15 min |
| Discover timeout | 45 min |
| Result payload | 1.5 MB |
| Chart points | 80 |
| Worker stale | 45 s |

## Incremental cost

POC adds MySQL rows only. Catalog + examples + dozens of compact results fit in the existing 5 GB MySQL volume with several GB free. No new Railway service, volume or Modal resource.

Running Discover on the existing `tradeloom-api` or `alpha-engine` service would contend with the current Hobby workload and is not proposed.

## Backup

MySQL already holds CadenceDesk state. Compact research rows ride that backup. Local warehouse backups remain a local responsibility. Volume backup usage is currently 0 B.

## Security checks

- `X-Research-User` is set by CadenceDesk from the session. The local Research API accepts it only with `X-Internal-Key` and remains loopback-only.
- Worker routes require `RESEARCH_WORKER_KEY`. User cookies cannot claim jobs.
- Cross-owner reads return 404.
- Uploads are size-capped and deleted from MySQL after the worker finishes.

## Future Modal path

The worker claim/progress/complete contract is the execution interface. A Modal worker can poll the same endpoints later. Do not provision Modal without approval.
