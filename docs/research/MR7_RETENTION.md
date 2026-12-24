# Research storage, retention and recovery

Hobby POC limits. Railway stores compact application state. The local research host stores warehouse and private files.

## Limits

| Limit | Value |
|---|---|
| Upload | 10 MB decoded; CadenceDesk JSON body 14 MB |
| Rows | 250,000 |
| Uncompressed xlsx | 40 MB |
| Private datasets per user | 20 |
| Private metadata quota | 50 MB |
| Queued jobs per user | 3 |
| Running jobs | 1 per user, 1 global |
| Saved research per user | 50 |
| Result payload | 1.5 MB |
| Chart points stored on Railway | 80 |
| Compare timeout | 15 min |
| Discover timeout | 45 min |
| Worker stale | 45 s |

## Retention

| Artifact | Location | Retention |
|---|---|---|
| Catalog snapshot, examples | Railway MySQL | Replaced on worker publish |
| Job status and progress | Railway MySQL | Kept with the job row |
| Compact results | Railway MySQL | Until the owner deletes the result |
| Saved configurations | Railway MySQL | Until the owner deletes the saved record |
| Private dataset metadata, 20-row preview and 80-point history series | Railway MySQL | Until the owner deletes the dataset |
| Upload bodies | Railway `ResearchTask.body` | Cleared when the worker finishes; finished task rows deleted after the client reads them or after 60 s |
| Raw observations | Local warehouse | Until dataset deletion |
| Original upload markers and version snapshots | Local `private/<owner>/` | Removed with dataset deletion |
| Full Compare/Discover artifacts | Local `private/<owner>/comparisons/` | Removed with result or dataset deletion |
| Cached identical jobs | Local jobs.db and Railway fingerprint | Reused while dataset versions match |

Railway does not retain raw spreadsheet contents after import. Local upload markers store hash and mapping metadata, not a second warehouse.

## Backup and recovery

1. Railway MySQL already holds CadenceDesk accounts and compact research rows. Use the existing MySQL volume; do not add a research volume.
2. Before enabling queue mode, confirm `prisma migrate deploy` applied `20270113090000_research_explore_queue`.
3. If the API restarts, queued jobs remain queued. Running jobs with a stale heartbeat return to queued unless cancellation was requested.
4. If the local worker is offline, Explore can still read examples, catalog metadata and completed results. New jobs stay queued.
5. Local warehouse recovery is a local copy of `~/alpha-research/warehouse/`. Railway cannot reconstruct raw observations.
6. Railway project `tradeloom` has one environment, named `staging`. That environment is the live CadenceDesk deployment. Queue mode runs there with the local outbound worker. There is no separate production Railway environment.
