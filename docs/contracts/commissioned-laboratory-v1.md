# Commissioned Laboratory Contract (`alpha-engine-experiment-request/v1` & `alpha-engine-lab-result/v1`)

Bounded experiment request queue, cryptographic pre-registration, local worker execution, and Ed25519-signed result publication (MR 1).

## Endpoints

| Endpoint | Auth | Purpose |
|---|---|---|
| `POST /api/research/experiments/requests` | `X-Internal-Key` | Validate against `lab.Scenario`, `lab_features`, and `lab_rules`, compute `preregistration_hash`, deduplicate active identical specs, enforce quotas (`429`), enqueue as `queued` (`201`) |
| `GET /api/research/experiments/requests` | `X-Internal-Key` | Read-only listing with optional `status`, `agent`, `family`, `lane`, `limit` filters |
| `GET /api/research/experiments/requests/{request_id}` | `X-Internal-Key` | Read-only full request record + signed published summary (`result`) |
| `POST /api/research/experiments/worker/claim` | Ed25519 signature | Re-queues expired worker leases (`1800s`), atomically claims oldest `queued` job for local execution |
| `POST /api/research/experiments/worker/results` | Ed25519 signature | Verifies `preregistration_hash`, `scenario_hash`, `stage`, `holdout_used === false`, stripped `per_date`/paths; derives verdict (`supported \| inconclusive \| not_supported \| error`) and stores summary |

## Governance & Anti-Data-Mining Guardrails

1. **Zero Holdout Access:** `stage` is restricted to `screen` or `full`. Requests with `stage="holdout"` or `allow_holdout=true` return `422 holdout_forbidden_for_commissioned_experiments`. Local execution hardcodes `allow_holdout=False`.
2. **Lane Isolation:** Enforced via `lab_rules.check_lane()` over AST-parsed `lab_features.columns_used()` — `pit_v4` (`stock`) rejects `mac_*`, `mkt_*`, `xa_*` market-wide inputs, which belong to `sandbox_v1` (`macro`).
3. **Deduplication & Quotas:** Active/published identical `(scenario_hash, dataset, stage)` specifications return `200 { deduplicated: true, request }` without duplicate compute. Quotas cap active queue (`25`), per-agent 24h (`10`), and per-family 7d (`20`).
4. **Local Warehouse Storage:** `pit.db`, `observations.db`, datasets, and OOF parquet files stay strictly local under `~/alpha-research/warehouse/`; Railway persists only compact metadata and summary JSON.

## Local Worker Scheduling

The local worker drains up to `MAX_JOBS_PER_TICK=5` queued experiments every 5 minutes without overlapping runs via `flock`:

- Runner: `scripts/linux/run_commissioned_lab_worker.sh` (logs to `~/alpha-research/warehouse/commissioned_worker.log`)
- Cron Installer: `scripts/linux/install_commissioned_lab_schedule.sh` (idempotent `*/5 * * * *` entry tagged `# ALPHA_ENGINE_COMMISSIONED_LAB_WORKER`)
