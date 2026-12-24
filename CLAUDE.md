# Alpha Engine Quick Map

## Purpose
Alpha Engine **measures**: market data, quantitative calculations, and the research record. Trading Platform
(nick227/trading-platform) interprets the results and applies application policy (simulation, risk, AI analysts).

Every output is either:
- a **calculation**: repeated per security or session, with an as-of, can go stale; or
- a **finding**: from an experiment, with a study period, stays historical evidence.

The inventory is `app/contracts/outputs.py` (`GET /api/outputs`); the specification is `docs/contracts/OUTPUTS.md`.
Update the inventory in the same change whenever you add, rename, promote or retire an output; its tests fail
otherwise.

## Runtime (Railway, deployed from the `staging` branch)
- **Read API:**
  - entrypoint `app/internal_read_v1/app.py`;
  - routes `app/internal_read_v1/api_routes.py` (`/api/*`);
  - console sections `app/internal_read_v1/research_console/` (`/api/console/*`).
- **Nightly research lifecycle** (`app/jobs/research_lifecycle.py`, `ALPHA_RESEARCH_LIFECYCLE_ENABLED`, after 22:00 UTC):
  1. `market_data`
  2. `discovery`
  3. `predictions`
  4. `ranges`
  5. `evaluation`

  It is logged in the `research_runs` table, with stage status files under `/data/*-status.json`.
  The session record (`app/sessions/record.py`, `GET /api/sessions`, spec `docs/contracts/SESSIONS.md`) is the
  engine-health source; the legacy run-health endpoints are deprecated.
- **Live bars:** `app/jobs/live_bars.py`, 22:00 UTC, for the live-bars tickers.
- **Research publisher** (separate Railway service, `app/research_publication/worker.py`): its cron schedule was
  removed on 2026-12-22 because nothing consumes it while the platform bots are paused. With restart policy NEVER it
  runs one pass whenever `staging` redeploys, then exits. To restore it, set the cron back to `*/30 * * * *`.
- **Off in production:** the legacy daily pipeline and scheduler (`ALPHA_PIPELINE_ENABLED=false`). Rankings,
  recommendations, consensus and ML models are **legacy** outputs (see the inventory). Don't build on them.
- **Startup:** the cutover pre-flight verifies the database before serving (minutes). The port answers
  503 `initializing` meanwhile (`app/ops/service_status.py`).

## Research archive
- **Where it lives:** `app/research/findings_data/*.json` is built locally from the research warehouse
  (`~/alpha-research/warehouse`, not deployed) by `python -m app.research.incremental_refresh run`. It is committed and
  shipped with deploys. It is rebuilt manually when new evidence exists; it is not scheduled (handbook §3.3).
- **Holdout:** locked from 2026-05-28; agents may not access it.
- **Empirical research foundation:** Datasets, Observations, Events, Conditions, Occurrences, Studies and Findings.
  Read `docs/research/RESEARCH_FOUNDATION.md` before changing the warehouse, adapters, or event studies.
  Event-study execution, frozen specs, and outstanding `within`/adapter gaps: `docs/research/EVENT_STUDY.md`.
  Compare/Discover correlation engine: `docs/research/CORRELATION.md`.
  Private dataset import: `docs/research/DATASET_IMPORT.md`.
  Result contract: `docs/research/RESULT_CONTRACT.md`. MR 6 API/jobs: `docs/research/MR6_API_JOBS.md`.
  Dataset acquisition candidates: `docs/research/DATASET_INVENTORY.md`.

## Securities
- Identity (canonical symbol, aliases, kind, names, issuer CIK) lives in `config/securities.yaml` plus the
  fundamentals metadata; `GET /api/securities` serves identity and coverage (`docs/contracts/SECURITIES.md`).
  Add new symbols there, not in a new list. Trading Platform owns tradability.

## Status rules (enforced by tests)
- **Findings** never feed application decisions.
- **Shadow and experimental methods** are never consumed by application paths.
- **Promotion to `production`** needs the forward validation in `docs/contracts/OUTPUTS.md` §5 (calibration,
  sharpness, baseline skill, sample independence); coverage alone is not enough.

## Common commands
- Tests: `.venv/bin/python -m pytest -q tests/<file>`
- Start read API: `npm run read-api`
- Lifecycle report (read-only): `python -m app.jobs.research_lifecycle --verify`

## Working style
- Prefer extending existing read models and contracts over adding parallel endpoints.
- Declarative, model-driven, fail-fast code.
- State counts with their definitions (cells vs tables, current vs historical).
