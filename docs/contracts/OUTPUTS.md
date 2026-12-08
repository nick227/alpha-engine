# Alpha Engine outputs: canonical contracts (alpha-engine-outputs/v1)

Alpha Engine **measures**. Trading Platform **interprets** and applies application policy.
This document defines how every Alpha Engine output declares what it is, so that no consumer confuses:
- a repeated calculation with a research finding;
- an experimental method with an established one.

**The inventory itself is code, not prose:**
- `app/contracts/outputs.py`, served at `GET /api/outputs`.
- `tests/test_output_catalog.py` checks it against:
  - the API router (every endpoint is served);
  - the lifecycle stages (every stage is accounted for);
  - the packaged research files (every file is claimed);
  - the Trading Platform modules it names, when a checkout is present.

  The `Output contracts` workflow runs these tests on every pull request.

## 1. Two families

| | **Calculation** | **Finding** |
|---|---|---|
| Produced by | Repeated computation, per security or per session | An experiment or completed investigation |
| Time anchor | `as_of_session`, or a dataset `vintage` | `study_period` (and holdout boundary) |
| Lifecycle | Can become **stale** | Historical evidence; can be **superseded**, never stale |
| Consumers | Application (simulation, risk, pages) and research | Research only |
| Status | `production`, `shadow`, `experimental`, `internal`, `legacy`, `retired` | `current`, `superseded` (each finding also has its own verdict) |

**Classes:**

| Family | Class | Meaning |
|---|---|---|
| Calculation | `session_calculation` | Computed for a session (or on request at a session) |
| Calculation | `forward_evaluation` | Scoring of outputs produced before their outcome was known |
| Calculation | `reference_dataset` | Stored facts with a vintage: filings, macro vintages, base-rate tables, analog archive |
| Finding | `study` | A hypothesis test, backtest or investigation over a stated period |
| Finding | `synthesis` | A summary or contradiction derived from studies; revised only when evidence changes |

**Derived views** (the company file, directory, knowledge registry, graph, console summary) are not outputs. Every
section of a view keeps the family, class and time anchor of its source.

## 2. Status rules

| Status | Meaning | Who may consume |
|---|---|---|
| `production` | Established method | Application and research |
| `shadow` | Computed beside production for comparison | Never consumed; Validation only |
| `experimental` | Laboratory method, even if it runs nightly | Research context, labelled; never application |
| `internal` | Intermediate | No consumer |
| `legacy` | Producer off or frozen, pending verified retirement | Existing consumers only, until removed |
| `retired` | Kept for history | Nobody, as current data |

**Enforced by tests:**
- Findings never have application consumers.
- Only `production` (or not-yet-removed `legacy`) calculations have application consumers.
- Every `forward_evaluation` declares `evidence_kind: forward`; backtests declare `backtest`.
- The two kinds are never merged.

**Rules for change:**
- **Promotion:** a method moves from `shadow`/`experimental` to `production` only through a recorded promotion that
  meets §5.
- **Retirement:** a method moves to `retired` only after the dependency verification in the Trading Platform roadmap
  (code callers, schedules, DB readers, documented consumers, observed traffic, deprecation step, reversible archive).

## 3. Common fields for new and migrated contracts

New contracts (and existing ones as they are revised) carry:

| Field | Calculation | Finding |
|---|---|---|
| `contract`, `output_id`, `family`, `class` | ✓ | ✓ |
| `method {id, version}`, `code_sha` | ✓ | ✓ |
| `status` | ✓ | `current` / `superseded` |
| `as_of_session`, `observed_at`, `run_id` | ✓ | — |
| `freshness {expected_session, is_current, lag_sessions}` | ✓ | — |
| `vintage` / `data_through` | reference datasets | ✓ |
| `study_period {start, end}`, `holdout_from`, `completed_at`, `build_id` | — | ✓ |
| `superseded_by`, `revision_note` | — | ✓ |
| `counts {value, definition}` | ✓ (definition mandatory) | ✓ (definition mandatory) |

### `source_ref` grammar
Every citable item gets one stable reference.

- **Calculation:** `ae:calc:<output_id>@<method_version>:<subject>:<as_of>#<run_id or vintage>`
  - e.g. `ae:calc:price_range@v2:NVDA:2026-12-04#rng_91ff1ca26092`
  - e.g. `ae:calc:base_rate_table@pit_v4:SPY:2026-12-04#vintage-2026-05-27`
- **Finding:** `ae:finding:<study_id>@<build_id>`
  - e.g. `ae:finding:pit-H04@build-2026-12-06T06:59Z`

Existing `alpha-engine:<kind>:…` references stay resolvable for records already stored by consumers.

## 4. Contracts and where they are delivered

| Contract | Purpose | Delivered |
|---|---|---|
| `alpha-engine-outputs/v1` | This inventory (`GET /api/outputs`) | P0 |
| `alpha-engine-session/v1` | Session record: stages, run days, outputs produced with counts, provenance and run ids, failures, freshness, service initialization. The engine-health source (`/api/sessions`, spec in `SESSIONS.md`); supersedes `/api/predictions/runs/latest` | P1 (delivered) |
| `alpha-engine-models/v1` | Every calculation method with status, universe, horizons and its promotion record | P1 (from this inventory plus promotion records) |
| `alpha-engine-validation/v1` | Forward evaluation and backtest per model × horizon, with the §5 metrics | P1 (existing data), extended through P7 |
| `alpha-engine-securities/v1` | Canonical identity (symbol, aliases, kind, name, sector, issuer CIK) and per-security coverage: history, latest observation, calculations, fundamentals, research, monitoring, directory listing (`/api/securities`, spec in `SECURITIES.md`) | P2 (delivered) |
| `alpha-engine-research-artifacts/v1` | Build manifest: code sha, input watermarks, data-through, study periods, checksums, count definitions | P6 |

**Existing per-output contracts** in this folder (fundamentals, analogs, macro, multi-horizon, discoveries, records,
graph, check grades, commissioned laboratory, simulation observation) remain valid. They map onto the families above
through the inventory.

## 5. Validation required for promotion

Coverage alone never promotes a method. A range method needs **forward** evidence on all of these, with backtest shown
alongside:

| Dimension | Measure |
|---|---|
| Calibration | coverage50 and coverage80 with confidence intervals containing the nominal level |
| Sharpness | Mean interval width (% of price) by horizon, no wider than the baseline at equal or better calibration |
| Overall skill | Interval (Winkler) score better than the baseline, with an interval excluding zero difference |
| Baselines | Unconditional historical-volatility bands **and** the current production method, reported every time |
| Sample independence | Effective sample from non-overlapping windows, independent periods and block-bootstrap intervals; results split by volatility regime, none carrying the result alone |
| Stability | No sustained breach in any month or regime segment |

**Thresholds:**
- Minimum independent periods, and the score margins, are fixed and recorded **before** an evaluation starts.
- Promotion also needs the owner's approval.

**Directional and strategy methods** keep the existing forward rule:
- n ≥ 30;
- a Wilson lower bound above the always-up baseline;
- ≥ 15 independent periods;

plus the same baseline and independence reporting.

## 6. Consumer rule (Trading Platform)
- **Application paths** (simulation, risk, order sizing, the stock page's live figures) accept only `production`
  calculations.
- **Research paths** may read any output, but each item they offer or cite carries its family, class, status and time
  anchor.

## 7. Legacy retirement (P5)

To retire a legacy output, all seven checks must pass:
1. no code callers;
2. no scheduled jobs;
3. no database readers;
4. no external consumers;
5. zero requests, used as supporting evidence only;
6. a deprecation step;
7. a restorable archive.

Retirement never deletes history.

- **Deprecation.** Every response from a legacy output's endpoint carries these headers:
  - `Deprecation: true`;
  - `Link: </api/outputs?status=legacy>; rel="deprecation"`;
  - `X-Alpha-Engine-Output: <output_id>; status=legacy`.

  The inventory decides which endpoints are legacy (`deprecation_headers` in `app/contracts/outputs.py`); no separate list is kept.
- **Archive.** `python -m app.ops.legacy_archive export --db /data/alpha.db --out /data/archive`.
  - It copies every legacy output's tables into `legacy-YYYYMMDD.sqlite`, with a manifest of row counts and SHA-256 content checksums.
  - The source tables stay in place, unchanged.
  - `verify` checks the archive against its manifest and reports any source drift.
  - `restore` fills a table only if it is missing or empty.
- **Self-report.** `dev_scripts/scripts/generate_data_health_prod_report.py` reads the session record and live-bar coverage. It no longer reads the legacy run-health, recommendation or ranking endpoints.

### Consensus and rankings dependency check (2026-12-08)

| Question | Finding |
|---|---|
| Who writes them? | The `evaluation` lifecycle stage (`forward_evaluation.build_consensus`), only for strategies with validated forward edge. None has validated, so it writes no rows. The last consensus row is from 2026-05-24; the last ranking row is from 2026-11-19 (the retired pipeline) |
| Who reads them? | The read API's recommendation rebuild (`recommendations.py`, behind `recommendation_quality`) and the console. In Trading Platform, only the dormant live-broker `botService` path, through `/api/recommendations/latest`. The display readers were removed in TP #345 |
| Decision | **Keep producing them.** This is the evidence gate's only output path; it costs nothing while empty, and stopping it would also cut off the dormant broker path that the owner chose to keep. The endpoints are deprecated, and the tables are archived as a copy, not removed |

### Still written
`prediction_runs` is written every night by the `predictions` stage as run bookkeeping. `house_recommendations` is rebuilt on request. Both are archived as point-in-time copies and stay in place.
