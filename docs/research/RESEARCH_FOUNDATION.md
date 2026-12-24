# Research foundation (agent hand-off)

Alpha Engine is an empirical research engine. Acquisition, hypothesis matching, studies, and findings stay separate.

## Terminology

| Term | Meaning |
|---|---|
| Dataset | A named source with licence, knowable rule, unit, geography |
| Observation | A numeric value for a period (`observations` table) |
| Event | A discrete occurrence (`events` table) |
| Hypothesis | A proposed relationship, frozen before results |
| Condition | A match rule over Datasets |
| Occurrence | A historical session where a Condition was true, with both clocks |
| Study | One frozen evaluation of a Hypothesis |
| Finding | The record every completed Study produces |
| Market Pattern | A Finding that met its registered validation criteria |

Recipe is retired.

## Timestamps

- `applies_at`: when the fact describes
- `available_at`: when that vintage became knowable
- `ingested_at`: when Alpha Engine wrote the row; never a research join key

Each Dataset also states whether `available_at` is verified (recorded by the source) or estimated (release schedule), and whether past values are vintaged, as published, or latest revised. See `app/research/availability.py`.

A delayed release is an Occurrence on the availability session. Do not describe it as a contemporaneous shock on `applies_at`.

## Storage

Local warehouse only: `~/alpha-research/warehouse/observations.db`.

Do not revive `alpha.db` news tables for research. Do not add a second observation store.

Bars stay in `pit.db` / ETF cache. Railway serves compact Findings.

## Code map

| Module | Role |
|---|---|
| `app/research/warehouse.py` | Schema, writer, snapshots, logical hash |
| `app/research/dataset_adapter.py` | Adapter contract and ingest |
| `app/research/research_adapters.py` | ALFRED fetch; catalog wrappers for loaded series |
| `app/research/conditions.py` | Condition language |
| `app/research/occurrences.py` | Point-in-time matching |
| `app/research/observations.py` | `asof()` and ALFRED load |
| `app/research/event_study.py` | Frozen Study execution and Findings |
| `app/research/correlation.py` | Compare and Discover |
| `app/research/import_lifecycle.py` | Private dataset preview, import and lifecycle |
| `research/studies/` | Versioned Study specifications |
| `research/comparisons/` | Versioned Compare and Discover specifications |
| `config/research_series.yaml` | Lab join registry |

Studies read the warehouse. Adapters fetch. The study engine does not call sources.

## Condition language

Kinds: `observation`, `event`, `all`, `any`, `sequence`, `within`, `geo`.

`within` parses and is not matched. `occurrences.match` raises `UnsupportedCondition`. Do not treat a `within` child as evaluated.

Positive and negative moves are separate Conditions. Hypothesis direction must match the Occurrence definition.

## Commands

```
python -m app.research.warehouse ensure|status|snapshot
python -m app.research.dataset_adapter list
FRED_API_KEY=... python -m app.research.dataset_adapter ingest alfred --series DCOILWTICO --start 2014-01-01
python -m app.research.event_study run --spec wti_shock_v1.yaml
python -m pytest -q tests/test_research_warehouse.py tests/test_research_conditions.py tests/test_research_dataset.py tests/test_research_event_study.py
```

## MR sequence

1. MR 1 observation infrastructure (this document)
2. Review architecture
3. MR 2 event-study engine (`EVENT_STUDY.md`): frozen WTI shock family plus a synthetic Event Study
4. Track B dataset inventory (`DATASET_INVENTORY.md`) runs in parallel
5. MR 3 correlation engine (`CORRELATION.md`)
6. MR 4 dataset import (`DATASET_IMPORT.md`); CadenceDesk Explore stays later
7. MR 5 catalog Discover and `research_result/v1` (`RESULT_CONTRACT.md`)
8. MR 6 API and execution jobs (`MR6_API_JOBS.md`)

Holdout stays locked. Agents do not open it.

## Finding rule

Every completed Study writes a Finding, including `not_supported` and `insufficient_sample`. Only Findings that meet the frozen validation criteria are Market Patterns.
