# Research Records, Unified Library & Evaluation Contracts (MR A1)

Read-only contracts supporting Alpha Engine's interactive Research Library, single-record experiment dossiers, full corporate filing provenance, and independent evaluation dashboards.

## Endpoints

| Endpoint | Contract | Purpose |
|---|---|---|
| `GET /api/research/library` | `alpha-engine-research-library/v1` | Searchable, faceted catalog across published findings, negative/inconclusive results, lab runs, commissioned experiments, closed paths, and open questions |
| `GET /api/research/records/{record_id}` | `alpha-engine-research-record/v1` | Single-record scientific dossier resolving any finding/discovery/lab run/commissioned ID + 1-hop knowledge graph neighbors |
| `GET /api/research/fundamentals?ticker=SYM` | `alpha-engine-fundamental-intelligence/v1` | Automatically includes chronological SEC EDGAR GAAP `history` array (`10-Q` & `10-K`, indexed strictly by SEC `filed` date) when `ticker` or `include_history=true` is passed |
| `GET /api/research/evaluation` | `alpha-engine-research-evaluation/v1` | Aggregate multi-horizon calibration, base-rate dispersion cells, model vs baseline benchmark comparisons, and 6-check grading rubric |

## Governance

- `holdout_used: false`, `agent_holdout_access: "forbidden"` on every response.
- All NaN/Inf floats are normalized to JSON `null`.
- Unknown `record_id` returns HTTP `404`.

## Study period (P8.0, additive)

Every library record and `/records/{id}` response carries `study_period`: `{first, last, source}` or `null`.
It is filled only where the record's own artifact states the data range it was computed on:

| Category | Range | Source |
|---|---|---|
| `directional_hypothesis` | the panel the pre-registered tests ran on | `pit_findings.json` `panel.first/last` |
| `empirical_discovery` | the pre-holdout slice of the record's dataset | `discovery_findings.json` `datasets.<dataset>` |
| `macro_study` | the macro study's pre-holdout sessions | `macro_intelligence.json` `summary` |
| `forward_strategy` | the record's forward window | the record's `sample.window` |

Every other category (lab runs, investigations, contradictions, syntheses, multi-horizon and fundamental studies,
price ranges, base rates, open questions) states no range, so `study_period` is `null`; nothing is inferred.
