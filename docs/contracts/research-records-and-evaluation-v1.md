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
