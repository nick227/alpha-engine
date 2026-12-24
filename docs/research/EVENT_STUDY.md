# Event-study engine (MR 2)

Local confirmatory Studies. Specs live in `research/studies/`. The engine does not contain oil series, sector ETFs, or shock thresholds.

## Architecture

| Piece | Role |
|---|---|
| `research/studies/*.yaml` | Frozen Hypothesis family, clocks, outcomes, validation, holdout |
| `study_spec.py` | Load, freeze, hash; refuse promotion and holdout overlap |
| `event_study.py` | Match Occurrences, score outcomes, Holm across the family, write Findings |
| `event_study_stats.py` | Thinning, contrast, split-half, publication delays, verdict |
| `event_study_io.py` | Outcome panels, snapshot archive, Finding hash |
| `event_study_cli.py` | `run` / `rerun` |

Findings stay in `~/alpha-research/warehouse/studies/<study_id>/`. They are not packaged into `findings_data` and never enter trading calculations.

## Commands

```
python -m app.research.event_study run --spec wti_shock_v1.yaml
python -m app.research.event_study rerun --study-dir ~/alpha-research/warehouse/studies/wti_shock_v1
python -m pytest -q tests/test_research_event_study.py tests/test_research_conditions.py
```

Rerun checks `spec_sha256`, the archived observation snapshot hash, and the outcome file hash, then requires the Finding hash to match.

## Registered MR 2 Studies

- `wti_shock_v1`: positive and negative volatility-scaled WTI shocks; XLE/XLY/XLI excess vs SPY at 5 and 21 sessions; confirmatory window 2011-04-07 to 2023-11-30; sandbox holdout from 2023-12-01.
- `synthetic_event_v1`: delayed `festival` Events vs `SYN_MKT`. Domain-independence check.

Every family test writes a Finding: `supported`, `not_supported`, or `insufficient_sample`. Only `supported` is a Market Pattern.

## Outstanding work

### `within` matching

`within` still parses. Matching raises `UnsupportedCondition` and the Study stops. The engine does not evaluate the child and treat that as success. Implement lookback matching before any Hypothesis uses `within`.

### Acquisition adapters

Studies read the warehouse. They do not fetch.

Implemented fetch: `AlfredAdapter`. `CatalogAdapter` only declares series already loaded.

Loaded as observation datasets: NOAA GHCN subset, GDELT daily counts, EIA weekly series, BTS T-100 monthly totals, NOAA Storm Events monthly counts by class, US Drought Monitor weekly drought categories, USGS daily earthquake counts, BTS quarterly average airfares, USAspending monthly federal obligations. Not implemented: Census trade, USDA (both need API keys). `events` is still empty in the live warehouse. Track B remains a parallel acquisition track (`DATASET_INVENTORY.md`).

### Later product capabilities (not MR 2)

Correlation analysis, relationship discovery, user-owned datasets, and CadenceDesk Explore UI are later work. MR 2 is event analysis only.
