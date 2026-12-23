# Correlation engine (MR 3)

Compare and Discover are the only caller-facing operations. Neither assumes a financial asset.

## Architecture

| Piece | Role |
|---|---|
| `research/comparisons/*.yaml` | Frozen transforms, lags, periods, validation |
| `series_panel.py` / `series_align.py` | PIT load, aggregation, transform, overlap |
| `correlation_stats.py` | Pearson/Spearman, calendar lags, block bootstrap, rolling stability |
| `correlation.py` | `compare()` and `discover()` |
| Catalog | Frequency, unit, aggregation, default transform, owner, visibility |

Event studies are unchanged.

## Alignment and transforms

- Join on knowable time. ALFRED uses `available_at < session`. ETF bars use session close.
- Mixed frequencies align to the coarser native frequency.
- Aggregation is declared per Dataset: `last`, `sum`, `mean`, `published`, `count`.
- Transforms are recorded in the spec: `level`, `diff`, `pct_change`, `rate_pp`, `rate_bp`, `count_change`.
- Confirmatory Compare uses the recorded change transform. Levels are a shared-trend diagnostic.
- Research periods and holdout locks come from the spec. December 2023 is a market-research lock, not an engine constant.

## Lags and missing periods

`lag > 0` means left leads right: `corr(left[t-lag], right[t])`.

Lags are calendar-period lags on the aligned frequency index. Missing periods stay missing. The series is not compressed, so a gap does not shorten the lag.

## Exploration and confirmation

Discover is exploratory and uses Benjamini-Hochberg across the collection × methods × lags. It records discovery exposure.

A confirmatory Compare cannot reuse a pair and sample already exposed by Discover. Confirmation needs untouched data.

## Privacy

Private Datasets are visible only to their `owner_id`. Their artifacts write under `warehouse/private/<owner>/`. They do not enter shared caches or public findings.

## Commands

```
python -m app.research.correlation compare --spec wti_xle_v1.yaml
python -m app.research.correlation compare --spec rain_rides_v1.yaml
python -m app.research.correlation rerun --dir ~/alpha-research/warehouse/comparisons/wti_xle_v1
```

## Outstanding

MR 4: CSV/Excel/JSON ingest, column mapping, date parsing, preview, quality validation. User datasets stay private by default.
