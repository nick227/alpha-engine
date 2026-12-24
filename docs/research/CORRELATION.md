# Correlation engine (MR 3 / v2 panel)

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
- Methodology is `correlation/v2`. An observation updates when identity (`applies_at`, `vintage`, `available_at`) changes. Equal values alone are not updates.
- Carry-forward sessions keep the last knowable level. They are not zero changes.
- A new vintage with the same numeric value is a true zero change.
- Change transforms pair on shared update anchors and measure the PIT level change across that interval. Daily one-session returns are not mixed with multi-session publication gaps.
- Coverage reports paired, updated, carried-forward and missing counts separately. Those counts are not statistically independent sample sizes.
- Mixed frequencies align to the coarser native frequency.
- Aggregation is declared per Dataset: `last`, `sum`, `mean`, `published`, `count`.
- Transforms are recorded in the spec: `level`, `diff`, `pct_change`, `rate_pp`, `rate_bp`, `count_change`.
- Confirmatory Compare uses the recorded change transform. Levels are a shared-trend diagnostic.
- Every Dataset has two facts (`app/research/availability.py`): `availability_basis` (`verified`, `estimated`, `unknown`) and `value_basis` (`vintaged`, `as_published`, `latest_revised`).
- Unknown availability is descriptive-only. Confirmatory Compare requires known availability.
- `pit_validated` needs verified release dates and no latest-revised values on both inputs. Otherwise the result is `pit_estimated`: it can still be confirmatory, but `market_pattern` stays false and the claim level is `validated_estimated_timing`.
- Discover tags each association with its pair's status; the payload takes the weakest.
- Research periods and holdout locks come from the spec. December 2023 is a market-research lock, not an engine constant.
- The original WTI–XLE Finding is `wti_xle_v1` and is superseded by `wti_xle_v2`.

## Rolling stability

`sign_share` is the share of rolling windows whose correlation has the same sign as the full-sample correlation. A window whose correlation is exactly zero has no sign and does not count as agreeing. Before 2026-12-24 the per-window Spearman loop returned rounding noise (about 1e-17) for such windows, which gave them an arbitrary sign; the vectorized estimator returns exactly zero. No other statistic changed.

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
python -m app.research.correlation compare --spec wti_xle_v2.yaml
python -m app.research.correlation compare --spec rain_rides_v1.yaml
python -m app.research.correlation rerun --dir ~/alpha-research/warehouse/comparisons/wti_xle_v2
python -m app.research.catalog_discover --study discover_wti_catalog_v1 --left alfred:DCOILWTICO --start 2011-04-07 --end 2023-11-30
```

Catalog Discover writes weak, null and insufficient-sample associations. Ineligible datasets stay in `excluded` with a reason.

## Outstanding

HTTP API and execution jobs: `docs/research/MR6_API_JOBS.md`. CadenceDesk Explore stays later.
