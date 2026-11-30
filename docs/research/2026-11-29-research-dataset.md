# Research dataset `pit_v1` (Phase 1)

This is one point-in-time table joining everything the inventory found usable (`docs/research/2026-11-29-data-inventory.md`). It is built locally, and nothing in it is collected or served on Railway.

```
FRED_API_KEY=... python -m app.research.observations load-fred      # every ALFRED vintage, 12 series
python -m app.research.pit_features build-dataset --snapshot <verified copy of the Railway alpha.db>
```

The output is `~/alpha-research/warehouse/datasets/pit_v1/year=YYYY/part-0.parquet` plus `manifest.json`. `pit_features.load_dataset()` refuses data that no longer matches the manifest's content hash.

## Contents (build of 2026-11-29)

- **Size:** 441,000 stock-sessions: 441 sessions from 2025-02-27 to 2026-11-27, 1,000 names per session, 1,576 distinct tickers. Later-delisted names are included.
- **Content hash:** `d8a16c41…`. Rebuilding from the same inputs reproduces it.

| Group | Columns | Source | Knowable | Coverage |
|---|---|---|---|---|
| Stock price features | 18 `pit_features.FEATURES` + `close` | pit.db | session close | as before |
| Range sigma | `sigma_v2` (price_range/v2 blend) | pit.db | session close | 99.1% |
| Cross-asset | `xa_{SPY,QQQ,IWM,TLT,IEF,HYG,GLD,USO,UUP,XLE,XLF,XLK}_r{5,21}` | pit.db | session close | 100% |
| Macro | `mac_{12 FRED series}` + `_chg21` | ALFRED vintages | next session after a vintage's date | 100% |
| Production discovery features | `fs_{return_63d, volatility_20d, price_percentile_252d, dollar_volume, volume_zscore_20d}`, `fs_in_universe` | Railway `feature_snapshot` | close of `as_of_date` | 49.9%: 282 sessions, median 780 of the 1,000 names |
| Labels | `y5`, `y21` (raw), `y5_dm`, `y21_dm` (demeaned across the session's universe), `z5`, `z21` (move ÷ σ√h: range-coverage inputs) | pit.db | forward | 93.8–97.8% |

## Rules that prevent leakage

- **Features at d use data available at d's close.** Universe membership, every rolling window and `sigma_v2` are trailing.
- **FRED values come from their vintage dates, not their observation dates.** ALFRED records a vintage's day, not its time, so a vintage counts from the next session.
- **Measured first-release lags.**

  | Series | Median lag | Fixed lag in `factors.yaml` | Periods revised later |
  |---|---|---|---|
  | FEDFUNDS | 31 days | 7 | — |
  | M2SL | 45 days | 14 | 153 of 154 |
  | UNRATE | 34 days | 35 | 73 of 154 |
  | ICSA | 5 days | 7 | 663 of 673 |

  The fixed lags in `factors.yaml`, and storing only the latest vintage, therefore leaked values and revisions. `factors.yaml` is not changed here, because ML stays inactive; Phase 2 training reads this dataset instead.
- **Production feature rows join only on the session they describe.**
- **Labels mask windows containing a one-day move beyond ±50%** (`y`), or one removed by price_range (`z`).
- **Tests** (`tests/test_research_dataset.py`):
  - Rewriting every bar, vintage and snapshot row after a cut date leaves every feature on or before the cut identical. Labels change only where their window crosses the cut.
  - Revisions are used only once published.
  - A rebuild is byte-for-byte equal in content.
  - Tampering is detected.
  - The registry lists each series and each distinct feature definition once.

## Limits

- **Two years of history.** About 21 non-overlapping 21-session windows, so small effects stay undetectable at that horizon.
- **Production features overlap only part of the panel:** 2025-02-27 → 2026-04-11, then again from 2026-11-27.
- **Adjustment basis differs between sources.** pit.db is split-adjusted only; the snapshot features use yfinance's split- and dividend-adjusted basis. The manifest records both.
- **No news, social, options, flows or fundamentals.** They are too sparse or empty (see the inventory), and collecting more means scheduling dormant feeds, which is deferred.
