# Data inventory, 2026-11-29

These are measured facts from `python -m app.research.data_inventory report`. They replace the "depth requested" figures in the Phase 1 plan.

Stores:

| Store | Size | Fingerprint |
|---|---|---|
| `~/alpha-research/warehouse/pit.db` | 589 MiB | `29f47cea…` |
| `~/alpha-research/warehouse/ml.db` | 100 MiB | `1b3aabc3…` |
| Railway `/data/alpha.db` | 877 MiB | `acaadaf0…` |

The Railway copy is a read-only snapshot taken 2026-11-29 (sha256 `e1478ea3…`). A local folder of raw dumps (`data/raw_dumps`) does **not exist**: none of the FRED, FMP or news parquet dumps the code refers to are present.

## What exists, and how far back

| Data | Store | Coverage | Usable for point-in-time research? |
|---|---|---|---|
| Survivorship-free daily bars | pit.db `pit_bars` | 2024-11-29 → 2026-11-27 (500 sessions, 21 holidays). 16,051 tickers, 10.5–12.9k per session. 12,012 common stocks, 6,712 of them later delisted | Yes. No duplicates or bad closes. The adjustment basis (split-only) is not recorded in the store |
| Daily bars, production | Railway `price_bars` default/1d | 1.38M rows, 4,879 tickers, 1962 → 2026-11-29. Median 32 sessions per ticker; 2,377 tickers have ≥252 sessions, 103 have ≥756 | **With care.** See duplicates below |
| Cross-asset bars | Railway `price_bars` | SPY since 1993, ^VIX since 1990, ^VIX3M since 2007, QQQ, IWM, TLT, GLD, USO and HYG since 1999–2007. UUP only since 2025-10 | Yes, through the shared session reader |
| Intraday bars | Railway backfill/1m, 1h; default/1m | 7–10 tickers, 2023-11 → 2026-04 | No. Too few names, and stale since April 2026 |
| Large-cap training bars | ml.db `price_bars` ml_train | 46 tickers, 2015-12-31 → 2026-11-29, one timestamp format, no duplicates | Survivors only: biased for cross-sectional work |
| Legacy `price_data` | Railway | 30 tickers, 2021 → 2024-12 | Superseded |
| FRED | Railway and ml.db `macro_series` | 12 series. Daily series since 2015; ICSA weekly; FEDFUNDS, M2SL and UNRATE monthly through 2026-10. BAML spreads only since 2023-11 | Latest vintage only, so revisions leak. Historical vintages are available free through ALFRED with the existing key (checked) |
| Production discovery features | Railway `feature_snapshot` | 3.78M rows, 6,616 symbols, 1,299 sessions. **Daily 2024-01 → 2026-04-11**, sparse 2007–2022, nothing 2026-04-12 → 2026-11-26, daily again from 2026-11-27 | Yes, as the historical comparison universe for 2024-01 → 2026-04; 6 of the 16 discovery features |
| Legacy discovery candidates and outcomes | Railway | 111,138 candidates, 2007-02 → 2026-11-19; 86.5k 5- and 20-session outcomes | Backfilled backtests, not forward evidence. They carry no `source` |
| Autonomous discovery | Railway | 132 candidates on 2026-11-30; no completed outcomes | Forward evidence only from 2026-12 |
| Predictions | Railway | backtest 1,586; legacy discovery-mode 2,594; forward `daily_technical/v1` 100 (2026-11-29); 1,830 outcomes, 377 quarantined | Forward history starts 2026-11-29 |
| Price ranges | Railway | 556 forecasts for one session (2026-11-27) | Forward history starts 2026-11-27 |
| News, social and alternative feeds | Railway `events` / `raw_events` / `scored_events` | 5,383 / 3,422 / 3,654 rows. Each feed has 4–1,388 rows, almost all 2023-12 → 2026-04, for about 8 tickers | **No.** Too sparse for cross-sectional work, and see the timestamps below |
| ML learning rows | ml.db | 81,165 rows for 7d, 2018 → 2026-11, all labelled | Built from survivor bars |
| Fundamentals | Every store | **Empty** (`fundamentals_snapshot` has 0 rows) | Not available. The 6 fundamentals fields the discovery scores accept are always missing |
| Other empty tables (Railway) | — | `alt_data_daily`, `ml_learning_rows`, `experiment_realized_labels`, `raw_event_queue` | — |

## Quality problems found

1. **Duplicated sessions disagree.**
   - Production default/1d holds **8,263** ticker-sessions stored more than once. In **7,254** of them the closes differ, by more than 2% in **1,210**, and by up to 9× (split-unadjusted against adjusted). Mostly 2023-11 → 2026-04, plus 10 on 2026-09-22.
   - Formats seen: bare date (644k rows), canonical `T00:00:00+00:00` (729k), intraday-stamped rows inside the 1d timeframe (4.4k), and space-separated (60). There are also 2,188 weekend-dated rows and 7 non-positive closes.
   - Production readers resolved duplicates differently:
     - forward evaluation and discovery outcomes kept the first row by sort, the legacy bare-date row;
     - predictions kept the last row, possibly an intraday stamp;
     - price ranges preferred the canonical row;
     - discovery excludes the symbol.
   - Since 2025-10, the evaluation rule picked a different close than the canonical row for 73 tickers: 18 of 25 macro, 23 of 140 active and 32 of 2,177 broad. That is 2,664 sessions, 406 of them off by more than 2%.
   - Fixed in the production-consistency MR (`bars_store.session_bars`).
2. **Event timestamps after they were recorded.** 70 `events` rows across 14 sources are dated after the day they were written, some as far ahead as 2031-01-03. Joined as-of their stated timestamp, they would leak; joined as-of `created_at`, they are simply late. The dataset builder must use `created_at`, or the later of the two, as the available-at time.
3. **FRED revisions and release lags.** Only the latest vintage is stored, and monthly series are dated at the start of the month. The fixed lags in `factors.yaml` (FEDFUNDS 7 days, M2SL 14 days) make values available weeks before their first release.
4. **Adjustment basis.** pit.db is split-adjusted only; yfinance stores are split- and dividend-adjusted as of each fetch. Neither store records its basis.

## What this means for Phase 2

- **The cross-sectional horizon is two years.** The only survivorship-free bars cover 2024-11-29 → 2026-11-27. With non-overlapping 21-session labels that is about 24 independent dates, which is why 21-session tests stay underpowered (minimum detectable rank IC 0.09–0.25). A longer history needs either the paid Polygon tier (deferred by instruction) or the production `price_bars` history. That history covers only tickers that survive today, and only 103 of them have ≥3 years.
- **Discovery's six snapshot features** can be joined historically for 2024-01 → 2026-04 from `feature_snapshot`. That overlaps pit.db from 2024-11-29 → 2026-04-11, about 345 sessions.
- **Macro and cross-asset context** (12 FRED series, VIX term structure, rates, credit, commodity and dollar ETFs) covers the whole pit.db window and much more, and is usable once vintages and release dates are applied.
- **News, social, options, flows and fundamentals cannot support stock-level research.** Collecting more of them would mean scheduling dormant adapters, which is deferred.
