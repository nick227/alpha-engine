# Intraday research foundation (Phase 0)

Phase 0 of the Alpha Engine intelligence roadmap
(trading-platform `docs/architecture/ALPHA_ENGINE_INTELLIGENCE_ROADMAP.md`). It covers:
- durable one-minute data on the research machine;
- versioned and verified snapshots;
- one evaluator;
- a registry that keeps every run, including runs that failed or found nothing.

Code: `app/research/intraday/`. CLI: `python -m app.research.intraday --help`.

## 1. What already existed and is reused

| Need | Existing piece reused | Added here |
|---|---|---|
| Alpaca client, writer lock, status file, incremental resume | `app/jobs/intraday_bars.py` | Research ingestion calls it against the research database |
| Bar schema, XNYS calendar (pinned 2020–2028), window | `app/market_data/intraday_bars.py` | — |
| Setup rules, friction, gap-through fills, exits | `app/daytrade/setups.py` | The benchmark reuses `_manage`, so it has identical exits and costs |
| Chronological replay, Wilson bound, worst streak | `app/daytrade/evaluate.py` | Called unchanged |
| Holm and BH correction | `app/research/evaluation.py` | — |
| Reproducibility rules (scenario hash, dataset hash, commit, holdout trials) | `app/research/lab.py` (daily panel) | The same rules for intraday studies |
| Daily coverage sync from Trading Platform | `PUT /api/market-data/coverage` | `intraday_symbols` (alpha-engine#150) |

## 2. Layout

| What | Where | Committed? |
|---|---|---|
| Bars (SQLite, upsert-only) | `~/alpha-research/warehouse/intraday/bars.db` | No: research machine |
| Snapshots (Parquet + `manifest.json`) | `~/alpha-research/warehouse/intraday/snapshots/<id>/` | No |
| Run ledger | `~/alpha-research/warehouse/intraday/ledger.db` (`intraday_runs`) | No |
| Per-trade rows | `~/alpha-research/warehouse/intraday/runs/<run_id>.parquet` | No (sha256 recorded) |
| Study specs (pre-registration) | `research/studies/intraday/<id>.yaml` | Yes |
| Run results (every run) | `app/research/findings_data/intraday/<study>/<run_id>.json` and `index.json` | Yes |

`ALPHA_INTRADAY_RESEARCH_DIR` moves the research-machine root. Ingestion's writer lock is one file per directory, so
two databases written at the same time need separate directories.

## 3. Dataset versions and provenance

A snapshot is a frozen, content-addressed dataset version.
- **`snapshot_id`:** `ib_<feed>_<start>_<end>_<hash12>`.
- **Data hash:** covers the bar values only (ts, OHLCV, VWAP, trade count). Fetch times are provenance, not data, so
  re-fetching identical history gives the same id, and any changed bar gives a new one.
- **Files:** each Parquet file's sha256 is checked on every load, and the data hash is recomputed.
- **Source:** provider, endpoint, feed, adjustment (`all`), timeframe, the stored window (08:00–17:00 ET) and the range
  of fetch times.
- **Code:** the commit and whether the tree was dirty.
- **Quality:** the full report below.

## 4. Data-quality checks

Every ticker and scheduled session in a window is checked:

| Status | Meaning |
|---|---|
| `ok` | Consistent bars, at least 98% of regular minutes present |
| `gap` | Consistent, but minutes missing |
| `invalid` | A bar breaks OHLC consistency, has a non-positive price, or is duplicated or out of order |
| `reference_mismatch` | Bars are consistent, but the session's high or low lies outside the stored daily bar (±0.5%). The sources disagree; neither is silently trusted |
| `missing` | A scheduled session with no bars. A snapshot refuses to freeze until ingestion fills it |

**Finding (2026-12-26):** 140 of 2,740 ticker-sessions in the 2025-11-17 → 2026-12-18 window are `reference_mismatch`.
- 132 are IWM, from 2026-03 on. The other 8 are AMD and TSLA.
- The minute bars agree with SIP. Alpha Engine's daily `price_bars` for IWM sit about 0.9% above them, which looks
  like a different dividend-adjustment basis.
- Some IWM sessions are also stored twice, under two timestamp formats (`2026-03-09` and
  `2026-03-09T00:00:00+00:00`).
- This is a daily-store issue to fix separately. It does not affect setup replays, which read only minute bars.

## 5. Evaluation (`evaluator.py`)

- **Costs:** 2¢ a share round trip and gap-through fills at the bar's open, from `setups.py`. The worst case is
  assumed inside a minute (a bar touching stop and goal is stopped).
- **Benchmark:** matched random entry.
  - For each triggered trade, 20 entries at uniformly random minutes in the same setup window, on the same stock and
    session.
  - Same planned risk in dollars, same 2R goal, same close-out, same costs.
  - Seeded from the study, ticker, session and setup, so it is reproducible.
- **Intervals:** session-block (cluster) bootstrap, 5,000 draws, resampling whole sessions because trades on one
  session share a market.
- **p-values:** two-sided bootstrap, reported as (k+1)/(n+1), never 0, with Holm correction across the study's family.
- **Verdict, fixed before any run:**
  - `insufficient_sample` if n < 30 or fewer than 15 sessions;
  - `supported` only when the Holm p < 0.05 for a positive difference against the benchmark **and** the rule's own
    mean-R interval is above zero;
  - `not_supported` otherwise.
  A backtest is never `validated`; that needs a forward record (OUTPUTS.md §5).
- **Minimum detectable difference:** reported per rule, to show what the sample could have found.

## 6. Registry and governance

- **A spec before every study:** the question, dataset, method, family and decision rule. Kind is `reproduction` or
  `experiment`.
- **Holdout:** new experiments may not read sessions from 2026-05-28 (the lab's holdout). A reproduction of a study that
  already read them must declare `holdout_access` with a reason; the run is ledgered as holdout access.
- **Every run is recorded:** refused, failed, not supported and supported runs alike, each with the spec's sha256, the
  snapshot, the code commit, measurements and results.
- **Spec edits after a completed run are flagged** (`spec_changed_since_first_run`).

## 7. The 2026-12-21 study: reproduction

Spec: `dt_setups_2026_12_21_reproduction`. Same tickers, sessions, rules and friction. The bars were **reconstructed**
by re-fetching the same SIP history, because the original snapshot was lost. Snapshot
`ib_sip_2025-11-17_2026-12-18_f9c34764dc6d` (1,454,803 bars, 30 MB).

| Setup | Reported 12-21 | Reproduced | Status |
|---|---|---|---|
| Morning Breakout (orb) | n 1,766 · −0.01R | n 1,766 · −0.0095R | reproduced |
| Back above yesterday's high (pd_reclaim) | n 900 · −0.04R | n 900 · −0.0427R | reproduced |
| Back above today's average price (vwap_reclaim) | n 2,253 · +0.01R | n 2,253 · +0.0142R | reproduced |
| orb worst losing streak | 26 | 26 | matches |
| Walk-forward "publish what worked" vs random pick | ≈ random | — | not reproducible: procedure not recorded |
| orb "in play" gap filter | −0.04R | — | not reproducible: threshold not recorded |

Four runs on the same snapshot gave identical summaries and identical per-trade checksums. The canonical run is `ir_20261226_b4060c70`, the only one from a clean tree (commit ae4a093); the earlier three ran on a tree with uncommitted fixes and are kept as history. One earlier run failed on
a date-parsing bug; it is kept in the index, and the bug was fixed with a regression test.

**Added for information.** This was not part of the original study and doesn't affect the reproduction verdict.

| Setup | Mean R (95% CI) | Random entry | Difference (95% CI) | Holm p | Verdict |
|---|---|---|---|---|---|
| orb | −0.0095 (−0.094, +0.077) | +0.111 | −0.121 (−0.180, −0.062) | 0.0012 | not supported |
| pd_reclaim | −0.0427 (−0.145, +0.059) | +0.077 | −0.119 (−0.206, −0.029) | 0.018 | not supported |
| vwap_reclaim | +0.0142 (−0.071, +0.097) | −0.045 | +0.059 (−0.002, +0.119) | 0.060 | not supported |

Random long entries earned R in this window: it rose overall, so a long-only rule must beat that drift. Two setups did
**worse than random** in their windows. None has a mean R distinguishable from zero after costs. These sessions were
already examined on 12-21, so this is not new evidence. The new test is §8.

## 8. New experiment: 2016-01-04 to 2025-11-14

Spec: `dt_setups_vs_random_entry_2016_2025`, pre-registered on 2026-12-26 before any of these sessions were replayed.
The sessions predate the 12-21 window and the holdout. Results: see §10 once run.

## 9. Measurements (2026-12-26)

| Item | Value |
|---|---|
| Alpaca plan | Basic (free): SIP history from 2016 except the latest 15 min, pre-market bars, real-time IEX, news, 200 requests/min. Real-time SIP and SIP snapshots return 403 (paid). **No new expense.** |
| Reproduction window ingestion | 10 tickers × 13.5 months: 1.50M bars, 830 requests, 10 min 31 s, 0 errors, peak 118 MB |
| Storage | SQLite ≈ 222 bytes a bar (333 MB for the window). Parquet snapshot ≈ 21 bytes a bar (30 MB) |
| Full archive (2016 →, 10 tickers) | ≈ 13.5M bars: about 3 GB in SQLite and about 300 MB as a snapshot. Ingestion about 25 minutes a ticker (request latency-bound, well under the rate limit) |
| Reproduction run | 2 min, peak 455 MB (one ticker in memory at a time) |
| Cloud cost | $0. Everything runs on the research machine; production computes nothing new in Phase 0 |
| Production today (Railway, 12-19 → 12-26, quiet days) | alpha-engine ≈ 1.6 GB resident (peak 5.9 GB on 12-21 during a cutover deploy), 0.06 cores average. MySQL ≈ 1.8 GB; worker ≈ 0.3–0.5 GB; api ≈ 0.2–0.3 GB. Memory, not CPU, is the cost driver. Profiling AE's resident set (start-up pre-flight, cached frames) is the next cost step |
| Production coverage (alpha-engine#150) | Per added stock: about 100k bars (≈22 MB) a year in the Railway volume; a first backfill of about 75 requests, then one a night |
