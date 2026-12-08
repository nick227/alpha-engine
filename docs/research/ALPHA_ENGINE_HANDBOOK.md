# Alpha Engine — Scientific Research Laboratory & Technical Handbook

> **Status:** Canonical Reference (End of Quantitative Expansion & Boldly Simple Evolution Cycle)  
> **Repositories:** `nick227/alpha-engine` (Quantitative Research & Serving API) · `nick227/trading-platform` (Evidence Gateway & TradeLoom Public UI)  
> **Companion Contracts:** [`docs/contracts/`](../contracts/) · [`trading-platform/docs/architecture/alpha-engine-evidence-gateway-contract.md`](../../../trading-platform/docs/architecture/alpha-engine-evidence-gateway-contract.md)

This document preserves the complete technical architecture, dataset boundaries, operational schedules, empirical findings, statistical governance, reproduction procedures, and highest-value future research directions for Alpha Engine.

---

## 1. Architecture & Scientific Capabilities

Alpha Engine uses a **strict two-tier storage and execution split** designed around Railway's deployment storage constraints and scientific holdout isolation:

| Tier | Host / Path | Responsibility | Storage & Constraints |
|---|---|---|---|
| **Local Research Warehouse & Lab Worker** | `~/alpha-research/warehouse/` (`alpha-engine`) | Point-in-time historical panels (`pit.db`, `observations.db`), full SEC EDGAR XBRL & ALFRED archives, walk-forward experimentation (`lab.py`), and outbound Ed25519-signed worker execution (`commissioned_worker.py`). | Stays **strictly local** (never committed to Git or uploaded to Railway). |
| **Hosted Alpha Engine API** | Railway (`/data/alpha.db`, `app/internal_read_v1/`) | Stateless read-only scientific serving across `/api/research/*`, calibrated forward price-range inference, deterministic expectation grading (`check_grading.py`), commissioned queue persistence, and signed result verification. | `ALPHA_PIPELINE_MIN_FREE_MB=3072` free-space floor on Railway `/data`. Serves pre-packaged artifacts from `app/research/findings_data/`. |
| **TradeLoom Consumer & UI** | `nick227/trading-platform` (`server/` + `app/`) | Cutoff-safe Evidence Gateway (`alphaEngineEvidenceGateway.js`), autonomous analyst `researchLedger`, public `/api/alpha-engine/public/*` proxy, and the 5-tab `/alpha-engine` scientific portal. | Never runs ad-hoc backtests or invents statistics. |

### 1.1 Core Modules (`app/research/` & `app/research_publication/`)

- **Canonical Knowledge & Graph**
  - `knowledge_registry.py` (`alpha-engine-research-knowledge/v1`): Unifies all empirical studies, directional hypotheses, closed paths, commissioned experiments, base rates, investigations, contradictions, and syntheses into **164 canonical findings** with strict `as_of` cutoff filtering.
  - `knowledge_graph.py`: Builds a typed directed graph of hypotheses, datasets, experiments, contradictions, syntheses, and investigations (**182 nodes**, **286 edges**, **0 dangling edges**).
  - `library_service.py`: Powers unified search/filtering (`/api/research/library`), single-record inspection (`/api/research/records/{record_id}`), and independent calibration/benchmark evaluation summaries (`/api/research/evaluation`).
  - `publish_registry.py`: Pre-commit/CI gate validating every packaged artifact's existence, per-file byte limit (`MAX_ARTIFACT_BYTES = 1,048,576`), `holdout_used: false` invariant, titled synthesis citations, contradiction cross-references, and graph integrity (`0` dangling edges).

- **Empirical & Quantitative Domains**
  - `discovery_engine.py`: Pre-registered automated discovery across **42 hypotheses** in 5 categories (`volatility_structure`, `cross_asset_dependencies`, `economic_relationships`, `sector_behavior`, `stock_panel_behavior`) with Holm-Bonferroni correction.
  - `fundamentals.py`: Point-in-time SEC EDGAR XBRL fundamentals for **120 S&P 500 companies** across all **11 GICS sectors** (`0` failed tickers). Indexes every fact by SEC `filed` date. Uses `columnar_v1` (`pack_companies_columnar` / `unpack_fundamentals_payload`) to package up to `28` periods/company while keeping full history locally.
  - `industry_research.py`: Cross-sector distributions and **3 Kruskal-Wallis** cross-sector empirical studies across the **11 GICS sectors** (`120` companies).
  - `multi_horizon.py`: Evaluates return behavior, variance ratios, and calibrated 80% interval accuracy across **6 horizons** (`1s`, `5s`, `21s`, `63s`, `126s`, `252s`) on the 18-year `sandbox_v1` panel, alongside honest `insufficient_independent_episodes` flags on short single-stock panels (`pit_v4` at `63s`/`126s`/`252s`).
  - `macro_intelligence.py`: Point-in-time analysis across **12 ALFRED first-release series** (`BAA10Y`, `BAMLC0A0CM`, `BAMLH0A0HYM2`, `DFII10`, `DGS10`, `DGS2`, `FEDFUNDS`, `ICSA`, `T10Y2Y`, `T5YIE`, `UNRATE`, `VIXCLS`) and `4,698` pre-holdout sessions (`2005-04-05`–`2023-11-30`), producing **72 regime tables**, **52 regime contrasts**, and measured publication release lags.
  - `analogs.py`: Descriptive historical analog matching (`macro` and `stock` modes) returning comparable past dates, empirical outcome distributions, sample sizes, and explicit limitations.
  - `investigations.py`: **9** pre-holdout follow-up investigations directly testing open questions and negative results from earlier experiments.
  - `contradictions.py`: **7** explicitly documented empirical divergences, separating methodological disagreements, horizon divergences, regime shifts, and unresolved questions.
  - `syntheses.py`: **7** plain-English scientific syntheses with titled `cited_studies` (`6`–`12` studies each) connecting experiments into accessible conclusions.
  - `stock_dossier.py`: Combines SEC financial history, peer sector medians, historical behavior, relevant syntheses/contradictions, and limitations into `/api/research/stocks/{ticker}/dossier`.

- **Commissioned Lab, Refresh & Independent Grading**
  - `check_grading.py` (`alpha-engine-check-grades/v1`): Deterministic stateless expectation grader supporting batches up to `MAX_BATCH_SIZE = 100` checks and horizons up to `MAX_HORIZON = 252` trading sessions across `7` metrics:
    - `close_within_range`
    - `relative_return_within_range`
    - `vix_within_range`
    - `vix_term_structure_state` (`contango`, `flat`, `inverted`)
    - `realized_vol_within_range`
    - `fundamental_metric_within_range` (13 SEC XBRL metrics with `confirmed`/`estimated`/`unspecified` anchor basis)
    - `macro_indicator_within_range` (13 point-in-time ALFRED series in `macro_grading_series.json`)
  - `commissioned_lab.py` & `commissioned_worker.py`: Bounded experiment request queue, deduplication, agent quotas, allowlisted `TARGETS` & `METHODS`, walk-forward runner, and Ed25519 signature verification (`app/research_publication/`).
  - `incremental_refresh.py` (`alpha-engine-refresh-status/v1`): Watermark scanner for local `observations.db` + deterministic dependency-ordered rebuild of packaged artifacts with `MAX_TOTAL_FINDINGS_BYTES = 2,200,000` budget check and `refresh_status.json` output.

### 1.2 Hosted HTTP API Surface (`app/internal_read_v1/api_routes.py`)

All routes require `X-Internal-Key` matching `INTERNAL_READ_KEY` (local development bypass via `INTERNAL_READ_INSECURE=1` only):

- **Knowledge, Library & Syntheses:**
  - `GET /api/research/knowledge` — Canonical knowledge registry (`as_of`, `category`, `status` filtering)
  - `GET /api/research/library` — Unified searchable library across all published, negative, inconclusive, and open records
  - `GET /api/research/records/{record_id}` — Full structured detail for any experiment, discovery, closed path, investigation, contradiction, or base-rate record
  - `GET /api/research/syntheses` & `GET /api/research/syntheses/{synthesis_id}` — Plain-English research syntheses with titled citations
  - `GET /api/research/contradictions` — Documented empirical disagreements and condition explanations
  - `GET /api/research/graph` — Scientific knowledge graph neighborhood & filters
- **Domain Research:**
  - `GET /api/research/discoveries` — Automated hypothesis screen results
  - `GET /api/research/analogs` — Historical analog comparisons (`mode=macro|stock`, `ticker`, `horizon`, `top_k`)
  - `GET /api/research/horizons` — Multi-horizon statistics & `pit_v4` sample sufficiency flags (`1s`–`252s`)
  - `GET /api/research/fundamentals` & `GET /api/research/industries` — Point-in-time SEC fundamentals & cross-sector comparisons
  - `GET /api/research/stocks` & `GET /api/research/stocks/{ticker}/dossier` — 120-company directory & unified stock dossiers
  - `GET /api/research/macro` — ALFRED macroeconomic regimes, release lags, and contrasts
  - `GET /api/research/refresh-status` — Artifact watermarks, hashes, and byte budget telemetry
- **Evaluation, Forward Context & Commissioned Lab:**
  - `GET /api/research/evaluation` — Calibration reliability & model benchmark comparison
  - `POST /api/research/grade-checks` — Stateless expectation grading (`<= 100` checks, `1..252` sessions)
  - `GET /api/market/research-context` — Calibrated range context + historical base rates + market regime
  - `POST /api/research/experiments/requests`, `GET /api/research/experiments/requests`, `GET /api/research/experiments/requests/{request_id}` — Commissioned experiment queue
  - `POST /api/research/experiments/worker/claim`, `POST /api/research/experiments/worker/results` — Signed worker polling & publication
  - `POST /api/research/publications`, `GET /api/research/publications/{publication_id}`, `GET /api/research/latest` — Signed research publications

---

## 2. Local & Deployed Datasets, Storage & Publication Process

### 2.1 Local Warehouse (`~/alpha-research/warehouse/` — Excluded from Git & Railway)

| Path | Approx. Size | Contents |
|---|---|---|
| `observations.db` | ~717 MB | 26 ALFRED macro/credit/vol vintage series + SEC EDGAR XBRL facts for 120 S&P 500 companies indexed strictly by `available_at` (`filed`). |
| `pit.db` | ~590 MB | Survivorship-free point-in-time daily stock panel (`16,051` tickers across `2024-11-29`–`2026-11-27`). |
| `ml.db` | ~101 MB | Feature & walk-forward ML research tables. |
| `lab.db` | ~684 KB | Experiment runs ledger, `family_trials` counter, deduplicated hashes, and locked holdout audit table. |
| `sec_fundamentals_full.json` | ~5.0 MB | **9,502** untruncated discrete SEC filings across all 120 companies (local archive preserved whenever compact packaging truncates older periods). |
| `datasets/pit_v1`..`pit_v4`, `pit_v4_fm`, `sandbox_v1` | — | Point-in-time walk-forward panel bundles (`sandbox_v1` spans 18 years; `4,698` pre-holdout sessions `2005-04-05`–`2023-11-30`). |
| `etf/etf_bars.parquet` | — | Daily ETF & macro benchmark bars used by `sandbox_v1` and analogs. |

### 2.2 Packaged Serving Artifacts (`app/research/findings_data/`)

All **15** files under `app/research/findings_data/` ship in Git (`1,666,740` bytes total <= `2,200,000` byte total budget; every verified artifact <= `1,048,576` byte per-file limit):

| Artifact | Size (bytes) | Purpose |
|---|---:|---|
| `fundamental_intelligence.json` | 872,526 | 120 companies across 11 sectors; `3,322` packaged filings (`28` periods/company max via `columnar_v1`), `0` failed tickers. |
| `macro_analog_states.json` | 273,629 | Pre-holdout historical analog feature vectors and outcome distributions. |
| `multi_horizon_science.json` | 85,711 | `1s`/`5s`/`21s`/`63s`/`126s`/`252s` scaling on `sandbox_v1` + `pit_v4` sample sufficiency flags. |
| `industry_research.json` | 80,902 | 11 GICS sector distributions & 3 cross-sector studies. |
| `macro_grading_series.json` | 76,126 | 13 point-in-time ALFRED macro series for stateless `grade-checks`. |
| `macro_intelligence.json` | 59,050 | 72 regime tables, 52 contrasts, and measured ALFRED release lags. |
| `discovery_findings.json` | 45,203 | 42 automated pre-holdout hypothesis screen records. |
| `lab_ledger.json` | 42,114 | 45 recorded walk-forward lab experiments + 2 closed research paths. |
| `pit_findings.json` | 39,510 | 16 classic single-stock directional hypothesis tests (`H01`–`H16`). |
| `research_syntheses.json` | 34,166 | 7 narrative scientific syntheses with resolved `cited_studies` titles. |
| `base_rates_2026-05-27.parquet` + `base_rates.json` | 29,319 + 1,225 | 404 market/stock conditioning state cells. |
| `connected_investigations.json` | 13,737 | 9 pre-holdout connected follow-up investigations. |
| `contradictions.json` | 10,062 | 7 documented empirical disagreements. |
| `refresh_status.json` | 3,460 | Watermarks, SHA-256 inventory, step statuses, and total packaged byte telemetry. |

> **Compression & History Preservation Policy:** Never truncate local research history to satisfy Railway deployment size limits. Full filing histories stay in `observations.db` and `sec_fundamentals_full.json`, while `fundamental_intelligence.json` uses `columnar_v1` (`pack_companies_columnar` / `unpack_fundamentals_payload`, transparently decoded via `load_fundamentals_raw`) with `PACKAGE_MAX_PERIODS = 28`.

### 2.3 Hosted Railway Database & Verification Gate

- Deployed runtime uses `/data/alpha.db` on Railway with `ALPHA_PIPELINE_MIN_FREE_MB=3072` (`free_mb=3411` verified on `alpha-engine-staging`).
- Before any PR modifies packaged artifacts or research modules, `python -m app.research.publish_registry verify` must return `"status": "verified"` with `0` dangling graph edges, `holdout_used: false` on every artifact, every synthesis `contradiction_id` resolving cleanly, and all `cited_studies` containing non-empty titles.

---

## 3. Data Refresh Schedules & Commissioned Worker Operation

### 3.1 Active Local Cron Jobs (`crontab -l`)

```cron
# Daily ApeWisdom forward Reddit-mention snapshot (16:30 America/Chicago, post-US close)
30 16 * * * cd /home/administrator/web/alpha-trading-platform/ae-collect && .venv/bin/python -W ignore -m app.research.alt_data apewisdom >> /home/administrator/alpha-research/warehouse/apewisdom.log 2>&1

# Commissioned laboratory worker polling queue every 5 minutes
*/5 * * * * /home/administrator/web/alpha-trading-platform/alpha-engine/scripts/linux/run_commissioned_lab_worker.sh >/dev/null 2>&1 # ALPHA_ENGINE_COMMISSIONED_LAB_WORKER
```

### 3.2 Commissioned Lab Worker (`scripts/linux/run_commissioned_lab_worker.sh`)

- Uses `flock` on `~/alpha-research/warehouse/commissioned_worker.lock` to prevent overlapping ticks.
- Polls `https://alpha-engine-staging.up.railway.app` (configurable via `ALPHA_RESEARCH_URL` / `~/.config/alpha-research/worker.env`), claims up to `MAX_JOBS_PER_TICK=5` queued requests matching `DATASETS="pit_v4,sandbox_v1"`, executes bounded walk-forward evaluation strictly pre-holdout, and signs results with `~/.config/alpha-research/publisher_ed25519.pem`.
- Logs to `~/alpha-research/warehouse/commissioned_worker.log`.
- Dry-run inspection: `scripts/linux/run_commissioned_lab_worker.sh --dry-run`.

### 3.3 Research archive build and publication (manual, release-driven)

The packaged research archive (`app/research/findings_data/*.json`) is rebuilt **manually** when new
evidence exists. It is not scheduled (P6 decision, 2026-12-08).

**Why it isn't scheduled.**
- **Studies are frozen.** Every study reads data before its holdout cutoff (`sandbox_v1` < 2023-12-01,
  `LOCK_FROM` 2026-05-28). A rebuild without new inputs reproduces identical content; only
  timestamps and checksums change (measured 2026-12-08: 14 s, 1.9 GB RAM).
- **Only two inputs change:**
  - SEC filings arrive in quarterly waves, about 100 a month in Feb, Apr–May, Jul–Aug and Oct–Nov;
  - ALFRED macro vintages arrive weekly, and only expectation grading reads them.

**When to build:**

| Trigger | Run |
|---|---|
| An SEC earnings wave has largely landed (check `refresh_status.json` → `watermarks.sec.latest_filed`) | Steps 1–5 with `--refresh-sec` |
| Structured macro expectation checks are waiting on `macro_data_not_packaged_through_deadline` | Load ALFRED (step 2), then steps 3–5 |
| A commissioned experiment, study or synthesis changed in code | Steps 3–5 |
| Nothing new | Nothing. A rebuild adds no information |

**Steps** (from an `alpha-engine` checkout with the local warehouse at `~/alpha-research/warehouse`):
```bash
# 1. See what changed in the warehouse since the last build (writes nothing)
.venv/bin/python -m app.research.incremental_refresh run --dry-run
# 2. Optional new inputs: SEC filings (~120 requests, 1–3 min) and ALFRED vintages (needs FRED_API_KEY)
.venv/bin/python -m app.research.fundamentals build
FRED_API_KEY=... .venv/bin/python -m app.research.observations load-fred
# 3. Rebuild the packaged artifacts from the warehouse (no network)
.venv/bin/python -m app.research.incremental_refresh run --skip-network
# 4. Verify citations, holdout compliance and graph integrity; run the tests
.venv/bin/python -m app.research.publish_registry verify
.venv/bin/pytest -q
# 5. Review `git diff app/research/findings_data`. Commit only real content changes, through a PR
#    to main, then promote main → staging (the build date is recorded in refresh_status.json).
```

If step 5's diff shows only `generated_at`, `published_at` or checksum changes, discard it.

**Not the same as publication.** The `research-publisher` Railway cron
([docs/ops/research-publisher.md](../ops/research-publisher.md)) publishes signed strategy runs after each
verified daily refresh. That is separate from this archive and is unchanged.

---

## 4. Methodologies, Empirical Findings, Null Results & Open Questions

### 4.1 Statistical & Point-in-Time Controls

- **Zero Look-Ahead:** Corporate financials use SEC `filed` dates (not fiscal `period_end`); macro series use ALFRED `available_at` first-release timestamps (measured median release lags include `31` days for `FEDFUNDS`, `34` days for `UNRATE`, `5` days for `ICSA`, `2` days for `DGS2`/`DGS10`, and `0` days for credit spreads / `VIXCLS`).
- **Multiple-Testing & Overlap Controls:** Multi-hypothesis sweeps apply **Holm-Bonferroni** family-wise adjustment (`p_holm`). Overlapping multi-day regressions use **Newey-West HAC** standard errors, and sample sufficiency gates check **non-overlapping independent episodes** (`< 10` non-overlapping windows triggers `insufficient_independent_episodes`).

### 4.2 What the Evidence Supports

- **Volatility & Range Calibration:**
  - Across **404** market/stock conditioning state cells (`base_rates_2026-05-27.parquet`), **41** cells show statistically reliable shifts in **return dispersion (`std`)**, whereas **0** cells show reliable mean-return shifts.
  - Pre-declared 80% weekly price ranges (`range_5s`) and multi-horizon scaled intervals maintain empirical coverage near `80%` (`1s`: `0.8106`, `5s`: `0.7959`, `21s`: `0.7964` across 18 macro/ETF series in `multi_horizon_science.json`).
- **Automated Discoveries (`11 / 42` supported, `7` tentative, `24` not supported):**
  - Volatility clustering (`VIX > 25` vs `< 15` raises 5-session & 21-session `SPY` absolute moves) and `VIX` term-structure inversion (`> contango`) strongly predict larger near-term move amplitude.
  - Cross-asset correlations shift under volatility stress (`SPY–XLK`, `SPY–XLU`, `SPY–IWM` rise; `SPY–FX_DOLLAR` turns more negative, `p_holm < 0.01`).
  - Financial (`XLF`), small-cap (`IWM`), and energy (`XLE`) dispersion rises sharply under high-VIX stress (`p_holm <= 0.034`).
- **Macro Contrasts (`1 / 52` Holm-supported):**
  - `CMD_WTI` 63-session returns differ significantly between Federal Funds hiking and cutting cycles (`diff = -0.16083`, `p_holm = 0.0123`).
- **Cross-Sector Structure (`2 / 3` Kruskal-Wallis studies supported):**
  - Revenue YoY growth (`cross_sector_revenue_yoy_pct_dispersion`) and balance-sheet leverage (`cross_sector_debt_to_equity_dispersion`) differ significantly across the **11 GICS sectors**, establishing why raw cross-sector ratios mislead without sector normalization.
- **Connected Follow-Up Investigations (`2 / 9` supported):**
  - `inv_knn_conformal_stock_vs_macro_divergence` (`n = 5` ETFs/panel): kNN conformal residual reweighting improves interval score by `-3.2%` on 18-year homogeneous macro/ETF series yet degrades accuracy by `+2.2%` on idiosyncratic single stocks.
  - `inv_post_filing_vol_decay_21s` (`n = 425` events): Post-SEC-filing daily volatility spikes sharply at filing and decays monotonically across 21 sessions.

### 4.3 Unsupported Hypotheses, Null Results & Closed Research Paths

Negative results are preserved in the library and Knowledge Graph rather than discarded:

- **`0 / 16` Classic Single-Stock Directional Signals (`pit_findings.json` `H01`–`H16`):** Short-term reversals (`1d`/`5d`/`1m`), `12-1` and `6m` momentum, low-volatility, and lottery (`MAX`) signals all failed to deliver out-of-sample alpha on survivorship-free `pit_v4`.
- **`6 / 9` Connected Investigations Mixed / Not Supported (+ `1` Insufficient Sample):**
  - `inv_sector_relative_growth_post_21s` (`n = 410`): Even sector-relative revenue growth fails to predict 21-session post-filing drift.
  - `inv_post_filing_pead_vs_overreaction_21s` (`n = 106`): Using SEC `filed` dates (which often follow initial earnings press releases by days/weeks), initial reaction direction does not separate continuation from reversal.
  - `inv_operating_margin_expansion_vs_drift_21s` (`n = 221`): Operating margin expansion does not produce 21-session post-filing outperformance.
  - `inv_cash_buffer_wide_credit_spreads` (`n = 165`) & `inv_balance_sheet_leverage_yield_curve` (`n = 13`): Neither high cash-to-debt buffers during wide spreads nor high leverage during inverted yield curves produced statistically separable post-filing drawdowns in the available pre-holdout window.
  - `inv_yield_curve_multi_horizon_range_coverage` (`n = 434`): Yield-curve inversion adds no improvement beyond baseline volatility scaling at 21s.
  - `inv_long_horizon_asset_class_scaling` (`n = 31`): Marked `insufficient_sample` (`63s`–`252s` single-stock horizons lack enough non-overlapping episodes).
- **Closed Paths (`lab_ledger.json`):**
  - `fm_zero_shot:closed` — Zero-shot foundation-model ranges trailed calibrated statistical baselines.
  - `knn_conformal:stock_closed` — Ticker-level kNN conformal reweighting hurt single-stock 80% range quality (`+2.2%` worse interval score).

### 4.4 Documented Contradictions (`7`) & Research Syntheses (`7`)

- **Contradictions (`contradictions.json`):** 5 `regime_explained`, 1 `sample_limited`, and 1 `unresolved` (`contra_rate_cycles_commodities_vs_tech`), including `contra_post_filing_vol_persists_while_direction_fades`, `contra_company_quality_vs_short_drift`, `contra_knn_conformal_macro_vs_stock`, `contra_long_horizon_equities_vs_fx`, `contra_annual_validation_macro_vs_stocks`, and `contra_high_vix_sectors_vs_dollar`.
- **Syntheses (`research_syntheses.json`):**
  1. `syn_volatility_and_range_calibration` (*Uncertainty & Volatility*, 9 studies)
  2. `syn_directional_signals_fail_oos` (*Directional Signals*, 6 studies)
  3. `syn_fundamentals_and_sector_context` (*Corporate Fundamentals*, 8 studies)
  4. `syn_post_filing_market_reactions` (*Corporate Filings & Reactions*, 7 studies)
  5. `syn_time_horizon_scaling` (*Time Horizons*, 11 studies)
  6. `syn_macro_regimes_and_cross_asset` (*Macroeconomic Regimes*, 7 studies)
  7. `syn_where_evidence_disagrees` (*Open Questions & Conflicts*, 12 studies)

---

## 5. Experiment Governance, Statistical Controls & Reserved Test Datasets

Enforced in `app/research/lab_rules.py`:

- **`pit_v4` Rolling Holdout (`LOCK_FROM = "2026-05-28"`):**
  - Initial block `2026-05-28..2026-11-30` was spent once by pre-declared band-calibration confirmation (`state_cluster_range5`).
  - Every completed calendar month afterward is locked into a single-use confirmatory period (`YYYY-MM`). Autonomous agents and packaged research scripts are strictly restricted to **`stage = "screen" | "full"`** before the earliest unspent boundary (`holdout_used: false`, `agent_holdout_access: "forbidden"`).
- **`sandbox_v1` Fixed Holdout:**
  - The 18-year macro/ETF panel excludes the final **36 months** (`2023-12-01` onward) for out-of-sample reservation; all pre-holdout macro & multi-horizon analyses terminate on `2023-11-30` (`4,698` sessions).
- **Lane Discipline (`check_lane`):**
  - Stock-lane scenarios (`pit_v4`) cannot ingest `mac_*`, `mkt_*`, or `xa_*` market-wide inputs. Cross-asset/macro hypotheses must run on `sandbox_v1` (`lane="macro"`).
- **Trial Accounting & Bounds:**
  - Every `lab.py` execution increments `family_trials` in `lab.db`, deduplicates identical `(scenario_hash, dataset_hash, stage)` requests, and parses expressions exclusively through `lab_features.normalize()` (no arbitrary code execution).

---

## 6. Reproducing & Extending Research Without Rebuilding Infrastructure

All commands run from `/home/administrator/web/alpha-trading-platform/alpha-engine` inside `.venv`:

```bash
# 1. Verify all 15 packaged artifacts, holdout compliance, citations & zero dangling graph edges
.venv/bin/python -m app.research.publish_registry verify

# 2. Run the full Alpha Engine test suite
.venv/bin/pytest -q

# 3. Repackage downstream artifacts from existing local warehouse (no network calls)
.venv/bin/python -m app.research.incremental_refresh run --skip-network

# 4. Pull fresh SEC EDGAR filings for all 120 S&P 500 companies & rebuild full pipeline
.venv/bin/python -m app.research.fundamentals build
.venv/bin/python -m app.research.incremental_refresh run --skip-network
.venv/bin/python -m app.research.publish_registry verify

# 5. Rebuild individual scientific modules directly when extending investigations/syntheses
.venv/bin/python -m app.research.investigations
.venv/bin/python -m app.research.contradictions
.venv/bin/python -m app.research.syntheses
.venv/bin/python -m app.research.publish_registry verify

# 6. Smoke-check local commissioned lab worker configuration without claiming jobs
scripts/linux/run_commissioned_lab_worker.sh --dry-run
```

### Extending Safely
1. **Add a Follow-Up Investigation:** Append a pre-holdout function to `app/research/investigations.py` querying `pit.db` / `observations.db` with `filed < LOCK_FROM`, register it in `build_connected_investigations`, link its ID in `contradictions.py` / `syntheses.py`, regenerate JSONs, run `publish_registry verify`, and run `.venv/bin/pytest -q`.
2. **Expand Corporate Universe (> 120 Tickers):** Add tickers + `COMPANY_METADATA` entries in `app/research/fundamentals.py`, fetch locally into `observations.db` + `sec_fundamentals_full.json`, tune `PACKAGE_MAX_PERIODS` if needed so `fundamental_intelligence.json` stays `<= 1,048,576` bytes and `findings_data/` stays `<= 2,200,000` bytes.

---

## 7. Known Limitations & High-Value Future Research Opportunities

1. **Earnings Release Timestamps vs. SEC Filing Dates:** SEC `10-Q`/`10-K` filings often arrive days or weeks after preliminary earnings releases. Adding exact earnings announcement timestamps locally would separate immediate post-earnings drift from post-filing volatility decay (`inv_post_filing_pead_vs_overreaction_21s`).
2. **Survivorship-Free Multi-Year Stock Depth (`63s`/`126s`/`252s`):** `pit_v4` currently spans ~2 years pre-holdout (`<= 4` non-overlapping quarters), leaving long-horizon single-stock tests honestly flagged `insufficient_independent_episodes`. Extending survivorship-free history back 5–10 years unlocks true quarterly and annual stock calibration.
3. **High-Yield Credit Stress Episodes (`BAMLH0A0HYM2 > 4.5%`):** Recent pre-holdout years include few sustained high-yield spread stress episodes, limiting statistical power on `inv_cash_buffer_wide_credit_spreads`.
4. **Sector-Pooled Conformal Residuals:** Testing sector-pooled residual distributions on `pit_v4` may recover the conformal interval calibration gain observed on macro ETFs (`-3.2%`) without suffering ticker-level noise (`+2.2%`).
5. **Unresolved Contradiction (`contra_rate_cycles_commodities_vs_tech`):** Explaining why interest-rate tightening reliably splits `CMD_WTI` 63-session returns yet leaves growth/tech indexes (`QQQ`, `XLK`) statistically indistinguishable across regimes.
6. **Point-in-Time Consensus Estimates:** Once point-in-time analyst consensus history exceeds 8 quarters per company, `inv_sector_relative_growth_post_21s` recommends testing multi-quarter consensus surprise vs. backward SEC YoY growth.
