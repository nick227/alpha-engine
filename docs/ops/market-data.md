# Research market data (Railway)

`app.jobs.market_data` keeps research inputs current on Railway. It is separate from
`app.jobs.live_bars`, whose 10-symbol live universe feeds signed research publications and
bar-sync fingerprints and stays unchanged.

| Tier | Symbols | Window | Purpose |
|---|---|---|---|
| `macro` | concrete price inputs of `config/factors.yaml` + VIX/VIX3M, index and sector ETFs (25) | 1,100 d | ML factors, regime gates |
| `active` | target stocks ∪ consumer 150 ∪ admitted candidates (~140) | 400 d | technical predictions, consumer pages |
| `broad` | stored tickers with bars since 2026-03-01, median 20-session close ≥ $10 and ADV ≥ $5M (~2,300, cap 3,000) | 400 d | discovery cross-section |

FRED: every series referenced by `config/factors.yaml` plus `VIXCLS`, from the keyless CSV
endpoint, stored in `macro_series`. The last 120 days are re-read on every run (FRED revises).

Behaviour: shared single-writer lock with the live and pipeline jobs; commits per 100-symbol
request; incremental fetch (last bar − 10 days) with a full-window reconcile every 7 days for
split/dividend re-adjustments; never deletes rows. Before writing, each tier's projected new
bars × measured bytes/bar (SQLite `dbstat`) must fit above
`max(ALPHA_PIPELINE_MIN_FREE_MB, 1024) + 256 MB` free; otherwise the tier is skipped and recorded.

Measured (2026-11-29, local run against real providers): all three tiers + FRED in ~3.5 min,
240 MB peak RSS; 2,241/2,288 broad tickers fetched (47 delisted/renamed). Railway price_bars
measure 81 bytes/bar: the April→November gap for the broad tier is ≈ 30 MB; steady state ≈ 100 MB/year.

Freshness (`GET /api/research-data/freshness`, `app.market_data.freshness.require_fresh`):
symbols are stale when more than 2 *stored SPY/QQQ sessions* behind the market reference
(holidays never count); the reference must be within 4 business days of today; 24/7 symbols use
calendar days; FRED uses per-frequency limits. Required coverage: macro 100%, active 95%, broad 90%.

Run once: `python -m app.jobs.market_data --once [--tiers macro] [--no-fred]`.
Daily: `ALPHA_MARKET_DATA_ENABLED=true` (after `ALPHA_MARKET_DATA_UTC_HOUR`, default 22). Status:
`<data dir>/market-data-status.json`, also under `GET /api/research-data/processes`.

## Autonomous discovery (`app.discovery.autonomous`)

Runs the seven discovery strategies once the macro and broad tiers are fresh (otherwise
`state=blocked, reason=stale_inputs`, nothing written). With T the latest stored session, the
decision date (`as_of_date`) is the next weekday; features come from bars through T only, built
point-in-time from `price_bars` (never the legacy `feature_snapshot` table, which stopped in April);
symbols whose last bar is not T or that have duplicate rows for one session are excluded and
counted. Configurations are the strategies' defaults: no adaptive selection, no mutation, no
global state. Output: `discovery_candidates` (metadata `source=autonomous_discovery/v1`, run id,
feature session, every input feature), `feature_snapshot` rows for T, a `discovery_jobs` ledger
row, `<data dir>/discovery-status.json`. It does not write `candidate_queue` (admission changes
the active universe) or predictions.

Outcomes (`discovery_candidate_outcomes`, horizons 1/5/20 sessions): entry is the first stored
session close on/after the decision date, exit the h-th session after it; raw close-to-close
returns. Unlike the legacy `outcomes` command there is no −15% stop-loss overlay and no fallback
to `feature_snapshot` prices. Incomplete horizons are completed on later runs. Rows from earlier
pipelines are left untouched.

Dry run on a fresh copy (2026-11-27 session, 2,317 symbols, 7 s, 690 MB RSS): 2,176 scored
(72 not current, 69 duplicate sessions); realness_repricer 5, narrative_lag 27,
silent_compounder 50, balance_sheet_survivor 50, ownership_vacuum 0 (it targets < $10M ADV but
the shared quality gate requires ≥ $5M, so its raw scores stay below the 0.20 minimum),
sniper_coil 0 (VIX 23.81 < VIX3M 23.82: no fear regime), volatility_breakout 0 (its MA/ATR
inputs are now computed; no symbol passed its expansion + trend + volume gates that day).

## Autonomous technical predictions (`app.engine.daily_predictions`)

Runs the registered strategy rows (default or backfill tenant; ids and configs unchanged) whose
inputs have a faithful daily-bar equivalent, over the active tier, after the macro and active
tiers pass freshness. Inputs: the shared 1d `build_price_context_for_event_with_resolution` over
stored bars through the latest session T, plus Wilder ADX(14) so `decide_strategy_gate` sees a
real trend strength (without it every trend gate saw `UNKNOWN` and allowed everything). All
`future_*` keys are dropped before a strategy sees the context.

| Runs daily | Skipped, and why |
|---|---|
| RSI(14) reversion 1d/7d/30d, Bollinger z(20) reversion 1d/7d/30d, 20-session range breakout, vol-crush reversion, 7-day relative strength vs SPY | VWAP reclaim (intraday VWAP), baseline momentum and vol-expansion (intraday short trend / continuation slope), text MRA (news + intraday reaction), earnings drift (no earnings feed), ML factor (MR 6), 15m-horizon rows |

Output: `predictions` with `mode='forward'`, `timestamp` = publication time, `entry_price` = T
close (reference), `feature_snapshot_json` = source, feature session, horizon in sessions
(1d/7d/30d → 1/5/21), entry rule `first_session_close_after_publication`, the inputs used and the
gate decision. One row per (strategy, ticker, T) via the unique idempotency index (the run
refuses to write without it); a `prediction_runs` row per run; `<data dir>/predictions-status.json`.
`predicted_return` stays 0.0 and no forecast series is written: none of these strategies estimates
a magnitude.

Dry run (2026-11-27 session, 140 active tickers, 7 s, 330 MB RSS): 100 predictions —
relative strength 91, Bollinger 2 per horizon, RSI 1 per horizon, breakout 0, vol-crush 0;
mean-reversion rows were gated for 65 tickers in strong trends (ADX ≥ 25).

## Forward evaluation and consensus (`app.engine.forward_evaluation`)

Outcomes for `daily_technical/v1` predictions: entry is the first stored session strictly after
the publication date (publication is after the close, so the entry price never predates the
prediction), exit the h-th session after entry. `prediction_outcomes` rows carry the
direction-signed return (`return_pct`), the raw move (`actual_return`), excess over SPY across the
same entry/exit dates (`residual_alpha`), directional run-up/drawdown and `idempotency_key =
forward_eval/v1:<prediction id>`. A window with a one-day move beyond ±40% is quarantined
(`suspect_price_discontinuity`) and never scored. Legacy outcome rows are not touched.

`strategy_forward_performance` (per strategy × horizon; discovery strategies as
`discovery:<type>` × `<h>s`, long-only, from autonomous candidates): n, hit rate with Wilson 95%
interval, the naive "always up" hit rate over the same windows, mean signed and excess return.
**Validated edge** = n ≥ 30 and Wilson lower bound > baseline and mean excess > 0.

Consensus (`consensus_signals`, `daily_consensus/v1:<ticker>:<horizon>:<session>`) and 7d rankings
(`ranking_snapshots`) for the latest feature session use validated strategies only, weighted by
(Wilson lower bound − baseline). Until a strategy validates, nothing is written. House
recommendations are rebuilt on read from rankings/consensus and stay behind
`recommendation_quality`, which also requires a successful legacy `prediction_jobs` run_queue;
this module does not satisfy or bypass that gate.

## ML training / inference separation

| | Training (local research warehouse) | Inference (Railway) |
|---|---|---|
| Models | written to `ml_models`, tenant `ml_train` | read from `ml_models`, tenant `ml_train` (`ML_MODEL_TENANT`), read-only |
| Feature prices | `price_bars` tenant `ml_train` (31.9 M rows, local only) | `price_bars` tenant `default` (`ML_FEATURE_TENANT`), kept current by `market_data` |
| FRED | parquet dumps (`data/raw_dumps/fred`) | `macro_series` (`fred_source=auto` uses a dump when present) |
| FeatureBuilder | `strict=False` (unchanged) | `strict=True`: read-only `mode=ro`, must exist; one bar per session; a value is *missing* when its bar is > 5 days or its FRED observation is older than the cadence limit before the effective date |

`MLPredictor` now takes its database from `ALPHA_DB_PATH` (the old cwd-relative default would have
made SQLite create an empty `/app/data/alpha.db` on Railway) and its factor config from the repo.
The 30-day model age gate and the strategy's coverage floor are unchanged. The daily prediction
runner includes `ml_factor` rows only when a passed-gate model inside the row's age limit exists,
and otherwise reports `no passed-gate <h> model within <n> days`.

`GET /api/research-data/ml-readiness` / `python -m app.ml.inference_readiness`: newest passed-gate
model per horizon, age vs gate, and model-feature coverage per ticker with the strict builder.
Measured 2026-11-29 on refreshed data (live universe): **7d** — 19/19 model features for 10/10
tickers (was 0 while features read the removed `ml_train` bars), blocked only by expiry (230 days
vs 30); **1d** — 14/19 (five `opt_*` option features have no feed on Railway), and expired.

## ML retraining and validation (`app.ml.research_lab`, local only)

The lab runs against a dedicated local warehouse (`~/alpha-research/warehouse/ml.db`); it refuses
`ALPHA_DB_PATH` and any `/data/...` path. Steps:

1. `prepare` — re-downloads full daily history (2016→today) for the training universe
   (`config/ml_research.yaml`, the 35 large caps behind the retained models) and every factor
   input symbol in one pass (one split/dividend adjustment basis), plus FRED into `macro_series`.
2. `train` — learning rows for trading sessions only, built with the strict production
   FeatureBuilder (training features = serving features); walk-forward 180/30/30-day folds, each
   trained with a purge (no training label overlaps validation) and benchmarked on its own
   following window after an embargo of one horizon, scored with exactly `MLPredictor`'s
   preprocessing. Every fold's model is benchmarked, gate passed or not (no selection).
3. `validate` — the newest model is deployable only if: it passed its training gate; the last
   12 folds give ≥ 300 out-of-sample rows; the pooled hit-rate Wilson 95% lower bound beats both
   50% and the always-up rate of the same windows; mean fold IC > 0 with ≥ 60% of folds positive;
   all features are computable in production; and it is inside the 30-day expiry.
4. `export` — writes a bundle (model row + validation report + SHA-256) only when deployable.
5. `import-bundle` (production, needs approval) — re-verifies digest, every check, the training
   gate, tenant, expiry and feature families itself; inserts one new `ml_models` row; never edits
   or deletes existing models; `--dry-run` reports `would_import`.

Training-code fixes behind flags used by the lab (legacy callers unchanged): `build_dataset`
`sessions_only` (calendar-day rows repeated Friday's features over weekends) and `strict_features`;
`train_model(purge_days=…)`. Known legacy defect the lab avoids: walk-forward rows first created as
a fold's `test` split were excluded from every later fold's training (`split = 'train'` filter).
The retained production models report `baseline_accuracy = 0.0`: they predate the current gate.

ML forward predictions are evaluated on their training target (`target: excess_vs_spy`): a hit
means the direction of the return in excess of SPY, and the baseline is always-up on excess.

## Autonomous research lifecycle (`app.jobs.research_lifecycle`)

`market_data → discovery → predictions → evaluation`, one cycle per market session, from
Railway-reachable sources only (Yahoo Finance, FRED CSV, the volume database).

| Concern | Behaviour |
|---|---|
| Order | a stage runs only after every earlier stage succeeded for the same session; the first non-success stops the cycle |
| Keys | `market_data` once per UTC day (it determines the session); the rest per market session, so weekends do not repeat a finished session |
| History | append-only `research_runs` (stage, session, attempt, state, reason, timing, free/db MB, summary); also in the research-data catalog |
| Recovery | stages are idempotent; failed/blocked stages retry on the next 10-minute tick, up to 3 counted attempts per session (lock waits don't count); `running` rows older than 2 h are marked `failed: interrupted` |
| Storage | before each writing stage, free space must be ≥ `max(ALPHA_PIPELINE_MIN_FREE_MB, 1024) + 256` MB, else `blocked: storage` and nothing is written |
| Completion | `GET /api/research-data/lifecycle`, `python -m app.jobs.research_lifecycle --verify` (exit 0 only when the latest session is complete) |

The live universe is written only by `app.jobs.live_bars` (it backs signed publications);
`market_data` skips those symbols but still checks their freshness.

### Verified end to end without localhost (2026-11-29)

Against a byte-verified snapshot of the Railway database (online backup, SHA-256
`fa31e522…`), with real providers and Railway's `ALPHA_PIPELINE_MIN_FREE_MB=3072`:
one cycle, all four stages succeeded for session 2026-11-27 in 196 s at 764 MB peak RSS;
a second tick ran nothing. Writes: +545,546 `price_bars` (400-day windows also filled pre-April
holes), 20,526 `macro_series`, 132 forward discovery candidates, 2,176 `feature_snapshot` rows,
100 forward predictions, 1 prediction run; database 788 → 877 MB. Byte-identical before and after:
`research_publications`, `ml_models`, `prediction_outcomes`, `strategies`, `house_recommendations`,
`consensus_signals`, `ranking_snapshots`. Outcomes start once the first entry session (11-30)
closes; consensus/rankings stay empty until a strategy validates; recommendations stay suppressed.

### Enabling on Railway (requires approval; nothing here is deployed)

1. Deploy the branch to `alpha-engine` (code only; no schema migration — tables are created on first write).
2. Dry runs over `railway ssh`: `python -m app.discovery.autonomous --once --dry-run`,
   `python -m app.engine.daily_predictions --once --dry-run`.
3. `railway variables --service alpha-engine --set ALPHA_RESEARCH_LIFECYCLE_ENABLED=true`, then an
   explicit `railway redeploy` (variable changes alone do not restart the process).
4. Keep `ALPHA_PIPELINE_ENABLED=false` — the legacy pipeline is not part of this lifecycle.
5. After the next 22:00 UTC cycle: `--verify` exits 0; `/api/research-data/lifecycle` shows the
   session complete; `/api/research-data/freshness` ok.

## Recommendation qualification (`recommendation_quality`)

Research publication and recommendation qualification are separate. Every prediction, discovery
candidate and outcome is published and inspectable (research-data, research console, Tasks API)
with its `evidence_kind`, whether or not its strategy qualifies. Only qualification gates
recommendations:

- **Lifecycle completion replaces the legacy `prediction_jobs` run_queue record.** Reasons:
  `LIFECYCLE_UNAVAILABLE` (no `research_runs`), `LIFECYCLE_INCOMPLETE` (the latest session with a
  successful evaluation does not have all four stages succeeded), `LIFECYCLE_BEHIND_MARKET` (a newer
  market session exists), `LIFECYCLE_RUN_MISMATCH` (the scored prediction run is not the one the
  lifecycle's predictions stage produced), `LIFECYCLE_STALE` (evaluation finished > 72 h ago).
- **Statistical validation is explicit per symbol:** consensus and ranking rows qualify only when
  written by `daily_consensus/v1` — i.e. from strategies with validated forward edge (n ≥ 30, Wilson
  95% lower bound above the always-up baseline, positive excess return). Otherwise
  `SYMBOL_CONSENSUS_NOT_VALIDATED` / `SYMBOL_RANKING_NOT_VALIDATED`.
- Unchanged: universe and price-coverage checks, fresh and HEALTHY latest 1d prediction run, per-symbol
  fresh price/prediction/ranking/consensus, run match, reference quote. Passing implies no probability
  and approves no execution; nothing here touches trading or broker paths.

### Retraining result (2026-11-29, 7d horizon) — not deployed

Warehouse refreshed through 2026-11-27; 81,165 session-only learning rows (35 symbols,
2018-01 → 2026-11); 102 purged walk-forward folds, each benchmarked out of sample after an embargo.

| | OOS rows | Hit rate | Always-up (same windows) | Mean IC | IC > 0 |
|---|---|---|---|---|---|
| Last 12 folds (deployment window) | 6,895 | 52.1% (Wilson low 50.9%) | 51.6% | 0.020 | 67% |
| All 102 folds | 58,625 | 50.5% | 51.4% | 0.031 | 69% |
| The 21 folds that passed the training gate | — | 49.8% | — | 0.036 | — |

The newest model (`b20a0b70…`, trained 2026-05-24 → 2026-11-19) passed its own training gate but
fails `oos_hit_rate_ci_above_always_up`; `export` refuses it and nothing was imported. ML inference
stays inactive in production (the daily runner skips `ml-factor-v1`: no passed-gate model within 30
days). The training gate alone does not predict out-of-sample skill (gate-passing folds scored below
50%), which is why deployment depends on the walk-forward evidence.
