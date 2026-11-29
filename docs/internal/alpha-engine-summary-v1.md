# Alpha Engine summary (`alpha-engine-summary/v1`)

`GET /api/console/summary` — one read-only payload for the consolidated Alpha Engine page: the
strongest **verified** headline numbers, prediction accuracy against baselines, forecast error,
strategy effectiveness, ML status and the latest research findings. It is a section of the research
console (`research-console-read-v1` envelope: `contract`, `section: "summary"`, `generated_at`) and is
cached for 10 minutes (`cached`, `computed_at`, `compute_seconds`). Code:
`app/internal_read_v1/research_console/summary.py`.

**For TradeLoom (Cursor):** add `'summary'` to `CONSOLE_SECTIONS` in
`server/src/services/alphaEngineConsole.js`; the existing proxy, admin stripping and
`useConsoleSection('summary')` then work unchanged. No admin-only fields are emitted.

## Rules the payload guarantees

0. **Visibility is separate from qualification.** `strongest_experimental[]` always lists the strongest
   available results (n ≥ 30, ranked by edge over their own baseline), validated or not, each with
   `evidence`, figures, `verified`, `validation` and a `limitations[]` list. Show it; label it
   "experimental". Validation decides only `headline` (and recommendations), never what is visible.

1. **Headline = verified only.** `headline.items` contains only (a) forward strategy evidence that passes
   the same rule as the recommendation gate — n ≥ 30, Wilson 95% lower bound above the always-up rate of
   the same windows, mean excess over SPY > 0 — or (b) a research publication whose holdout beat its
   baseline out of sample (`verdict = beat_baseline`). Otherwise `headline.status = "no_verified_result"`
   and `items = []`. Nothing is substituted; do not promote any other number into the hero.
2. **Every number carries `evidence`:** `forward` (produced before the outcome, evaluated after) or
   `historical_simulation` (backtests, replays, holdouts). Historical rows always have
   `verified: false`; they report `pass_rule_in_simulation` instead.
3. **Baselines are next to each rate** (`baseline_always_up`, `edge_vs_baseline`): the share of the same
   windows in which the asset rose (for excess-vs-SPY targets: outperformed SPY; for long-only discovery
   picks: in which SPY rose). Coin flip is 0.5.
4. **Gaps are explicit.** `unavailable[]` lists metrics that cannot be computed, with the reason.
   Data-quality problems are flagged on the rows they affect (`quality`, `quality_flags`).

## Shape

```jsonc
{
  "summary_contract": "alpha-engine-summary/v1",
  "tenants": {"forward": "default", "historical_simulation": ["default", "backfill"]},
  "headline": {"status": "verified | no_verified_result", "items": [/* see rule 1 */], "rule": "…"},
  "prediction_accuracy": {
    "by_evidence_and_horizon": [{
      "evidence": "forward", "horizon": "5d", "n": 234, "hits": 131, "hit_rate": 0.56,
      "hit_rate_ci95": [0.496, 0.622], "baseline_always_up": 0.56, "edge_vs_baseline": 0.0,
      "mean_signed_return": 0.0055, "median_signed_return": 0.004,
      "mean_excess_vs_spy": null, "excess_n": 0,
      "verified": false, "validation": "hit_rate_not_above_baseline", "sources": ["legacy"]
    }],
    "quarantined_excluded": 377, "forward_pending": 100
  },
  "baselines": {"always_up": "…", "coin_flip": 0.5, "spy": "…", "publication": "…"},
  "forecast_error": {
    "forward": null,                                  // see unavailable[]
    "historical_simulation": [{"strategy_id": "consensus-v1", "n": 154, "direction_hit_rate": 0.15,
      "mean_abs_total_return_error": 0.018, "mean_magnitude_error": 0.016, "mean_sync_rate": 0.5,
      "first": "…", "last": "…", "evidence": "historical_simulation"}]
  },
  "strategy_effectiveness": {
    "forward":     [/* strategy_forward_performance: strategy, horizon, family, n, hit_rate, hit_rate_ci95,
                      baseline_always_up, mean_signed_return, mean_excess_vs_spy, verified, validation, window */],
    "predictions": [/* evidence × strategy_id × horizon, same statistics as prediction_accuracy */],
    "discovery":   [/* strategy × horizon_sessions × evidence: same statistics with SPY as baseline, plus
                      median_excess_vs_spy, capped_returns, quality: ok|suspect, quality_flags[] */],
    "calibration": [/* strategy_trust: sample_size, realized_accuracy, brier, calibration_score,
                      evidence window; historical_simulation */]
  },
  "ml": {"model_tenant": "ml_train", "models": 163, "passed_training_gate": 158, "servable": 0,
         "without_baseline": 163, "newest": "…", "inference_active": false, "note": "…"},
  "research_publication": {"strategy": "trend_momentum_v1", "market_date": "2026-11-27",
         "verdict": "no_proven_edge", "holdout_hit_rate": 0.477, "baseline_always_up": 0.487,
         "holdout_signals": 606, "holdout_window": ["2026-05-22", "2026-11-19"],
         "evidence": "historical_simulation", "verified": false},
  "lifecycle": {"market_session": "2026-11-27", "complete": true, "stages": {/* per stage */}},
  "latest_findings": [{"kind": "lifecycle|research_publication|forward_evidence|ml|data_quality",
                       "as_of": "…", "verified": true|false|null, "evidence": "…", "finding": "plain sentence"}],
  "unavailable": [{"metric": "…", "reason": "…"}]
}
```

`validation` values: `passes`, `insufficient_sample (n < 30)`, `hit_rate_not_above_baseline`,
`excess_return_unavailable`, `no_excess_return`.

## Metric audit (2026-11-29, production copy)

| Metric | Status | Source / calculation |
|---|---|---|
| Forward hit rate, Wilson CI, always-up baseline, signed & excess return per strategy | **existed** | `strategy_forward_performance` (written by the lifecycle's evaluation; same table the recommendation gate uses) — reused as is |
| Research publication holdout accuracy vs baseline | **existed** | publication `gates_json` via the console brief's reader — reused |
| Historical forecast error (return error, magnitude error, sync) | **existed, aggregated** | `prediction_scores` averaged per strategy |
| Historical calibration (Brier, calibration, realized accuracy) | **existed** | `strategy_trust` |
| Prediction accuracy by evidence × horizon, per strategy, with CI and same-window baseline | **new aggregation** | `prediction_outcomes` ⨝ `predictions`, evidence rule from research-data; legacy rows store the raw move in `return_pct`, forward_eval rows store the signed return there and the raw move in `actual_return` — normalized |
| Discovery excess return vs SPY, SPY baseline, median returns | **new calculation** | `discovery_candidate_outcomes` + SPY closes on the same entry/exit dates |
| Data-quality flags on legacy discovery outcomes | **new calculation** | 31,823 of 172,716 returns carry the legacy close-based −15% stop-loss cap (losses understated; only ~2,000 recomputable from stored bars); mean 5-session returns of +16% indicate price contamination |
| Forward forecast error | **unavailable** | no deployed forward strategy predicts a magnitude; ML inference inactive |
| ML out-of-sample validation | **unavailable in production** | computed by the local research lab; latest result in `docs/ops/market-data.md` (not deployable) |
| Excess return for legacy prediction outcomes | **unavailable** | `residual_alpha` was never computed (0.0) |
| Consensus / recommendation performance | **unavailable** | no consensus from validated strategies yet; legacy consensus not linked to outcomes |

Excluded on purpose: legacy `strategy_performance` (mixed, unlabelled provenance; duplicate rows
per strategy; no sample-size or baseline). **Note for the brief:** `/api/console/brief.strategies`
ranks those rows by `accuracy DESC`, so its top value is the best-looking unvalidated number; for the
consolidated page prefer `summary.strategy_effectiveness`. `brief.discovery` win rates come from
`discovery_stats` without a SPY baseline; `summary.strategy_effectiveness.discovery` adds it.
