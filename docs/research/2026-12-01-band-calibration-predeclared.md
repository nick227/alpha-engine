# Pre-declared: band calibration of the state-conditioned range on the locked holdout

Declared 2026-12-01, before the run. Nothing below may change after the result is seen.

- **Candidate:** `state_cluster_range5`, frozen as is. Scenario hash `a51a27a23bbe9bc42c653a602f1a5a0a6f595176875e1cfa62da184a6a93d3ee` (file committed in 22934b1). Ridge on abs(r1 / sigma_v2), v2 scale, static calibration. Big-move widening only; no other base-rate dimensions.
- **Baseline:** price_range/v2 (the lab's `price_range_v2` baseline), on the same rows.
- **Data:** `pit_v4` (`02c70098…`), the **locked holdout** (2026-05-28 onward), opened **once** through the lab's holdout path. That access is recorded in the ledger. The model trains on all pre-holdout data (the lab's holdout fold, purged one horizon). Horizon: 5 sessions.
- **Bands** (fixed): today's |r1 / sigma_v2| at the forecast session: **< 1σ, 1–2.5σ, ≥ 2.5σ**.
- **Primary score:** worst band |coverage80 − 80%|. Over-coverage counts as error. **Pass requires** the candidate's worst-band gap to be smaller than v2's worst-band gap on the same holdout rows.
- **Guardrail (non-inferiority, one-sided):** per-date interval-score difference (candidate − v2), thinned to independent 5-session dates. The Newey–West mean + 1.645 × standard error must be **≤ +0.5% of v2's mean interval score**.
- **Verdict:** PASS only if the primary improves and the guardrail holds; otherwise FAIL. No tuning, rerun or re-specification afterwards. A PASS makes it a candidate for the asset-page range card, staged behind v2 until review.
- **Reported:** per-band rows, dates and coverage for both methods; the gap difference with a date-block bootstrap CI (informational, not part of the rule).
- **Script:** `research/experiments/band_calibration_holdout.py`. It refuses to run if the ledger already holds a holdout run of this scenario, or if the scenario hash differs.

## Result (single run, 2026-12-01): **PASS**

Holdout 2026-05-28 onward: 122,877 stock-weeks on 123 sessions (25 independent weeks). The ledgered holdout run id is in `~/alpha-research/warehouse/band_calibration_holdout.json`.

| Today's move | Rows | v2 coverage (gap) | Candidate coverage (gap) |
|---|---|---|---|
| < 1σ | 89,045 | 78.1% (1.9 pts) | 76.9% (3.1 pts) |
| 1–2.5σ | 30,978 | 75.8% (4.2 pts) | 78.9% (1.1 pts) |
| ≥ 2.5σ | 2,854 | 71.8% (8.2 pts) | 81.9% (1.9 pts) |
| **worst band** | | **8.2 pts** | **3.1 pts** |

- **Primary:** worst-band gap 8.2 → 3.1 points, which improves → met.
- **Guardrail:** mean interval-score difference +0.0000004 (overall 0.22197 vs 0.22219). The one-sided 95% upper bound, +0.00027, is below the limit of +0.00111 (0.5% of v2) → holds.
- **Overall coverage:** 77.5% vs v2 77.4%.
- **Uncertainty (informational, not part of the rule):** the date-block bootstrap CI of the worst-gap difference is [−8.9, +2.6] points. With 25 independent weeks and 2,854 big-move rows, the improvement is likely but not statistically certain.
- **Consistency with the walk-forward dry run** (seen folds): worst gap 9.2 → 4.4 points; guardrail held.

**Status:** candidate for the asset-page range card, **staged behind v2** until review. No production change has been made.
