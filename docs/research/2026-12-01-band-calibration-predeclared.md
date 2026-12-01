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
