# kNN ranges (nearest past situations): sandbox screen and one stock-panel test

## Sandbox screen (`sandbox_v1`, 73 folds 2005-10 → 2023-11, 36-month holdout locked)
Family `knn_conformal`, 4 pre-declared scenarios (commit 9b71892). Each forecast's width comes from the standardized
outcomes of its K nearest training situations (inputs: |today's move|/σ, this week's move/σ√5, log(vol21/σ), distance
from the 126-session high, log VIX, log(SPY rv21/rv252); standardized Euclidean distance). Calibration is static,
from leave-self-out neighbour sets.

| Scenario | 5 sessions vs v2 | 21 sessions vs v2 |
|---|---|---|
| K = 50 | −1.68%, t −1.93 | +0.77%, t +0.74 |
| **K = 200** | **−3.17%, t −3.64** (coverage 79.4%) | −1.29%, t −1.03 |

**K = 200 at 5 sessions passes the sandbox screen.** The gain matches the two-part market range on the same sandbox
(−3.12%), so kNN is most likely finding the same market-state effect (VIX), not something new.

## Pre-declared stock-panel test (declared before running)
- **Scenario:** `knn_k200_range5`, exactly as screened (hash `5e1affe859a595170bde91cef75cf15ff11615cece026cbd520d477e50837619`).
- **Data:** `pit_v4` walk-forward folds (3 folds, 187 test dates). The stock-panel holdout was already used once (band test) and isn't reused.
- **Gate:** the lab's standard rule, better than v2 on the 80% interval score with t ≤ −2 (Newey–West, independent dates).
- **One run.** No re-specification afterwards.

## Stock-panel result (single run): **FAIL**
`knn_k200_range5` on pit_v4: interval score 0.22358 vs v2 0.21875, **+2.21% worse, t +2.16**; coverage 73.5% vs 76.0%.

The sandbox gain doesn't transfer to single stocks, the same pattern as experiment #2's market-state range. On
market-driven assets (ETFs, FX, commodities) the nearest past situations carry the market's state. For single stocks,
stock-specific risk dominates, and borrowing other stocks' outcomes adds noise. The screen did its job: the method
passed on cheap long history and failed the one stock-panel test, with no tuning in between. Closed for stocks; it
stays a candidate for ETF/index ranges alongside the two-part range (shadow run in production, PR #62).
