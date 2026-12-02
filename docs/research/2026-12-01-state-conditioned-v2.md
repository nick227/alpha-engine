# State-conditioned v2: does today's situation tell us how wide this week's range should be?

**Result.** Nothing beats v2 on the overall 80% interval score. The best scenario is the clustering one, |today's move ÷ v2 sigma|: −0.09% at 5 sessions (t −0.71). Adding the other base-rate dimensions (volatility vs own history, distance from the 126-session high) makes ranges **worse**: +0.34%, t +2.07 at 5 sessions.

The clustering model does what the base rates predicted, though. **After a move of 2.5σ or more, v2's 5-session range held only 70.7% of the time, and the clustered range holds 81.7%.** After 1–2.5σ moves it goes from 73.8% to 77.1%. On ordinary days (under 1σ) it slightly narrows the range (76.7% → 75.5%). The overall score barely moves because big-move days are 2% of stock-days. So this is a *conditional-coverage* improvement (ranges equally honest after big moves and on quiet days) bought at no measurable cost in accuracy.

## Setup
- **Data and folds:** `pit_v4` (hash `02c70098…`), the same 3 walk-forward folds and 187 test dates as experiments #0–#2. The holdout was not opened.
- **Method:** `ridge` range method, which scales v2 by exp(ridge on log(|move| ÷ v2 scale)). Calibration is static.
- **Pre-declared scenarios:** family `state_v2`, 6 trials, from the 41 base-rate candidate cells (`docs/research/2026-12-01-base-rates.md`).

| Scenario | Inputs | 5 sessions vs v2 | 21 sessions vs v2 |
|---|---|---|---|
| `state_cluster` | abs(r1 / sigma_v2) | −0.00020 (−0.09%), t −0.71 | −0.00001, t −1.39 |
| `state_menu` | + zscore(sigma_v2, 252), dist_high126 | +0.00075 (+0.34%), t +2.07 | +0.00320 (+0.70%), t +1.22 |
| `state_cluster5` | + abs(r5 / (sigma_v2·√5)) | −0.00016 (−0.07%), t −0.19 | +0.00066, t +0.13 |

## Coverage by today's move (5 sessions, state_cluster vs v2)

| Today's move | Stock-days | v2 coverage | Clustered coverage | v2 score | Clustered score |
|---|---|---|---|---|---|
| ≥ 2.5σ | 4,052 | 70.7% | 81.7% | 0.2593 | 0.2567 |
| 1–2.5σ | 42,776 | 73.8% | 77.1% | 0.2263 | 0.2241 |
| < 1σ | 140,170 | 76.7% | 75.5% | 0.2152 | 0.2157 |

## What it means
- **The gate isn't passed.** v2 stays as served.
- **The effect is real, and it's the one users notice.** A stock that just jumped or fell sharply is exactly when someone opens its page, and that's when v2's range is least reliable (71%). A follow-up worth one pre-declared test: judge the clustering scale on **coverage within move buckets** (conditional calibration) as a stated secondary criterion, with the overall interval score not allowed to get worse. That would need agreement before running, since it changes the success criterion.
- **The menu dimensions hurt.** Volatility relative to its own history and distance from the high add noise to the scale. That's consistent with experiment #2: more inputs on 2 years of data overfit.

## Reproduce
```
python -m app.research.lab run state_cluster_range5 state_cluster_range21 state_menu_range5 state_menu_range21 \
  state_cluster5_range5 state_cluster5_range21 --full --dataset pit_v4
```
