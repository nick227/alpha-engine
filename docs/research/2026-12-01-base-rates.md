# Historical base rates: what followed situations like today's

**Result.** 404 cells (2 views × 3 horizons), 80 with at least 30 independent episodes. **None** shows a reliable difference in the average outcome; the label needs the CI to exclude 0 on the same side in both halves of the pre-holdout dates. Spread is different. 65 cells show a reliable difference in the raw spread of outcomes, and **41 keep one once outcomes are measured in each stock's own expected range** (÷ sigma_v2·√h). The rest of the raw difference was composition: those cells simply hold more volatile stocks. Table as of 2026-05-27 (holdout from 2026-05-28 excluded), dataset pit_v4 (02c70098414e).

## Candidates for a later state-conditioned v2 experiment (no v2 change now)

The standardized spread ratio is the cell's standardized p90−p10 ÷ the all-days standardized p90−p10. Above 1 means stocks in that state moved more than their own v2 sigma implies. The CI is a date-block bootstrap (blocks of h sessions).

| View | Cell | h | Episodes | Raw spread ratio | Standardized ratio [95% CI] |
|---|---|---|---|---|---|
| full | `move1=<=-2.5|volst=low|dhigh=<0.80|mkt=15-25` | 1 | 30 | 2.11 | **2.02** [1.32, 2.43] |
| move1 | `move1=<=-2.5` | 1 | 287 | 1.58 | **1.64** [1.31, 1.99] |
| full | `move1=<=-2.5|volst=high|dhigh=<0.80|mkt=15-25` | 1 | 76 | 1.80 | **1.64** [1.31, 1.91] |
| move1 | `move1=>=2.5` | 1 | 290 | 1.68 | **1.40** [1.16, 1.48] |
| full | `move1=<=-2.5|volst=high|dhigh=0.80-0.95|mkt=15-25` | 1 | 50 | 1.27 | **1.38** [1.10, 1.77] |
| full | `move1=<=-2.5|volst=normal|dhigh=<0.80|mkt=15-25` | 1 | 105 | 1.49 | **1.36** [1.20, 1.55] |
| full | `move1=>=2.5|volst=high|dhigh=>=0.95|mkt=15-25` | 1 | 82 | 1.76 | **1.34** [1.04, 1.62] |
| full | `move1=<=-2.5|volst=low|dhigh=0.80-0.95|mkt=15-25` | 1 | 60 | 0.87 | **1.31** [1.17, 1.48] |
| full | `move1=>=2.5|volst=normal|dhigh=>=0.95|mkt=15-25` | 1 | 127 | 1.24 | **1.28** [1.12, 1.47] |
| full | `move1=<=-2.5|volst=normal|dhigh=0.80-0.95|mkt=15-25` | 1 | 120 | 1.02 | **1.26** [1.07, 1.38] |
| full | `move1=-2.5..-1|volst=normal|dhigh=<0.80|mkt=15-25` | 1 | 149 | 1.42 | **1.21** [1.09, 1.31] |
| full | `move1=-2.5..-1|volst=high|dhigh=<0.80|mkt=15-25` | 1 | 124 | 1.52 | **1.20** [1.05, 1.36] |
| full | `move1=1..2.5|volst=low|dhigh=<0.80|mkt=15-25` | 1 | 123 | 1.46 | **1.19** [1.03, 1.30] |
| full | `move1=-2.5..-1|volst=low|dhigh=<0.80|mkt=15-25` | 1 | 139 | 1.42 | **1.17** [1.03, 1.33] |
| move1 | `move1=-2.5..-1` | 1 | 307 | 1.14 | **1.16** [1.09, 1.28] |
| full | `move1=>=2.5|volst=normal|dhigh=0.80-0.95|mkt=15-25` | 1 | 103 | 1.14 | **1.16** [1.03, 1.35] |
| full | `move1=1..2.5|volst=low|dhigh=>=0.95|mkt=15-25` | 1 | 147 | 0.81 | **1.13** [1.05, 1.22] |
| full | `move1=-2.5..-1|volst=normal|dhigh=>=0.95|mkt=15-25` | 1 | 145 | 0.78 | **1.13** [1.05, 1.22] |
| full | `move1=-2.5..-1|volst=low|dhigh=>=0.95|mkt=15-25` | 1 | 142 | 0.70 | **1.13** [1.03, 1.21] |
| full | `move1=-2.5..-1|volst=low|dhigh=0.80-0.95|mkt=15-25` | 1 | 150 | 0.86 | **1.11** [1.04, 1.19] |
| full | `move1=-2.5..-1|volst=high|dhigh=0.80-0.95|mkt=15-25` | 1 | 123 | 1.24 | **1.11** [1.02, 1.21] |
| full | `move1=1..2.5|volst=normal|dhigh=<0.80|mkt=15-25` | 1 | 150 | 1.34 | **1.11** [1.01, 1.20] |
| full | `move1=1..2.5|volst=low|dhigh=0.80-0.95|mkt=15-25` | 1 | 148 | 0.86 | **1.10** [1.02, 1.20] |
| full | `move1=-2.5..-1|volst=normal|dhigh=0.80-0.95|mkt=15-25` | 1 | 152 | 0.93 | **1.10** [1.05, 1.16] |
| full | `move1=-1..1|volst=low|dhigh=0.80-0.95|mkt=15-25` | 1 | 152 | 0.84 | **1.07** [1.02, 1.13] |
| full | `move1=-1..1|volst=low|dhigh=<0.80|mkt=15-25` | 1 | 152 | 1.42 | **1.07** [1.00, 1.13] |
| move1 | `move1=-1..1` | 1 | 308 | 0.96 | **0.96** [0.92, 1.00] |
| full | `move1=<=-2.5|volst=normal|dhigh=<0.80|mkt=15-25` | 5 | 30 | 1.34 | **1.26** [1.01, 1.49] |
| move1 | `move1=<=-2.5` | 5 | 60 | 1.15 | **1.21** [1.10, 1.29] |
| full | `move1=-2.5..-1|volst=normal|dhigh=<0.80|mkt=15-25` | 5 | 33 | 1.32 | **1.16** [1.04, 1.30] |
| full | `move1=1..2.5|volst=high|dhigh=>=0.95|mkt=15-25` | 5 | 31 | 1.60 | **1.14** [1.00, 1.30] |
| full | `move1=-2.5..-1|volst=normal|dhigh=0.80-0.95|mkt=15-25` | 5 | 33 | 0.95 | **1.14** [1.06, 1.21] |
| full | `move1=-1..1|volst=low|dhigh=<0.80|mkt=15-25` | 5 | 33 | 1.45 | **1.13** [1.02, 1.24] |
| full | `move1=-2.5..-1|volst=high|dhigh=0.80-0.95|mkt=15-25` | 5 | 30 | 1.27 | **1.13** [1.01, 1.25] |
| move1 | `move1=-2.5..-1` | 5 | 61 | 1.08 | **1.13** [1.05, 1.22] |
| full | `move1=1..2.5|volst=low|dhigh=>=0.95|mkt=15-25` | 5 | 32 | 0.81 | **1.11** [1.00, 1.20] |
| full | `move1=1..2.5|volst=low|dhigh=0.80-0.95|mkt=15-25` | 5 | 33 | 0.84 | **1.09** [1.03, 1.18] |
| full | `move1=-1..1|volst=low|dhigh=0.80-0.95|mkt=15-25` | 5 | 33 | 0.85 | **1.09** [1.02, 1.16] |
| full | `move1=-2.5..-1|volst=low|dhigh=>=0.95|mkt=15-25` | 5 | 33 | 0.64 | **1.09** [1.00, 1.15] |
| full | `move1=1..2.5|volst=normal|dhigh=>=0.95|mkt=15-25` | 5 | 33 | 0.91 | **1.07** [1.00, 1.17] |
| full | `move1=-1..1|volst=normal|dhigh=0.80-0.95|mkt=15-25` | 5 | 33 | 0.90 | **1.07** [1.00, 1.14] |

**Reading.**
- **Volatility clustering is the clear pattern.** After a move of 2.5σ or more in either direction, the next session moved 1.4–1.6× the stock's usual range and the next 5 sessions about 1.2×. v2's 63/252-session sigma reacts to this too slowly. A state-conditioned v2 (for example, scale × f(move1, volst)) is the natural pre-declared test.
- **Most remaining h = 1 cells are only slightly above 1** (1.07–1.13). Some of that is mechanical: a cell's spread is compared against the pooled spread of all cells.
- **The VIX state barely varies in this panel.** All candidates are in the VIX 15–25 bucket, because the 2-year panel rarely left it, so the market dimension is untested here.
- **These are search results, not findings.** 404 cells were searched (every cell is ledgered as a trial, family `base_rates`). Treat the list as hypotheses for one pre-declared experiment, judged on interval score against v2 with the holdout still locked.

## Reproduce

```
python -m app.research.base_rates build --dataset pit_v4
```
