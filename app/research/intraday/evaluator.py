"""One evaluator for intraday trade rules: costs, a matched random-entry benchmark, session-block bootstrap
intervals, multiple-testing correction and a fixed verdict rule.

Costs: results come from app.daytrade.setups, which subtracts FRICTION_PER_SHARE (round trip) from every trade
and fills gap-throughs at the bar's open. The benchmark uses the same exit engine and the same friction.

Benchmark (matched random entry): for each triggered trade, enter at the open of a uniformly random minute inside
the same setup's window on the same stock and session, with the same planned risk in dollars, the same 2R goal and
the same close-out. The question it answers: does the trigger rule beat entering at an arbitrary time in the
window with identical risk and exits?

Inference: trades on the same session are correlated (one market), so intervals resample whole sessions
(cluster bootstrap). p-values are two-sided bootstrap p-values for the mean paired difference, adjusted with Holm
across the study's family.

Verdict (fixed before any run):
  insufficient_sample  n < 30 or fewer than 15 independent sessions;
  supported            Holm-adjusted p < 0.05 for (rule − benchmark) > 0 AND the 95% interval of the rule's own
                       mean R (after costs) lies above zero;
  not_supported        otherwise.
A backtest verdict is never "validated": validation needs a forward record (docs/contracts/OUTPUTS.md §5).
"""
from __future__ import annotations

import hashlib
import math
from collections import defaultdict
from datetime import datetime

import numpy as np

from app.daytrade import evaluate as daytrade_eval
from app.daytrade import setups as S
from app.research.evaluation import holm

MIN_N = 30
MIN_SESSIONS = 15
ALPHA = 0.05
RESOLVED = ("goal", "stopped", "closed_out")


def _seed(*parts: object) -> int:
    return int(hashlib.sha256("|".join(map(str, parts)).encode()).hexdigest()[:12], 16)


def _ts(b: dict) -> datetime:
    return datetime.fromisoformat(str(b["ts"]).replace("Z", "+00:00"))


def random_entry_r(rth: list[dict], clock: S.SessionClock, setup: str, risk: float, *, draws: int, seed: int) -> float | None:
    """Mean R of `draws` random entries in the setup's window with the given planned risk; None if no minute fits."""
    w0, w1 = clock.window(setup)
    idx = [i for i, b in enumerate(rth) if w0 <= _ts(b) < w1 and _ts(b) < clock.close_out]
    if not idx or risk <= 0:
        return None
    rng = np.random.default_rng(seed)
    rs = []
    for i in rng.choice(idx, size=draws, replace=True):
        entry = float(rth[i]["open"])
        o = S.Outcome(setup="random_entry", result="", entry=entry, stop=round(entry - risk, 2),
                      goal=round(entry + S.REWARD_R * risk, 2), triggered_at=_ts(rth[i]))
        S._manage(o, rth, clock, int(i), fill=entry)
        rs.append(o.r)
    return float(np.mean(rs))


def cluster_bootstrap(values: list[float], sessions: list[str], *, reps: int, seed: int) -> np.ndarray:
    """Bootstrap distribution of the per-trade mean, resampling whole sessions with replacement."""
    by: dict[str, list[float]] = defaultdict(list)
    for v, s in zip(values, sessions):
        by[s].append(v)
    keys = sorted(by)
    sums = np.array([sum(by[k]) for k in keys])
    counts = np.array([len(by[k]) for k in keys])
    rng = np.random.default_rng(seed)
    pick = rng.integers(0, len(keys), size=(reps, len(keys)))
    return sums[pick].sum(axis=1) / counts[pick].sum(axis=1)


def _ci(dist: np.ndarray) -> list[float]:
    return [round(float(np.quantile(dist, ALPHA / 2)), 4), round(float(np.quantile(dist, 1 - ALPHA / 2)), 4)]


def _p_two_sided(dist: np.ndarray) -> float:
    """Bootstrap p-value for mean = 0: the share of draws on the far side of zero, doubled, as (k + 1) / (n + 1) so
    it is never reported as exactly 0 (its resolution is limited by the number of draws)."""
    n = len(dist)
    lo = (int(np.sum(dist <= 0)) + 1) / (n + 1)
    hi = (int(np.sum(dist >= 0)) + 1) / (n + 1)
    return min(1.0, 2 * min(lo, hi))


def summarize(trades: list[dict], *, benchmark: dict[tuple, float] | None, reps: int, seed: int) -> dict:
    """Summary of resolved trades for one rule. `benchmark` maps (ticker, session, setup) -> random-entry mean R."""
    use = [t for t in trades if t["result"] in RESOLVED]
    base = daytrade_eval.evidence(trades)  # n, hit rate, Wilson bound, worst streak, as the product reports them
    out = {**base, "evidence_kind": "backtest", "validated": False}
    if not use:
        return out | {"avg_r_ci95": None, "benchmark": None}
    r = [t["r"] for t in use]
    sess = [t["session"] for t in use]
    out["avg_r_ci95"] = _ci(cluster_bootstrap(r, sess, reps=reps, seed=seed))
    if benchmark is not None:
        pairs = [(t["r"], benchmark.get((t["ticker"], t["session"], t["setup"])), t["session"]) for t in use]
        pairs = [p for p in pairs if p[1] is not None]
        if pairs:
            diff = [a - b for a, b, _ in pairs]
            dist = cluster_bootstrap(diff, [s for *_, s in pairs], reps=reps, seed=seed + 1)
            out["benchmark"] = {
                "kind": "matched_random_entry", "matched": len(pairs),
                "avg_r": round(float(np.mean([b for _, b, _ in pairs])), 4),
                "avg_difference": round(float(np.mean(diff)), 4),
                "difference_ci95": _ci(dist), "p_two_sided": round(_p_two_sided(dist), 4),
            }
        else:
            out["benchmark"] = None
    return out


def verdicts(summaries: dict[str, dict]) -> dict[str, dict]:
    """Holm across the family, then the fixed verdict rule. Mutates and returns summaries."""
    pvals = {k: s["benchmark"]["p_two_sided"] for k, s in summaries.items() if s.get("benchmark")}
    adj = holm(pvals)
    for k, s in summaries.items():
        n, sessions = s.get("n", 0), s.get("independent_sessions", 0)
        b = s.get("benchmark")
        s["p_holm"] = round(adj[k], 4) if k in adj else None
        if n < MIN_N or sessions < MIN_SESSIONS:
            s["verdict"] = "insufficient_sample"
        elif b and s["p_holm"] is not None and s["p_holm"] < ALPHA and b["avg_difference"] > 0 \
                and s["avg_r_ci95"] and s["avg_r_ci95"][0] > 0:
            s["verdict"] = "supported"
        else:
            s["verdict"] = "not_supported"
    return summaries


def minimum_detectable_effect(summary: dict) -> float | None:
    """Smallest mean difference (R) detectable at 5% two-sided with 80% power, from the observed interval width."""
    b = summary.get("benchmark")
    if not b:
        return None
    lo, hi = b["difference_ci95"]
    se = (hi - lo) / (2 * 1.96)
    return round(2.8 * se, 4) if math.isfinite(se) else None
