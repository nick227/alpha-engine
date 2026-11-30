"""Statistically sound evaluation for cross-sectional stock forecasts (research lab).

Rules this module encodes, after the 2026-11-29 assessment found independent-sample intervals ~2.4x
too narrow and SPY baselines flattering hindsight universes:

* Inference is on the time series of per-date statistics (one value per forecast date), never on
  pooled rows: rows on the same date are correlated, and overlapping horizons repeat information.
* Dates are thinned to non-overlapping windows (every h-th forecast date) and t-statistics use
  Newey-West standard errors; intervals use a moving-block bootstrap over dates.
* Direction is judged against the cross-sectional median of the same date (base rate 50% by
  construction), so a rising market or a hindsight universe cannot pass as skill.
* Magnitude is judged by out-of-sample R^2 of demeaned returns against a zero forecast.
* Every hypothesis is registered before it is tested; p-values are adjusted (Holm and
  Benjamini-Hochberg) across all registered tests.
"""
from __future__ import annotations

import math
from dataclasses import dataclass, field
from typing import Any, Iterable

import numpy as np
import pandas as pd


# ── per-date statistics ──────────────────────────────────────────────────────

def per_date(frame: pd.DataFrame, fn, *, min_names: int = 30) -> pd.Series:
    """Apply fn(group) per date; skip dates with fewer than min_names rows."""
    out = {}
    for d, g in frame.groupby("d"):
        if len(g) >= min_names:
            v = fn(g)
            if v is not None and np.isfinite(v):
                out[d] = v
    return pd.Series(out).sort_index()


def rank_ic(g: pd.DataFrame) -> float | None:
    if g["score"].nunique() < 3:
        return None
    return float(g["score"].rank().corr(g["ret"].rank()))


def spread(g: pd.DataFrame, q: float = 0.1) -> float | None:
    lo, hi = g["score"].quantile(q), g["score"].quantile(1 - q)
    top, bot = g.loc[g["score"] >= hi, "ret"], g.loc[g["score"] <= lo, "ret"]
    if len(top) < 3 or len(bot) < 3:
        return None
    return float(top.mean() - bot.mean())


def hit_vs_median(g: pd.DataFrame) -> float | None:
    """Share of names whose predicted side of the cross-sectional median matches the realized side."""
    s = g["score"] - g["score"].median()
    r = g["ret"] - g["ret"].median()
    m = (s != 0) & (r != 0)
    if m.sum() < 10:
        return None
    return float(((s[m] > 0) == (r[m] > 0)).mean())


def oos_r2(g: pd.DataFrame) -> tuple[float, float] | None:
    """(sum of squared errors, sum of squares) for demeaned returns vs a predicted demeaned return."""
    if "pred" not in g:
        return None
    y = g["ret"] - g["ret"].mean()
    p = g["pred"] - g["pred"].mean()
    return float(((y - p) ** 2).sum()), float((y ** 2).sum())


# ── inference ─────────────────────────────────────────────────────────────────

def thin(series: pd.Series, every: int) -> pd.Series:
    return series.iloc[::max(1, every)]


def newey_west_t(x: Iterable[float], lags: int | None = None) -> tuple[float, float, int]:
    """(mean, t-stat, n) with Newey-West (Bartlett) standard error."""
    x = np.asarray(list(x), dtype=float)
    x = x[np.isfinite(x)]
    n = len(x)
    if n < 5:
        return (float(x.mean()) if n else float("nan")), float("nan"), n
    lags = int(lags if lags is not None else max(1, round(4 * (n / 100) ** (2 / 9))))
    e = x - x.mean()
    s = (e @ e) / n
    for k in range(1, min(lags, n - 1) + 1):
        w = 1 - k / (lags + 1)
        s += 2 * w * (e[k:] @ e[:-k]) / n
    se = math.sqrt(max(s, 1e-18) / n)
    return float(x.mean()), float(x.mean() / se), n


def block_bootstrap_ci(x: Iterable[float], *, block: int = 4, reps: int = 2000, alpha: float = 0.05,
                       seed: int = 0) -> tuple[float, float]:
    x = np.asarray(list(x), dtype=float)
    x = x[np.isfinite(x)]
    n = len(x)
    if n < 2:
        return float("nan"), float("nan")
    rng = np.random.default_rng(seed)
    nb = int(math.ceil(n / block))
    means = []
    for _ in range(reps):
        starts = rng.integers(0, max(1, n - block + 1), nb)
        sample = np.concatenate([x[s:s + block] for s in starts])[:n]
        means.append(sample.mean())
    return float(np.percentile(means, 100 * alpha / 2)), float(np.percentile(means, 100 * (1 - alpha / 2)))


def normal_p(t: float) -> float:
    """Two-sided p-value from a t-statistic (normal approximation; n is large after thinning)."""
    if not np.isfinite(t):
        return float("nan")
    return float(math.erfc(abs(t) / math.sqrt(2)))


# ── multiple testing ─────────────────────────────────────────────────────────

def holm(pvals: dict[str, float]) -> dict[str, float]:
    items = sorted((p, k) for k, p in pvals.items() if np.isfinite(p))
    m, out, running = len(items), {}, 0.0
    for i, (p, k) in enumerate(items):
        running = max(running, min(1.0, (m - i) * p))
        out[k] = running
    return out


def benjamini_hochberg(pvals: dict[str, float]) -> dict[str, float]:
    items = sorted((p, k) for k, p in pvals.items() if np.isfinite(p))
    m, out, running = len(items), {}, 1.0
    for i in range(m - 1, -1, -1):
        p, k = items[i]
        running = min(running, p * m / (i + 1))
        out[k] = min(1.0, running)
    return out


# ── one evaluation ───────────────────────────────────────────────────────────

@dataclass
class Evaluation:
    name: str
    horizon: int
    dates: int = 0
    names_per_date: float = 0.0
    ic: dict[str, Any] = field(default_factory=dict)
    spread: dict[str, Any] = field(default_factory=dict)
    hit_vs_median: dict[str, Any] = field(default_factory=dict)
    oos_r2: float | None = None
    p_value: float | None = None

    def as_dict(self) -> dict[str, Any]:
        return self.__dict__.copy()


def evaluate(frame: pd.DataFrame, name: str, horizon: int, *, min_names: int = 30) -> Evaluation:
    """frame columns: d (forecast date), ticker, score, ret (forward return over `horizon`), optional pred."""
    ev = Evaluation(name=name, horizon=horizon)
    ic = per_date(frame, rank_ic, min_names=min_names)
    if ic.empty:
        return ev
    ev.dates = len(ic)
    ev.names_per_date = float(frame.groupby("d").size().reindex(ic.index).mean())
    ic_thin = thin(ic, horizon)
    m, t, n = newey_west_t(ic_thin)
    ev.ic = {"mean": m, "t_nw": t, "n_nonoverlapping": n, "ci95_block": block_bootstrap_ci(ic_thin),
             "share_positive": float((ic_thin > 0).mean())}
    ev.p_value = normal_p(t)
    sp = thin(per_date(frame, spread, min_names=min_names), horizon)
    ms, ts, ns = newey_west_t(sp)
    ev.spread = {"top_minus_bottom_decile": ms, "t_nw": ts, "n": ns, "ci95_block": block_bootstrap_ci(sp)}
    hv = thin(per_date(frame, hit_vs_median, min_names=min_names), horizon)
    mh, th, nh = newey_west_t(hv - 0.5)
    ev.hit_vs_median = {"hit": 0.5 + mh, "baseline": 0.5, "t_nw": th, "n": nh,
                        "ci95_block": tuple(0.5 + x for x in block_bootstrap_ci(hv - 0.5))}
    if "pred" in frame:
        sse = sst = 0.0
        for _, g in frame[frame["d"].isin(ic_thin.index)].groupby("d"):
            r = oos_r2(g)
            if r:
                sse, sst = sse + r[0], sst + r[1]
        ev.oos_r2 = 1 - sse / sst if sst else None
    return ev
