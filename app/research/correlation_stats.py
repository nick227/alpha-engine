"""Correlation estimators with serial-dependence-aware uncertainty. Domain-independent."""
from __future__ import annotations

from typing import Any

import numpy as np
import pandas as pd
from scipy.stats import rankdata

from app.research import evaluation as EV


def pair_lag(left: pd.Series, right: pd.Series, lag: int) -> pd.DataFrame:
    """lag > 0: left leads right by `lag` aligned periods. corr(left[t-lag], right[t]).

    Lags are calendar-period lags on the aligned frequency index. Missing periods stay
    missing; the series is not compressed, so a gap does not shorten the lag.
    """
    idx = left.index.union(right.index).sort_values()
    left_a, right_a = left.reindex(idx), right.reindex(idx)
    if lag >= 0:
        paired = pd.DataFrame({"left": left_a.shift(lag), "right": right_a})
    else:
        paired = pd.DataFrame({"left": left_a, "right": right_a.shift(-lag)})
    return paired.dropna()


def _corr(x: np.ndarray, y: np.ndarray, method: str) -> float:
    if method == "spearman":
        return float(pd.Series(x).rank().corr(pd.Series(y).rank()))
    if np.std(x) == 0 or np.std(y) == 0:
        return float("nan")
    return float(np.corrcoef(x, y)[0, 1])


def estimate(left: pd.Series, right: pd.Series, *, method: str, lag: int, min_n: int,
             block: int, seed: int = 0) -> dict[str, Any]:
    paired = pair_lag(left, right, lag)
    n = int(len(paired))
    empty = {"n": n, "lag": lag, "method": method, "r": None, "ci95": [None, None],
             "p": None, "direction": None, "insufficient": n < min_n}
    if n < min_n:
        return empty
    x, y = paired["left"].to_numpy(float), paired["right"].to_numpy(float)
    r = _corr(x, y, method)
    lo, hi, p = _block_corr(x, y, method=method, block=block, seed=seed)
    direction = None if not np.isfinite(r) else ("inverse" if r < 0 else "direct")
    return {"n": n, "lag": lag, "method": method, "r": r, "ci95": [lo, hi], "p": p,
            "direction": direction, "insufficient": False}


def rolling_stability(left: pd.Series, right: pd.Series, *, method: str, window: int,
                      lag: int) -> dict[str, Any]:
    paired = pair_lag(left, right, lag)
    if len(paired) < window:
        return {"n_windows": 0, "median": None, "sign_share": None}
    x, y = paired["left"].to_numpy(float), paired["right"].to_numpy(float)
    xw = np.lib.stride_tricks.sliding_window_view(x, window)
    yw = np.lib.stride_tricks.sliding_window_view(y, window)
    arr = _corr_rows(xw, yw, method)
    arr = arr[np.isfinite(arr)]
    if arr.size == 0:
        return {"n_windows": 0, "median": None, "sign_share": None}
    full = _corr(x, y, method)
    sign_share = float(np.mean(np.sign(arr) == np.sign(full))) if np.isfinite(full) and full != 0 else None
    return {"n_windows": int(arr.size), "median": float(np.median(arr)), "sign_share": sign_share}


def trend_diagnostic(level_left: pd.Series, level_right: pd.Series, change_r: float | None,
                     *, min_n: int) -> dict[str, Any]:
    paired = pd.DataFrame({"left": level_left, "right": level_right}).dropna()
    if len(paired) < min_n:
        return {"level_r": None, "change_r": change_r, "shared_trend": False}
    level_r = _corr(paired["left"].to_numpy(float), paired["right"].to_numpy(float), "pearson")
    shared = bool(np.isfinite(level_r) and abs(level_r) >= 0.5
                  and (change_r is None or abs(change_r) < 0.5 * abs(level_r)))
    return {"level_r": level_r, "change_r": change_r, "shared_trend": shared}


def verdict(row: dict[str, Any], rules: dict[str, Any], expected: str) -> str:
    if row.get("insufficient") or row.get("r") is None or row.get("p_adj") is None:
        return "insufficient_sample"
    r, p, ci = row["r"], row["p_adj"], row["ci95"]
    if abs(r) < float(rules.get("min_abs_r", 0.0)):
        return "not_supported"
    if expected == "positive" and r <= 0:
        return "not_supported"
    if expected == "negative" and r >= 0:
        return "not_supported"
    ci_ok = ci[0] is not None and (ci[0] > 0 or ci[1] < 0)
    if rules.get("require_ci_excludes_zero") and not ci_ok:
        return "not_supported"
    if p >= float(rules["alpha"]):
        return "not_supported"
    stab = row.get("rolling") or {}
    if rules.get("require_rolling_sign") and (stab.get("sign_share") or 0) < float(rules.get("min_sign_share", 0.6)):
        return "not_supported"
    return "supported"


def _corr_rows(X: np.ndarray, Y: np.ndarray, method: str) -> np.ndarray:
    """Row-wise `_corr` for 2-D arrays: Spearman ranks each row (average ties); zero variance gives NaN."""
    if method == "spearman":
        X, Y = rankdata(X, axis=1), rankdata(Y, axis=1)
    Xc = X - X.mean(axis=1, keepdims=True)
    Yc = Y - Y.mean(axis=1, keepdims=True)
    sxx, syy = (Xc * Xc).sum(axis=1), (Yc * Yc).sum(axis=1)
    out = np.full(X.shape[0], np.nan)
    ok = (sxx > 0) & (syy > 0)
    if method != "spearman":
        ok &= (X.std(axis=1) > 0) & (Y.std(axis=1) > 0)
    out[ok] = (Xc[ok] * Yc[ok]).sum(axis=1) / np.sqrt(sxx[ok] * syy[ok])
    return out


def _block_corr(x: np.ndarray, y: np.ndarray, *, method: str, block: int, seed: int,
                reps: int = 400) -> tuple[float, float, float]:
    n = len(x)
    block = max(2, min(block, n))
    rng = np.random.default_rng(seed)
    nb = int(np.ceil(n / block))
    # One draw per replicate, in the original order, so results match the per-replicate loop exactly.
    starts = np.stack([rng.integers(0, max(1, n - block + 1), nb) for _ in range(reps)])
    # Every start is <= n - block, so no block runs past the end; cut each replicate to n.
    idx = (starts[:, :, None] + np.arange(block)).reshape(reps, -1)[:, :n]
    arr = _corr_rows(x[idx], y[idx], method)
    arr = arr[np.isfinite(arr)]
    if arr.size < 20:
        return float("nan"), float("nan"), float("nan")
    lo, hi = float(np.percentile(arr, 2.5)), float(np.percentile(arr, 97.5))
    se = float(arr.std(ddof=1))
    r = _corr(x, y, method)
    p = EV.normal_p(r / se) if se > 0 and np.isfinite(r) else float("nan")
    return lo, hi, p
