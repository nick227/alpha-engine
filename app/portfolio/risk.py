"""Portfolio risk maths shared by POST /api/portfolio/risk and its research check (pure functions, no I/O).

Covariance = D R D: D holds each stock's own price_range/v2 daily volatility (the calibrated per-stock sigma) and R
is a Ledoit-Wolf shrunk correlation of daily log returns over the CORR_WINDOW sessions ending at the session. So a
one-stock portfolio reproduces that stock's own v2 range exactly, and diversification enters only through R.

Portfolio h-session 80% range (dollar weights w, long only, summing to 1):
    sigma_p = sqrt(s' R s), s = w * sigma_i            (daily)
    move    = [z10, z90] * sigma_p * sqrt(h)          z = v2's pooled standardized-outcome quantiles
Risk contribution of position i = s_i (R s)_i / s' R s (sums to 1).
"""
from __future__ import annotations

import math

import numpy as np

CORR_WINDOW = 63
CORR_MIN_OBS = 40
H = 5


def correlation(log_returns: np.ndarray, min_obs: int = CORR_MIN_OBS) -> np.ndarray:
    """Ledoit-Wolf shrunk correlation of a (sessions x k) matrix of daily log returns; NaN = no return that day.
    Each column needs `min_obs` returns (caller filters). Columns are standardized and missing days set to 0,
    which pulls those pairs' correlation slightly toward zero."""
    from sklearn.covariance import LedoitWolf

    x = np.asarray(log_returns, dtype=float)
    k = x.shape[1]
    if k == 1:
        return np.ones((1, 1))
    ok = np.isfinite(x)
    if (ok.sum(axis=0) < min_obs).any():
        raise ValueError("a column has too few returns for a correlation")
    mu = np.nanmean(x, axis=0)
    sd = np.nanstd(x, axis=0, ddof=1)
    sd[sd == 0] = 1.0
    z = np.where(ok, (x - mu) / sd, 0.0)
    c = LedoitWolf().fit(z).covariance_
    d = np.sqrt(np.diag(c))
    r = c / np.outer(d, d)
    np.fill_diagonal(r, 1.0)
    return r


def portfolio_sigma(weights: np.ndarray, sigmas: np.ndarray, corr: np.ndarray) -> float:
    s = np.asarray(weights) * np.asarray(sigmas)
    return float(math.sqrt(max(s @ corr @ s, 0.0)))


def risk_contributions(weights: np.ndarray, sigmas: np.ndarray, corr: np.ndarray) -> np.ndarray:
    s = np.asarray(weights) * np.asarray(sigmas)
    m = corr @ s
    total = s @ m
    return s * m / total


def range_move(sigma_daily: float, z10: float, z90: float, h: int = H) -> tuple[float, float]:
    """(lower, upper) h-session move as a fraction, the v2 rule: z_q * sigma * sqrt(h)."""
    scale = sigma_daily * math.sqrt(h)
    return z10 * scale, z90 * scale
