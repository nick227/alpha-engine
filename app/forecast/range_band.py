"""The served 5-session range: price_range/v2 widened after big moves (method price_range/v2-cluster/v1).

Research: docs/research/2026-12-01-state-conditioned-v2.md and the pre-declared band-calibration holdout test
(docs/research/2026-12-01-band-calibration-predeclared.md, PASS: worst move-size band |coverage - 80%| 8.2 -> 3.1
points, overall interval score unchanged). Frozen specification `state_cluster_range5`:

    scale_i = sigma_v2_i * sqrt(5) * exp(pred_i - mean(pred over the fit rows))
    pred    = Ridge(alpha 10) on the standardized input x = |today's return / sigma_v2|, fitted to
              y = log(|5-session return| / (sigma_v2 * sqrt 5) + 1e-4) over every stock-day whose 5-session outcome
              is realized by the forecast session (windows with a >40% discontinuity excluded)
    range   = close * (1 + z_q * scale), z_q = pooled quantiles of realized outcomes / scale (v2's procedure)

Refitted every day on stored history only, so every number is as of the session. The 21-session range is v2's,
unchanged. price_range/v2 keeps being written for both horizons as a scored shadow, and the pre-declared live check
(docs/research/2026-12-01-band-live-check.md) compares the two.
"""
from __future__ import annotations

import math
from typing import Any

import numpy as np

SERVED_METHOD = "price_range/v2-cluster/v1"
CLUSTER_H = 5
RIDGE_ALPHA = 10.0


def move1(rets: np.ndarray, sig: np.ndarray) -> np.ndarray:
    """|today's return| in units of v2's daily volatility (NaN where either is missing)."""
    with np.errstate(invalid="ignore", divide="ignore"):
        return np.abs(rets / sig)


def cluster_sigma(closes: np.ndarray, rets: np.ndarray, sig: np.ndarray, at: int, h: int = CLUSTER_H) -> np.ndarray:
    """v2's sigma times the clustering multiplier, for rows <= at, fitted on outcomes realized by row `at` only."""
    from sklearn.linear_model import Ridge
    from sklearn.preprocessing import StandardScaler

    c, r, s = closes[:at + 1], rets[:at + 1], sig[:at + 1]
    x = move1(r, s)
    last = at - h
    if last < 1:
        raise ValueError("not enough history to fit the clustering scale")
    with np.errstate(invalid="ignore", divide="ignore"):
        fwd = c[h:last + h + 1] / c[:last + 1] - 1.0
        y = np.log(np.abs(fwd) / (s[:last + 1] * math.sqrt(h)) + 1e-4)
    broken = np.zeros_like(y, dtype=bool)
    for k in range(1, h + 1):                                      # windows containing a removed discontinuity
        broken |= np.isnan(r[k:last + 1 + k])
    fit = np.isfinite(y) & ~broken & np.isfinite(s[:last + 1])
    if fit.sum() < 1000:
        raise ValueError(f"too few realized outcomes to fit the clustering scale ({int(fit.sum())})")
    xf = x[:last + 1][fit]
    med = float(np.nanmedian(xf))
    xf = np.where(np.isfinite(xf), xf, med).reshape(-1, 1)
    scaler = StandardScaler().fit(xf)
    model = Ridge(alpha=RIDGE_ALPHA).fit(scaler.transform(xf), y[fit])
    centre = float(np.mean(model.predict(scaler.transform(xf))))
    xa = np.where(np.isfinite(x), x, med)
    pred = model.predict(scaler.transform(xa.reshape(-1, 1))).reshape(xa.shape)
    return s * np.exp(pred - centre)


def served_forecast(dates: list[str], closes: np.ndarray, tickers: list[str], vol: tuple[np.ndarray, np.ndarray],
                    at: int | None = None) -> dict[str, Any]:
    """The 5-session served forecast at row `at` (price_range.forecast structure, horizon 5 only)."""
    from app.forecast import price_range as PR

    at = len(dates) - 1 if at is None else at
    rets, sig = vol
    sig_c = cluster_sigma(closes, rets, sig, at)
    return PR.forecast(dates, closes[:at + 1], tickers, at=at, vol=(rets[:at + 1], sig_c)).get(CLUSTER_H, {})


def backtest(dates: list[str], closes: np.ndarray, tickers: list[str], vol: tuple[np.ndarray, np.ndarray],
             sessions: int | None = None) -> dict[str, Any]:
    """price_range.backtest_coverage for the served 5-session range, refitting the scale at every start date."""
    from app.forecast import price_range as PR

    return PR.backtest_coverage(dates, closes, tickers, CLUSTER_H, sessions=sessions or PR.BACKTEST_SESSIONS,
                                vol_at=lambda at: (vol[0][:at + 1], cluster_sigma(closes, vol[0], vol[1], at)))
