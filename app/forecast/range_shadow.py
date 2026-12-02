"""Shadow price ranges for index and sector ETFs: recorded and scored, never served.

Experiment #2 (docs/research/2026-12-01-experiment-2-market-conditioned-range.md) found that a two-part daily
volatility, a market part from VIX times the fund's beta plus a fund-specific residual part, gave about 5% better
80% interval scores than price_range/v2 for 13 index and sector ETFs over 2010-2026. It did not help single stocks.
This module records that method next to v2 in `price_range_forecasts` so it can be judged on live forward
outcomes before anything changes for users.

Two shadow methods, both for SHADOW_TICKERS only, both calibrated (pooled standardized outcomes) across those
ETFs exactly as in the research test:
  price_range/v2-etf-shadow/v1     price_range/v2's own sigma: the like-for-like baseline. Production v2 forecasts
                                   only the active (stock) tier, so it has no ETF rows to compare against.
  price_range/twopart-shadow/v1    daily vol = sqrt(beta63^2 * VIXd^2 + idio63^2), VIXd = VIX / 100 / sqrt(252)
                                   with VIX from the PREVIOUS session (the tested rule), beta63 / idio63 against
                                   SPY over the trailing 63 sessions (min 40; beta falls back to 1, idio to v2's sigma)

Rows carry run_id `<ranges run id>-shadow-v2etf` / `-shadow-twopart` and are scored by price_range.evaluate_matured like every other row.
Every served reader excludes SHADOW_METHODS (app/internal_read_v1/research_console/forecasts.py).
"""
from __future__ import annotations

import math
import sqlite3
from typing import Any

import numpy as np
import pandas as pd

from app.forecast import price_range as PR
from app.market_data.bars_store import session_bars

SHADOW_TICKERS = ("SPY", "QQQ", "IWM", "DIA", "XLE", "XLF", "XLK", "XLV", "XLY", "XLP", "XLI", "XLU", "XLB")
METHOD_V2_ETF = "price_range/v2-etf-shadow/v1"
METHOD_TWOPART = "price_range/twopart-shadow/v1"
SHADOW_METHODS = (METHOD_V2_ETF, METHOD_TWOPART)
RUN_SUFFIX = {METHOD_V2_ETF: "shadow-v2etf", METHOD_TWOPART: "shadow-twopart"}   # calibration rows key on run_id
VIX = "^VIX"
MARKET = "SPY"
BETA_WINDOW, BETA_MIN_OBS = 63, 40


def twopart_vol(closes: np.ndarray, tickers: list[str], vix: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
    """(returns with discontinuities removed, two-part daily vol per row). `vix[i]` is the VIX close of session i;
    row i uses vix[i - 1]. Every row depends only on rows <= i, so `PR.forecast(..., vol=...)` can reuse it."""
    rets, sig_v2 = PR.daily_vol(closes)
    r = pd.DataFrame(rets, columns=tickers)
    m = r[MARKET]
    beta = r.rolling(BETA_WINDOW, min_periods=BETA_MIN_OBS).cov(m).div(
        m.rolling(BETA_WINDOW, min_periods=BETA_MIN_OBS).var(), axis=0)
    idio = (r - beta.mul(m, axis=0)).rolling(BETA_WINDOW, min_periods=BETA_MIN_OBS).std()
    b = np.where(np.isfinite(beta.to_numpy()), beta.to_numpy(), 1.0)
    i = np.where(np.isfinite(idio.to_numpy()), idio.to_numpy(), sig_v2)
    vix_prev = np.r_[np.nan, vix[:-1]]
    vixd = (vix_prev / 100.0 / math.sqrt(252.0))[:, None]
    sig = np.sqrt(b ** 2 * vixd ** 2 + i ** 2)
    sig[~np.isfinite(sig_v2) | ~np.isfinite(vixd.repeat(sig.shape[1], axis=1))] = np.nan
    return rets, sig


def shadow_forecasts(conn: sqlite3.Connection, session: str) -> dict[str, Any]:
    """{"state": "succeeded", "methods": {method: (forecasts, backtests)}} or {"state": "skipped", "reason": ...}."""
    dates, closes, kept = PR.load_closes(conn, list(SHADOW_TICKERS), session)
    if MARKET not in kept or not dates or dates[-1] != session:
        return {"state": "skipped", "reason": f"no {MARKET} bar for {session}"}
    vix_by = {d: float(c) for d, c in session_bars(conn, VIX, through=session, last=len(dates) + 30, tenant=PR.TENANT)}
    vix = np.array([vix_by.get(d, np.nan) for d in dates])
    if not np.isfinite(vix[-2:]).all():
        return {"state": "skipped", "reason": f"no {VIX} close for the session before {session}"}
    current = {t for j, t in enumerate(kept) if np.isfinite(closes[-1, j])}
    tp = twopart_vol(closes, kept, vix)
    out: dict[str, Any] = {}
    for method, vol in ((METHOD_V2_ETF, None), (METHOD_TWOPART, tp)):
        fc = PR.forecast(dates, closes, kept, vol=vol)
        for f in fc.values():
            if "rows" in f:
                f["rows"] = [r for r in f["rows"] if r["ticker"] in current]
        backtests = [PR.backtest_coverage(dates, closes, kept, h, vol=vol) for h in PR.HORIZONS]
        out[method] = (fc, backtests)
    return {"state": "succeeded", "methods": out}
