"""Portfolio risk for TradeLoom's portfolio page: POST /api/portfolio/risk (contract alpha-engine-portfolio-risk/v1).

Read-only. Positions are used for this request only: never stored, never logged. Long positions only.

Shown on the page (`page`):
  normalWeek      the portfolio's 5-session 80% range in dollars and %
  positions       value, the position's own normal-week range (price_range/v2) and an unusual-move flag
  concentration   positions whose share of risk exceeds 1.5x their share of value
  marketBackdrop  calm / elevated / stressed and the VIX close
  honestyLine     how often ranges like this held in testing
In the response only (`details`): 50% bounds, the unusual-move return and band, every risk contribution, uncovered
and excluded tickers, reliability with n and as-of, market state, the directional-signal status.

Portfolio range: method C (docs/research/2026-12-01-portfolio-range.md). Daily portfolio volatility
sigma_p = sqrt(beta_p^2 * VIXd^2 + sum w_i^2 idio_i^2), beta_p = sum w_i beta_i, VIXd = previous-session VIX / 100 /
sqrt(252), beta_i / idio_i against SPY over the 63 sessions ending at the session (min 40 returns). The 80% range
is +-q * sigma_p * sqrt(5) (symmetric: no drift), with q the FIXED constant in the findings file
(`portfolio_range_corrections.constants`), changed only by rerunning the lab check with a report.
Risk contribution of i: (w_i beta_i beta_p VIXd^2 + w_i^2 idio_i^2) / sigma_p^2 (sums to 1).
Any ticker with 63 sessions of stored bars takes part in the portfolio maths; only tickers with a v2 forecast get a
per-position range ("uncovered" otherwise). Every value is computed from bars on or before the session.
"""
from __future__ import annotations

import math
import re
import sqlite3
from typing import Any

import numpy as np

CONTRACT = "alpha-engine-portfolio-risk/v1"
MAX_POSITIONS = 100
RISK_FLAG_RATIO = 1.5
BETA_WINDOW, BETA_MIN_OBS = 63, 40
MIN_BAND_SAMPLE = 250
MARKET, VIX = "SPY", "^VIX"
TICKER = re.compile(r"^[A-Z][A-Z0-9.\-]{0,9}$")
HONESTY = "Portfolio ranges like this held about {pct}% of the time in testing (fewer in sharp market drops)."


class PortfolioInputError(ValueError):
    """Bad request content (422)."""


def validate(positions: Any, session: Any) -> tuple[list[tuple[str, float]], str | None]:
    from datetime import date

    if not isinstance(positions, list) or not positions:
        raise PortfolioInputError("positions must be a non-empty list")
    if len(positions) > MAX_POSITIONS:
        raise PortfolioInputError(f"at most {MAX_POSITIONS} positions")
    out, seen = [], set()
    for p in positions:
        if not isinstance(p, dict) or set(p) - {"ticker", "shares"}:
            raise PortfolioInputError("each position is {ticker, shares}")
        t = str(p.get("ticker", "")).strip().upper()
        s = p.get("shares")
        if not TICKER.match(t):
            raise PortfolioInputError("invalid ticker")
        if isinstance(s, bool) or not isinstance(s, (int, float)) or not math.isfinite(s) or s <= 0:
            raise PortfolioInputError("shares must be a positive number (long positions only)")
        if t in seen:
            raise PortfolioInputError("duplicate ticker")
        seen.add(t)
        out.append((t, float(s)))
    if session is not None:
        try:
            if not isinstance(session, str) or date.fromisoformat(session).isoformat() != session:
                raise ValueError
        except ValueError:
            raise PortfolioInputError("session must be YYYY-MM-DD") from None
    return out, session


def _constants() -> dict[str, Any] | None:
    from app.research.findings import load

    f = load() or {}
    corr = f.get("portfolio_range_corrections") or {}
    c, perf = corr.get("constants"), corr.get("C_sym")
    if not c or not perf:
        return None
    return {**c, "coverage80": perf["coverage80"], "vix_high_at_forecast": perf.get("vix_high_at_forecast"),
            "vix_low_at_forecast": perf.get("vix_low_at_forecast"), "big_move": perf.get("big_move"),
            "down_weeks": perf.get("down_weeks"), "up_weeks": perf.get("up_weeks"),
            "test_dates": corr.get("test_dates"), "computed_at": corr.get("computed_at")}


def _beta_idio(r: np.ndarray, m: np.ndarray) -> tuple[float, float] | None:
    ok = np.isfinite(r) & np.isfinite(m)
    if ok.sum() < BETA_MIN_OBS:
        return None
    x, y = m[ok], r[ok]
    var = float(np.var(x, ddof=1))
    if var <= 0:
        return None
    beta = float(np.cov(y, x, ddof=1)[0, 1] / var)
    return beta, float(np.std(y - beta * x, ddof=1))


def _money(x: float) -> str:
    return f"${x:,.0f}"


def build_portfolio_risk(conn: sqlite3.Connection, positions: list[tuple[str, float]],
                         session: str | None = None) -> dict[str, Any]:
    from app.forecast import price_range as PR
    from app.internal_read_v1.market_research import _directional, _market_state, _price_range
    from app.market_data.bars_store import session_bars

    if session is None:
        latest = session_bars(conn, MARKET, last=1)
        if not latest:
            raise PortfolioInputError("no stored market sessions")
        session = latest[-1][0]
    tickers = [t for t, _ in positions]
    dates, closes, kept = PR.load_closes(conn, sorted(set(tickers) | {MARKET}), session)
    if not dates or dates[-1] != session or MARKET not in kept:
        raise PortfolioInputError("session is not a stored market session")
    s = len(dates) - 1
    rets, sig = PR.daily_vol(closes)                      # every row uses rows <= itself only
    col = {t: j for j, t in enumerate(kept)}
    mret = rets[:, col[MARKET]]

    # 1-session band: v2's pooled standardized-outcome quantiles (h = 1) over the requested tickers, realized by s-1
    req_cols = [col[t] for t in tickers if t in col]
    band_q = None
    if req_cols and s >= 2:
        z1 = PR.standardized_outcomes(closes[:s, req_cols], sig[:s, req_cols], rets[:s, req_cols], 1, upto=s - 1)
        if len(z1) >= MIN_BAND_SAMPLE:
            band_q = (float(np.quantile(z1, 0.10)), float(np.quantile(z1, 0.90)), int(len(z1)))

    rows: list[dict[str, Any]] = []
    unavailable = []
    stock_rel = None
    for t, shares in positions:
        j = col.get(t)
        c = closes[s, j] if j is not None else np.nan
        if not np.isfinite(c):
            unavailable.append({"ticker": t, "reason": f"no stored bar on {session}"})
            continue
        row: dict[str, Any] = {"ticker": t, "shares": shares, "close": float(c), "value": shares * float(c)}
        pr, rel = _price_range(conn, t, session)
        stock_rel = stock_rel or rel
        h5 = (pr or {}).get("horizons", {}).get("5")
        if h5:
            half = h5["width80Pct"] / 2
            row["expectedWeek"] = {"method": pr["method"], "featureSession": pr["featureSession"],
                                   "lower80": h5["lower80"], "upper80": h5["upper80"],
                                   "lower50": h5["lower50"], "upper50": h5["upper50"],
                                   "halfWidthPct": half, "dollarMove80": row["value"] * half}
        prev = closes[s - 1, j] if s >= 1 else np.nan
        sd = sig[s - 1, j] if s >= 1 else np.nan
        if band_q and np.isfinite(prev) and np.isfinite(sd):
            r1 = float(c / prev - 1.0)
            lo, hi = band_q[0] * sd, band_q[1] * sd
            row["unusualMove"] = {"flag": bool(r1 < lo or r1 > hi), "return1d": r1, "band80": [lo, hi],
                                  "bandSample": band_q[2]}
        bi = _beta_idio(rets[s - BETA_WINDOW + 1: s + 1, j], mret[s - BETA_WINDOW + 1: s + 1]) if s >= BETA_WINDOW else None
        if bi:
            row["_beta"], row["_idio"] = bi
        rows.append(row)

    total = sum(r["value"] for r in rows)
    for r in rows:
        r["valueShare"] = r["value"] / total if total else None
    uncovered = [{"ticker": r["ticker"], "valueShare": r["valueShare"],
                  "inPortfolioRisk": "_beta" in r} for r in rows if "expectedWeek" not in r]
    excluded = [{"ticker": r["ticker"], "valueShare": r["valueShare"],
                 "reason": f"fewer than {BETA_MIN_OBS} daily returns in the last {BETA_WINDOW} sessions"}
                for r in rows if "_beta" not in r]

    consts = _constants()
    vix_prev = session_bars(conn, VIX, through=dates[s - 1], last=1) if s >= 1 else []
    vixd = float(vix_prev[-1][1]) / 100 / math.sqrt(252) if vix_prev and vix_prev[-1][0] == dates[s - 1] else None
    inc = [r for r in rows if "_beta" in r]
    portfolio = None
    if inc and consts and vixd is not None:
        v = sum(r["value"] for r in inc)
        w = np.array([r["value"] / v for r in inc])
        b = np.array([r["_beta"] for r in inc])
        idio = np.array([r["_idio"] for r in inc])
        bp = float(w @ b)
        var = bp ** 2 * vixd ** 2 + float((w ** 2) @ (idio ** 2))
        sp = math.sqrt(var)
        q = consts["q80_abs"]                              # symmetric: the range carries no drift
        lo, hi = -q * sp * math.sqrt(5), q * sp * math.sqrt(5)
        rc = (w * b * bp * vixd ** 2 + w ** 2 * idio ** 2) / var
        contributions = [{"ticker": r["ticker"], "valueShare": float(wi), "riskShare": float(ri),
                          "flag": bool(ri > RISK_FLAG_RATIO * wi)} for r, wi, ri in zip(inc, w, rc)]
        portfolio = {"method": consts["method"], "valueIncluded": v, "sigmaDaily": sp, "betaToSpy": bp,
                     "range80": {"lowerPct": lo, "upperPct": hi, "lowerDollars": v * lo, "upperDollars": v * hi,
                                 "halfWidthDollars": v * (hi - lo) / 2, "halfWidthPct": (hi - lo) / 2},
                     "riskContribution": contributions,
                     "inputs": {"vixPreviousSession": float(vix_prev[-1][1]), "vixSession": dates[s - 1],
                                "betaWindowSessions": BETA_WINDOW}}

    backdrop = _market_state(conn, session)
    level = None
    if backdrop and isinstance(backdrop.get("vixClose"), (int, float)):
        from app.internal_read_v1.market_research import VIX_ELEVATED, VIX_STRESSED

        x = backdrop["vixClose"]
        level = "calm" if x < VIX_ELEVATED else "elevated" if x < VIX_STRESSED else "stressed"
    reliability: dict[str, Any] = {}
    if stock_rel:
        reliability["perStockRanges"] = stock_rel
    if consts:
        reliability["portfolioRanges"] = {
            "coverage80": consts["coverage80"], "target": 0.80, "n": consts["portfolios"],
            "testDates": consts["test_dates"], "byMarketState": {"vixHighAtForecast": consts["vix_high_at_forecast"],
                                                                 "vixLowAtForecast": consts["vix_low_at_forecast"],
                                                                 "bigMoveWeeksInHindsight": consts["big_move"],
                                                                 "downWeeks": consts["down_weeks"], "upWeeks": consts["up_weeks"]},
            "constants": {"q80Abs": consts["q80_abs"], "symmetric": True, "asOf": consts["as_of"],
                          "sampleWindow": consts["sample_window"], "dataset": consts["dataset"]},
            "computedAt": consts["computed_at"],
            "evidence": "historical simulation on random 5-15 stock portfolios (survivorship-free panel)",
            "selection": consts["selected"]}
    directional = _directional(conn)
    for r in rows:
        r.pop("_beta", None), r.pop("_idio", None)

    honesty = HONESTY.format(pct=round(consts["coverage80"] * 100)) if consts else None
    concentration = [c for c in (portfolio or {}).get("riskContribution", []) if c["flag"]]
    page: dict[str, Any] = {
        "positions": [{k: v for k, v in {
            "ticker": r["ticker"], "value": r["value"],
            "normalWeek": ({"halfWidthPct": r["expectedWeek"]["halfWidthPct"],
                            "dollarMove80": r["expectedWeek"]["dollarMove80"]} if "expectedWeek" in r else None),
            "unusualMove": r["unusualMove"]["flag"] if "unusualMove" in r else None}.items() if v is not None}
            for r in rows],
        "concentration": concentration}
    if portfolio:
        page["normalWeek"] = {"halfWidthDollars": portfolio["range80"]["halfWidthDollars"],
                              "halfWidthPct": portfolio["range80"]["halfWidthPct"],
                              "lowerDollars": portfolio["range80"]["lowerDollars"],
                              "upperDollars": portfolio["range80"]["upperDollars"]}
    if level:
        page["marketBackdrop"] = {"label": level, "vixClose": backdrop["vixClose"]}
    if honesty:
        page["honestyLine"] = honesty
    details = {k: v for k, v in {"positions": rows, "portfolio": portfolio, "uncovered": uncovered,
                                 "excluded": excluded, "unavailable": unavailable, "reliability": reliability or None,
                                 "marketState": backdrop, "directionalSignal": directional}.items()
               if v is not None}
    out = {"contract": CONTRACT, "asOfSession": session, "currency": "USD", "page": page, "details": details,
           "limitations": ["Describes risk and typical movement, not direction; nothing here is a recommendation.",
                           "Portfolio ranges use fixed calibration constants from testing (see reliability).",
                           "Positions are used for this request only and are not stored.",
                           "Long positions only."]}
    summary = _summary(page)
    if summary:
        out["summary"] = summary
    return out


def _summary(page: dict[str, Any]) -> str | None:
    """2-4 sentences from page fields only; no recommendation language."""
    out = []
    nw = page.get("normalWeek")
    if nw:
        out.append(f"Your portfolio's normal week is about ±{_money(nw['halfWidthDollars'])} (80% range).")
    if page.get("concentration"):
        c = max(page["concentration"], key=lambda x: x["riskShare"] / x["valueShare"])
        out.append(f"{c['ticker']} is {c['valueShare'] * 100:.0f}% of your money but {c['riskShare'] * 100:.0f}% "
                   "of your risk.")
    mb = page.get("marketBackdrop")
    if mb:
        out.append(f"Market volatility is {mb['label']} (VIX {mb['vixClose']:.1f}).")
    if page.get("honestyLine"):
        out.append(page["honestyLine"])
    return " ".join(out[:4]) if out else None
