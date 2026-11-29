"""Stock-specific price-range forecasts (contract alpha-engine-forecasts/v1): GET /api/console/forecasts.

Per ticker and horizon: the latest price_range/v1 forecast (80% and 50% price ranges, median, widths),
the method's walk-forward coverage over stored history (historical simulation) and its forward
coverage as forecasts mature, with a date-clustered interval. Direction, price targets and
confidence are not forecast and are reported as such. Read-only.
"""
from __future__ import annotations

import sqlite3
from typing import Any

import numpy as np

from app.internal_read_v1.research_console.common import bounds, envelope, fetch_all, fetch_one, page_dict, table_present

CONTRACT = "alpha-engine-forecasts/v1"
MIN_FORWARD_SESSIONS = 20   # forecast dates (clusters) before forward coverage can be judged
TARGET = {"80": 0.80, "50": 0.50}

METHOD_NOTE = {
    "method": "price_range/v1",
    "range": "close x (1 + z_q x sigma_63d x sqrt(h)); z_q = empirical quantiles of standardized h-session "
             "outcomes pooled over the active universe, using only outcomes realized by the forecast date",
    "quantiles": [0.10, 0.25, 0.50, 0.75, 0.90],
    "median": "historical median drift over the horizon, not a directional view",
    "not_forecast": {"direction": "no validated directional skill",
                     "price_target": "not produced; the range and its median are the forecast",
                     "confidence": "not produced; the range's coverage is its measured reliability"},
}


def _row(r: dict[str, Any]) -> dict[str, Any]:
    c = float(r["close"])
    return {"ticker": r["ticker"], "horizon_sessions": r["horizon_sessions"], "feature_session": r["feature_session"],
            "close": c, "lower80": r["lower80"], "lower50": r["lower50"], "median": r["median"], "upper50": r["upper50"],
            "upper80": r["upper80"], "median_move_pct": r["median"] / c - 1.0,
            "lower80_move_pct": r["lower80"] / c - 1.0, "upper80_move_pct": r["upper80"] / c - 1.0,
            "width80_pct": (r["upper80"] - r["lower80"]) / c, "width50_pct": (r["upper50"] - r["lower50"]) / c,
            "sigma_daily": r["sigma_daily"], "evidence": "forward",
            "outcome": None if r.get("evaluated_at") is None else {
                "realized_session": r["realized_session"], "realized_close": r["realized_close"],
                "inside80": bool(r["inside80"]), "inside50": bool(r["inside50"])}}


def _forward(conn: sqlite3.Connection, horizon: int | None) -> list[dict[str, Any]]:
    where, params = ("AND horizon_sessions = ?", (horizon,)) if horizon else ("", ())
    rows = fetch_all(conn, f"SELECT horizon_sessions, feature_session, AVG(inside80) AS c80, AVG(inside50) AS c50, "
                           f"COUNT(*) AS n, AVG((upper80 - lower80) / close) AS w80 FROM price_range_forecasts "
                           f"WHERE evaluated_at IS NOT NULL {where} GROUP BY 1, 2", params) or []
    out = []
    for h in sorted({r["horizon_sessions"] for r in rows}):
        rs = [r for r in rows if r["horizon_sessions"] == h]
        n = sum(r["n"] for r in rs)
        cov80 = sum(r["c80"] * r["n"] for r in rs) / n
        cov50 = sum(r["c50"] * r["n"] for r in rs) / n
        per = np.array([r["c80"] for r in rs])
        rng = np.random.default_rng(0)
        boots = [per[rng.integers(0, len(per), len(per))].mean() for _ in range(1000)] if len(per) > 1 else [per.mean()]
        lo, hi = float(np.percentile(boots, 2.5)), float(np.percentile(boots, 97.5))
        if len(rs) < MIN_FORWARD_SESSIONS:
            status = f"insufficient_forward_history ({len(rs)} < {MIN_FORWARD_SESSIONS} forecast dates)"
        elif lo <= TARGET["80"] <= hi:
            status = "calibrated"
        else:
            status = "too_narrow" if cov80 < TARGET["80"] else "too_wide"
        out.append({"horizon_sessions": h, "evidence": "forward", "forecast_dates": len(rs), "forecasts": n,
                    "coverage80": cov80, "coverage80_ci95": [lo, hi], "coverage50": cov50,
                    "mean_width80_pct": sum(r["w80"] * r["n"] for r in rs) / n, "status": status})
    return out


def _historical(conn: sqlite3.Connection, horizon: int | None) -> list[dict[str, Any]]:
    row = fetch_one(conn, "SELECT run_id FROM price_range_calibration ORDER BY computed_at DESC LIMIT 1")
    if not row:
        return []
    where, params = ("AND horizon_sessions = ?", (horizon,)) if horizon else ("", ())
    rows = fetch_all(conn, f"SELECT * FROM price_range_calibration WHERE run_id = ? {where} ORDER BY horizon_sessions",
                     (row["run_id"], *params)) or []
    return [{"horizon_sessions": r["horizon_sessions"], "evidence": "historical_simulation",
             "test_window": [r["test_start"], r["test_end"]], "test_dates": r["test_dates"], "forecasts": r["forecasts"],
             "coverage80": r["coverage80"], "coverage80_ci95": [r["coverage80_ci_low"], r["coverage80_ci_high"]],
             "coverage50": r["coverage50"], "mean_width80_pct": r["mean_width80_pct"],
             "mean_width50_pct": r["mean_width50_pct"], "computed_at": r["computed_at"],
             "status": "calibrated" if r["coverage80_ci_low"] <= 0.8 <= r["coverage80_ci_high"] else
                       ("too_narrow" if r["coverage80"] < 0.8 else "too_wide")} for r in rows]


def build_forecasts(conn: sqlite3.Connection, *, ticker: str | None = None, horizon: str | int | None = None,
                    limit: int | None = 25, offset: int | None = 0, **_unused: Any) -> dict[str, Any]:
    limit, offset = bounds(limit, offset)
    h = int(str(horizon).rstrip("ds")) if horizon not in (None, "") else None
    if not table_present(conn, "price_range_forecasts"):
        return envelope("forecasts", forecasts_contract=CONTRACT, method=METHOD_NOTE, dataset_status="unavailable",
                        latest=page_dict(dataset_status="unavailable", as_of=None, total=None, limit=limit,
                                         offset=offset, rows=[]), calibration={"historical_simulation": [],
                                                                                "forward": []}, history=None)
    latest = (fetch_one(conn, "SELECT MAX(feature_session) AS s FROM price_range_forecasts") or {}).get("s")
    symbol = (ticker or "").strip().upper()
    filters, params = ["feature_session = ?"], [latest]
    if symbol:
        filters.append("ticker = ?"); params.append(symbol)
    if h:
        filters.append("horizon_sessions = ?"); params.append(h)
    clause = " AND ".join(filters)
    total = (fetch_one(conn, f"SELECT COUNT(*) AS n FROM price_range_forecasts WHERE {clause}", tuple(params)) or {}).get("n", 0)
    rows = fetch_all(conn, f"SELECT * FROM price_range_forecasts WHERE {clause} ORDER BY ticker, horizon_sessions "
                           f"LIMIT ? OFFSET ?", (*params, limit, offset)) or []
    history = None
    if symbol:
        hist = fetch_all(conn, "SELECT * FROM price_range_forecasts WHERE ticker = ? "
                               + ("AND horizon_sessions = ? " if h else "")
                               + "ORDER BY feature_session DESC, horizon_sessions LIMIT 60",
                         (symbol, h) if h else (symbol,)) or []
        history = [_row(r) for r in hist]
    return envelope(
        "forecasts", forecasts_contract=CONTRACT, method=METHOD_NOTE,
        dataset_status="current" if rows else "empty",
        latest=page_dict(dataset_status="current" if rows else "empty", as_of=latest, total=total, limit=limit,
                         offset=offset, rows=[_row(r) for r in rows]),
        calibration={"historical_simulation": _historical(conn, h), "forward": _forward(conn, h)},
        history=history)
