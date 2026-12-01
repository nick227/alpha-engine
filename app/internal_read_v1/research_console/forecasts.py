"""Stock-specific price-range forecasts (contract alpha-engine-forecasts/v1): GET /api/console/forecasts.

Per ticker and horizon: the latest price_range/v1 forecast (80% and 50% price ranges, median, widths),
the method's walk-forward coverage over stored history (historical simulation) and its forward
coverage as forecasts mature, with a date-clustered interval. Direction, price targets and
confidence are not forecast and are reported as such. Read-only.
"""
from __future__ import annotations

import sqlite3
from datetime import datetime, timezone
from typing import Any

import numpy as np

from app.internal_read_v1.research_console.common import bounds, envelope, fetch_all, fetch_one, page_dict, table_present

CONTRACT = "alpha-engine-forecasts/v1"
MIN_FORWARD_SESSIONS = 20   # forecast dates (clusters) before forward coverage can be judged
TARGET = {"80": 0.80, "50": 0.50}

def _current_method() -> str:
    from app.forecast.range_band import SERVED_METHOD

    return SERVED_METHOD


def _previous_method() -> str:
    from app.forecast.price_range import METHOD

    return METHOD                           # price_range/v2: served until the switch, a scored shadow after it


def _method_for(conn: sqlite3.Connection, cutoff: str | None = None) -> str:
    """The method being served at `cutoff` (now when None): the current one once it has rows known by then,
    otherwise price_range/v2, which was served before the switch."""
    served = _current_method()
    if cutoff:
        row = fetch_one(conn, "SELECT 1 AS x FROM price_range_forecasts WHERE method = ? AND feature_session <= ? "
                              "AND julianday(created_at) <= julianday(?) LIMIT 1", (served, cutoff[:10], cutoff))
    else:
        row = fetch_one(conn, "SELECT 1 AS x FROM price_range_forecasts WHERE method = ? LIMIT 1", (served,))
    return served if row else _previous_method()


def _served() -> tuple[str, tuple[str, ...]]:
    """SQL guard and params that keep shadow methods (recorded and scored, never served) out of every read."""
    from app.forecast.range_shadow import SHADOW_METHODS

    return f"method NOT IN ({','.join('?' * len(SHADOW_METHODS))})", tuple(SHADOW_METHODS)


METHOD_NOTE = {
    "method": "price_range/v2-cluster/v1",
    "range": "close x (1 + z_q x scale); scale = sigma x sqrt(h); sigma = sqrt(0.5 s63^2 + 0.5 s252^2) (63-session "
             "daily volatility shrunk toward the stock's 252-session volatility); z_q = empirical quantiles of "
             "standardized h-session outcomes pooled over the active universe, using only outcomes realized "
             "by the forecast date",
    "after_big_moves": "5-session ranges are widened after large moves: scale x exp(f(|today's return| / sigma)), "
                       "f refitted daily on realized outcomes (tested: holds closer to 80% after large moves, "
                       "same overall accuracy). 21-session ranges are price_range/v2's.",
    "previous_method": "price_range/v2 (served until the switch; still recorded and scored)",
    "quantiles": [0.10, 0.25, 0.50, 0.75, 0.90],
    "median": "historical median drift over the horizon, not a directional view",
    "not_forecast": {"direction": "no validated directional skill",
                     "price_target": "not produced; the range and its median are the forecast",
                     "confidence": "not produced; the range's coverage is its measured reliability"},
}


def _experimental(r: dict[str, Any]) -> dict[str, Any] | None:
    import json

    raw = r.get("experimental_json")
    if not raw:
        return None
    exp = json.loads(raw)
    from app.research.findings import load

    f = load() or {}
    h01 = next((x for x in f.get("hypotheses", []) if x["id"] == "H01"), None)
    if h01:
        exp["historical_reliability"] = {k: h01.get(k) for k in (
            "evidence", "hit_vs_median", "hit_ci95", "rank_ic", "ic_t_nw", "p_holm", "nonoverlapping_dates",
            "min_detectable_ic_80pct_power", "supported")}
        exp["historical_reliability"]["panel"] = f.get("panel", {}).get("first"), f.get("panel", {}).get("last")
    return exp


def _row(r: dict[str, Any], *, research: bool = False) -> dict[str, Any]:
    c = float(r["close"])
    return {"ticker": r["ticker"], "horizon_sessions": r["horizon_sessions"], "feature_session": r["feature_session"],
            "method": r.get("method"), "experimental_direction": None if research else _experimental(r),
            "close": c, "lower80": r["lower80"], "lower50": r["lower50"], "median": r["median"], "upper50": r["upper50"],
            "upper80": r["upper80"], "median_move_pct": r["median"] / c - 1.0,
            "lower80_move_pct": r["lower80"] / c - 1.0, "upper80_move_pct": r["upper80"] / c - 1.0,
            "width80_pct": (r["upper80"] - r["lower80"]) / c, "width50_pct": (r["upper50"] - r["lower50"]) / c,
            "sigma_daily": r["sigma_daily"], "evidence": "forward",
            "outcome": None if research or r.get("evaluated_at") is None else {
                "realized_session": r["realized_session"], "realized_close": r["realized_close"],
                "inside80": bool(r["inside80"]), "inside50": bool(r["inside50"])}}


def _forward(conn: sqlite3.Connection, horizon: int | None, cutoff: str | None = None) -> list[dict[str, Any]]:
    where, params = ("AND horizon_sessions = ?", (horizon,)) if horizon else ("", ())
    if cutoff:
        where += (" AND julianday(created_at) <= julianday(?) AND julianday(evaluated_at) <= julianday(?)"
                  " AND feature_session <= ? AND realized_session <= ?")
        params += (cutoff, cutoff, cutoff[:10], cutoff[:10])
    rows = fetch_all(conn, f"SELECT horizon_sessions, feature_session, AVG(inside80) AS c80, AVG(inside50) AS c50, "
                           f"COUNT(*) AS n, AVG((upper80 - lower80) / close) AS w80 FROM price_range_forecasts "
                           f"WHERE evaluated_at IS NOT NULL AND method = ? {where} GROUP BY 1, 2",
                     (_method_for(conn, cutoff), *params)) or []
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


def _historical(conn: sqlite3.Connection, horizon: int | None, cutoff: str | None = None) -> list[dict[str, Any]]:
    guard = " AND julianday(computed_at) <= julianday(?) AND test_end <= ?" if cutoff else ""
    cut_params = (cutoff, cutoff[:10]) if cutoff else ()
    row = fetch_one(conn, "SELECT run_id FROM price_range_calibration WHERE method = ?" + guard
                    + " ORDER BY computed_at DESC LIMIT 1", (_method_for(conn, cutoff), *cut_params))
    if not row and not cutoff:
        g, gp = _served()
        row = fetch_one(conn, f"SELECT run_id FROM price_range_calibration WHERE {g} ORDER BY computed_at DESC LIMIT 1",
                        gp)
    if not row:
        return []
    where, params = ("AND horizon_sessions = ?", (horizon,)) if horizon else ("", ())
    rows = fetch_all(conn, f"SELECT * FROM price_range_calibration WHERE run_id = ? {where} {guard} ORDER BY horizon_sessions",
                     (row["run_id"], *params, *cut_params)) or []
    return [{"horizon_sessions": r["horizon_sessions"], "evidence": "historical_simulation",
             "test_window": [r["test_start"], r["test_end"]], "test_dates": r["test_dates"], "forecasts": r["forecasts"],
             "coverage80": r["coverage80"], "coverage80_ci95": [r["coverage80_ci_low"], r["coverage80_ci_high"]],
             "coverage50": r["coverage50"], "mean_width80_pct": r["mean_width80_pct"],
             "mean_width50_pct": r["mean_width50_pct"], "computed_at": r["computed_at"],
             "status": "calibrated" if r["coverage80_ci_low"] <= 0.8 <= r["coverage80_ci_high"] else
                       ("too_narrow" if r["coverage80"] < 0.8 else "too_wide")} for r in rows]


def build_forecasts(conn: sqlite3.Connection, *, ticker: str | None = None, horizon: str | int | None = None,
                    limit: int | None = 25, offset: int | None = 0, as_of: str | None = None,
                    **_unused: Any) -> dict[str, Any]:
    limit, offset = bounds(limit, offset)
    h = int(str(horizon).rstrip("ds")) if horizon not in (None, "") else None
    if as_of is not None:
        return _research_forecasts(conn, ticker=ticker, horizon=h, cutoff=as_of, limit=limit, offset=offset)
    if not table_present(conn, "price_range_forecasts"):
        return envelope("forecasts", forecasts_contract=CONTRACT, method=METHOD_NOTE, dataset_status="unavailable",
                        latest=page_dict(dataset_status="unavailable", as_of=None, total=None, limit=limit,
                                         offset=offset, rows=[]), calibration={"historical_simulation": [],
                                                                                "forward": []}, history=None)
    method = _method_for(conn)
    latest = (fetch_one(conn, "SELECT MAX(feature_session) AS s FROM price_range_forecasts WHERE method = ?",
                        (method,)) or {}).get("s")
    if latest is None:  # the current method has not run yet: show the newest forecasts of any served method
        g, gp = _served()
        method = (fetch_one(conn, f"SELECT method FROM price_range_forecasts WHERE {g} "
                                  "ORDER BY feature_session DESC LIMIT 1", gp) or {}).get("method")
        latest = (fetch_one(conn, f"SELECT MAX(feature_session) AS s FROM price_range_forecasts WHERE {g}", gp)
                  or {}).get("s")
    symbol = (ticker or "").strip().upper()
    filters, params = ["feature_session = ?", "method = ?"], [latest, method]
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
        served, prev = _current_method(), _previous_method()
        switch = (fetch_one(conn, "SELECT MIN(feature_session) AS s FROM price_range_forecasts WHERE method = ?",
                            (served,)) or {}).get("s") or "9999-12-31"
        hist = fetch_all(conn, "SELECT * FROM price_range_forecasts WHERE ticker = ? "
                               "AND (method = ? OR (method = ? AND feature_session < ?)) "
                               + ("AND horizon_sessions = ? " if h else "")
                               + "ORDER BY feature_session DESC, horizon_sessions LIMIT 60",
                         (symbol, served, prev, switch, h) if h else (symbol, served, prev, switch)) or []
        history = [_row(r) for r in hist]
    return envelope(
        "forecasts", forecasts_contract=CONTRACT, method=METHOD_NOTE,
        dataset_status="current" if rows else "empty",
        latest=page_dict(dataset_status="current" if rows else "empty", as_of=latest, total=total, limit=limit,
                         offset=offset, rows=[_row(r) for r in rows]),
        calibration={"historical_simulation": _historical(conn, h), "forward": _forward(conn, h)},
        research_lab=_lab(), history=history)


def _research_forecasts(conn: sqlite3.Connection, *, ticker: str | None, horizon: int | None,
                        cutoff: str, limit: int, offset: int) -> dict[str, Any]:
    """Read stored forecasts known by a timestamp; never recompute or backdate a forecast.

    Current UI reads keep their existing behavior. Research reads exclude later evaluation
    labels, current packaged findings and backfilled forecasts created after the cutoff.
    """
    try:
        parsed = datetime.fromisoformat(cutoff.replace("Z", "+00:00"))
        if parsed.tzinfo is None:
            raise ValueError("timezone required")
        cutoff = parsed.astimezone(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")
    except (ValueError, TypeError, AttributeError):
        return envelope("forecasts", forecasts_contract=CONTRACT, dataset_status="unavailable",
                        reason="explicit_timezone_cutoff_required", research_context=None)
    status = "empty" if table_present(conn, "price_range_forecasts") else "unavailable"
    filters = ["method = ?", "feature_session <= ?", "julianday(created_at) <= julianday(?)"]
    method_then = _method_for(conn, cutoff) if status != "unavailable" else _current_method()
    params: list[Any] = [method_then, cutoff[:10], cutoff]
    if ticker:
        filters.append("ticker = ?")
        params.append(ticker.strip().upper())
    if horizon:
        filters.append("horizon_sessions = ?")
        params.append(horizon)
    clause = " AND ".join(filters)
    latest = (fetch_one(conn, f"SELECT MAX(feature_session) AS s FROM price_range_forecasts WHERE {clause}",
                        tuple(params)) or {}).get("s") if status != "unavailable" else None
    rows, total = [], 0
    if latest:
        filters.append("feature_session = ?")
        params.append(latest)
        clause = " AND ".join(filters)
        total = (fetch_one(conn, f"SELECT COUNT(*) AS n FROM price_range_forecasts WHERE {clause}",
                           tuple(params)) or {}).get("n", 0)
        rows = fetch_all(conn, f"SELECT * FROM price_range_forecasts WHERE {clause} "
                         "ORDER BY ticker, horizon_sessions LIMIT ? OFFSET ?", (*params, limit, offset)) or []
    if rows:
        status = "available"
    return envelope("forecasts", forecasts_contract=CONTRACT, method=METHOD_NOTE, dataset_status=status,
                    research_context={"contract": "alpha-engine-forecast-evidence/v1", "cutoff": cutoff,
                                      "method": method_then, "outcomes_included": False,
                                      "limitations": ["Ranges do not establish directional skill.",
                                          "Current packaged findings and experimental direction are excluded.",
                                          "Only forecasts persisted by the cutoff are available; no historical regeneration.",
                                          "Calibration is pooled across symbols, not ticker-specific."]},
                    latest=page_dict(dataset_status=status, as_of=latest, total=total, limit=limit, offset=offset,
                                     rows=[{**_row(r, research=True), "available_at": r["created_at"]} for r in rows]),
                    calibration={"historical_simulation": _historical(conn, horizon, cutoff),
                                 "forward": _forward(conn, horizon, cutoff)}, history=None, research_lab=None)


def _lab() -> dict[str, Any] | None:
    """Out-of-universe test of the range method and the variant comparison (survivorship-free panel)."""
    from app.research.findings import load

    f = load()
    if not f:
        return None
    return {"evidence": "historical_simulation", "panel": f["panel"], "data_quality": f["data_quality"],
            "price_range_out_of_universe": f["price_range_out_of_universe"],
            "price_range_variants": f["price_range_variants"]}
