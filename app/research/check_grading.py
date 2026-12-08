"""Stateless objective grading for structured TradeLoom expectation checks (alpha-engine-check-grades/v1).

Read-only over canonical NYSE session calendar (`xnys_2020_2028_v1`), canonical `session_bars`,
non-synthesizing `simulation_observations_v1` receipts, and stored `price_range/v2` forecasts.
Never writes to the database and never accesses locked research holdout periods (`lab_rules`).
"""
from __future__ import annotations

import bisect
from datetime import date
import math
import re
import sqlite3
import statistics
from typing import Any

from app.forecast.price_range import (
    LONG_VOL_MIN_OBS,
    LONG_VOL_WINDOW,
    MAX_DAILY_MOVE,
    METHOD as PRICE_RANGE_METHOD,
    VOL_MIN_OBS,
    VOL_WINDOW,
)
from app.forecast.range_shadow import SHADOW_METHODS
from app.internal_read_v1.market_research import TERM_STRUCTURE_CONTANGO_MAX, TERM_STRUCTURE_INVERTED_MIN
from app.internal_read_v1.research_console.common import table_present
from app.market_data.bars_store import session_bars
from app.market_data.simulation_observations import CALENDAR, SESSIONS, read as read_sim_observation
from app.research import fundamentals as FN
from app.research import macro_intelligence as MI
from app.research.lab_rules import LOCK_FROM
from app.research_publication.contract import bars_fingerprint, canonical, sha256_hex

CONTRACT = "alpha-engine-check-grades/v1"
CALENDAR_VERSION = str(CALENDAR["version"])
SESSION_DATES: list[str] = [str(row[0]) for row in SESSIONS]
SESSION_INDEX: dict[str, int] = {d: i for i, d in enumerate(SESSION_DATES)}

MAX_BATCH_SIZE = 100
MIN_HORIZON = 1
MAX_HORIZON = 252
DEFAULT_NOMINAL_COVERAGE = 0.80
SUPPORTED_METRICS = frozenset({
    "close_within_range",
    "relative_return_within_range",
    "vix_within_range",
    "vix_term_structure_state",
    "realized_vol_within_range",
    "fundamental_metric_within_range",
    "macro_indicator_within_range",
})
VALID_ANCHOR_BASES = frozenset({"confirmed", "estimated", "unspecified"})
VALID_TERM_STATES = frozenset({"contango", "flat", "inverted"})
VALID_FUNDAMENTAL_METRICS = frozenset({
    "revenue", "gross_margin", "operating_margin", "net_margin", "cfo_margin",
    "cfo_to_net_income", "debt_to_equity", "cash_to_debt",
    "net_income", "eps_diluted", "revenue_yoy_pct", "net_income_yoy_pct", "operating_margin_yoy_bps",
})
VALID_MACRO_SERIES = frozenset(MI.GRADING_ALFRED_SERIES)
Z_FOR_80 = 1.2815515655446004  # Phi^-1(0.90) for two-sided 80% normal baseline

_SYMBOL_RE = re.compile(r"^[A-Z0-9.\-^]{1,16}$")
_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_ESTIMATED_ANCHOR_CAVEAT = (
    "Anchor session is marked estimated rather than confirmed; exclude from confirmed-event calibration."
)
_WINKLER_FORMULA = "(r_hi - r_lo) + (2/alpha)*(max(r_lo - r_obs, 0) + max(r_obs - r_hi, 0))"


class CheckGradingInputError(ValueError):
    """Raised when POST /api/research/grade-checks input fails contract validation."""


def _is_real_number(value: Any) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(float(value))


def validate_request(payload: Any) -> list[dict[str, Any]]:
    """Validate and normalize request payload; raise CheckGradingInputError on invalid input."""
    if not isinstance(payload, dict):
        raise CheckGradingInputError("request body must be a JSON object")
    checks = payload.get("checks")
    if not isinstance(checks, list) or not checks:
        raise CheckGradingInputError("checks must be a non-empty array")
    if len(checks) > MAX_BATCH_SIZE:
        raise CheckGradingInputError(f"maximum {MAX_BATCH_SIZE} checks per request")

    normalized: list[dict[str, Any]] = []
    seen_ids: set[str] = set()
    for idx, item in enumerate(checks):
        if not isinstance(item, dict):
            raise CheckGradingInputError(f"checks[{idx}] must be an object")

        raw_id = item.get("id")
        if not isinstance(raw_id, str) or not raw_id.strip():
            raise CheckGradingInputError(f"checks[{idx}].id must be a non-empty string")
        check_id = raw_id.strip()
        if len(check_id) > 128:
            raise CheckGradingInputError(f"checks[{idx}].id exceeds 128 characters")
        if check_id in seen_ids:
            raise CheckGradingInputError(f"duplicate check id {check_id!r}")
        seen_ids.add(check_id)

        raw_sym = item.get("symbol")
        if not isinstance(raw_sym, str) or not raw_sym.strip():
            raise CheckGradingInputError(f"checks[{idx}].symbol must be a non-empty string")
        symbol = raw_sym.strip().upper()
        if not _SYMBOL_RE.match(symbol):
            raise CheckGradingInputError(f"checks[{idx}].symbol {symbol!r} is invalid")

        metric = item.get("metric")
        if not isinstance(metric, str) or metric not in SUPPORTED_METRICS:
            raise CheckGradingInputError(f"checks[{idx}].metric must be one of {sorted(SUPPORTED_METRICS)}")

        anchor_raw = item.get("anchorSession")
        if not isinstance(anchor_raw, str) or not _DATE_RE.match(anchor_raw.strip()):
            raise CheckGradingInputError(f"checks[{idx}].anchorSession must be YYYY-MM-DD")
        anchor_session = anchor_raw.strip()
        try:
            date.fromisoformat(anchor_session)
        except ValueError as exc:
            raise CheckGradingInputError(f"checks[{idx}].anchorSession is not a valid calendar date") from exc

        horizon_raw = item.get("horizonSessions")
        if isinstance(horizon_raw, bool) or not isinstance(horizon_raw, int):
            raise CheckGradingInputError(f"checks[{idx}].horizonSessions must be an integer")
        if not (MIN_HORIZON <= horizon_raw <= MAX_HORIZON):
            raise CheckGradingInputError(
                f"checks[{idx}].horizonSessions must be between {MIN_HORIZON} and {MAX_HORIZON}"
            )

        lower = None
        upper = None
        expected_state = None
        pred_prob = 0.75
        benchmark_symbol = "SPY"
        fundamental_metric = None
        macro_series = None
        deadline_session = None

        if metric == "vix_term_structure_state":
            st_raw = item.get("expectedState")
            if not isinstance(st_raw, str) or st_raw.strip().lower() not in VALID_TERM_STATES:
                raise CheckGradingInputError(
                    f"checks[{idx}].expectedState must be one of {sorted(VALID_TERM_STATES)}"
                )
            expected_state = st_raw.strip().lower()
            p_raw = item.get("predictedProbability")
            if p_raw is not None:
                if not _is_real_number(p_raw) or not (0.0 < float(p_raw) < 1.0):
                    raise CheckGradingInputError(
                        f"checks[{idx}].predictedProbability must be strictly between 0 and 1"
                    )
                pred_prob = float(p_raw)
        else:
            lower_raw, upper_raw = item.get("lower"), item.get("upper")
            if not _is_real_number(lower_raw) or not _is_real_number(upper_raw):
                raise CheckGradingInputError(f"checks[{idx}].lower and upper must be finite numbers")
            lower, upper = float(lower_raw), float(upper_raw)
            if metric in ("close_within_range", "vix_within_range", "realized_vol_within_range"):
                if lower <= 0.0 or lower >= upper:
                    raise CheckGradingInputError(f"checks[{idx}] requires 0 < lower < upper")
            elif lower >= upper:
                raise CheckGradingInputError(f"checks[{idx}] requires lower < upper")

        if metric == "relative_return_within_range" and item.get("benchmarkSymbol") is not None:
            bm_raw = item.get("benchmarkSymbol")
            if not isinstance(bm_raw, str) or not _SYMBOL_RE.match(bm_raw.strip().upper()):
                raise CheckGradingInputError(f"checks[{idx}].benchmarkSymbol is invalid")
            benchmark_symbol = bm_raw.strip().upper()

        if metric == "fundamental_metric_within_range":
            fm_raw = item.get("fundamentalMetric")
            if not isinstance(fm_raw, str) or fm_raw.strip().lower() not in VALID_FUNDAMENTAL_METRICS:
                raise CheckGradingInputError(
                    f"checks[{idx}].fundamentalMetric must be one of {sorted(VALID_FUNDAMENTAL_METRICS)}"
                )
            fundamental_metric = fm_raw.strip().lower()
            dl_raw = item.get("deadlineSession")
            if dl_raw is not None:
                if not isinstance(dl_raw, str) or not _DATE_RE.match(dl_raw.strip()):
                    raise CheckGradingInputError(f"checks[{idx}].deadlineSession must be YYYY-MM-DD")
                deadline_session = dl_raw.strip()

        if metric == "macro_indicator_within_range":
            ms_raw = item.get("macroSeries") or symbol
            if not isinstance(ms_raw, str) or ms_raw.strip().upper() not in VALID_MACRO_SERIES:
                raise CheckGradingInputError(
                    f"checks[{idx}].macroSeries must be one of {sorted(VALID_MACRO_SERIES)}"
                )
            macro_series = ms_raw.strip().upper()
            dl_raw = item.get("deadlineSession")
            if dl_raw is not None:
                if not isinstance(dl_raw, str) or not _DATE_RE.match(dl_raw.strip()):
                    raise CheckGradingInputError(f"checks[{idx}].deadlineSession must be YYYY-MM-DD")
                deadline_session = dl_raw.strip()

        basis_raw = item.get("anchorBasis")
        if basis_raw is None:
            anchor_basis = "unspecified"
        elif isinstance(basis_raw, str) and basis_raw.strip().lower() in VALID_ANCHOR_BASES:
            anchor_basis = basis_raw.strip().lower()
        else:
            raise CheckGradingInputError(
                f"checks[{idx}].anchorBasis must be one of {sorted(VALID_ANCHOR_BASES)}"
            )

        cov_raw = item.get("nominalCoverage")
        if cov_raw is None:
            nominal_coverage = DEFAULT_NOMINAL_COVERAGE
        elif _is_real_number(cov_raw) and 0.0 < float(cov_raw) < 1.0:
            nominal_coverage = float(cov_raw)
        else:
            raise CheckGradingInputError(
                f"checks[{idx}].nominalCoverage must be a finite number strictly between 0 and 1"
            )

        normalized.append(
            {
                "id": check_id,
                "symbol": symbol,
                "metric": metric,
                "anchorSession": anchor_session,
                "anchorBasis": anchor_basis,
                "horizonSessions": horizon_raw,
                "lower": lower,
                "upper": upper,
                "nominalCoverage": nominal_coverage,
                "expectedState": expected_state,
                "predictedProbability": pred_prob,
                "benchmarkSymbol": benchmark_symbol,
                "fundamentalMetric": fundamental_metric,
                "macroSeries": macro_series,
                "deadlineSession": deadline_session,
            }
        )
    return normalized


def _resolve_sessions(anchor_req: str, horizon: int) -> dict[str, Any]:
    """Resolve requested anchor date and horizon against the canonical NYSE trading calendar."""
    if not SESSION_DATES or anchor_req < SESSION_DATES[0] or anchor_req > SESSION_DATES[-1]:
        return {"error": "outside_calendar_range"}
    if anchor_req in SESSION_INDEX:
        anchor_idx = SESSION_INDEX[anchor_req]
        anchor_used = anchor_req
        anchor_adjusted = False
        adjustment_rule = "exact_session"
    else:
        anchor_idx = bisect.bisect_right(SESSION_DATES, anchor_req)
        if anchor_idx >= len(SESSION_DATES):
            return {"error": "outside_calendar_range"}
        anchor_used = SESSION_DATES[anchor_idx]
        anchor_adjusted = True
        adjustment_rule = "next_trading_session"

    target_idx = anchor_idx + horizon
    if target_idx >= len(SESSION_DATES):
        return {
            "error": "horizon_outside_calendar_range",
            "anchorSessionUsed": anchor_used,
            "anchorAdjusted": anchor_adjusted,
            "adjustmentRule": adjustment_rule,
        }
    return {
        "error": None,
        "anchorSessionUsed": anchor_used,
        "anchorAdjusted": anchor_adjusted,
        "adjustmentRule": adjustment_rule,
        "expectedObservedSession": SESSION_DATES[target_idx],
        "windowSessions": SESSION_DATES[anchor_idx : target_idx + 1],
    }


def _latest_market_session(conn: sqlite3.Connection) -> str | None:
    """Latest completed market session date in canonical `price_bars` (read-only)."""
    if not table_present(conn, "price_bars"):
        return None
    spy = session_bars(conn, "SPY", columns="close", last=1)
    if spy:
        return spy[-1][0]
    row = conn.execute(
        "SELECT MAX(substr(timestamp, 1, 10)) FROM price_bars "
        "WHERE tenant_id = 'default' AND timeframe = '1d' AND close > 0"
    ).fetchone()
    if not row or not row[0]:
        return None
    d = str(row[0])[:10]
    if d in SESSION_INDEX:
        return d
    idx = bisect.bisect_right(SESSION_DATES, d) - 1
    return SESSION_DATES[idx] if idx >= 0 else None


def _compute_interval_evaluation(
    *,
    anchor_close: float,
    observed_close: float,
    lower: float,
    upper: float,
    nominal_coverage: float,
) -> dict[str, Any]:
    """Compute interval coverage, width, and proper Winkler interval score in return space."""
    covered = lower <= observed_close <= upper
    r_lo = lower / anchor_close - 1.0
    r_hi = upper / anchor_close - 1.0
    r_obs = observed_close / anchor_close - 1.0
    width_usd = upper - lower
    width_pct = width_usd / anchor_close
    alpha = 1.0 - nominal_coverage
    below_miss = max(r_lo - r_obs, 0.0)
    above_miss = max(r_obs - r_hi, 0.0)
    miss_penalty = (2.0 / alpha) * (below_miss + above_miss)
    interval_score = (r_hi - r_lo) + miss_penalty
    miss_direction = "none" if covered else ("below" if observed_close < lower else "above")
    rel_pos = (observed_close - lower) / width_usd

    return {
        "nominalCoverage": round(nominal_coverage, 4),
        "covered": covered,
        "widthUsd": round(width_usd, 6),
        "widthPct": round(width_pct, 6),
        "lowerReturnPct": round(r_lo, 6),
        "upperReturnPct": round(r_hi, 6),
        "realizedReturnPct": round(r_obs, 6),
        "relativePositionInRange": round(rel_pos, 6),
        "missDirection": miss_direction,
        "missDistancePct": round(below_miss + above_miss, 6),
        "intervalScore": round(interval_score, 6),
        "intervalScoreWidthComponent": round(r_hi - r_lo, 6),
        "intervalScoreMissPenalty": round(miss_penalty, 6),
        "intervalScoreFormula": _WINKLER_FORMULA,
    }


def _baseline_from_bounds(
    *,
    baseline_type: str,
    baseline_method: str,
    feature_session: str,
    b_close: float,
    b_lower: float,
    b_upper: float,
    observed_close: float,
    agent_width_pct: float,
    agent_interval_score: float,
    nominal_coverage: float,
    price_range_v2_available: bool,
) -> dict[str, Any]:
    b_width_pct = (b_upper - b_lower) / b_close
    b_r_lo = b_lower / b_close - 1.0
    b_r_hi = b_upper / b_close - 1.0
    b_r_obs = observed_close / b_close - 1.0
    b_alpha = 0.20
    b_covered = b_lower <= observed_close <= b_upper
    b_miss = (2.0 / b_alpha) * (max(b_r_lo - b_r_obs, 0.0) + max(b_r_obs - b_r_hi, 0.0))
    b_score = (b_r_hi - b_r_lo) + b_miss

    comparable_nominal = abs(nominal_coverage - 0.80) < 1e-6
    score_diff = round(agent_interval_score - b_score, 6) if comparable_nominal else None
    return {
        "baselineAvailable": True,
        "baselineType": baseline_type,
        "baselineMethod": baseline_method,
        "priceRangeV2Available": price_range_v2_available,
        "baselineFeatureSession": feature_session,
        "baselineNominalCoverage": 0.80,
        "lower80": round(b_lower, 6),
        "upper80": round(b_upper, 6),
        "widthPct": round(b_width_pct, 6),
        "covered": b_covered,
        "intervalScore": round(b_score, 6),
        "widthRatio": round(agent_width_pct / b_width_pct, 6) if b_width_pct > 0 else None,
        "intervalScoreDiff": score_diff,
        "beatsBaselineOnIntervalScore": (score_diff < 0.0) if score_diff is not None else None,
    }


def _baseline_comparison(
    conn: sqlite3.Connection,
    *,
    symbol: str,
    anchor_used: str,
    horizon: int,
    anchor_close: float,
    observed_close: float,
    agent_width_pct: float,
    agent_interval_score: float,
    nominal_coverage: float,
) -> dict[str, Any]:
    """Compare graded check against stored price_range/v2 forecast or point-in-time vol-scaled baseline."""
    if table_present(conn, "price_range_forecasts"):
        placeholders = ",".join("?" * len(SHADOW_METHODS))
        row = conn.execute(
            f"SELECT method, feature_session, close, lower80, upper80 "
            f"FROM price_range_forecasts "
            f"WHERE ticker = ? AND feature_session = ? AND horizon_sessions = ? "
            f"AND method NOT IN ({placeholders}) "
            f"ORDER BY CASE WHEN method = ? THEN 0 ELSE 1 END, created_at DESC LIMIT 1",
            (symbol, anchor_used, horizon, *SHADOW_METHODS, PRICE_RANGE_METHOD),
        ).fetchone()
        if row is not None:
            method, fs, b_close, b_lo, b_hi = row[0], str(row[1]), float(row[2]), float(row[3]), float(row[4])
            if b_close > 0 and math.isfinite(b_lo) and math.isfinite(b_hi) and b_lo < b_hi:
                return _baseline_from_bounds(
                    baseline_type="price_range_forecast",
                    baseline_method=str(method),
                    feature_session=fs,
                    b_close=b_close,
                    b_lower=b_lo,
                    b_upper=b_hi,
                    observed_close=observed_close,
                    agent_width_pct=agent_width_pct,
                    agent_interval_score=agent_interval_score,
                    nominal_coverage=nominal_coverage,
                    price_range_v2_available=(str(method) == PRICE_RANGE_METHOD),
                )

    # Point-in-time volatility-scaled 80% fallback strictly through anchor_used (excluding >40% jumps).
    hist = session_bars(conn, symbol, columns="close", through=anchor_used, last=LONG_VOL_WINDOW + 1)
    closes = [float(r[1]) for r in hist if float(r[1]) > 0]
    clean_returns = [
        b / a - 1.0
        for a, b in zip(closes, closes[1:])
        if abs(b / a - 1.0) <= MAX_DAILY_MOVE
    ]
    if len(clean_returns) >= VOL_MIN_OBS:
        s63 = statistics.stdev(clean_returns[-VOL_WINDOW:])
        if len(clean_returns) >= LONG_VOL_MIN_OBS:
            s252 = statistics.stdev(clean_returns[-LONG_VOL_WINDOW:])
            sigma = math.sqrt(0.5 * s63 * s63 + 0.5 * s252 * s252)
        else:
            sigma = s63
        if sigma > 0 and math.isfinite(sigma):
            half_ret = Z_FOR_80 * sigma * math.sqrt(horizon)
            b_lower = max(1e-6, anchor_close * (1.0 - half_ret))
            b_upper = anchor_close * (1.0 + half_ret)
            return _baseline_from_bounds(
                baseline_type="point_in_time_vol_scaled",
                baseline_method="normal_vol_scaled_80_v1",
                feature_session=anchor_used,
                b_close=anchor_close,
                b_lower=b_lower,
                b_upper=b_upper,
                observed_close=observed_close,
                agent_width_pct=agent_width_pct,
                agent_interval_score=agent_interval_score,
                nominal_coverage=nominal_coverage,
                price_range_v2_available=False,
            )

    return {
        "baselineAvailable": False,
        "priceRangeV2Available": False,
        "reason": "no_stored_forecast_or_sufficient_vol_history",
    }


def _observation_provenance(
    conn: sqlite3.Connection, *, symbol: str, anchor_used: str | None, observed_session: str | None
) -> dict[str, Any]:
    anchor_obs = read_sim_observation(conn, symbol, anchor_used) if anchor_used else None
    obs_receipt = read_sim_observation(conn, symbol, observed_session) if observed_session else None
    return {
        "barSeries": "alpha-engine price_bars (session_bars)",
        "anchorReceiptPresent": anchor_obs is not None,
        "observedReceiptPresent": obs_receipt is not None,
        "anchorSourceVersion": anchor_obs.get("sourceVersion") if anchor_obs else None,
        "observedSourceVersion": obs_receipt.get("sourceVersion") if obs_receipt else None,
        "adjustmentBasis": (obs_receipt.get("adjustmentBasis") if obs_receipt else None) or "as_stored_session_bars",
    }


def _build_source_ref(
    *,
    check: dict[str, Any],
    status: str,
    result: str | None,
    reason: str | None,
    anchor_used: str | None,
    observed_session: str | None,
    bars_for_hash: list[list[Any]],
) -> str:
    payload = {
        "contract": CONTRACT,
        "calendarVersion": CALENDAR_VERSION,
        "check": check,
        "status": status,
        "result": result,
        "reason": reason,
        "anchorSessionUsed": anchor_used,
        "observedSession": observed_session,
        "barsSha256": bars_fingerprint(bars_for_hash),
    }
    return f"alpha-engine:check-grade:{sha256_hex(canonical(payload))}"


def _valid_ohlcv(bar: list[Any]) -> bool:
    o, h, l, c, v = bar[1], bar[2], bar[3], bar[4], bar[5]
    if not all(isinstance(x, (int, float)) and math.isfinite(x) for x in (o, h, l, c, v)):
        return False
    if min(o, h, l, c) <= 0.0 or v < 0.0:
        return False
    if h < max(o, c) or l > min(o, c):
        return False
    return True


def _base_grade_envelope(
    *,
    check: dict[str, Any],
    anchor_used: str | None,
    anchor_adjusted: bool,
    adjustment_rule: str | None,
    expected_obs: str | None,
) -> dict[str, Any]:
    anchor_basis = check["anchorBasis"]
    is_est = anchor_basis == "estimated"
    return {
        "id": check["id"],
        "symbol": check["symbol"],
        "metric": check["metric"],
        "horizonSessions": check["horizonSessions"],
        "lower": check["lower"],
        "upper": check["upper"],
        "anchorSessionRequested": check["anchorSession"],
        "anchorSessionUsed": anchor_used,
        "anchorAdjusted": anchor_adjusted,
        "calendarAdjustmentRule": adjustment_rule,
        "anchorBasis": anchor_basis,
        "anchorIsEstimated": is_est,
        "anchorCaveat": _ESTIMATED_ANCHOR_CAVEAT if is_est else None,
        "expectedObservedSession": expected_obs,
        "calendarVersion": CALENDAR_VERSION,
        "source": "alpha-engine",
    }


def _load_valid_window_bars(
    conn: sqlite3.Connection,
    symbol: str,
    window_sessions: list[str],
    latest_market_session: str | None,
) -> tuple[str | None, str | None, list[list[Any]], float]:
    """Validate and return (status_if_not_ready, reason, ordered_bars, max_abs_move) for a symbol window."""
    anchor_used = window_sessions[0]
    expected_obs = window_sessions[-1]
    if not session_bars(conn, symbol, columns="close", last=1):
        return "void", "unknown_symbol", [], 0.0
    raw_bars = session_bars(
        conn, symbol, columns="open, high, low, close, volume", since=anchor_used, through=expected_obs
    )
    bar_lists = [[d, float(o), float(h), float(l), float(c), float(v)] for d, o, h, l, c, v in raw_bars]
    by_date = {b[0]: b for b in bar_lists}
    if latest_market_session is None or expected_obs > latest_market_session:
        return "pending", "horizon_not_yet_matured", bar_lists, 0.0
    if expected_obs not in by_date:
        prev_present = len(window_sessions) < 2 or window_sessions[-2] in by_date
        if expected_obs == latest_market_session and prev_present:
            return "pending", "observed_session_bar_pending", bar_lists, 0.0
        return "void", "missing_observed_session_bar", bar_lists, 0.0
    if anchor_used not in by_date:
        return "void", "missing_anchor_session_bar", bar_lists, 0.0
    if any(d not in by_date for d in window_sessions):
        return "void", "missing_intermediate_sessions", bar_lists, 0.0
    ordered = [by_date[d] for d in window_sessions]
    if any(not _valid_ohlcv(b) for b in ordered):
        return "void", "invalid_bar_data", ordered, 0.0
    daily_rets = [b[4] / a[4] - 1.0 for a, b in zip(ordered, ordered[1:])]
    max_abs = max((abs(r) for r in daily_rets), default=0.0)
    if any(abs(r) > MAX_DAILY_MOVE for r in daily_rets):
        return "void", "corporate_action_discontinuity", ordered, max_abs
    return None, None, ordered, max_abs


def _direct_interval_evaluation(
    *,
    observed_val: float,
    lower: float,
    upper: float,
    nominal_coverage: float,
    scale_unit: float = 1.0,
) -> dict[str, Any]:
    """Winkler interval evaluation on a non-price scalar metric (returns, VIX, realized vol, fundamentals)."""
    covered = lower <= observed_val <= upper
    alpha = 1.0 - nominal_coverage
    denom = scale_unit if scale_unit > 1e-9 else 1.0
    width = upper - lower
    below_miss = max(lower - observed_val, 0.0)
    above_miss = max(observed_val - upper, 0.0)
    miss_penalty = (2.0 / alpha) * (below_miss + above_miss) / denom
    interval_score = (width / denom) + miss_penalty
    return {
        "nominalCoverage": round(nominal_coverage, 4),
        "covered": covered,
        "widthUsd": round(width, 6),
        "widthPct": round(width / denom, 6),
        "observedValue": round(observed_val, 6),
        "relativePositionInRange": round((observed_val - lower) / width, 6),
        "missDirection": "none" if covered else ("below" if observed_val < lower else "above"),
        "missDistancePct": round((below_miss + above_miss) / denom, 6),
        "intervalScore": round(interval_score, 6),
        "intervalScoreWidthComponent": round(width / denom, 6),
        "intervalScoreMissPenalty": round(miss_penalty, 6),
        "intervalScoreFormula": _WINKLER_FORMULA,
    }


def _term_structure_state(vix: float, vix3m: float) -> tuple[str, float]:
    ratio = vix / vix3m
    if ratio < TERM_STRUCTURE_CONTANGO_MAX:
        return "contango", ratio
    if ratio > TERM_STRUCTURE_INVERTED_MIN:
        return "inverted", ratio
    return "flat", ratio


def _grade_extended_metric(
    conn: sqlite3.Connection,
    check: dict[str, Any],
    base: dict[str, Any],
    window_sessions: list[str],
    latest_market_session: str | None,
) -> dict[str, Any]:
    metric = check["metric"]
    symbol = check["symbol"]
    horizon = check["horizonSessions"]
    anchor_used = window_sessions[0]
    expected_obs = window_sessions[-1]
    nom_cov = check["nominalCoverage"]

    if metric == "fundamental_metric_within_range":
        f_metric = check["fundamentalMetric"]
        deadline = check.get("deadlineSession")
        try:
            loaded = FN.load_fundamentals(ticker=symbol, include_history=True)
        except ValueError:
            reason = "unknown_fundamental_ticker"
            return {
                **base, "status": "void", "result": None, "observedSession": None, "observedClose": None,
                "anchorClose": None, "reason": reason,
                "source_ref": _build_source_ref(check=check, status="void", result=None, reason=reason, anchor_used=anchor_used, observed_session=None, bars_for_hash=[]),
                "intervalEvaluation": None, "baselineComparison": None,
                "comparability": {"status": "unknown_ticker", "reason": reason}, "observationProvenance": None,
            }
        filings = ((loaded.get("companies") or [{}])[0]).get("history") or []
        prior = [f for f in filings if str(f.get("filed", "")) <= check["anchorSession"]]
        subsequent = [
            f for f in filings
            if str(f.get("filed", "")) > check["anchorSession"]
            and (deadline is None or str(f.get("filed", "")) <= deadline)
        ]
        if not subsequent:
            if deadline and latest_market_session and latest_market_session > deadline:
                reason = "no_filing_before_deadline"
                st = "void"
            else:
                reason = "awaiting_next_sec_filing"
                st = "pending"
            return {
                **base, "status": st, "result": None, "observedSession": None, "observedClose": None,
                "anchorClose": None, "reason": reason,
                "source_ref": _build_source_ref(check=check, status=st, result=None, reason=reason, anchor_used=anchor_used, observed_session=None, bars_for_hash=[]),
                "intervalEvaluation": None, "baselineComparison": None,
                "comparability": {"status": reason}, "observationProvenance": None,
            }
        target_f = subsequent[0]
        obs_val = (target_f.get("metrics") or {}).get(f_metric)
        if obs_val is None:
            obs_val = (target_f.get("derived") or {}).get(f_metric)
        if obs_val is None:
            reason = "fundamental_metric_missing_in_filing"
            return {
                **base, "status": "void", "result": None, "observedSession": target_f["filed"], "observedClose": None,
                "anchorClose": None, "reason": reason,
                "source_ref": _build_source_ref(check=check, status="void", result=None, reason=reason, anchor_used=anchor_used, observed_session=target_f["filed"], bars_for_hash=[]),
                "intervalEvaluation": None, "baselineComparison": None,
                "comparability": {"status": reason}, "observationProvenance": None,
            }
        obs_f = float(obs_val)
        prior_val = None
        if prior:
            pm = (prior[-1].get("metrics") or {}).get(f_metric)
            pdv = (prior[-1].get("derived") or {}).get(f_metric)
            prior_val = float(pm if pm is not None else pdv) if (pm is not None or pdv is not None) else None
        scale_unit = abs(prior_val) if (prior_val and abs(prior_val) > 1.0 and f_metric in ("revenue", "net_income", "eps_diluted")) else 1.0
        evaluation = _direct_interval_evaluation(
            observed_val=obs_f, lower=check["lower"], upper=check["upper"], nominal_coverage=nom_cov, scale_unit=scale_unit
        )
        result = "pass" if evaluation["covered"] else "fail"
        baseline: dict[str, Any] = {"baselineAvailable": False, "reason": "no_prior_filing_baseline"}
        if prior_val is not None:
            b_half = max(abs(prior_val) * 0.15, 0.05 if scale_unit == 1.0 else abs(prior_val) * 0.15)
            b_ev = _direct_interval_evaluation(
                observed_val=obs_f, lower=prior_val - b_half, upper=prior_val + b_half, nominal_coverage=0.80, scale_unit=scale_unit
            )
            diff = round(evaluation["intervalScore"] - b_ev["intervalScore"], 6)
            baseline = {
                "baselineAvailable": True, "baselineType": "prior_filing_persistence", "baselineMethod": "prior_filing_15pct_band",
                "lower80": round(prior_val - b_half, 6), "upper80": round(prior_val + b_half, 6),
                "widthPct": b_ev["widthPct"], "covered": b_ev["covered"], "intervalScore": b_ev["intervalScore"],
                "intervalScoreDiff": diff, "beatsBaselineOnIntervalScore": diff < 0,
            }
        return {
            **base, "status": "graded", "result": result, "observedSession": target_f["filed"],
            "observedClose": obs_f, "observedValue": obs_f, "anchorClose": prior_val, "reason": None,
            "fundamentalFiling": {"form": target_f.get("form"), "period_end": target_f.get("period_end"), "filed": target_f.get("filed"), "metric": f_metric},
            "source_ref": _build_source_ref(check=check, status="graded", result=result, reason=None, anchor_used=anchor_used, observed_session=target_f["filed"], bars_for_hash=[]),
            "intervalEvaluation": evaluation, "baselineComparison": baseline,
            "comparability": {"status": "verified", "pointInTimeKey": "sec_filed_date"}, "observationProvenance": None,
        }

    if metric == "macro_indicator_within_range":
        m_series = check["macroSeries"]
        dl = check.get("deadlineSession") or expected_obs
        obs_rows = MI.load_macro_grading_series(m_series)
        prior_obs = [r for r in obs_rows if str(r.get("available_at", "")) <= check["anchorSession"]]
        subsequent = [
            r for r in obs_rows
            if str(r.get("available_at", "")) > check["anchorSession"]
            and str(r.get("available_at", "")) <= dl
        ]
        if not subsequent:
            coverage = MI.macro_grading_coverage()
            if dl and latest_market_session and latest_market_session > dl:
                if coverage and coverage > dl:
                    reason = "no_macro_release_before_deadline"
                    st = "void"
                else:
                    # The packaged series stops before the deadline: a release may exist but is not packaged yet.
                    reason = "macro_data_not_packaged_through_deadline"
                    st = "pending"
            else:
                reason = "awaiting_next_alfred_release"
                st = "pending"
            return {
                **base, "macroSeries": m_series, "status": st, "result": None, "observedSession": None, "observedClose": None,
                "anchorClose": prior_obs[-1]["value"] if prior_obs else None, "reason": reason,
                "source_ref": _build_source_ref(check=check, status=st, result=None, reason=reason, anchor_used=anchor_used, observed_session=None, bars_for_hash=[]),
                "intervalEvaluation": None, "baselineComparison": None,
                "comparability": {"status": reason, "pointInTimeKey": "alfred_available_at"}, "observationProvenance": None,
            }
        target_obs = subsequent[-1]
        obs_f = float(target_obs["value"])
        prior_val = float(prior_obs[-1]["value"]) if prior_obs else None
        scale_unit = abs(prior_val) if (prior_val and abs(prior_val) >= 50.0) else 1.0
        evaluation = _direct_interval_evaluation(
            observed_val=obs_f, lower=check["lower"], upper=check["upper"], nominal_coverage=nom_cov, scale_unit=scale_unit
        )
        result = "pass" if evaluation["covered"] else "fail"
        baseline: dict[str, Any] = {"baselineAvailable": False, "reason": "no_prior_alfred_observation"}
        if prior_val is not None:
            b_half = max(abs(prior_val) * 0.15, 0.25 if scale_unit == 1.0 else abs(prior_val) * 0.15)
            b_ev = _direct_interval_evaluation(
                observed_val=obs_f, lower=prior_val - b_half, upper=prior_val + b_half, nominal_coverage=0.80, scale_unit=scale_unit
            )
            diff = round(evaluation["intervalScore"] - b_ev["intervalScore"], 6)
            baseline = {
                "baselineAvailable": True, "baselineType": "prior_alfred_persistence", "baselineMethod": "prior_release_band",
                "lower80": round(prior_val - b_half, 6), "upper80": round(prior_val + b_half, 6),
                "widthPct": b_ev["widthPct"], "covered": b_ev["covered"], "intervalScore": b_ev["intervalScore"],
                "intervalScoreDiff": diff, "beatsBaselineOnIntervalScore": diff < 0,
            }
        return {
            **base, "macroSeries": m_series, "status": "graded", "result": result, "observedSession": target_obs["available_at"],
            "observedClose": obs_f, "observedValue": obs_f, "anchorClose": prior_val, "reason": None,
            "macroRelease": {"series": m_series, "applies_at": target_obs["applies_at"], "available_at": target_obs["available_at"]},
            "source_ref": _build_source_ref(check=check, status="graded", result=result, reason=None, anchor_used=anchor_used, observed_session=target_obs["available_at"], bars_for_hash=[]),
            "intervalEvaluation": evaluation, "baselineComparison": baseline,
            "comparability": {"status": "verified", "pointInTimeKey": "alfred_available_at"}, "observationProvenance": None,
        }

    if not table_present(conn, "price_bars"):
        reason = "price_bars_unavailable"
        return {
            **base, "status": "void", "result": None, "observedSession": None, "observedClose": None,
            "anchorClose": None, "reason": reason,
            "source_ref": _build_source_ref(check=check, status="void", result=None, reason=reason, anchor_used=anchor_used, observed_session=None, bars_for_hash=[]),
            "intervalEvaluation": None, "baselineComparison": None,
            "comparability": {"status": "unavailable", "reason": reason}, "observationProvenance": None,
        }

    if metric == "relative_return_within_range":
        bm = check["benchmarkSymbol"]
        st1, r1, bars1, m1 = _load_valid_window_bars(conn, symbol, window_sessions, latest_market_session)
        if st1:
            return {
                **base, "status": st1, "result": None, "observedSession": None if st1 == "pending" else expected_obs,
                "observedClose": None, "anchorClose": bars1[0][4] if bars1 else None, "reason": r1,
                "source_ref": _build_source_ref(check=check, status=st1, result=None, reason=r1, anchor_used=anchor_used, observed_session=None if st1 == "pending" else expected_obs, bars_for_hash=bars1),
                "intervalEvaluation": None, "baselineComparison": None, "comparability": {"status": r1}, "observationProvenance": None,
            }
        st2, r2, bars2, m2 = _load_valid_window_bars(conn, bm, window_sessions, latest_market_session)
        if st2:
            reason = f"benchmark_{r2}"
            return {
                **base, "status": st2, "result": None, "observedSession": None if st2 == "pending" else expected_obs,
                "observedClose": None, "anchorClose": bars1[0][4], "reason": reason,
                "source_ref": _build_source_ref(check=check, status=st2, result=None, reason=reason, anchor_used=anchor_used, observed_session=None if st2 == "pending" else expected_obs, bars_for_hash=bars1),
                "intervalEvaluation": None, "baselineComparison": None, "comparability": {"status": reason}, "observationProvenance": None,
            }
        rel_obs = (bars1[-1][4] / bars1[0][4] - 1.0) - (bars2[-1][4] / bars2[0][4] - 1.0)
        evaluation = _direct_interval_evaluation(observed_val=rel_obs, lower=check["lower"], upper=check["upper"], nominal_coverage=nom_cov, scale_unit=1.0)
        result = "pass" if evaluation["covered"] else "fail"

        # Pre-anchor excess-return vol baseline
        baseline = {"baselineAvailable": False, "reason": "insufficient_relative_history"}
        h1 = dict((r[0], float(r[1])) for r in session_bars(conn, symbol, columns="close", through=anchor_used, last=VOL_WINDOW + 2))
        h2 = dict((r[0], float(r[1])) for r in session_bars(conn, bm, columns="close", through=anchor_used, last=VOL_WINDOW + 2))
        common_d = sorted(set(h1) & set(h2))
        rel_d = [
            (h1[d2] / h1[d1] - 1.0) - (h2[d2] / h2[d1] - 1.0)
            for d1, d2 in zip(common_d, common_d[1:])
            if abs(h1[d2] / h1[d1] - 1.0) <= MAX_DAILY_MOVE and abs(h2[d2] / h2[d1] - 1.0) <= MAX_DAILY_MOVE
        ]
        if len(rel_d) >= VOL_MIN_OBS:
            sig = statistics.stdev(rel_d[-VOL_WINDOW:])
            half = Z_FOR_80 * sig * math.sqrt(horizon)
            b_ev = _direct_interval_evaluation(observed_val=rel_obs, lower=-half, upper=half, nominal_coverage=0.80, scale_unit=1.0)
            diff = round(evaluation["intervalScore"] - b_ev["intervalScore"], 6)
            baseline = {
                "baselineAvailable": True, "baselineType": "point_in_time_vol_scaled", "baselineMethod": "relative_vol_scaled_80_v1",
                "lower80": round(-half, 6), "upper80": round(half, 6), "widthPct": b_ev["widthPct"],
                "covered": b_ev["covered"], "intervalScore": b_ev["intervalScore"],
                "intervalScoreDiff": diff, "beatsBaselineOnIntervalScore": diff < 0,
            }
        return {
            **base, "benchmarkSymbol": bm, "status": "graded", "result": result, "observedSession": expected_obs,
            "observedClose": round(rel_obs, 6), "observedValue": round(rel_obs, 6), "anchorClose": bars1[0][4], "reason": None,
            "source_ref": _build_source_ref(check=check, status="graded", result=result, reason=None, anchor_used=anchor_used, observed_session=expected_obs, bars_for_hash=bars1 + bars2),
            "intervalEvaluation": evaluation, "baselineComparison": baseline,
            "comparability": {"status": "verified", "maxAbsDailyMove": round(max(m1, m2), 6)},
            "observationProvenance": _observation_provenance(conn, symbol=symbol, anchor_used=anchor_used, observed_session=expected_obs),
        }

    if metric == "vix_within_range":
        st, rsn, bars, max_m = _load_valid_window_bars(conn, "^VIX", window_sessions, latest_market_session)
        if st:
            return {
                **base, "status": st, "result": None, "observedSession": None if st == "pending" else expected_obs,
                "observedClose": None, "anchorClose": bars[0][4] if bars else None, "reason": rsn,
                "source_ref": _build_source_ref(check=check, status=st, result=None, reason=rsn, anchor_used=anchor_used, observed_session=None if st == "pending" else expected_obs, bars_for_hash=bars),
                "intervalEvaluation": None, "baselineComparison": None, "comparability": {"status": rsn}, "observationProvenance": None,
            }
        a_close, o_close = bars[0][4], bars[-1][4]
        evaluation = _compute_interval_evaluation(anchor_close=a_close, observed_close=o_close, lower=check["lower"], upper=check["upper"], nominal_coverage=nom_cov)
        result = "pass" if evaluation["covered"] else "fail"
        baseline = _baseline_comparison(conn, symbol="^VIX", anchor_used=anchor_used, horizon=horizon, anchor_close=a_close, observed_close=o_close, agent_width_pct=evaluation["widthPct"], agent_interval_score=evaluation["intervalScore"], nominal_coverage=nom_cov)
        return {
            **base, "status": "graded", "result": result, "observedSession": expected_obs, "observedClose": o_close,
            "observedValue": o_close, "anchorClose": a_close, "reason": None,
            "source_ref": _build_source_ref(check=check, status="graded", result=result, reason=None, anchor_used=anchor_used, observed_session=expected_obs, bars_for_hash=bars),
            "intervalEvaluation": evaluation, "baselineComparison": baseline,
            "comparability": {"status": "verified", "maxAbsDailyMove": round(max_m, 6)},
            "observationProvenance": _observation_provenance(conn, symbol="^VIX", anchor_used=anchor_used, observed_session=expected_obs),
        }

    if metric == "vix_term_structure_state":
        st1, r1, b_vix, _ = _load_valid_window_bars(conn, "^VIX", window_sessions, latest_market_session)
        if st1:
            return {
                **base, "status": st1, "result": None, "observedSession": None if st1 == "pending" else expected_obs,
                "observedClose": None, "anchorClose": None, "reason": r1,
                "source_ref": _build_source_ref(check=check, status=st1, result=None, reason=r1, anchor_used=anchor_used, observed_session=None if st1 == "pending" else expected_obs, bars_for_hash=b_vix),
                "intervalEvaluation": None, "probabilisticEvaluation": None, "baselineComparison": None,
                "comparability": {"status": r1}, "observationProvenance": None,
            }
        st2, r2, b_vxv, _ = _load_valid_window_bars(conn, "^VIX3M", window_sessions, latest_market_session)
        if st2:
            reason = f"vix3m_{r2}"
            return {
                **base, "status": st2, "result": None, "observedSession": None if st2 == "pending" else expected_obs,
                "observedClose": None, "anchorClose": None, "reason": reason,
                "source_ref": _build_source_ref(check=check, status=st2, result=None, reason=reason, anchor_used=anchor_used, observed_session=None if st2 == "pending" else expected_obs, bars_for_hash=b_vix),
                "intervalEvaluation": None, "probabilisticEvaluation": None, "baselineComparison": None,
                "comparability": {"status": reason}, "observationProvenance": None,
            }
        obs_state, obs_ratio = _term_structure_state(b_vix[-1][4], b_vxv[-1][4])
        exp_state = check["expectedState"]
        p_pred = float(check["predictedProbability"])
        y = 1.0 if obs_state == exp_state else 0.0
        brier = (p_pred - y) ** 2
        result = "pass" if obs_state == exp_state else "fail"

        # Historical base-rate probability strictly <= anchor_used
        hv = dict((r[0], float(r[1])) for r in session_bars(conn, "^VIX", columns="close", through=anchor_used, last=252))
        h3 = dict((r[0], float(r[1])) for r in session_bars(conn, "^VIX3M", columns="close", through=anchor_used, last=252))
        cd = [d for d in sorted(set(hv) & set(h3)) if h3[d] > 0]
        base_p = (
            sum(1 for d in cd if _term_structure_state(hv[d], h3[d])[0] == exp_state) / len(cd)
            if len(cd) >= 60 else 1.0 / 3.0
        )
        b_brier = (base_p - y) ** 2
        brier_diff = round(brier - b_brier, 6)
        return {
            **base, "expectedState": exp_state, "observedState": obs_state, "observedRatio": round(obs_ratio, 4),
            "status": "graded", "result": result, "observedSession": expected_obs, "observedClose": round(obs_ratio, 4),
            "anchorClose": round(b_vix[0][4] / b_vxv[0][4], 4), "reason": None,
            "source_ref": _build_source_ref(check=check, status="graded", result=result, reason=None, anchor_used=anchor_used, observed_session=expected_obs, bars_for_hash=b_vix + b_vxv),
            "intervalEvaluation": None,
            "probabilisticEvaluation": {"expectedState": exp_state, "observedState": obs_state, "predictedProbability": round(p_pred, 4), "outcome": int(y), "brierScore": round(brier, 6)},
            "baselineComparison": {
                "baselineAvailable": True, "baselineType": "historical_state_base_rate",
                "baselineMethod": "vix_term_base_rate_v1", "baselineProbability": round(base_p, 4),
                "baselineBrierScore": round(b_brier, 6), "brierScoreDiff": brier_diff,
                "beatsBaselineOnBrier": brier_diff < 0,
            },
            "comparability": {"status": "verified", "sessionsChecked": len(b_vix)},
            "observationProvenance": _observation_provenance(conn, symbol="^VIX", anchor_used=anchor_used, observed_session=expected_obs),
        }

    # realized_vol_within_range
    st, rsn, bars, max_m = _load_valid_window_bars(conn, symbol, window_sessions, latest_market_session)
    if st:
        return {
            **base, "status": st, "result": None, "observedSession": None if st == "pending" else expected_obs,
            "observedClose": None, "anchorClose": bars[0][4] if bars else None, "reason": rsn,
            "source_ref": _build_source_ref(check=check, status=st, result=None, reason=rsn, anchor_used=anchor_used, observed_session=None if st == "pending" else expected_obs, bars_for_hash=bars),
            "intervalEvaluation": None, "baselineComparison": None, "comparability": {"status": rsn}, "observationProvenance": None,
        }
    trail_obs = session_bars(conn, symbol, columns="close", through=expected_obs, last=22)
    if len(trail_obs) < 22:
        reason = "insufficient_bars_for_realized_vol"
        return {
            **base, "status": "void", "result": None, "observedSession": expected_obs, "observedClose": None,
            "anchorClose": bars[0][4], "reason": reason,
            "source_ref": _build_source_ref(check=check, status="void", result=None, reason=reason, anchor_used=anchor_used, observed_session=expected_obs, bars_for_hash=bars),
            "intervalEvaluation": None, "baselineComparison": None, "comparability": {"status": reason}, "observationProvenance": None,
        }
    rets21 = [float(b[1]) / float(a[1]) - 1.0 for a, b in zip(trail_obs, trail_obs[1:]) if abs(float(b[1]) / float(a[1]) - 1.0) <= MAX_DAILY_MOVE]
    if len(rets21) < 15:
        reason = "corporate_action_discontinuity"
        return {
            **base, "status": "void", "result": None, "observedSession": expected_obs, "observedClose": None,
            "anchorClose": bars[0][4], "reason": reason,
            "source_ref": _build_source_ref(check=check, status="void", result=None, reason=reason, anchor_used=anchor_used, observed_session=expected_obs, bars_for_hash=bars),
            "intervalEvaluation": None, "baselineComparison": None, "comparability": {"status": reason}, "observationProvenance": None,
        }
    obs_rv21 = statistics.stdev(rets21) * math.sqrt(252.0)

    trail_anc = session_bars(conn, symbol, columns="close", through=anchor_used, last=22)
    anc_rets = [float(b[1]) / float(a[1]) - 1.0 for a, b in zip(trail_anc, trail_anc[1:]) if abs(float(b[1]) / float(a[1]) - 1.0) <= MAX_DAILY_MOVE]
    anc_rv21 = (statistics.stdev(anc_rets) * math.sqrt(252.0)) if len(anc_rets) >= 15 else 1.0

    evaluation = _direct_interval_evaluation(
        observed_val=obs_rv21, lower=check["lower"], upper=check["upper"], nominal_coverage=nom_cov, scale_unit=anc_rv21
    )
    result = "pass" if evaluation["covered"] else "fail"
    baseline = {"baselineAvailable": False, "reason": "insufficient_anchor_rv_history"}
    if len(anc_rets) >= 15 and anc_rv21 > 1e-6:
        b_ev = _direct_interval_evaluation(
            observed_val=obs_rv21, lower=anc_rv21 * 0.70, upper=anc_rv21 * 1.30, nominal_coverage=0.80, scale_unit=anc_rv21
        )
        diff = round(evaluation["intervalScore"] - b_ev["intervalScore"], 6)
        baseline = {
            "baselineAvailable": True, "baselineType": "point_in_time_rv_persistence", "baselineMethod": "rv_persistence_80_v1",
            "lower80": round(anc_rv21 * 0.70, 6), "upper80": round(anc_rv21 * 1.30, 6),
            "widthPct": b_ev["widthPct"], "covered": b_ev["covered"], "intervalScore": b_ev["intervalScore"],
            "intervalScoreDiff": diff, "beatsBaselineOnIntervalScore": diff < 0,
        }
    return {
        **base, "status": "graded", "result": result, "observedSession": expected_obs, "observedClose": round(obs_rv21, 6),
        "observedValue": round(obs_rv21, 6), "anchorClose": round(anc_rv21, 6) if len(anc_rets) >= 15 else None, "reason": None,
        "source_ref": _build_source_ref(check=check, status="graded", result=result, reason=None, anchor_used=anchor_used, observed_session=expected_obs, bars_for_hash=bars),
        "intervalEvaluation": evaluation, "baselineComparison": baseline,
        "comparability": {"status": "verified", "maxAbsDailyMove": round(max_m, 6)},
        "observationProvenance": _observation_provenance(conn, symbol=symbol, anchor_used=anchor_used, observed_session=expected_obs),
    }


def _grade_single_check(
    conn: sqlite3.Connection,
    check: dict[str, Any],
    latest_market_session: str | None,
) -> dict[str, Any]:
    symbol = check["symbol"]
    horizon = check["horizonSessions"]
    cal = _resolve_sessions(check["anchorSession"], horizon)
    if cal["error"]:
        reason = str(cal["error"])
        anchor_used = cal.get("anchorSessionUsed")
        base = _base_grade_envelope(
            check=check,
            anchor_used=anchor_used,
            anchor_adjusted=bool(cal.get("anchorAdjusted", False)),
            adjustment_rule=cal.get("adjustmentRule"),
            expected_obs=None,
        )
        return {
            **base,
            "status": "void",
            "result": None,
            "observedSession": None,
            "observedClose": None,
            "anchorClose": None,
            "reason": reason,
            "source_ref": _build_source_ref(
                check=check, status="void", result=None, reason=reason,
                anchor_used=anchor_used, observed_session=None, bars_for_hash=[],
            ),
            "intervalEvaluation": None,
            "baselineComparison": None,
            "comparability": {"status": "calendar_out_of_range", "reason": reason},
            "observationProvenance": None,
        }

    anchor_used = cal["anchorSessionUsed"]
    expected_obs = cal["expectedObservedSession"]
    window_sessions: list[str] = cal["windowSessions"]
    base = _base_grade_envelope(
        check=check,
        anchor_used=anchor_used,
        anchor_adjusted=bool(cal["anchorAdjusted"]),
        adjustment_rule=cal["adjustmentRule"],
        expected_obs=expected_obs,
    )

    if check["metric"] != "close_within_range":
        return _grade_extended_metric(conn, check, base, window_sessions, latest_market_session)

    if not table_present(conn, "price_bars"):
        reason = "price_bars_unavailable"
        return {
            **base,
            "status": "void",
            "result": None,
            "observedSession": None,
            "observedClose": None,
            "anchorClose": None,
            "reason": reason,
            "source_ref": _build_source_ref(
                check=check, status="void", result=None, reason=reason,
                anchor_used=anchor_used, observed_session=None, bars_for_hash=[],
            ),
            "intervalEvaluation": None,
            "baselineComparison": None,
            "comparability": {"status": "unavailable", "reason": reason},
            "observationProvenance": None,
        }

    if not session_bars(conn, symbol, columns="close", last=1):
        reason = "unknown_symbol"
        return {
            **base,
            "status": "void",
            "result": None,
            "observedSession": None,
            "observedClose": None,
            "anchorClose": None,
            "reason": reason,
            "source_ref": _build_source_ref(
                check=check, status="void", result=None, reason=reason,
                anchor_used=anchor_used, observed_session=None, bars_for_hash=[],
            ),
            "intervalEvaluation": None,
            "baselineComparison": None,
            "comparability": {"status": "unknown_symbol", "reason": reason},
            "observationProvenance": None,
        }

    raw_bars = session_bars(
        conn,
        symbol,
        columns="open, high, low, close, volume",
        since=anchor_used,
        through=expected_obs,
    )
    bar_lists = [[d, float(o), float(h), float(l), float(c), float(v)] for d, o, h, l, c, v in raw_bars]
    by_date = {b[0]: b for b in bar_lists}
    anchor_close_if_present = by_date[anchor_used][4] if anchor_used in by_date else None

    if latest_market_session is None or expected_obs > latest_market_session:
        elapsed = sum(1 for d in window_sessions[1:] if d in by_date)
        reason = "horizon_not_yet_matured"
        return {
            **base,
            "status": "pending",
            "result": None,
            "observedSession": None,
            "observedClose": None,
            "anchorClose": anchor_close_if_present,
            "reason": reason,
            "pendingProgress": {
                "sessionsElapsed": elapsed,
                "sessionsRemaining": horizon - elapsed,
                "latestMarketSession": latest_market_session,
            },
            "source_ref": _build_source_ref(
                check=check, status="pending", result=None, reason=reason,
                anchor_used=anchor_used, observed_session=None, bars_for_hash=bar_lists,
            ),
            "intervalEvaluation": None,
            "baselineComparison": None,
            "comparability": {"status": "pending_maturity"},
            "observationProvenance": _observation_provenance(
                conn, symbol=symbol, anchor_used=anchor_used, observed_session=None
            ),
        }

    if expected_obs not in by_date:
        # Handle same-day ingestion lag gracefully when the market has reached expected_obs
        # but the symbol's close bar for that session has not been persisted yet.
        prev_present = len(window_sessions) < 2 or window_sessions[-2] in by_date
        if expected_obs == latest_market_session and prev_present:
            reason = "observed_session_bar_pending"
            return {
                **base,
                "status": "pending",
                "result": None,
                "observedSession": None,
                "observedClose": None,
                "anchorClose": anchor_close_if_present,
                "reason": reason,
                "pendingProgress": {
                    "sessionsElapsed": horizon - 1,
                    "sessionsRemaining": 1,
                    "latestMarketSession": latest_market_session,
                },
                "source_ref": _build_source_ref(
                    check=check, status="pending", result=None, reason=reason,
                    anchor_used=anchor_used, observed_session=None, bars_for_hash=bar_lists,
                ),
                "intervalEvaluation": None,
                "baselineComparison": None,
                "comparability": {"status": "pending_bar_ingestion"},
                "observationProvenance": _observation_provenance(
                    conn, symbol=symbol, anchor_used=anchor_used, observed_session=None
                ),
            }
        reason = "missing_observed_session_bar"
        return {
            **base,
            "status": "void",
            "result": None,
            "observedSession": expected_obs,
            "observedClose": None,
            "anchorClose": anchor_close_if_present,
            "reason": reason,
            "source_ref": _build_source_ref(
                check=check, status="void", result=None, reason=reason,
                anchor_used=anchor_used, observed_session=expected_obs, bars_for_hash=bar_lists,
            ),
            "intervalEvaluation": None,
            "baselineComparison": None,
            "comparability": {"status": "missing_observed_bar", "expectedObservedSession": expected_obs},
            "observationProvenance": _observation_provenance(
                conn, symbol=symbol, anchor_used=anchor_used, observed_session=expected_obs
            ),
        }

    if anchor_used not in by_date:
        reason = "missing_anchor_session_bar"
        return {
            **base,
            "status": "void",
            "result": None,
            "observedSession": expected_obs,
            "observedClose": by_date[expected_obs][4],
            "anchorClose": None,
            "reason": reason,
            "source_ref": _build_source_ref(
                check=check, status="void", result=None, reason=reason,
                anchor_used=anchor_used, observed_session=expected_obs, bars_for_hash=bar_lists,
            ),
            "intervalEvaluation": None,
            "baselineComparison": None,
            "comparability": {"status": "missing_anchor_bar", "anchorSessionUsed": anchor_used},
            "observationProvenance": _observation_provenance(
                conn, symbol=symbol, anchor_used=anchor_used, observed_session=expected_obs
            ),
        }

    missing_sessions = [d for d in window_sessions if d not in by_date]
    if missing_sessions:
        reason = "missing_intermediate_sessions"
        return {
            **base,
            "status": "void",
            "result": None,
            "observedSession": expected_obs,
            "observedClose": by_date[expected_obs][4],
            "anchorClose": anchor_close_if_present,
            "reason": reason,
            "source_ref": _build_source_ref(
                check=check, status="void", result=None, reason=reason,
                anchor_used=anchor_used, observed_session=expected_obs, bars_for_hash=bar_lists,
            ),
            "intervalEvaluation": None,
            "baselineComparison": None,
            "comparability": {"status": "missing_sessions", "missingSessions": missing_sessions},
            "observationProvenance": _observation_provenance(
                conn, symbol=symbol, anchor_used=anchor_used, observed_session=expected_obs
            ),
        }

    ordered_bars = [by_date[d] for d in window_sessions]
    if any(not _valid_ohlcv(b) for b in ordered_bars):
        reason = "invalid_bar_data"
        return {
            **base,
            "status": "void",
            "result": None,
            "observedSession": expected_obs,
            "observedClose": None,
            "anchorClose": None,
            "reason": reason,
            "source_ref": _build_source_ref(
                check=check, status="void", result=None, reason=reason,
                anchor_used=anchor_used, observed_session=expected_obs, bars_for_hash=ordered_bars,
            ),
            "intervalEvaluation": None,
            "baselineComparison": None,
            "comparability": {"status": "invalid_ohlcv"},
            "observationProvenance": _observation_provenance(
                conn, symbol=symbol, anchor_used=anchor_used, observed_session=expected_obs
            ),
        }

    daily_returns = [
        (b[0], b[4] / a[4] - 1.0)
        for a, b in zip(ordered_bars, ordered_bars[1:])
    ]
    max_abs_move = max((abs(r) for _, r in daily_returns), default=0.0)
    discontinuities = [
        {"session": sess, "dailyReturn": round(ret, 6)}
        for sess, ret in daily_returns
        if abs(ret) > MAX_DAILY_MOVE
    ]
    if discontinuities:
        reason = "corporate_action_discontinuity"
        return {
            **base,
            "status": "void",
            "result": None,
            "observedSession": expected_obs,
            "observedClose": ordered_bars[-1][4],
            "anchorClose": ordered_bars[0][4],
            "reason": reason,
            "source_ref": _build_source_ref(
                check=check, status="void", result=None, reason=reason,
                anchor_used=anchor_used, observed_session=expected_obs, bars_for_hash=ordered_bars,
            ),
            "intervalEvaluation": None,
            "baselineComparison": None,
            "comparability": {
                "status": "discontinuity_detected",
                "maxAbsDailyMove": round(max_abs_move, 6),
                "threshold": MAX_DAILY_MOVE,
                "discontinuitySessions": discontinuities,
            },
            "observationProvenance": _observation_provenance(
                conn, symbol=symbol, anchor_used=anchor_used, observed_session=expected_obs
            ),
        }

    anchor_close = ordered_bars[0][4]
    observed_close = ordered_bars[-1][4]
    evaluation = _compute_interval_evaluation(
        anchor_close=anchor_close,
        observed_close=observed_close,
        lower=check["lower"],
        upper=check["upper"],
        nominal_coverage=check["nominalCoverage"],
    )
    result = "pass" if evaluation["covered"] else "fail"
    baseline = _baseline_comparison(
        conn,
        symbol=symbol,
        anchor_used=anchor_used,
        horizon=horizon,
        anchor_close=anchor_close,
        observed_close=observed_close,
        agent_width_pct=evaluation["widthPct"],
        agent_interval_score=evaluation["intervalScore"],
        nominal_coverage=check["nominalCoverage"],
    )
    prov = _observation_provenance(
        conn, symbol=symbol, anchor_used=anchor_used, observed_session=expected_obs
    )
    return {
        **base,
        "status": "graded",
        "result": result,
        "observedSession": expected_obs,
        "observedClose": observed_close,
        "anchorClose": anchor_close,
        "reason": None,
        "source_ref": _build_source_ref(
            check=check, status="graded", result=result, reason=None,
            anchor_used=anchor_used, observed_session=expected_obs, bars_for_hash=ordered_bars,
        ),
        "intervalEvaluation": evaluation,
        "baselineComparison": baseline,
        "comparability": {
            "status": "verified",
            "sessionsChecked": len(ordered_bars),
            "maxAbsDailyMove": round(max_abs_move, 6),
            "threshold": MAX_DAILY_MOVE,
        },
        "observationProvenance": prov,
    }


def _summarize_subset(items: list[dict[str, Any]]) -> dict[str, Any]:
    graded = [g for g in items if g["status"] == "graded"]
    pending = [g for g in items if g["status"] == "pending"]
    voided = [g for g in items if g["status"] == "void"]
    passes = [g for g in graded if g["result"] == "pass"]
    fails = [g for g in graded if g["result"] == "fail"]

    summary: dict[str, Any] = {
        "total": len(items),
        "gradedCount": len(graded),
        "pendingCount": len(pending),
        "voidCount": len(voided),
        "passCount": len(passes),
        "failCount": len(fails),
        "coverage": round(len(passes) / len(graded), 6) if graded else None,
        "meanWidthPct": None,
        "medianWidthPct": None,
        "meanIntervalScore": None,
        "brierCount": 0,
        "meanBrierScore": None,
        "baselineMeanBrierScore": None,
        "meanBrierScoreDiff": None,
        "baselineMatchedCount": 0,
        "baselineCoverage": None,
        "baselineMeanWidthPct": None,
        "baselineMeanIntervalScore": None,
        "meanIntervalScoreDiff": None,
    }
    if not graded:
        return summary

    interval_graded = [g for g in graded if isinstance(g.get("intervalEvaluation"), dict)]
    if interval_graded:
        widths = [float(g["intervalEvaluation"]["widthPct"]) for g in interval_graded]
        scores = [float(g["intervalEvaluation"]["intervalScore"]) for g in interval_graded]
        summary["meanWidthPct"] = round(sum(widths) / len(widths), 6)
        summary["medianWidthPct"] = round(float(statistics.median(widths)), 6)
        summary["meanIntervalScore"] = round(sum(scores) / len(scores), 6)

    prob_graded = [g for g in graded if isinstance(g.get("probabilisticEvaluation"), dict)]
    if prob_graded:
        summary["brierCount"] = len(prob_graded)
        briers = [float(g["probabilisticEvaluation"]["brierScore"]) for g in prob_graded]
        summary["meanBrierScore"] = round(sum(briers) / len(briers), 6)
        b_briers = [
            float(g["baselineComparison"]["baselineBrierScore"])
            for g in prob_graded
            if isinstance(g.get("baselineComparison"), dict) and g["baselineComparison"].get("baselineBrierScore") is not None
        ]
        b_diffs = [
            float(g["baselineComparison"]["brierScoreDiff"])
            for g in prob_graded
            if isinstance(g.get("baselineComparison"), dict) and g["baselineComparison"].get("brierScoreDiff") is not None
        ]
        if b_briers:
            summary["baselineMeanBrierScore"] = round(sum(b_briers) / len(b_briers), 6)
        if b_diffs:
            summary["meanBrierScoreDiff"] = round(sum(b_diffs) / len(b_diffs), 6)

    with_base = [
        g for g in interval_graded
        if isinstance(g.get("baselineComparison"), dict) and g["baselineComparison"].get("baselineAvailable")
    ]
    if with_base:
        summary["baselineMatchedCount"] = len(with_base)
        b_covs = [1.0 if g["baselineComparison"]["covered"] else 0.0 for g in with_base]
        b_widths = [float(g["baselineComparison"]["widthPct"]) for g in with_base]
        b_scores = [float(g["baselineComparison"]["intervalScore"]) for g in with_base]
        diffs = [
            float(g["baselineComparison"]["intervalScoreDiff"])
            for g in with_base
            if g["baselineComparison"].get("intervalScoreDiff") is not None
        ]
        summary["baselineCoverage"] = round(sum(b_covs) / len(with_base), 6)
        summary["baselineMeanWidthPct"] = round(sum(b_widths) / len(with_base), 6)
        summary["baselineMeanIntervalScore"] = round(sum(b_scores) / len(with_base), 6)
        if diffs:
            summary["meanIntervalScoreDiff"] = round(sum(diffs) / len(diffs), 6)
    return summary


def _summarize_grades(grades: list[dict[str, Any]]) -> dict[str, Any]:
    overall = _summarize_subset(grades)
    by_basis: dict[str, dict[str, Any]] = {}
    for basis in ("confirmed", "estimated", "unspecified"):
        sub = [g for g in grades if g.get("anchorBasis") == basis]
        if sub:
            by_basis[basis] = _summarize_subset(sub)
    return {**overall, "byAnchorBasis": by_basis}


def grade_checks(conn: sqlite3.Connection, payload: Any) -> dict[str, Any]:
    """Grade a batch of structured expectation checks against canonical Alpha Engine data."""
    checks = validate_request(payload)
    latest_market_session = _latest_market_session(conn)
    grades = [_grade_single_check(conn, check, latest_market_session) for check in checks]
    return {
        "contract": CONTRACT,
        "calendarVersion": CALENDAR_VERSION,
        "supportedMetrics": sorted(SUPPORTED_METRICS),
        "latestMarketSession": latest_market_session,
        "grades": grades,
        "aggregate": _summarize_grades(grades),
        "governance": {
            "stateless": True,
            "mutatesDatabase": False,
            "holdoutUsed": False,
            "agentHoldoutAccess": "forbidden",
            "holdoutLockFrom": LOCK_FROM,
        },
    }
