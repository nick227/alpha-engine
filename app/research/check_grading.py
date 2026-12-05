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
from app.internal_read_v1.research_console.common import table_present
from app.market_data.bars_store import session_bars
from app.market_data.simulation_observations import CALENDAR, SESSIONS, read as read_sim_observation
from app.research.lab_rules import LOCK_FROM
from app.research_publication.contract import bars_fingerprint, canonical, sha256_hex

CONTRACT = "alpha-engine-check-grades/v1"
CALENDAR_VERSION = str(CALENDAR["version"])
SESSION_DATES: list[str] = [str(row[0]) for row in SESSIONS]
SESSION_INDEX: dict[str, int] = {d: i for i, d in enumerate(SESSION_DATES)}

MAX_BATCH_SIZE = 100
MIN_HORIZON = 1
MAX_HORIZON = 63
DEFAULT_NOMINAL_COVERAGE = 0.80
SUPPORTED_METRICS = frozenset({"close_within_range"})
VALID_ANCHOR_BASES = frozenset({"confirmed", "estimated", "unspecified"})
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

        lower_raw, upper_raw = item.get("lower"), item.get("upper")
        if not _is_real_number(lower_raw) or not _is_real_number(upper_raw):
            raise CheckGradingInputError(f"checks[{idx}].lower and upper must be finite numbers")
        lower, upper = float(lower_raw), float(upper_raw)
        if lower <= 0.0 or lower >= upper:
            raise CheckGradingInputError(f"checks[{idx}] requires 0 < lower < upper")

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
        "baselineMatchedCount": 0,
        "baselineCoverage": None,
        "baselineMeanWidthPct": None,
        "baselineMeanIntervalScore": None,
        "meanIntervalScoreDiff": None,
    }
    if not graded:
        return summary

    widths = [float(g["intervalEvaluation"]["widthPct"]) for g in graded]
    scores = [float(g["intervalEvaluation"]["intervalScore"]) for g in graded]
    summary["meanWidthPct"] = round(sum(widths) / len(widths), 6)
    summary["medianWidthPct"] = round(float(statistics.median(widths)), 6)
    summary["meanIntervalScore"] = round(sum(scores) / len(scores), 6)

    with_base = [
        g for g in graded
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
