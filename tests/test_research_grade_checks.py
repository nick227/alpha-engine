"""Regression tests for stateless expectation grading (`POST /api/research/grade-checks`)."""
from __future__ import annotations

from datetime import datetime, timezone
import math
import sqlite3
from types import SimpleNamespace

import numpy as np
import pandas as pd
import pytest

from app.forecast import price_range as PR
from app.forecast.range_shadow import METHOD_TWOPART
from app.market_data.simulation_observations import SESSIONS, capture as capture_sim_obs
from app.research import check_grading as CG
from app.research.lab import ALPHA, _per_date


def _create_db() -> sqlite3.Connection:
    conn = sqlite3.connect(":memory:", check_same_thread=False)
    PR.ensure_schema(conn)
    conn.execute(
        "CREATE TABLE price_bars ("
        "tenant_id TEXT, ticker TEXT, timeframe TEXT, timestamp TEXT, "
        "open REAL, high REAL, low REAL, close REAL, volume REAL)"
    )
    return conn


def _insert_bars(
    conn: sqlite3.Connection,
    symbol: str,
    sessions: list[str],
    closes: list[float],
    *,
    ts_suffix: str = "T00:00:00+00:00",
) -> None:
    for d, c in zip(sessions, closes):
        conn.execute(
            "INSERT INTO price_bars VALUES ('default', ?, '1d', ?, ?, ?, ?, ?, 100000)",
            (symbol, f"{d}{ts_suffix}", c * 0.995, c * 1.01, c * 0.99, c),
        )


def _nyse_slice(start_inclusive: str, count: int) -> list[str]:
    start_idx = CG.SESSION_DATES.index(start_inclusive)
    return CG.SESSION_DATES[start_idx : start_idx + count]


def test_deterministic_pass_fail_and_canonical_session_rank_precedence() -> None:
    conn = _create_db()
    sessions = _nyse_slice("2026-11-02", 20)
    # 2026-11-02 .. 2026-11-09 (5 sessions later)
    closes = [100.0 + i for i in range(len(sessions))]
    _insert_bars(conn, "SPY", sessions, [500.0 + i for i in range(len(sessions))])
    _insert_bars(conn, "ORCL", sessions, closes)

    # Inject corrupt legacy bare-date & intraday rows on the observed date (index 5 = close 105.0);
    # canonical T00:00:00+00:00 row must win via session_bars / pick_sessions.
    obs_date = sessions[5]
    conn.execute(
        "INSERT INTO price_bars VALUES ('default', 'ORCL', '1d', ?, 999, 999, 999, 999, 1)",
        (obs_date,),
    )
    conn.execute(
        "INSERT INTO price_bars VALUES ('default', 'ORCL', '1d', ?, 1, 2, 1, 1.5, 1)",
        (f"{obs_date}T16:00:00-05:00",),
    )
    conn.commit()

    # Exact match with lab._per_date Winkler interval score
    anchor_date = sessions[0]
    anchor_close = closes[0]  # 100.0
    observed_close = closes[5]  # 105.0

    res = CG.grade_checks(
        conn,
        {
            "checks": [
                {
                    "id": "c_pass",
                    "symbol": "orcl",
                    "metric": "close_within_range",
                    "anchorSession": anchor_date,
                    "anchorBasis": "confirmed",
                    "horizonSessions": 5,
                    "lower": 95.0,
                    "upper": 108.0,
                },
                {
                    "id": "c_fail_below_upper",
                    "symbol": "ORCL",
                    "metric": "close_within_range",
                    "anchorSession": anchor_date,
                    "anchorBasis": "confirmed",
                    "horizonSessions": 5,
                    "lower": 95.0,
                    "upper": 103.0,
                },
                {
                    "id": "c_fail_above_lower",
                    "symbol": "ORCL",
                    "metric": "close_within_range",
                    "anchorSession": anchor_date,
                    "anchorBasis": "confirmed",
                    "horizonSessions": 5,
                    "lower": 107.0,
                    "upper": 115.0,
                },
            ]
        },
    )

    assert res["contract"] == "alpha-engine-check-grades/v1"
    assert res["calendarVersion"] == "xnys_2020_2028_v1"
    assert res["governance"] == {
        "stateless": True,
        "mutatesDatabase": False,
        "holdoutUsed": False,
        "agentHoldoutAccess": "forbidden",
        "holdoutLockFrom": "2026-05-28",
    }

    by_id = {g["id"]: g for g in res["grades"]}
    g_pass = by_id["c_pass"]
    assert g_pass["status"] == "graded"
    assert g_pass["result"] == "pass"
    assert g_pass["symbol"] == "ORCL"
    assert g_pass["observedSession"] == obs_date
    assert g_pass["observedClose"] == pytest.approx(observed_close)
    assert g_pass["anchorClose"] == pytest.approx(anchor_close)
    assert g_pass["anchorAdjusted"] is False
    assert g_pass["source_ref"].startswith("alpha-engine:check-grade:")

    # Verify Winkler score against lab._per_date exact implementation
    for check_id, lo, hi in [("c_pass", 95.0, 108.0), ("c_fail_below_upper", 95.0, 103.0), ("c_fail_above_lower", 107.0, 115.0)]:
        r_lo = lo / anchor_close - 1.0
        r_hi = hi / anchor_close - 1.0
        r_obs = observed_close / anchor_close - 1.0
        oof = pd.DataFrame([{"d": anchor_date, "lo": r_lo, "hi": r_hi, "ret": r_obs}])
        expected_winkler = float(_per_date(oof, "range").iloc[0])
        assert ALPHA == pytest.approx(0.20)
        assert by_id[check_id]["intervalEvaluation"]["intervalScore"] == pytest.approx(expected_winkler, abs=1e-6)

    assert by_id["c_fail_below_upper"]["result"] == "fail"
    assert by_id["c_fail_below_upper"]["intervalEvaluation"]["missDirection"] == "above"
    assert by_id["c_fail_below_upper"]["intervalEvaluation"]["intervalScoreMissPenalty"] > 0

    assert by_id["c_fail_above_lower"]["result"] == "fail"
    assert by_id["c_fail_above_lower"]["intervalEvaluation"]["missDirection"] == "below"


def test_nyse_calendar_weekend_and_holiday_anchor_adjustment() -> None:
    conn = _create_db()
    # Cover Nov 16 .. Dec 10, 2026 (includes Saturday Nov 21 and Thanksgiving Thursday Nov 26)
    sessions = _nyse_slice("2026-11-16", 18)
    closes = [100.0 + i * 0.5 for i in range(len(sessions))]
    _insert_bars(conn, "SPY", sessions, [600.0 + i for i in range(len(sessions))])
    _insert_bars(conn, "AAPL", sessions, closes)
    conn.commit()

    assert "2026-11-21" not in CG.SESSION_INDEX  # Saturday
    assert "2026-11-26" not in CG.SESSION_INDEX  # Thanksgiving NYSE holiday
    assert "2026-11-23" in CG.SESSION_INDEX
    assert "2026-11-27" in CG.SESSION_INDEX

    res = CG.grade_checks(
        conn,
        {
            "checks": [
                {
                    "id": "weekend_anchor",
                    "symbol": "AAPL",
                    "metric": "close_within_range",
                    "anchorSession": "2026-11-21",
                    "horizonSessions": 5,
                    "lower": 95.0,
                    "upper": 120.0,
                },
                {
                    "id": "holiday_anchor",
                    "symbol": "AAPL",
                    "metric": "close_within_range",
                    "anchorSession": "2026-11-26",
                    "horizonSessions": 3,
                    "lower": 95.0,
                    "upper": 120.0,
                },
            ]
        },
    )
    by_id = {g["id"]: g for g in res["grades"]}
    wk = by_id["weekend_anchor"]
    assert wk["status"] == "graded"
    assert wk["anchorSessionRequested"] == "2026-11-21"
    assert wk["anchorSessionUsed"] == "2026-11-23"
    assert wk["anchorAdjusted"] is True
    assert wk["calendarAdjustmentRule"] == "next_trading_session"
    expected_wk_obs = CG.SESSION_DATES[CG.SESSION_INDEX["2026-11-23"] + 5]
    assert wk["observedSession"] == expected_wk_obs

    hol = by_id["holiday_anchor"]
    assert hol["anchorSessionRequested"] == "2026-11-26"
    assert hol["anchorSessionUsed"] == "2026-11-27"
    assert hol["anchorAdjusted"] is True
    expected_hol_obs = CG.SESSION_DATES[CG.SESSION_INDEX["2026-11-27"] + 3]
    assert hol["observedSession"] == expected_hol_obs


def test_pending_and_anchor_basis_separation() -> None:
    conn = _create_db()
    sessions = _nyse_slice("2026-11-02", 10)
    closes = [100.0 + i for i in range(len(sessions))]
    _insert_bars(conn, "SPY", sessions, [500.0 + i for i in range(len(sessions))])
    _insert_bars(conn, "MSFT", sessions, closes)

    # Also test same-day ingestion lag: SPY has sessions[9], NVDA only through sessions[8]
    _insert_bars(conn, "NVDA", sessions[:-1], closes[:-1])
    conn.commit()

    res = CG.grade_checks(
        conn,
        {
            "checks": [
                {
                    "id": "confirmed_pass",
                    "symbol": "MSFT",
                    "metric": "close_within_range",
                    "anchorSession": sessions[0],
                    "anchorBasis": "confirmed",
                    "horizonSessions": 5,
                    "lower": 95.0,
                    "upper": 110.0,
                },
                {
                    "id": "estimated_fail",
                    "symbol": "MSFT",
                    "metric": "close_within_range",
                    "anchorSession": sessions[0],
                    "anchorBasis": "estimated",
                    "horizonSessions": 5,
                    "lower": 95.0,
                    "upper": 101.0,
                },
                {
                    "id": "pending_future",
                    "symbol": "MSFT",
                    "metric": "close_within_range",
                    "anchorSession": sessions[6],
                    "anchorBasis": "estimated",
                    "horizonSessions": 5,
                    "lower": 100.0,
                    "upper": 120.0,
                },
                {
                    "id": "pending_ingestion_lag",
                    "symbol": "NVDA",
                    "metric": "close_within_range",
                    "anchorSession": sessions[4],
                    "horizonSessions": 5,
                    "lower": 95.0,
                    "upper": 120.0,
                },
            ]
        },
    )

    by_id = {g["id"]: g for g in res["grades"]}
    assert by_id["confirmed_pass"]["anchorIsEstimated"] is False
    assert by_id["confirmed_pass"]["anchorCaveat"] is None
    assert by_id["estimated_fail"]["anchorIsEstimated"] is True
    assert by_id["estimated_fail"]["anchorCaveat"] is not None

    assert by_id["pending_future"]["status"] == "pending"
    assert by_id["pending_future"]["result"] is None
    assert by_id["pending_future"]["reason"] == "horizon_not_yet_matured"
    assert by_id["pending_future"]["pendingProgress"]["sessionsElapsed"] == 3
    assert by_id["pending_future"]["pendingProgress"]["sessionsRemaining"] == 2

    assert by_id["pending_ingestion_lag"]["status"] == "pending"
    assert by_id["pending_ingestion_lag"]["reason"] == "observed_session_bar_pending"

    agg = res["aggregate"]
    assert agg["gradedCount"] == 2
    assert agg["pendingCount"] == 2
    assert agg["coverage"] == pytest.approx(0.5)
    assert agg["byAnchorBasis"]["confirmed"]["coverage"] == pytest.approx(1.0)
    assert agg["byAnchorBasis"]["estimated"]["coverage"] == pytest.approx(0.0)
    assert agg["byAnchorBasis"]["estimated"]["pendingCount"] == 1


def test_void_reasons_corporate_action_missing_bars_and_unknown_symbol() -> None:
    conn = _create_db()
    sessions = _nyse_slice("2026-10-01", 15)
    _insert_bars(conn, "SPY", sessions, [500.0 + i for i in range(len(sessions))])

    # Split / corporate-action discontinuity (> 40% jump) inside window
    split_closes = [100.0, 101.0, 102.0, 50.0, 51.0, 52.0] + [53.0] * (len(sessions) - 6)
    _insert_bars(conn, "SPLIT", sessions, split_closes)

    # Halt / missing intermediate session
    _insert_bars(conn, "GAP", sessions[:2] + sessions[3:], [100.0] * (len(sessions) - 1))

    # Stopped trading before latest_market_session (only has first 4 sessions, while check observes session 6)
    _insert_bars(conn, "DELIST", sessions[:4], [50.0, 51.0, 52.0, 53.0])
    conn.commit()

    res = CG.grade_checks(
        conn,
        {
            "checks": [
                {
                    "id": "unknown",
                    "symbol": "ZZZZZZ",
                    "metric": "close_within_range",
                    "anchorSession": sessions[0],
                    "horizonSessions": 5,
                    "lower": 10.0,
                    "upper": 20.0,
                },
                {
                    "id": "out_of_cal",
                    "symbol": "SPY",
                    "metric": "close_within_range",
                    "anchorSession": "2010-01-04",
                    "horizonSessions": 5,
                    "lower": 100.0,
                    "upper": 120.0,
                },
                {
                    "id": "split_void",
                    "symbol": "SPLIT",
                    "metric": "close_within_range",
                    "anchorSession": sessions[0],
                    "horizonSessions": 5,
                    "lower": 40.0,
                    "upper": 120.0,
                },
                {
                    "id": "gap_void",
                    "symbol": "GAP",
                    "metric": "close_within_range",
                    "anchorSession": sessions[0],
                    "horizonSessions": 5,
                    "lower": 90.0,
                    "upper": 110.0,
                },
                {
                    "id": "delist_void",
                    "symbol": "DELIST",
                    "metric": "close_within_range",
                    "anchorSession": sessions[0],
                    "horizonSessions": 5,
                    "lower": 40.0,
                    "upper": 60.0,
                },
            ]
        },
    )

    by_id = {g["id"]: g for g in res["grades"]}
    assert by_id["unknown"]["status"] == "void" and by_id["unknown"]["reason"] == "unknown_symbol"
    assert by_id["out_of_cal"]["status"] == "void" and by_id["out_of_cal"]["reason"] == "outside_calendar_range"
    assert by_id["split_void"]["status"] == "void"
    assert by_id["split_void"]["reason"] == "corporate_action_discontinuity"
    assert by_id["split_void"]["comparability"]["discontinuitySessions"][0]["session"] == sessions[3]
    assert by_id["gap_void"]["status"] == "void" and by_id["gap_void"]["reason"] == "missing_intermediate_sessions"
    assert by_id["delist_void"]["status"] == "void" and by_id["delist_void"]["reason"] == "missing_observed_session_bar"
    assert all(g["result"] is None for g in res["grades"])


def test_baseline_price_range_v2_and_point_in_time_fallback_plus_provenance_and_source_ref() -> None:
    conn = _create_db()
    # Build 70 sessions before anchor + 6 after for volatility-scaled fallback on NVDA, plus stored price_range/v2 on AAPL
    all_sessions = _nyse_slice("2026-07-01", 80)
    anchor = all_sessions[65]
    aapl_closes = [100.0 + 0.2 * math.sin(i) for i in range(len(all_sessions))]
    nvda_closes = [200.0 + 0.5 * ((-1) ** i) for i in range(len(all_sessions))]
    _insert_bars(conn, "SPY", all_sessions, [500.0 + i * 0.1 for i in range(len(all_sessions))])
    _insert_bars(conn, "AAPL", all_sessions, aapl_closes)
    _insert_bars(conn, "NVDA", all_sessions, nvda_closes)

    # Insert shadow forecast (must be ignored) AND price_range/v2 forecast for AAPL anchor horizon=5
    c_anchor = aapl_closes[65]
    conn.execute(
        "INSERT INTO price_range_forecasts (ticker, feature_session, horizon_sessions, method, run_id, created_at, close, "
        "sigma_daily, lower80, lower50, median, upper50, upper80, z_quantiles_json, calibration_n) "
        "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
        ("AAPL", anchor, 5, METHOD_TWOPART, "r_sh", f"{anchor}T22:00:00Z", c_anchor,
         0.01, c_anchor * 0.99, c_anchor * 0.995, c_anchor, c_anchor * 1.005, c_anchor * 1.01, "{}", 5000),
    )
    conn.execute(
        "INSERT INTO price_range_forecasts (ticker, feature_session, horizon_sessions, method, run_id, created_at, close, "
        "sigma_daily, lower80, lower50, median, upper50, upper80, z_quantiles_json, calibration_n) "
        "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
        ("AAPL", anchor, 5, PR.METHOD, "r_v2", f"{anchor}T22:00:00Z", c_anchor,
         0.02, c_anchor * 0.94, c_anchor * 0.97, c_anchor, c_anchor * 1.03, c_anchor * 1.06, "{}", 5000),
    )

    # Capture simulation observation receipt for observed session of AAPL
    obs_sess = all_sessions[70]
    row_info = next(r for r in SESSIONS if r[0] == obs_sess)
    started = datetime.fromisoformat(row_info[2])
    observed = datetime.fromtimestamp(started.timestamp() + 10, tz=timezone.utc)
    capture_sim_obs(
        conn,
        {"AAPL": [[obs_sess, aapl_closes[70], aapl_closes[70] * 1.01, aapl_closes[70] * 0.99, aapl_closes[70], 100000]]},
        fetch_started=started,
        observed_at=observed,
    )
    conn.commit()

    req = {
        "checks": [
            {
                "id": "aapl_v2_base",
                "symbol": "AAPL",
                "metric": "close_within_range",
                "anchorSession": anchor,
                "horizonSessions": 5,
                "lower": c_anchor * 0.97,
                "upper": c_anchor * 1.03,
            },
            {
                "id": "nvda_vol_fallback",
                "symbol": "NVDA",
                "metric": "close_within_range",
                "anchorSession": anchor,
                "horizonSessions": 10,
                "lower": 195.0,
                "upper": 205.0,
            },
        ]
    }
    res1 = CG.grade_checks(conn, req)
    res2 = CG.grade_checks(conn, req)
    assert res1["grades"][0]["source_ref"] == res2["grades"][0]["source_ref"]

    g_aapl, g_nvda = res1["grades"][0], res1["grades"][1]
    assert g_aapl["baselineComparison"]["baselineType"] == "price_range_forecast"
    assert g_aapl["baselineComparison"]["baselineMethod"] == PR.METHOD
    assert g_aapl["baselineComparison"]["priceRangeV2Available"] is True
    assert g_aapl["baselineComparison"]["widthRatio"] == pytest.approx(0.5, abs=1e-4)
    assert g_aapl["baselineComparison"]["beatsBaselineOnIntervalScore"] is True
    assert g_aapl["baselineComparison"]["intervalScoreDiff"] < 0
    assert g_aapl["observationProvenance"]["observedReceiptPresent"] is True
    assert g_aapl["observationProvenance"]["anchorReceiptPresent"] is False

    assert g_nvda["baselineComparison"]["baselineType"] == "point_in_time_vol_scaled"
    assert g_nvda["baselineComparison"]["baselineMethod"] == "normal_vol_scaled_80_v1"
    assert g_nvda["baselineComparison"]["priceRangeV2Available"] is False
    assert g_nvda["observationProvenance"]["observedReceiptPresent"] is False

    # Mutate NVDA future bar strictly AFTER anchor (within fallback horizon): fallback baseline bounds MUST remain identical
    # when horizonObserved changes, whereas changing a bar inside AAPL window changes AAPL source_ref.
    nvda_b0 = g_nvda["baselineComparison"]["lower80"]
    conn.execute(
        "UPDATE price_bars SET close = 200.0 WHERE ticker = 'NVDA' AND substr(timestamp, 1, 10) = ?",
        (all_sessions[75],),
    )
    conn.execute(
        "UPDATE price_bars SET close = ? WHERE ticker = 'AAPL' AND substr(timestamp, 1, 10) = ?",
        (aapl_closes[68] + 0.5, all_sessions[68]),
    )
    conn.commit()
    res3 = CG.grade_checks(conn, req)
    assert res3["grades"][1]["baselineComparison"]["lower80"] == nvda_b0
    assert res3["grades"][0]["source_ref"] != res1["grades"][0]["source_ref"]


def test_http_route_auth_validation_and_statelessness(monkeypatch: pytest.MonkeyPatch) -> None:
    pytest.importorskip("httpx")
    import importlib
    from fastapi import FastAPI
    from starlette.testclient import TestClient

    from app.internal_read_v1 import api_routes

    ae_mod = importlib.import_module("app.internal_read_v1.app")

    conn = _create_db()
    sessions = _nyse_slice("2026-11-02", 10)
    _insert_bars(conn, "SPY", sessions, [500.0 + i for i in range(len(sessions))])
    _insert_bars(conn, "AAPL", sessions, [200.0 + i for i in range(len(sessions))])
    conn.commit()
    before_bars = conn.execute("SELECT COUNT(*) FROM price_bars").fetchone()[0]
    before_tables = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}

    monkeypatch.setenv("INTERNAL_READ_KEY", "unit-test-secret-key")
    monkeypatch.delenv("INTERNAL_READ_INSECURE", raising=False)
    monkeypatch.setattr(api_routes, "_svc", lambda req: SimpleNamespace(store=SimpleNamespace(conn=conn)))

    app_with_auth = FastAPI()
    app_with_auth.include_router(api_routes.router)
    app_with_auth.add_middleware(ae_mod._InternalKeyMiddleware)

    valid_body = {
        "checks": [
            {
                "id": "http-1",
                "symbol": "AAPL",
                "metric": "close_within_range",
                "anchorSession": sessions[0],
                "horizonSessions": 5,
                "lower": 198.0,
                "upper": 210.0,
            }
        ]
    }
    with TestClient(app_with_auth) as client:
        assert client.post("/api/research/grade-checks", json=valid_body).status_code == 401
        assert client.post(
            "/api/research/grade-checks",
            headers={"X-Internal-Key": "wrong"},
            json=valid_body,
        ).status_code == 401

        ok = client.post(
            "/api/research/grade-checks",
            headers={"X-Internal-Key": "unit-test-secret-key"},
            json=valid_body,
        )
        assert ok.status_code == 200
        data = ok.json()
        assert data["contract"] == "alpha-engine-check-grades/v1"
        assert data["grades"][0]["result"] == "pass"

        bad_cases = [
            {},
            {"checks": []},
            {"checks": [{"id": "a", "symbol": "AAPL", "metric": "bad_metric", "anchorSession": sessions[0], "horizonSessions": 5, "lower": 1, "upper": 2}]},
            {"checks": [{"id": "a", "symbol": "AAPL", "metric": "close_within_range", "anchorSession": sessions[0], "horizonSessions": 0, "lower": 1, "upper": 2}]},
            {"checks": [{"id": "a", "symbol": "AAPL", "metric": "close_within_range", "anchorSession": sessions[0], "horizonSessions": 253, "lower": 1, "upper": 2}]},
            {"checks": [{"id": "a", "symbol": "AAPL", "metric": "close_within_range", "anchorSession": sessions[0], "horizonSessions": 5, "lower": 10, "upper": 5}]},
            {"checks": [{"id": "a", "symbol": "AAPL", "metric": "close_within_range", "anchorSession": sessions[0], "horizonSessions": 5, "lower": -1, "upper": 5}]},
            {"checks": [{"id": "a", "symbol": "AAPL", "metric": "close_within_range", "anchorSession": sessions[0], "horizonSessions": 5, "lower": 1, "upper": 5, "anchorBasis": "guessed"}]},
            {
                "checks": [
                    {"id": "dup", "symbol": "AAPL", "metric": "close_within_range", "anchorSession": sessions[0], "horizonSessions": 5, "lower": 1, "upper": 5},
                    {"id": "dup", "symbol": "SPY", "metric": "close_within_range", "anchorSession": sessions[0], "horizonSessions": 5, "lower": 1, "upper": 5},
                ]
            },
        ]
        for bad in bad_cases:
            r = client.post(
                "/api/research/grade-checks",
                headers={"X-Internal-Key": "unit-test-secret-key"},
                json=bad,
            )
            assert r.status_code == 422, bad

    after_bars = conn.execute("SELECT COUNT(*) FROM price_bars").fetchone()[0]
    after_tables = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    assert before_bars == after_bars
    assert before_tables == after_tables


def test_extended_metrics_relative_vix_term_realized_vol_and_fundamentals(monkeypatch: pytest.MonkeyPatch) -> None:
    conn = _create_db()
    all_sessions = _nyse_slice("2026-06-01", 80)
    anchor = all_sessions[65]
    spy_closes = [500.0 * (1.0 + 0.002 * math.sin(i / 4.0)) for i in range(len(all_sessions))]
    aapl_closes = [200.0 * (1.0 + 0.015 * ((i - 65) / 10.0 if i > 65 else 0.0) + 0.008 * ((-1) ** i)) for i in range(len(all_sessions))]
    vix_closes = [18.0 + (4.0 if i >= 65 else 0.0) for i in range(len(all_sessions))]
    vxv_closes = [20.5 for _ in all_sessions]  # inverted (22 / 20.5 = 1.073 > 1.02) on obs date

    _insert_bars(conn, "SPY", all_sessions, spy_closes)
    _insert_bars(conn, "AAPL", all_sessions, aapl_closes)
    _insert_bars(conn, "^VIX", all_sessions, vix_closes)
    _insert_bars(conn, "^VIX3M", all_sessions, vxv_closes)
    conn.commit()

    # Verify relative return, VIX level, VIX term structure Brier score, realized vol, AND fundamentals
    res = CG.grade_checks(
        conn,
        {
            "checks": [
                {
                    "id": "rel_ret",
                    "symbol": "AAPL",
                    "benchmarkSymbol": "SPY",
                    "metric": "relative_return_within_range",
                    "anchorSession": anchor,
                    "horizonSessions": 5,
                    "lower": -0.08,
                    "upper": 0.12,
                },
                {
                    "id": "vix_rng",
                    "symbol": "^VIX",
                    "metric": "vix_within_range",
                    "anchorSession": anchor,
                    "horizonSessions": 5,
                    "lower": 18.0,
                    "upper": 25.0,
                },
                {
                    "id": "vix_ts",
                    "symbol": "^VIX",
                    "metric": "vix_term_structure_state",
                    "anchorSession": anchor,
                    "horizonSessions": 5,
                    "expectedState": "inverted",
                    "predictedProbability": 0.80,
                },
                {
                    "id": "rv_rng",
                    "symbol": "AAPL",
                    "metric": "realized_vol_within_range",
                    "anchorSession": anchor,
                    "horizonSessions": 5,
                    "lower": 0.05,
                    "upper": 0.45,
                },
                {
                    "id": "fund_op_margin",
                    "symbol": "AAPL",
                    "metric": "fundamental_metric_within_range",
                    "fundamentalMetric": "operating_margin",
                    "anchorSession": "2026-04-01",
                    "horizonSessions": 21,
                    "lower": 0.20,
                    "upper": 0.40,
                },
            ]
        },
    )

    assert len(res["supportedMetrics"]) == 7
    by_id = {g["id"]: g for g in res["grades"]}
    assert by_id["rel_ret"]["result"] == "pass"
    assert by_id["rel_ret"]["baselineComparison"]["baselineMethod"] == "relative_vol_scaled_80_v1"

    assert by_id["vix_rng"]["result"] == "pass"
    assert by_id["vix_rng"]["observedValue"] == pytest.approx(22.0)

    assert by_id["vix_ts"]["result"] == "pass"
    assert by_id["vix_ts"]["observedState"] == "inverted"
    assert by_id["vix_ts"]["probabilisticEvaluation"]["brierScore"] == pytest.approx((0.8 - 1.0) ** 2)
    assert by_id["vix_ts"]["baselineComparison"]["baselineMethod"] == "vix_term_base_rate_v1"

    assert by_id["rv_rng"]["result"] == "pass"
    assert by_id["rv_rng"]["baselineComparison"]["baselineMethod"] == "rv_persistence_80_v1"

    assert by_id["fund_op_margin"]["status"] == "graded"
    assert by_id["fund_op_margin"]["result"] == "pass"
    assert by_id["fund_op_margin"]["fundamentalFiling"]["pointInTimeKey" if "pointInTimeKey" in by_id["fund_op_margin"]["fundamentalFiling"] else "form"] in ("10-Q", "10-K")

    assert res["aggregate"]["brierCount"] == 1
    assert res["aggregate"]["meanBrierScore"] == pytest.approx(0.04)
    assert res["aggregate"]["meanIntervalScore"] is not None


def test_long_horizon_252_and_macro_indicator_grading(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    import json
    from app.research import macro_intelligence as MI

    conn = _create_db()
    sessions = _nyse_slice("2025-01-02", 265)
    closes = [100.0 + 0.1 * i for i in range(len(sessions))]
    _insert_bars(conn, "SPY", sessions, closes)

    macro_snap = tmp_path / "macro_grading.json"
    macro_snap.write_text(json.dumps({
        "contract": "alpha-engine-macro-grading-series/v1",
        "series": {
            "DGS10": [
                ["2025-01-02", "2024-12-31", 4.45],
                ["2025-02-05", "2025-02-03", 4.62],
                ["2025-03-05", "2025-03-03", 4.70],
            ],
            "UNRATE": [
                ["2025-01-10", "2024-12-01", 4.1],
            ],
        },
    }), encoding="utf-8")
    monkeypatch.setattr(MI, "MACRO_GRADING_FILE", macro_snap)
    MI._cached_macro_grading.cache_clear()

    res = CG.grade_checks(
        conn,
        {
            "checks": [
                {
                    "id": "spy_annual",
                    "symbol": "SPY",
                    "metric": "close_within_range",
                    "anchorSession": sessions[0],
                    "horizonSessions": 252,
                    "lower": 115.0,
                    "upper": 135.0,
                },
                {
                    "id": "macro_dgs10",
                    "symbol": "DGS10",
                    "metric": "macro_indicator_within_range",
                    "macroSeries": "DGS10",
                    "anchorSession": "2025-01-03",
                    "horizonSessions": 25,
                    "lower": 4.2,
                    "upper": 4.9,
                },
                {
                    "id": "macro_unrate_void",
                    "symbol": "UNRATE",
                    "metric": "macro_indicator_within_range",
                    "macroSeries": "UNRATE",
                    "anchorSession": "2025-02-03",
                    "horizonSessions": 10,
                    "lower": 3.8,
                    "upper": 4.4,
                },
            ]
        },
    )
    by_id = {g["id"]: g for g in res["grades"]}
    assert by_id["spy_annual"]["status"] == "graded"
    assert by_id["spy_annual"]["result"] == "pass"
    assert by_id["macro_dgs10"]["status"] == "graded"
    assert by_id["macro_dgs10"]["result"] == "pass"
    assert by_id["macro_dgs10"]["observedValue"] == pytest.approx(4.62)
    assert by_id["macro_dgs10"]["comparability"]["pointInTimeKey"] == "alfred_available_at"
    assert by_id["macro_unrate_void"]["status"] == "void"
    assert by_id["macro_unrate_void"]["reason"] == "no_macro_release_before_deadline"




def _macro_snapshot(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, series: dict) -> None:
    import json
    from app.research import macro_intelligence as MI

    snap = tmp_path / "macro_grading.json"
    snap.write_text(json.dumps({"contract": "alpha-engine-macro-grading-series/v1", "series": series}), encoding="utf-8")
    monkeypatch.setattr(MI, "MACRO_GRADING_FILE", snap)
    MI._cached_macro_grading.cache_clear()


def _unrate_check(anchor: str, horizon: int) -> dict:
    return {"id": "unrate", "symbol": "UNRATE", "metric": "macro_indicator_within_range", "macroSeries": "UNRATE",
            "anchorSession": anchor, "horizonSessions": horizon, "lower": 3.8, "upper": 4.4}


def _grade_one(check: dict, through: str) -> dict:
    conn = _create_db()
    sessions = _nyse_slice("2025-01-02", 80)
    _insert_bars(conn, "SPY", sessions, [100.0 + 0.1 * i for i in range(len(sessions))])
    assert sessions[-1] >= through
    return CG.grade_checks(conn, {"checks": [check]})["grades"][0]


def test_macro_check_is_pending_when_package_stops_before_deadline(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """P6: a stale package must not void a check whose deadline it does not reach."""
    _macro_snapshot(tmp_path, monkeypatch, {
        "UNRATE": [["2025-01-10", "2024-12-01", 4.1]],
        "DGS10": [["2025-02-05", "2025-02-03", 4.62]],  # package reaches 2025-02-05 only
    })
    g = _grade_one(_unrate_check("2025-02-03", 10), through="2025-03-01")
    assert g["status"] == "pending"
    assert g["reason"] == "macro_data_not_packaged_through_deadline"
    assert g["result"] is None


def test_macro_check_is_void_only_when_package_covers_the_deadline(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    _macro_snapshot(tmp_path, monkeypatch, {
        "UNRATE": [["2025-01-10", "2024-12-01", 4.1]],
        "DGS10": [["2025-02-05", "2025-02-03", 4.62], ["2025-03-05", "2025-03-03", 4.70]],
    })
    g = _grade_one(_unrate_check("2025-02-03", 10), through="2025-03-01")
    assert g["status"] == "void" and g["reason"] == "no_macro_release_before_deadline"


def test_macro_check_with_empty_package_is_pending(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    _macro_snapshot(tmp_path, monkeypatch, {})
    g = _grade_one(_unrate_check("2025-02-03", 10), through="2025-03-01")
    assert g["status"] == "pending" and g["reason"] == "macro_data_not_packaged_through_deadline"
