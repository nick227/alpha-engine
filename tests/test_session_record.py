"""Session record (alpha-engine-session/v1) and service initialization status."""
from __future__ import annotations

import json
import sqlite3
import urllib.error
import urllib.request

import pytest

from app.jobs import research_lifecycle as RL
from app.ops import service_status
from app.sessions import record as R

FRI, SAT, SUN, THU, WED = "2026-12-04", "2026-12-05", "2026-12-06", "2026-12-03", "2026-12-02"


def _db(tmp_path) -> str:
    path = str(tmp_path / "alpha.db")
    conn = sqlite3.connect(path)
    RL.ensure_schema(conn)
    conn.executescript("""
    CREATE TABLE price_bars (tenant_id TEXT, ticker TEXT, timeframe TEXT, timestamp TEXT, open REAL, high REAL,
        low REAL, close REAL, volume REAL, PRIMARY KEY (tenant_id, ticker, timeframe, timestamp));
    CREATE TABLE price_range_forecasts (ticker TEXT, feature_session TEXT, horizon_sessions INTEGER, method TEXT,
        run_id TEXT, created_at TEXT, realized_session TEXT, inside80 INTEGER, inside50 INTEGER);
    CREATE TABLE price_range_calibration (run_id TEXT, method TEXT, horizon_sessions INTEGER, forecasts INTEGER,
        coverage80 REAL, coverage50 REAL, coverage80_ci_low REAL, coverage80_ci_high REAL, mean_width80_pct REAL,
        test_start TEXT, test_end TEXT);
    CREATE TABLE predictions (id TEXT, ticker TEXT, strategy_id TEXT, run_id TEXT);
    CREATE TABLE prediction_outcomes (id TEXT, run_id TEXT);
    CREATE TABLE simulation_observations_v1 (symbol TEXT, session TEXT, model_version TEXT, evidence_json TEXT);
    """)
    for d in (WED, THU, FRI):
        for t in ("SPY", "QQQ"):
            conn.execute("INSERT INTO price_bars VALUES ('default', ?, '1d', ?, 1, 1, 1, 1, 1)", (t, d + "T00:00:00"))
    conn.commit()
    conn.close()
    return path


def _run(conn, stage, session, day, state="succeeded", attempt=1, summary=None, reason=None, start="22:05:00", end="22:06:00"):
    conn.execute("INSERT INTO research_runs (id, cycle_id, stage, market_session, utc_day, attempt, state, reason, "
                 "started_at, finished_at, summary_json) VALUES (?, 'cyc', ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                 (f"rr_{stage}_{day}_{attempt}", stage, session, day, attempt, state, reason,
                  f"{day}T{start}+00:00", f"{day}T{end}+00:00" if end else None, json.dumps(summary or {"state": state})))


def _full_session(conn, session, day, md_label=None):
    _run(conn, "market_data", md_label or session, day, start="22:02:00", end="22:05:00", summary={
        "state": "succeeded", "freshness": {"tiers": {"active": {"coverage": 1.0, "ok": True, "stale_count": 0, "missing_count": 0}}},
        "counts": {"bars": {"active": {"symbols": 132, "inserted": 140, "corrected": 3, "unchanged": 9000}},
                   "macro": {"series": 12, "written": 4, "unchanged": 80, "failed": []}}})
    _run(conn, "discovery", session, day, summary={"state": "succeeded", "run_id": f"disc_{session}",
                                                  "persisted": {"candidates": 5, "feature_rows": 50}})
    _run(conn, "predictions", session, day, summary={"state": "succeeded", "run_id": f"pred_{session}",
                                                    "predictions": 3, "persisted": {"inserted": 3, "duplicates_ignored": 0}})
    _run(conn, "ranges", session, day, summary={"state": "succeeded", "run_id": f"rng_{session}",
                                               "persisted": {"forecasts_written": 4}})
    _run(conn, "evaluation", session, day, summary={"state": "succeeded", "run_id": f"eval_{session}",
                                                   "outcomes": {"scored": 2, "pending": 7, "quarantined": 0},
                                                   "consensus": {"validated_strategies": 0}})


@pytest.fixture()
def db(tmp_path):
    path = _db(tmp_path)
    conn = sqlite3.connect(path)
    # Wednesday's market data was logged against Tuesday (live bars arrived during the run).
    _full_session(conn, WED, WED, md_label="2026-12-01")
    _full_session(conn, THU, THU)
    _full_session(conn, FRI, FRI)
    # Weekend re-checks find no newer session.
    _run(conn, "market_data", FRI, SAT, attempt=1, state="skipped", reason="writer_lock_held", end="22:04:01")
    _run(conn, "market_data", FRI, SAT, attempt=2, summary={"state": "succeeded", "counts": {"bars": {
        "broad": {"symbols": 2000, "inserted": 0, "corrected": 1800, "unchanged": 50000}}}})
    _run(conn, "market_data", FRI, SUN)
    # Range rows: this run's production and shadow output, plus an older run's rows for the same session.
    for t in ("AAPL", "MSFT"):
        for h in (5, 21):
            conn.execute("INSERT INTO price_range_forecasts VALUES (?, ?, ?, 'price_range/v2', ?, '', NULL, NULL, NULL)",
                         (t, FRI, h, f"rng_{FRI}"))
    conn.execute(f"INSERT INTO price_range_forecasts VALUES ('SPY', '{FRI}', 5, 'price_range/v2-etf-shadow/v1', 'rng_{FRI}-shadow-v2etf', '', NULL, NULL, NULL)")
    conn.execute(f"INSERT INTO price_range_forecasts VALUES ('AAPL', '{FRI}', 5, 'price_range/v2', 'rng_old', '', NULL, NULL, NULL)")
    # Forward evaluation: two forecasts made earlier resolved at Friday.
    conn.execute(f"INSERT INTO price_range_forecasts VALUES ('AAPL', '2026-11-27', 5, 'price_range/v2', 'rng_x', '', '{FRI}', 1, 0)")
    conn.execute(f"INSERT INTO price_range_forecasts VALUES ('MSFT', '2026-11-27', 5, 'price_range/v2', 'rng_x', '', '{FRI}', 0, 0)")
    conn.execute(f"INSERT INTO price_range_calibration VALUES ('rng_{FRI}', 'price_range/v2', 5, 6892, 0.80, 0.50, 0.77, 0.83, 0.12, '2025-01-01', '2026-05-27')")
    conn.executemany("INSERT INTO predictions VALUES (?, ?, 'technical-rsi-v1-1d', ?)",
                     [("p1", "AAPL", f"pred_{FRI}"), ("p2", "MSFT", f"pred_{FRI}"), ("p3", "AAPL", f"pred_{FRI}")])
    conn.executemany("INSERT INTO simulation_observations_v1 VALUES (?, ?, 'daily_session_v1', '{}')",
                     [("SPY", FRI), ("QQQ", FRI)])
    conn.commit()
    conn.close()
    return path


def _rec(db, session):
    conn = R.open_ro(db)
    try:
        return R.session_record(conn, session, db=db)
    finally:
        conn.close()


def test_complete_session_with_weekend_rechecks(db):
    rec = _rec(db, FRI)
    assert rec["contract"] == "alpha-engine-session/v1"
    assert rec["status"] == "complete" and rec["reasons"] == []
    kinds = [(d["utc_day"], d["kind"], d["new_session"]) for d in rec["run_days"]]
    assert kinds == [(FRI, "session_run", True), (SAT, "weekend_recheck", False), (SUN, "weekend_recheck", False)]
    sat = rec["run_days"][1]
    assert sat["bars_written"] == {"inserted": 0, "corrected": 1800, "unchanged": 50000}
    # The session's market data is the session-day run; re-checks do not count as its attempts.
    md = next(s for s in rec["stages"] if s["stage"] == "market_data")
    assert md["attempts"] == 1 and md["duration_seconds"] == 180.0
    assert rec["previous_session"] == THU and rec["next_session"] is None


def test_market_data_logged_against_previous_session_is_attributed_by_day(db):
    rec = _rec(db, WED)
    assert rec["status"] == "complete"
    md = next(s for s in rec["stages"] if s["stage"] == "market_data")
    assert md["state"] == "succeeded" and md["history"][0]["utc_day"] == WED
    conn = R.open_ro(db)
    try:
        assert R.session_record(conn, "2026-12-01", db=db) is None  # no runs belong to Tuesday
    finally:
        conn.close()


def test_calculations_separate_generated_existing_shadow_and_artifacts(db):
    rec = _rec(db, FRI)
    c = {x["output_id"]: x for x in rec["calculations"]}
    assert c["price_range"]["status"] == "production" and c["price_range"]["provenance"] == "generated"
    assert c["price_range"]["counts"]["forecasts_this_run"] == 4 and c["price_range"]["counts"]["forecasts_other_runs"] == 1
    assert c["price_range"]["processed_securities"] == 2
    assert c["price_range"]["method_recorded"] == {"id": "price_range/v2", "family": "price_range", "version": "v2"}
    assert c["price_range_etf_shadow"]["status"] == "shadow" and c["price_range_etf_shadow"]["counts"]["forecasts_this_run"] == 1
    assert c["price_range_twopart_shadow"]["provenance"] == "not_produced"
    assert c["technical_predictions"]["status"] == "experimental"
    assert c["technical_predictions"]["counts"]["stored_for_run"] == {"rows": 3, "tickers": 2, "strategies": 1}
    assert c["daily_bars"]["counts_source"] == "run" and c["daily_bars"]["processed_securities"] == 132
    assert c["daily_bars"]["counts"]["written"] == {"inserted": 140, "corrected": 3, "unchanged": 9000}
    assert c["macro_series"]["counts"]["written"] == 4
    assert c["range_calibration_backtest"]["evidence_kind"] == "backtest"
    assert c["range_calibration_backtest"]["counts"]["by_method"][0]["coverage80"] == 0.80
    assert c["simulation_observation"]["counts"]["by_model_version"] == [
        {"model_version": "daily_session_v1", "observations": 2, "symbols": 2}]
    assert c["market_regime"]["provenance"] == "on_request"
    assert all(a["provenance"] == "artifact" for a in rec["artifacts"]["outputs"])
    assert {"base_rate_table", "fundamentals"} <= {a["output_id"] for a in rec["artifacts"]["outputs"]}


def test_forward_evaluations_counted_at_resolution(db):
    rec = _rec(db, FRI)
    rf = rec["evaluations"]["range_forward"]
    assert rf["evaluated"] == 2 and rf["by_method"][0]["inside80_rate"] == 0.5
    assert rec["evaluations"]["strategy_forward"]["scored"] == 2
    assert rec["evaluations"]["strategy_forward"]["pending"] == 7
    assert next(x for x in rec["calculations"] if x["output_id"] == "range_forward_coverage")["evidence_kind"] == "forward"


def test_failures_report_specific_reasons_and_dependencies(tmp_path):
    path = _db(tmp_path)
    conn = sqlite3.connect(path)
    _run(conn, "market_data", FRI, FRI)
    _run(conn, "discovery", FRI, FRI)
    _run(conn, "predictions", FRI, FRI)
    for a in (1, 2, 3):
        _run(conn, "ranges", FRI, FRI, state="failed", attempt=a,
             summary={"state": "failed", "error": "OperationalError: database is locked"})
    conn.commit()
    conn.close()
    rec = _rec(path, FRI)
    assert rec["status"] == "failed"
    st = {s["stage"]: s for s in rec["stages"]}
    assert st["ranges"]["state"] == "exhausted" and "database is locked" in st["ranges"]["reason"]
    assert len(st["ranges"]["failures"]) == 3
    assert st["evaluation"]["state"] == "not_run" and st["evaluation"]["reason"] == "needs ranges"
    assert "ranges: exhausted (OperationalError: database is locked)" in rec["reasons"]


def test_list_pages_history_and_freshness(db):
    conn = R.open_ro(db)
    try:
        page = R.list_sessions(conn, limit=2, db=db)
        assert [s["session"] for s in page["sessions"]] == [FRI, THU] and page["next_before"] == THU
        older = R.list_sessions(conn, limit=2, before=page["next_before"], db=db)
        assert [s["session"] for s in older["sessions"]] == [WED] and older["next_before"] is None
        assert page["sessions"][0]["rechecks"] == 2 and page["sessions"][0]["headline"]["range_forecasts"] == 4
        thu = R.session_record(conn, THU, db=db)
    finally:
        conn.close()
    assert thu["freshness"]["latest_market_session"] == FRI
    assert thu["freshness"]["sessions_behind_market"] == 1 and thu["freshness"]["is_latest"] is False


def test_lifecycle_summary_keeps_counts():
    out = RL._summarize({"state": "succeeded", "run_id": "rng_1", "tickers": ["A", "B"], "method": "price_range/v2",
                         "tiers": {"active": {"symbols": 2, "inserted": 1, "corrected": 0, "unchanged": 5, "coverage": 1}},
                         "fred": {"DGS10": {"state": "succeeded", "written": 1, "unchanged": 9}},
                         "shadow": {"forecasts": {"m": {"5": 1}}, "persisted": {"m": 1}, "state": "succeeded"}})
    c = out["counts"]
    assert c["tickers"] == 2 and c["method"] == "price_range/v2"
    assert c["bars"]["active"] == {"symbols": 2, "inserted": 1, "corrected": 0, "unchanged": 5}
    assert c["macro"] == {"series": 1, "written": 1, "unchanged": 9, "failed": []}
    assert c["shadow"]["state"] == "succeeded"


# ── API ────────────────────────────────────────────────────────────────────────────────────────────────
@pytest.fixture()
def client(db, monkeypatch):
    pytest.importorskip("httpx")
    from starlette.testclient import TestClient

    monkeypatch.setenv("ALPHA_DB_PATH", db)
    monkeypatch.setenv("INTERNAL_READ_KEY", "sessions-key")
    monkeypatch.delenv("INTERNAL_READ_INSECURE", raising=False)
    from app.internal_read_v1.app import app

    with TestClient(app, headers={"X-Internal-Key": "sessions-key"}) as c:
        yield c


def test_session_endpoints(client):
    assert client.get("/api/sessions").json()["latest_session"] == FRI
    assert client.get("/api/sessions?limit=1&before=" + FRI).json()["sessions"][0]["session"] == THU
    assert client.get("/api/sessions/latest").json()["session"] == FRI
    assert client.get(f"/api/sessions/{THU}").json()["status"] == "complete"
    assert client.get("/api/sessions/2026-11-02").status_code == 404
    assert client.get("/api/sessions/friday").status_code == 422
    assert client.get("/api/sessions?before=bad").status_code == 422


def test_health_reports_service_and_lifecycle_not_legacy_pipeline(client):
    body = client.get("/health").json()
    assert body["service"]["state"] == "ready" and body["service"]["ready_at"]
    assert body["lifecycle"] == {"latest_session": FRI, "status": "complete", "reasons": [], "source": "/api/sessions/latest"}
    assert body["pipeline_scope"] == "legacy_pipeline"


# ── Service initialization ─────────────────────────────────────────────────────────────────────────────
def test_initialization_is_distinct_from_failure(tmp_path):
    db = str(tmp_path / "alpha.db")
    service_status.begin(db, preflight_enabled=True)
    assert service_status.current()["state"] == "initializing"
    service_status.preflight_started(db)
    service_status.preflight_finished(db, ok=False, detail="PRAGMA quick_check failed")
    failed = service_status.current()
    assert failed["state"] == "failed" and failed["failure"]["reason"] == "preflight_refused_start"
    # The next boot succeeds; the failed start stays visible.
    service_status.begin(db, preflight_enabled=True)
    service_status.preflight_started(db)
    service_status.preflight_finished(db, ok=True)
    service_status.mark_ready(db)
    ready = service_status.current()
    assert ready["state"] == "ready" and ready["preflight"]["outcome"] == "passed"
    assert ready["initialization_seconds"] is not None
    last = service_status.last_failure(db)
    assert last and last["detail"] == "PRAGMA quick_check failed" and last["boot_id"] == failed["boot_id"]
    assert len(service_status.history(db)) == 2


def test_initializing_responder_answers_503(tmp_path):
    service_status.begin(str(tmp_path / "alpha.db"), preflight_enabled=True)
    server = service_status.initializing_responder("127.0.0.1", 0)
    assert server is not None
    port = server.server_address[1]
    try:
        with pytest.raises(urllib.error.HTTPError) as err:
            urllib.request.urlopen(f"http://127.0.0.1:{port}/health", timeout=5)
        assert err.value.code == 503
        body = json.loads(err.value.read())
        assert body["status"] == "initializing" and body["phase"] == "preflight"
    finally:
        service_status.stop_responder(server)


def test_readiness_per_output_follows_the_inventory_schedule(db):
    r = _rec(db, THU)["readiness"]
    o = r["outputs"]
    assert o["daily_bars"]["state"] == "ready" and o["daily_bars"]["source"] == "lifecycle:market_data"
    assert o["price_range"]["state"] == "ready" and o["strategy_forward_evaluation"]["state"] == "ready"
    assert o["market_regime"]["state"] == "on_request" and o["market_regime"]["source"] == "on_request:market_data"
    assert o["base_rate_table"]["state"] == "artifact" and "build_generated_at" in o["base_rate_table"]
    assert o["directional_hypotheses"]["state"] == "artifact"
    assert o["research_publication"]["state"] == "not_tracked"
    assert "rankings" not in o and "features" not in o  # legacy and internal outputs are not offered
    assert "price_range" in r["summary"]["ready"]


def test_readiness_reports_pending_and_failed_with_reasons(tmp_path):
    db = _db(tmp_path)
    conn = sqlite3.connect(db)
    _run(conn, "market_data", FRI, FRI)
    _run(conn, "discovery", FRI, FRI)
    _run(conn, "predictions", FRI, FRI)
    _run(conn, "ranges", FRI, FRI, state="failed", summary={"state": "failed", "error": "model file missing"})
    conn.commit()
    conn.close()
    o = _rec(db, FRI)["readiness"]["outputs"]
    assert o["daily_bars"]["state"] == "ready" and o["market_regime"]["state"] == "on_request"
    assert o["price_range"]["state"] == "failed" and "model file missing" in o["price_range"]["reason"]
    assert o["strategy_forward_evaluation"]["state"] == "pending" and "needs" in o["strategy_forward_evaluation"]["reason"]
