"""Research console reconciled with the autonomous lifecycle, and the minimal Tasks API."""
from __future__ import annotations

import json
import sqlite3
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

pytest.importorskip("httpx")

from app.internal_read_v1.research_console.discovery import build_discovery
from app.internal_read_v1.research_console.ml import build_ml
from app.internal_read_v1.research_console.predictions import build_predictions
from app.internal_read_v1.research_console.strategies import build_strategies
from app.jobs import research_lifecycle as R


def _conn(tmp_path: Path) -> sqlite3.Connection:
    conn = sqlite3.connect(str(tmp_path / "alpha.db"))
    conn.row_factory = sqlite3.Row
    conn.executescript("""
        CREATE TABLE predictions (id TEXT PRIMARY KEY, tenant_id TEXT, strategy_id TEXT, ticker TEXT, timestamp TEXT,
            prediction TEXT, horizon TEXT, mode TEXT, run_id TEXT, feature_snapshot_json TEXT DEFAULT '{}');
        CREATE TABLE prediction_outcomes (id TEXT PRIMARY KEY, tenant_id TEXT, prediction_id TEXT, return_pct REAL,
            direction_correct INTEGER, evaluated_at TEXT);
        CREATE TABLE discovery_candidates (tenant_id TEXT, as_of_date TEXT, symbol TEXT, strategy_type TEXT,
            score REAL, reason TEXT, metadata_json TEXT, created_at TEXT);
        CREATE TABLE strategies (id TEXT PRIMARY KEY, tenant_id TEXT, name TEXT, version TEXT, strategy_type TEXT,
            mode TEXT, active INTEGER, config_json TEXT, status TEXT, track TEXT, activated_at TEXT);
        CREATE TABLE strategy_forward_performance (tenant_id TEXT, strategy_id TEXT, horizon TEXT, family TEXT, n INT,
            hits INT, hit_rate REAL, validated_edge INT, reason TEXT, computed_at TEXT);
        CREATE TABLE ml_models (model_id TEXT PRIMARY KEY, tenant_id TEXT, horizon TEXT, train_start TEXT,
            train_end TEXT, weights_json TEXT, scaler_json TEXT, clip_params_json TEXT, feature_importance_json TEXT,
            passed_gate INTEGER, created_at TEXT);
    """)
    now = datetime.now(timezone.utc)
    conn.executemany("INSERT INTO predictions VALUES (?, 'default', ?, 'AAPL', ?, 'up', '7d', ?, ?, '{}')", [
        ("fwd", "technical-rsi-v1-7d", now.isoformat(), "forward", "pred_run1"),
        ("bt", "ml-factor-v1", "2026-01-02T00:00:00Z", "backtest", None),
    ])
    conn.execute("INSERT INTO prediction_outcomes VALUES ('o', 'default', 'fwd', 0.01, 1, ?)", (now.isoformat(),))
    conn.executemany("INSERT INTO discovery_candidates VALUES ('default', ?, ?, 'silent_compounder', 0.9, 'r', ?, ?)", [
        ("2026-11-30", "NEW", json.dumps({"source": "autonomous_discovery/v1", "run_id": "disc_1"}), "2026-11-27 23:00:00"),
        ("2007-02-27", "OLD", "{}", "2026-04-12 10:00:00"),
    ])
    conn.execute("INSERT INTO strategies VALUES ('technical-rsi-v1-7d', 'default', 'rsi', 'v1', "
                 "'technical_rsi_reversion', 'backtest', 1, '{}', 'CANDIDATE', 'ALPHA', NULL)")
    conn.execute("INSERT INTO strategy_forward_performance VALUES ('default', 'technical-rsi-v1-7d', '7d', "
                 "'prediction', 4, 3, 0.75, 0, 'insufficient_sample (4 < 30)', ?)", (now.isoformat(),))
    conn.execute("INSERT INTO ml_models VALUES ('m1', 'ml_train', '7d', '2025-01-01', '2025-06-30', '{}', '{}', '{}', "
                 "'{}', 1, '2026-04-12 23:08:20')")
    conn.commit()
    return conn


def test_every_prediction_is_visible_with_evidence_kind_and_outcome(tmp_path: Path) -> None:
    out = build_predictions(_conn(tmp_path))
    rows = {r["id"]: r for r in out["predictions" if "predictions" in out else "records"]["rows"]}
    assert rows["fwd"]["evidence_kind"] == "forward" and rows["fwd"]["outcome"]["return_pct"] == 0.01
    assert rows["bt"]["evidence_kind"] == "backtest" and rows["bt"]["outcome"] is None


def test_discovery_candidates_are_labelled(tmp_path: Path) -> None:
    rows = {r["symbol"]: r["evidence_kind"] for r in build_discovery(_conn(tmp_path))["candidates"]["rows"]}
    assert rows == {"NEW": "forward", "OLD": "backtest"}


def test_strategies_definitions_and_unqualified_forward_evidence_are_shown(tmp_path: Path) -> None:
    out = build_strategies(_conn(tmp_path))
    assert out["definitions"]["dataset_status"] == "current" and out["definitions"]["total"] == 1
    fwd = out["forward_performance"]["rows"]
    assert fwd[0]["validated_edge"] == 0 and fwd[0]["reason"].startswith("insufficient_sample")


def test_ml_section_reads_the_model_tenant(tmp_path: Path) -> None:
    out = build_ml(_conn(tmp_path))
    assert out["model_tenant"] == "ml_train" and out["models"]["total"] == 1
    assert out["models"]["rows"][0]["operational_status"] == "stale"  # older than the 30-day expiry


@pytest.fixture
def lifecycle_db(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> str:
    conn = _conn(tmp_path)
    conn.execute("CREATE TABLE price_bars (tenant_id TEXT, ticker TEXT, timeframe TEXT, timestamp TEXT, open REAL, "
                 "high REAL, low REAL, close REAL, volume REAL)")
    conn.execute("INSERT INTO price_bars VALUES ('default','SPY','1d','2026-11-27T00:00:00+00:00',1,1,1,1,1)")
    conn.commit()
    conn.close()
    db = str(tmp_path / "alpha.db")
    monkeypatch.setattr(R, "_floor_mb", lambda: 0)
    results = {"discovery": {"state": "succeeded", "run_id": "disc_1"},
               "predictions": {"state": "succeeded", "run_id": "pred_run1", "predictions": 1}}
    stages = tuple(R.Stage(n, (lambda name: lambda d: results.get(name, {"state": "succeeded"}))(n), ("succeeded",))
                   for n in R.STAGE_NAMES)
    R.run_due(db, now=datetime(2026, 11, 30, 22, 30, tzinfo=timezone.utc), stages=stages)
    monkeypatch.setenv("ALPHA_DB_PATH", db)
    monkeypatch.setenv("INTERNAL_READ_INSECURE", "1")
    monkeypatch.delenv("INTERNAL_READ_KEY", raising=False)
    return db


@pytest.fixture
def client(lifecycle_db):
    from starlette.testclient import TestClient

    from app.internal_read_v1.app import app

    with TestClient(app) as c:
        yield c


def test_console_tasks_list_lifecycle_stages(client) -> None:
    tasks = {t["id"]: t for t in client.get("/api/console/tasks").json()["tasks"]}
    for stage in R.STAGE_NAMES:
        assert tasks[stage]["total_runs"] == 1 and tasks[stage]["last_result"] == "succeeded"
    assert "research_publisher" in tasks and "live_bars" in tasks  # existing services still listed


def test_console_task_history_carries_outputs_and_produced_records(client, lifecycle_db) -> None:
    from app.engine import daily_predictions

    daily_predictions._write_status(lifecycle_db, {"run_id": "pred_run1", "state": "succeeded", "free_mb": 9})
    body = client.get("/api/console/tasks/predictions").json()
    row = body["runs"]["rows"][0]
    assert row["summary"]["run_id"] == "pred_run1"
    assert row["records"] == {"table": "predictions", "run_id": "pred_run1",
                              "by_strategy": {"technical-rsi-v1-7d": 1}, "total": 1}
    assert body["status_file"] == {"run_id": "pred_run1", "state": "succeeded"}  # infra hidden without admin
    assert client.get("/api/console/tasks/predictions", params={"admin": 1}).json()["status_file"]["free_mb"] == 9
    disc = client.get("/api/console/tasks/discovery").json()["runs"]["rows"][0]
    assert disc["records"]["total"] == 1
    assert client.get("/api/console/tasks/nope").status_code == 404
