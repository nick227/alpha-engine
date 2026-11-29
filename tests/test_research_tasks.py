"""Task reads use research_runs and the status files the schedulers already write."""

from __future__ import annotations

import json
import sqlite3
from datetime import datetime, timezone

from app.internal_read_v1.research_console.task_history import build_task
from app.internal_read_v1.research_console.tasks import build_tasks


def _conn(path):
    conn = sqlite3.connect(path)
    conn.executescript(
        """
        CREATE TABLE research_runs (
          id TEXT, cycle_id TEXT, stage TEXT, market_session TEXT, utc_day TEXT, attempt INTEGER,
          state TEXT, reason TEXT, started_at TEXT, finished_at TEXT, free_mb INTEGER, db_mb INTEGER,
          summary_json TEXT
        );
        CREATE TABLE loop_heartbeats (
          id TEXT, tenant_id TEXT, loop_type TEXT, status TEXT, notes TEXT, run_id TEXT, created_at TEXT
        );
        """
    )
    return conn


def test_tasks_read_lifecycle_runs_and_scheduler_status(tmp_path, monkeypatch):
    now = datetime.now(timezone.utc).isoformat()
    db = tmp_path / "alpha.db"
    conn = _conn(db)
    conn.execute(
        "INSERT INTO research_runs VALUES (?, ?, 'discovery', '2026-11-27', '2026-11-28', 1, 'succeeded', NULL, ?, ?, 10, 20, ?)",
        ("rr_1", "cyc_1", now, now, '{"predictions": 2}'),
    )
    conn.execute(
        "INSERT INTO loop_heartbeats VALUES ('hb', 'default', 'replay', 'ok', 'host=secret', 'run_1', ?)",
        (now,),
    )
    conn.commit()
    (tmp_path / "pipeline-status.json").write_text(json.dumps({
        "state": "succeeded", "started_at": now, "finished_at": now, "host": "secret-host", "db_path": str(db),
    }), encoding="utf-8")
    monkeypatch.setenv("ALPHA_RESEARCH_LIFECYCLE_ENABLED", "true")
    monkeypatch.setenv("ALPHA_SCHEDULER_ENABLED", "true")
    monkeypatch.delenv("ALPHA_LIVE_BARS_ENABLED", raising=False)

    body = build_tasks(conn, admin=False)
    by_id = {task["id"]: task for task in body["tasks"]}
    assert [task["id"] for task in body["tasks"]] == [
        "market_data", "discovery", "predictions", "evaluation", "daily_pipeline", "live_bars", "live", "replay", "optimizer",
    ]
    assert by_id["discovery"]["dataset_status"] == "current"
    assert by_id["discovery"]["last_result"] == "succeeded"
    assert by_id["discovery"]["total_runs"] == 1
    assert by_id["discovery"]["results"] == [{"dataset": "discovery_candidates", "section": "discovery"}]
    assert by_id["market_data"]["dataset_status"] == "empty"
    assert by_id["market_data"]["total_runs"] == 0
    assert by_id["daily_pipeline"]["dataset_status"] == "current"
    assert by_id["daily_pipeline"]["total_runs"] is None
    assert by_id["daily_pipeline"]["schedule"].startswith("daily after ")
    assert by_id["live_bars"]["dataset_status"] == "inactive"
    assert by_id["replay"]["dataset_status"] == "current"
    assert by_id["replay"]["results"][0]["section"] == "events"
    assert by_id["optimizer"]["dataset_status"] == "inactive"
    assert "host" not in by_id["daily_pipeline"]

    member = build_task(conn, "daily_pipeline", admin=False)
    assert member["runs"]["rows"][0]["state"] == "succeeded"
    assert "host" not in member["runs"]["rows"][0]
    admin = build_task(conn, "daily_pipeline", admin=True)
    assert admin["runs"]["rows"][0]["host"] == "secret-host"

    history = build_task(conn, "discovery", admin=False)
    assert history["runs"]["rows"][0]["summary"] == {"predictions": 2}
    assert "free_mb" not in history["runs"]["rows"][0]
    replay = build_task(conn, "replay", admin=False)
    assert "notes" not in replay["runs"]["rows"][0]
    assert build_task(conn, "replay", admin=True)["runs"]["rows"][0]["notes"] == "host=secret"
    assert build_task(conn, "not_a_task") is None


def test_missing_lifecycle_table_is_unavailable():
    conn = sqlite3.connect(":memory:")
    conn.execute("CREATE TABLE loop_heartbeats (loop_type TEXT, status TEXT, created_at TEXT)")
    body = build_tasks(conn, admin=False)
    discovery = next(task for task in body["tasks"] if task["id"] == "discovery")
    assert discovery["dataset_status"] == "unavailable"
    assert discovery["total_runs"] is None
    assert discovery["schedule"].startswith("daily after ")
