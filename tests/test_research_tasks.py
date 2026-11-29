"""Task reads use research_runs and the status files the schedulers already write."""

from __future__ import annotations

import json
import os
import sqlite3
from datetime import datetime, timezone

from app.internal_read_v1.research_console.task_control import set_task_enabled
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
        "market_data", "discovery", "predictions", "ranges", "evaluation", "research_publisher",
        "daily_pipeline", "live_bars", "live", "replay", "optimizer",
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
    assert by_id["daily_pipeline"]["controllable"] is False
    assert by_id["research_publisher"]["schedule"] == "every 30 minutes"
    assert by_id["research_publisher"]["dataset_status"] == "unavailable"
    assert by_id["research_publisher"]["controllable"] is False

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
    assert build_task(conn, "daily_pipeline", admin=True)["task"]["controllable"] is True
    assert build_task(conn, "not_a_task") is None


def test_missing_lifecycle_table_is_unavailable():
    conn = sqlite3.connect(":memory:")
    conn.execute("CREATE TABLE loop_heartbeats (loop_type TEXT, status TEXT, created_at TEXT)")
    body = build_tasks(conn, admin=False)
    discovery = next(task for task in body["tasks"] if task["id"] == "discovery")
    assert discovery["dataset_status"] == "unavailable"
    assert discovery["total_runs"] is None
    assert discovery["schedule"].startswith("daily after ")


def test_publisher_uses_publication_rows_and_only_supported_tasks_toggle(tmp_path, monkeypatch):
    now = datetime.now(timezone.utc).isoformat()
    db = tmp_path / "alpha.db"
    conn = sqlite3.connect(db)
    conn.execute(
        """CREATE TABLE research_publications (
          id TEXT, tenant_id TEXT, received_at TEXT, market_date TEXT, status TEXT, run_status TEXT, strategy_key TEXT
        )"""
    )
    conn.execute(
        "INSERT INTO research_publications VALUES ('pub_1', 'default', ?, '2026-11-27', 'accepted', 'HEALTHY', 'trend')",
        (now,),
    )
    conn.commit()
    task = next(item for item in build_tasks(conn, admin=False)["tasks"] if item["id"] == "research_publisher")
    assert task["dataset_status"] == "current"
    assert task["last_result"] == "HEALTHY"
    assert task["total_runs"] == 1
    assert task["results"] == [{"dataset": "research_publications", "section": ""}]
    assert build_task(conn, "research_publisher")["runs"]["rows"][0]["strategy_key"] == "trend"

    class Scheduler:
        def start(self):
            self.started = True

        def stop(self):
            self.stopped = True

    app = type("App", (), {"state": type("State", (), {})()})()
    app.state.daily_scheduler = Scheduler()
    monkeypatch.delenv("ALPHA_SCHEDULER_ENABLED", raising=False)
    assert set_task_enabled(app, "research_publisher", False, db_path=str(db)) is False
    assert set_task_enabled(app, "daily_pipeline", True, db_path=str(db)) is True
    assert os.environ["ALPHA_SCHEDULER_ENABLED"] == "true"
    assert app.state.daily_scheduler.started is True
    assert json.loads((tmp_path / "task-controls.json").read_text())["ALPHA_SCHEDULER_ENABLED"] is True
