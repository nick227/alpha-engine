"""Task list and execution history. Reads research_runs and existing scheduler status. Does not start jobs."""

from __future__ import annotations

import os
import sqlite3
from typing import Any

from app.internal_read_v1.research_console.common import (
    STALE_HOURS,
    classify,
    columns,
    envelope,
    table_present,
)

LIFECYCLE = (
    ("market_data", 120, (("price_bars", "market"),)),
    ("discovery", 168, (("discovery_candidates", "discovery"),)),
    ("predictions", 168, (("predictions", "predictions"),)),
    ("ranges", 168, (("price_range_forecasts", "forecasts"),)),
    ("evaluation", 168, (("prediction_outcomes", "predictions"),)),
)
LOOPS = ("live", "replay", "optimizer")
RUN_FIELDS = (
    "id", "cycle_id", "stage", "market_session", "utc_day", "attempt", "state", "reason",
    "started_at", "finished_at", "summary_json",
)
ADMIN_RUN_FIELDS = ("free_mb", "db_mb")
INFRA = {"host", "pid", "db_path", "database_path", "free_mb", "db_mb", "min_free_mb", "notes"}


def _flag(name: str, default: bool = False) -> bool:
    raw = os.environ.get(name, "").strip().lower()
    if raw == "":
        return default
    return raw in {"1", "true", "t", "yes", "y", "on"}


def _hour(name: str, default: int) -> int:
    try:
        return int(os.environ.get(name, str(default)))
    except (TypeError, ValueError):
        return default


def _daily(hour: int) -> str:
    return f"daily after {hour:02d}:00 UTC"


def _db_file(conn: sqlite3.Connection) -> str | None:
    row = conn.execute("PRAGMA database_list").fetchone()
    path = row[2] if row and len(row) > 2 else None
    return str(path) if path else None


def _public(row: dict[str, Any] | None, admin: bool) -> dict[str, Any] | None:
    if row is None:
        return None
    if admin:
        return dict(row)
    return {key: value for key, value in row.items() if key not in INFRA}


def _results(pairs: tuple[tuple[str, str], ...]) -> list[dict[str, str]]:
    return [{"dataset": dataset, "section": section} for dataset, section in pairs]


def _task(task_id: str, schedule: str, *, enabled: bool, present: bool, last_run: str | None,
          last_result: str | None, total: int | None, stale_hours: float, results: list[dict[str, str]],
          history_table: str, history_columns: list[str], controllable: bool = False) -> dict[str, Any]:
    if not present:
        status = "unavailable"
    elif not enabled:
        status = "inactive"
    elif total == 0 or (total is None and not last_run):
        status = "empty"
    else:
        status = classify(1, last_run, stale_after_hours=stale_hours)
    return {
        "id": task_id,
        "task": task_id,
        "schedule": schedule,
        "last_run": last_run,
        "last_result": last_result,
        "total_runs": total,
        "dataset_status": status,
        "enabled": enabled,
        "controllable": controllable,
        "results": results,
        "history_table": history_table,
        "history_columns": history_columns,
    }


def _lifecycle_stage(conn: sqlite3.Connection, stage: str, stale_hours: float, results: tuple, *, admin: bool) -> dict[str, Any]:
    names = columns(conn, "research_runs")
    present = table_present(conn, "research_runs") and {"stage", "started_at", "state"} <= names
    total = None
    last: dict[str, Any] | None = None
    if present:
        counted = conn.execute("SELECT COUNT(*) AS n FROM research_runs WHERE stage = ?", (stage,)).fetchone()
        total = int(counted[0])
        picked = [name for name in (*RUN_FIELDS, *(ADMIN_RUN_FIELDS if admin else ())) if name in names]
        row = conn.execute(
            f"SELECT {', '.join(picked)} FROM research_runs WHERE stage = ? ORDER BY started_at DESC LIMIT 1",
            (stage,),
        ).fetchone()
        if row is not None:
            last = dict(zip(picked, row))
    fields = [name for name in RUN_FIELDS if name != "summary_json"] + (list(ADMIN_RUN_FIELDS) if admin else [])
    return _task(
        stage, _daily(_hour("ALPHA_RESEARCH_LIFECYCLE_UTC_HOUR", 22)),
        enabled=_flag("ALPHA_RESEARCH_LIFECYCLE_ENABLED"), present=present,
        last_run=None if last is None else last.get("finished_at") or last.get("started_at"),
        last_result=None if last is None else last.get("state"), total=total, stale_hours=stale_hours,
        results=_results(results), history_table="research_runs", history_columns=fields,
    )


def _pipeline(conn: sqlite3.Connection, *, admin: bool) -> dict[str, Any]:
    from app.jobs.pipeline_control import read_status

    db = _db_file(conn)
    record = read_status(db) if db else None
    last_run = None if record is None else record.get("finished_at") or record.get("started_at")
    skip = None if record is None else record.get("last_skip") or {}
    last_result = None if record is None else record.get("state") or skip.get("reason")
    columns_out = ["started_at", "finished_at", "state", "trigger", "exit_code", "current_stage", "current_stage_status", "error"]
    if admin:
        columns_out += ["host", "pid", "db_path"]
    return _task(
        "daily_pipeline", _daily(_hour("ALPHA_SCHEDULER_UTC_HOUR", 21)), enabled=_flag("ALPHA_SCHEDULER_ENABLED"),
        present=True, last_run=last_run, last_result=last_result, total=None, stale_hours=48, controllable=admin,
        results=_results((("price_bars", "market"), ("discovery_candidates", "discovery"), ("predictions", "predictions"), ("consensus_signals", "consensus"))),
        history_table="pipeline-status", history_columns=columns_out,
    )


def _live_bars(conn: sqlite3.Connection, *, admin: bool) -> dict[str, Any]:
    from app.jobs.live_bars import read_status

    record = read_status(_db_file(conn)) if _db_file(conn) else None
    columns_out = ["started_at", "finished_at", "state", "reason", "trigger", "market_date", "inserted", "corrected", "unchanged", "error"]
    if admin:
        columns_out += ["free_mb", "min_free_mb"]
    return _task(
        "live_bars", _daily(_hour("ALPHA_LIVE_BARS_UTC_HOUR", 22)), enabled=_flag("ALPHA_LIVE_BARS_ENABLED"),
        present=True, controllable=admin, last_run=None if record is None else record.get("finished_at") or record.get("started_at"),
        last_result=None if record is None else record.get("state"), total=None, stale_hours=48,
        results=_results((("price_bars", "market"),)), history_table="live-bars-status", history_columns=columns_out,
    )


def _loop(conn: sqlite3.Connection, name: str, *, admin: bool, tenant_id: str) -> dict[str, Any]:
    names = columns(conn, "loop_heartbeats")
    present = table_present(conn, "loop_heartbeats") and {"loop_type", "created_at", "status"} <= names
    total = 0
    last_run = None
    last_result = None
    if present:
        tenant_sql = " AND tenant_id = ?" if "tenant_id" in names else ""
        bind = (name, tenant_id) if tenant_sql else (name,)
        row = conn.execute(
            f"SELECT COUNT(*) AS n, MAX(created_at) AS last_run FROM loop_heartbeats WHERE loop_type = ?{tenant_sql}",
            bind,
        ).fetchone()
        total = int(row[0])
        last_run = row[1]
        if last_run:
            status_bind = (name, last_run, tenant_id) if tenant_sql else (name, last_run)
            found = conn.execute(
                f"SELECT status FROM loop_heartbeats WHERE loop_type = ? AND created_at = ?{tenant_sql} LIMIT 1",
                status_bind,
            ).fetchone()
            last_result = found[0] if found else None
    interval = _hour("ALPHA_RUNTIME_INTERVAL", 5)
    enabled = _flag(f"ALPHA_RUNTIME_ENABLE_{name.upper()}", True)
    no_beat = present and total == 0
    task = _task(
        name, f"every {interval}s", enabled=enabled and not no_beat, present=present,
        last_run=last_run, last_result=last_result, total=total if present else None,
        stale_hours=STALE_HOURS["loop_heartbeats"],
        results=_results((("raw_events", "events"), ("predictions", "predictions")) if name == "replay" else (("loop_heartbeats", "system"),)),
        history_table="loop_heartbeats",
        history_columns=["created_at", "status", "run_id", "loop_type"] + (["notes"] if admin else []),
    )
    if no_beat:
        task["dataset_status"] = "inactive"
    return task


def catalog(conn: sqlite3.Connection, *, admin: bool, tenant_id: str = "default") -> list[dict[str, Any]]:
    from app.internal_read_v1.research_console.task_publisher import publisher_task

    tasks = [_lifecycle_stage(conn, stage, hours, results, admin=admin) for stage, hours, results in LIFECYCLE]
    tasks.append(publisher_task(conn, admin=admin, tenant_id=tenant_id))
    tasks.extend((_pipeline(conn, admin=admin), _live_bars(conn, admin=admin)))
    tasks.extend(_loop(conn, name, admin=admin, tenant_id=tenant_id) for name in LOOPS)
    return tasks


def build_tasks(conn: sqlite3.Connection, *, admin: bool = False, tenant_id: str = "default", **_unused: Any) -> dict[str, Any]:
    return envelope("tasks", tasks=catalog(conn, admin=admin, tenant_id=tenant_id))
