"""Stored execution rows for one task."""

from __future__ import annotations

import sqlite3
from typing import Any

from app.internal_read_v1.research_console.common import (
    STALE_HOURS,
    bounds,
    columns,
    empty_page,
    envelope,
    page_dict,
    paged,
)
from app.internal_read_v1.research_console.tasks import INFRA, LIFECYCLE, LOOPS, _db_file, _public, catalog


def _produced(conn: sqlite3.Connection, stage: str, summary: Any) -> dict[str, Any] | None:
    """Rows one lifecycle attempt produced, found by the run id its stage returned."""
    run_id = summary.get("run_id") if isinstance(summary, dict) else None
    if not run_id:
        return None
    queries = {
        "predictions": ("predictions", "SELECT strategy_id, COUNT(*) FROM predictions WHERE run_id = ? GROUP BY 1"),
        "discovery": ("discovery_candidates", "SELECT strategy_type, COUNT(*) FROM discovery_candidates "
                                              "WHERE json_extract(metadata_json, '$.run_id') = ? GROUP BY 1"),
        "ranges": ("price_range_forecasts", "SELECT horizon_sessions || ' sessions', COUNT(*) FROM price_range_forecasts "
                                            "WHERE run_id = ? GROUP BY 1"),
    }
    if stage not in queries:
        return {"run_id": run_id}
    table, sql = queries[stage]
    try:
        counts = dict(conn.execute(sql, (run_id,)).fetchall())
    except sqlite3.OperationalError:
        return None
    return {"table": table, "run_id": run_id, "by_strategy": counts, "total": sum(counts.values())}


def _status_file(conn: sqlite3.Connection, stage: str, *, admin: bool) -> dict[str, Any] | None:
    """The stage's own latest status file (what the lifecycle already writes)."""
    from app.jobs.research_lifecycle import stage_status

    db = _db_file(conn)
    record = stage_status(stage, db) if db else None
    if record is None or admin:
        return record
    return {key: value for key, value in record.items() if key not in INFRA | {"budget"}}


def _history(conn: sqlite3.Connection, task: dict[str, Any], *, admin: bool, tenant_id: str, limit: int | None, offset: int | None) -> dict[str, Any]:
    limit, offset = bounds(limit, offset)
    task_id = task["id"]
    if task_id in {stage for stage, _, _ in LIFECYCLE}:
        names = columns(conn, "research_runs")
        picked = [name for name in task["history_columns"] + ["summary_json"] if name in names]
        page = paged(
            conn, table="research_runs", tenant_id=tenant_id, order="started_at DESC",
            where="stage = ?", params=(task_id,), limit=limit, offset=offset,
            time_column="started_at", stale_after_hours=168, json_keys=("summary_json",), select=", ".join(picked) or "stage",
        )
        for row in page["rows"]:
            if "summary_json" in row:
                row["summary"] = row.pop("summary_json")
            row["records"] = _produced(conn, task_id, row.get("summary"))
        return page
    if task_id == "research_publisher":
        names = columns(conn, "research_publications")
        picked = [name for name in task["history_columns"] if name in names]
        return paged(
            conn, table="research_publications", tenant_id=tenant_id, order="received_at DESC",
            limit=limit, offset=offset, time_column="received_at", stale_after_hours=48,
            select=", ".join(picked) or "id",
        )
    if task_id in LOOPS:
        picked = [name for name in task["history_columns"] if name in columns(conn, "loop_heartbeats")]
        return paged(
            conn, table="loop_heartbeats", tenant_id=tenant_id, order="created_at DESC",
            where="loop_type = ?", params=(task_id,), limit=limit, offset=offset,
            time_column="created_at", stale_after_hours=STALE_HOURS["loop_heartbeats"], select=", ".join(picked) or "loop_type",
        )
    db = _db_file(conn)
    record = None
    if db and task_id == "daily_pipeline":
        from app.jobs.pipeline_control import read_status
        record = _public(read_status(db), admin)
    elif db and task_id == "live_bars":
        from app.jobs.live_bars import read_status
        record = _public(read_status(db), admin)
    if not record:
        return empty_page("empty" if task["dataset_status"] != "unavailable" else "unavailable", limit, offset)
    shown = {key: record.get(key) for key in task["history_columns"] if key in record}
    if offset:
        return page_dict(dataset_status=task["dataset_status"], as_of=task["last_run"], total=1, limit=limit, offset=offset, rows=[])
    return page_dict(dataset_status=task["dataset_status"], as_of=task["last_run"], total=1, limit=limit, offset=0, rows=[shown])


def build_task(conn: sqlite3.Connection, task_id: str, *, admin: bool = False, tenant_id: str = "default", limit: int | None = None, offset: int | None = None, **_unused: Any) -> dict[str, Any] | None:
    found = next((task for task in catalog(conn, admin=admin, tenant_id=tenant_id) if task["id"] == task_id), None)
    if found is None:
        return None
    extra = {}
    if task_id in {stage for stage, _, _ in LIFECYCLE}:
        extra["status_file"] = _status_file(conn, task_id, admin=admin)
    return envelope("tasks", task=found, runs=_history(conn, found, admin=admin, tenant_id=tenant_id, limit=limit,
                                                       offset=offset), **extra)
