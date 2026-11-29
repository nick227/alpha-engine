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
from app.internal_read_v1.research_console.tasks import LIFECYCLE, LOOPS, _db_file, _public, catalog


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
    return envelope("tasks", task=found, runs=_history(conn, found, admin=admin, tenant_id=tenant_id, limit=limit, offset=offset))
