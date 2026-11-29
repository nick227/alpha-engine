"""Research publisher task from stored publication rows. The cron is the Railway service schedule."""

from __future__ import annotations

import sqlite3
from typing import Any

from app.internal_read_v1.research_console.common import columns, table_present
from app.internal_read_v1.research_console.tasks import _task

PUBLISHER_COLUMNS = ("received_at", "market_date", "status", "run_status", "strategy_key", "id")


def publisher_task(conn: sqlite3.Connection, *, admin: bool, tenant_id: str = "default") -> dict[str, Any]:
    names = columns(conn, "research_publications")
    present = table_present(conn, "research_publications") and {"received_at", "status"} <= names
    total = None
    last_run = None
    last_result = None
    if present:
        tenant_sql = " WHERE tenant_id = ?" if "tenant_id" in names else ""
        bind = (tenant_id,) if tenant_sql else ()
        counted = conn.execute(f"SELECT COUNT(*) AS n FROM research_publications{tenant_sql}", bind).fetchone()
        total = int(counted[0])
        select_sql = "received_at, status, run_status" if "run_status" in names else "received_at, status, NULL"
        row = conn.execute(
            f"SELECT {select_sql} FROM research_publications{tenant_sql} ORDER BY received_at DESC LIMIT 1",
            bind,
        ).fetchone()
        if row is not None:
            last_run = row[0]
            last_result = row[2] or row[1]
    columns_out = list(PUBLISHER_COLUMNS)
    if admin:
        columns_out += ["publisher_key_id", "worker_id"]
    return _task(
        "research_publisher", "every 30 minutes", enabled=True, present=present,
        last_run=last_run, last_result=last_result, total=total, stale_hours=48,
        results=[{"dataset": "research_publications", "section": ""}],
        history_table="research_publications", history_columns=columns_out,
    )
