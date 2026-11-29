"""Strategy definitions, configuration, performance, regime stats, stability, evolution."""

from __future__ import annotations

import sqlite3
from typing import Any

from app.internal_read_v1.research_console.common import (
    STALE_HOURS,
    envelope,
    fetch_one,
    paged,
    table_present,
)


def _definitions(conn, tenant_id, track, status, limit, offset):
    filters, params = [], []
    if track:
        filters.append("track = ?")
        params.append(track)
    if status:
        filters.append("status = ?")
        params.append(status)
    # `strategies` has no created_at column; ordering by it made the whole page unavailable
    page = paged(
        conn, table="strategies", tenant_id=tenant_id, order="id",
        where=" AND ".join(filters), params=tuple(params), limit=limit, offset=offset,
        time_column="activated_at", stale_after_hours=None,
        json_keys=("config_json",),
    )
    for row in page["rows"]:
        row["dataset_status"] = "inactive" if int(row.get("active") or 0) == 0 else "current"
    if page["dataset_status"] in {"unavailable", "empty"} or not table_present(conn, "strategies"):
        return page
    active = fetch_one(conn, "SELECT COALESCE(SUM(active), 0) AS n FROM strategies WHERE tenant_id = ?", (tenant_id,))
    if active is not None and int(active.get("n") or 0) == 0 and page["total"]:
        page["dataset_status"] = "inactive"
    return page


def build_strategies(
    conn: sqlite3.Connection,
    *,
    tenant_id: str = "default",
    track: str | None = None,
    status: str | None = None,
    limit: int | None = 25,
    offset: int | None = 0,
    offset_performance: int | None = 0,
    offset_evolution: int | None = 0,
    offset_forward: int | None = 0,
    **_unused: Any,
) -> dict[str, Any]:
    return envelope(
        "strategies",
        definitions=_definitions(conn, tenant_id, track, status, limit, offset),
        # forward evidence and qualification (validated_edge + reason); qualification never hides results
        forward_performance=paged(
            conn, table="strategy_forward_performance", tenant_id=tenant_id,
            order="validated_edge DESC, n DESC, strategy_id", limit=limit, offset=offset_forward,
            time_column="computed_at", stale_after_hours=STALE_HOURS["strategy_performance"],
        ),
        performance=paged(
            conn, table="strategy_performance", tenant_id=tenant_id, order="updated_at DESC",
            limit=limit, offset=offset_performance, time_column="updated_at",
            stale_after_hours=STALE_HOURS["strategy_performance"],
        ),
        regimes=paged(
            conn, table="regime_performance", tenant_id=tenant_id, order="regime",
            limit=limit, offset=0, time_column="updated_at",
            stale_after_hours=STALE_HOURS["regime_performance"],
        ),
        stability=paged(
            conn, table="strategy_stability", tenant_id=tenant_id, order="updated_at DESC",
            limit=limit, offset=0, time_column="updated_at",
            stale_after_hours=STALE_HOURS["strategy_stability"],
        ),
        evolution=paged(
            conn, table="promotion_events", tenant_id=tenant_id, order="created_at DESC",
            limit=limit, offset=offset_evolution, time_column="created_at",
            stale_after_hours=None, json_keys=("metadata_json",),
        ),
    )
