"""System status, inventory, table counts, coverage, and freshness."""

from __future__ import annotations

import sqlite3
from typing import Any

from app.internal_read_v1.research_console.common import (
    STALE_HOURS,
    classify,
    columns,
    envelope,
    fetch_all,
    fetch_one,
    table_present,
    table_summary,
)

TABLES: tuple[tuple[str, str | None], ...] = (
    ("price_bars", "timestamp"),
    ("raw_events", "timestamp"),
    ("scored_events", None),
    ("mra_outcomes", None),
    ("discovery_candidates", "as_of_date"),
    ("discovery_candidate_outcomes", "as_of_date"),
    ("discovery_outcomes", "watchlist_date"),
    ("predictions", "timestamp"),
    ("prediction_outcomes", "evaluated_at"),
    ("prediction_runs", "created_at"),
    ("predicted_series_points", "timestamp"),
    ("actual_series_points", "timestamp"),
    ("prediction_scores", "created_at"),
    ("strategies", "created_at"),
    ("strategy_performance", "updated_at"),
    ("regime_performance", "updated_at"),
    ("strategy_stability", "updated_at"),
    ("promotion_events", "created_at"),
    ("consensus_signals", "created_at"),
    ("ranking_snapshots", "timestamp"),
    ("house_recommendations", "as_of"),
    ("ml_models", "created_at"),
    ("ml_learning_rows", "created_at"),
    ("fundamentals_snapshot", "as_of_date"),
    ("loop_heartbeats", "created_at"),
)

KNOWN_LOOPS = ("live", "replay", "optimizer")


def _coverage(conn: sqlite3.Connection, tenant_id: str) -> dict[str, Any]:
    if not table_present(conn, "price_bars"):
        return {"dataset_status": "unavailable", "timeframes": [], "months": []}
    frames = fetch_all(
        conn,
        """
        SELECT timeframe, COUNT(*) AS row_count,
               MIN(timestamp) AS coverage_start, MAX(timestamp) AS coverage_end
        FROM price_bars WHERE tenant_id = ? GROUP BY timeframe ORDER BY timeframe
        """,
        (tenant_id,),
    )
    if frames is None:
        return {"dataset_status": "unavailable", "timeframes": [], "months": []}
    for row in frames:
        row["dataset_status"] = classify(
            int(row["row_count"]), row.get("coverage_end"), stale_after_hours=STALE_HOURS["price_bars"]
        )
    months = fetch_all(
        conn,
        """
        SELECT substr(timestamp, 1, 7) AS month, COUNT(*) AS row_count
        FROM price_bars WHERE tenant_id = ? AND timeframe = '1d'
        GROUP BY month ORDER BY month
        """,
        (tenant_id,),
    ) or []
    if not frames:
        status = "empty"
    elif any(row["dataset_status"] == "stale" for row in frames):
        status = "stale"
    else:
        status = "current"
    return {"dataset_status": status, "timeframes": frames, "months": months}


def _heartbeats(conn: sqlite3.Connection, tenant_id: str, admin: bool) -> dict[str, Any]:
    if not table_present(conn, "loop_heartbeats"):
        return {"dataset_status": "unavailable", "rows": []}
    cols = columns(conn, "loop_heartbeats")
    notes = ", notes" if admin and "notes" in cols else ""
    found = fetch_all(
        conn,
        f"""
        SELECT loop_type, status, created_at{notes}
        FROM loop_heartbeats AS beat
        WHERE tenant_id = ? AND created_at = (
          SELECT MAX(created_at) FROM loop_heartbeats
          WHERE tenant_id = beat.tenant_id AND loop_type = beat.loop_type
        )
        """,
        (tenant_id,),
    )
    if found is None:
        return {"dataset_status": "unavailable", "rows": []}
    by_type = {row["loop_type"]: row for row in found}
    names = list(KNOWN_LOOPS) + [name for name in by_type if name not in KNOWN_LOOPS]
    rows = []
    for name in names:
        row = by_type.get(name)
        if row is None:
            rows.append({"loop_type": name, "status": None, "created_at": None, "dataset_status": "inactive"})
            continue
        item = dict(row)
        item["dataset_status"] = classify(1, row.get("created_at"), stale_after_hours=STALE_HOURS["loop_heartbeats"])
        rows.append(item)
    if not found:
        status = "inactive"
    elif any(row["dataset_status"] == "stale" for row in rows):
        status = "stale"
    else:
        status = "current"
    return {"dataset_status": status, "rows": rows}


def _health(conn: sqlite3.Connection, tenant_id: str, admin: bool) -> tuple[dict[str, Any], dict[str, Any] | None]:
    infrastructure = None
    if admin:
        path_row = conn.execute("PRAGMA database_list").fetchone()
        database_path = path_row[2] if path_row else None
        try:
            from app.internal_read_v1.data_health_read import _profiles_base, _read_pipeline_sentinel, _repo_root

            root = _repo_root()
            infrastructure = {
                "database_path": database_path,
                "profile_directory": str(_profiles_base(root)),
                "pipeline_sentinel": _read_pipeline_sentinel(root),
            }
        except Exception:
            infrastructure = {"database_path": database_path, "profile_directory": None, "pipeline_sentinel": None}
    previous = conn.row_factory
    conn.row_factory = sqlite3.Row
    try:
        from app.internal_read_v1.data_health_read import build_data_health_compact

        health = build_data_health_compact(conn, tenant_id=tenant_id)
        health.pop("pipeline_sentinel", None)
    except Exception:
        health = {"overall": "unavailable", "dataset_status": "unavailable"}
    finally:
        conn.row_factory = previous
    return health, infrastructure


def build_foundation(conn: sqlite3.Connection, *, tenant_id: str = "default", admin: bool = False, **_unused: Any) -> dict[str, Any]:
    tables = [
        table_summary(conn, name, tenant_id, column, STALE_HOURS.get(name) if column else None)
        for name, column in TABLES
    ]
    health, infrastructure = _health(conn, tenant_id, admin)
    counted = fetch_one(conn, "SELECT COUNT(*) AS n FROM sqlite_master WHERE type = 'table'")
    return envelope(
        "foundation",
        health=health,
        heartbeats=_heartbeats(conn, tenant_id, admin),
        tables=tables,
        sqlite_table_count=None if counted is None else int(counted.get("n") or 0),
        coverage=_coverage(conn, tenant_id),
        infrastructure=infrastructure,
    )
