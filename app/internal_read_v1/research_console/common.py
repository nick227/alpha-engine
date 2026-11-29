"""Shared readers for research-console-read-v1. Column names stay as stored."""

from __future__ import annotations

import json
import sqlite3
from datetime import datetime, timezone
from typing import Any

CONTRACT = "research-console-read-v1"

# Hours after which an operational feed is stale. None means age is not a status.
STALE_HOURS = {
    "price_bars": 120,
    "raw_events": 168,
    "scored_events": 168,
    "discovery_candidates": 168,
    "discovery_candidate_outcomes": 168,
    "predictions": 168,
    "prediction_runs": 168,
    "consensus_signals": 168,
    "ranking_snapshots": 72,
    "house_recommendations": 168,
    "ml_models": 720,
    "loop_heartbeats": 36,
    "strategy_performance": 720,
    "regime_performance": 720,
    "strategy_stability": 720,
}


def generated_at() -> str:
    return datetime.now(timezone.utc).isoformat()


def parse_time(value: str | None) -> datetime | None:
    if not value:
        return None
    text = str(value).strip().replace("Z", "+00:00")
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def classify(row_count: int | None, as_of: str | None, *, stale_after_hours: float | None, inactive: bool = False) -> str:
    if inactive:
        return "inactive"
    if row_count is None:
        return "unavailable"
    if row_count == 0:
        return "empty"
    if stale_after_hours is None:
        return "current"
    parsed = parse_time(as_of)
    if parsed is None:
        return "stale"
    age = (datetime.now(timezone.utc) - parsed).total_seconds() / 3600.0
    return "stale" if age > stale_after_hours else "current"


def bounds(limit: int | None, offset: int | None) -> tuple[int, int]:
    try:
        size = int(25 if limit is None else limit)
    except (TypeError, ValueError):
        size = 25
    try:
        skip = int(offset or 0)
    except (TypeError, ValueError):
        skip = 0
    return max(1, min(100, size)), max(0, skip)


def fetch_all(conn: sqlite3.Connection, sql: str, params: tuple = ()) -> list[dict[str, Any]] | None:
    try:
        cur = conn.execute(sql, params)
    except sqlite3.OperationalError:
        return None
    if cur.description is None:
        return []
    names = [item[0] for item in cur.description]
    return [dict(zip(names, row)) for row in cur.fetchall()]


def fetch_one(conn: sqlite3.Connection, sql: str, params: tuple = ()) -> dict[str, Any] | None:
    rows = fetch_all(conn, sql, params)
    if rows is None:
        return None
    return rows[0] if rows else {}


def table_present(conn: sqlite3.Connection, table: str) -> bool:
    row = fetch_one(conn, "SELECT 1 AS ok FROM sqlite_master WHERE type = 'table' AND name = ?", (table,))
    return bool(row)


def columns(conn: sqlite3.Connection, table: str) -> set[str]:
    if not table_present(conn, table):
        return set()
    info = fetch_all(conn, f"PRAGMA table_info({table})") or []
    return {str(row.get("name")) for row in info}


def loads(value: Any) -> Any:
    if not isinstance(value, str) or not value:
        return value
    try:
        return json.loads(value)
    except json.JSONDecodeError:
        return value


def parse_json(row: dict[str, Any], keys: tuple[str, ...]) -> dict[str, Any]:
    out = dict(row)
    for key in keys:
        if key in out:
            out[key] = loads(out[key])
    return out


def evidence_select(conn: sqlite3.Connection, table: str) -> str:
    """`*` plus `evidence_kind` (backtest | forward | replay | ...), using the research-data catalog rule.

    Every row stays visible; the label only says what kind of evidence it is."""
    from app.internal_read_v1.research_data import CATALOG_BY_NAME

    spec = CATALOG_BY_NAME.get(table)
    cols = columns(conn, table)
    if spec is None or not cols or not set(spec.evidence_columns) <= cols:
        return "*, 'unclassified' AS evidence_kind"
    return f"*, ({spec.evidence_sql}) AS evidence_kind"


def envelope(section: str, **payload: Any) -> dict[str, Any]:
    return {"contract": CONTRACT, "section": section, "generated_at": generated_at(), **payload}


def page_dict(*, dataset_status: str, as_of: str | None, total: int | None, limit: int, offset: int, rows: list) -> dict[str, Any]:
    return {
        "dataset_status": dataset_status,
        "as_of": as_of,
        "total": total,
        "limit": limit,
        "offset": offset,
        "rows": rows,
    }


def empty_page(status: str, limit: int, offset: int) -> dict[str, Any]:
    return page_dict(dataset_status=status, as_of=None, total=0 if status == "empty" else None, limit=limit, offset=offset, rows=[])


def table_summary(conn: sqlite3.Connection, table: str, tenant_id: str, time_column: str | None, stale_after_hours: float | None) -> dict[str, Any]:
    if not table_present(conn, table):
        return {"name": table, "present": False, "row_count": None, "as_of": None, "dataset_status": "unavailable"}
    cols = columns(conn, table)
    where = "WHERE tenant_id = ?" if "tenant_id" in cols else ""
    params = (tenant_id,) if "tenant_id" in cols else ()
    time_sql = f", MAX({time_column}) AS as_of" if time_column and time_column in cols else ", NULL AS as_of"
    row = fetch_one(conn, f"SELECT COUNT(*) AS row_count{time_sql} FROM {table} {where}", params)
    if row is None:
        return {"name": table, "present": True, "row_count": None, "as_of": None, "dataset_status": "unavailable"}
    count = int(row.get("row_count") or 0)
    as_of = row.get("as_of")
    hours = stale_after_hours if time_column and time_column in cols else None
    return {
        "name": table,
        "present": True,
        "row_count": count,
        "as_of": as_of,
        "dataset_status": classify(count, as_of, stale_after_hours=hours),
    }


def paged(
    conn: sqlite3.Connection,
    *,
    table: str,
    tenant_id: str,
    order: str,
    where: str = "",
    params: tuple = (),
    limit: int | None = 25,
    offset: int | None = 0,
    time_column: str | None = None,
    stale_after_hours: float | None = None,
    json_keys: tuple[str, ...] = (),
    select: str = "*",
) -> dict[str, Any]:
    limit, offset = bounds(limit, offset)
    if not table_present(conn, table):
        return empty_page("unavailable", limit, offset)
    cols = columns(conn, table)
    parts = ["tenant_id = ?"] if "tenant_id" in cols else ["1 = 1"]
    bind: list[Any] = [tenant_id] if "tenant_id" in cols else []
    if where:
        parts.append(f"({where})")
        bind.extend(params)
    clause = "WHERE " + " AND ".join(parts)
    counted = fetch_one(conn, f"SELECT COUNT(*) AS n FROM {table} {clause}", tuple(bind))
    if counted is None:
        return empty_page("unavailable", limit, offset)
    total = int(counted.get("n") or 0)
    as_of = None
    if time_column and time_column in cols:
        timed = fetch_one(conn, f"SELECT MAX({time_column}) AS as_of FROM {table} {clause}", tuple(bind))
        as_of = None if timed is None else timed.get("as_of")
    status = classify(total, as_of, stale_after_hours=stale_after_hours if time_column else None)
    rows = fetch_all(
        conn,
        f"SELECT {select} FROM {table} {clause} ORDER BY {order} LIMIT ? OFFSET ?",
        (*bind, limit, offset),
    )
    if rows is None:
        return empty_page("unavailable", limit, offset)
    return page_dict(
        dataset_status=status,
        as_of=as_of,
        total=total,
        limit=limit,
        offset=offset,
        rows=[parse_json(row, json_keys) for row in rows],
    )
