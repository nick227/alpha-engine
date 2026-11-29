"""Consensus signals, component weights, rankings, and house recommendations."""

from __future__ import annotations

import sqlite3
from typing import Any

from app.internal_read_v1.research_console.common import (
    STALE_HOURS,
    classify,
    empty_page,
    envelope,
    evidence_select,
    fetch_all,
    fetch_one,
    page_dict,
    parse_json,
    paged,
    table_present,
    bounds,
)


def _rankings(conn, tenant_id, ticker, limit, offset):
    limit, offset = bounds(limit, offset)
    if not table_present(conn, "ranking_snapshots"):
        return empty_page("unavailable", limit, offset)
    symbol = (ticker or "").strip().upper()
    ticker_sql = "AND ticker = ?" if symbol else ""
    base = (tenant_id, symbol) if symbol else (tenant_id,)
    newest = fetch_one(
        conn,
        f"SELECT MAX(timestamp) AS as_of FROM ranking_snapshots WHERE tenant_id = ? {ticker_sql}",
        base,
    )
    if newest is None:
        return empty_page("unavailable", limit, offset)
    as_of = newest.get("as_of")
    if not as_of:
        return empty_page("empty", limit, offset)
    bind = (*base, as_of)
    clause = f"tenant_id = ? {ticker_sql} AND timestamp = ?"
    counted = fetch_one(conn, f"SELECT COUNT(*) AS n FROM ranking_snapshots WHERE {clause}", bind)
    rows = fetch_all(
        conn,
        f"""
        SELECT ticker, score, conviction, regime, timestamp, attribution_json
        FROM ranking_snapshots WHERE {clause}
        ORDER BY score DESC LIMIT ? OFFSET ?
        """,
        (*bind, limit, offset),
    )
    total = None if counted is None else int(counted.get("n") or 0)
    if rows is None or total is None:
        return empty_page("unavailable", limit, offset)
    return page_dict(
        dataset_status=classify(total, as_of, stale_after_hours=STALE_HOURS["ranking_snapshots"]),
        as_of=as_of,
        total=total,
        limit=limit,
        offset=offset,
        rows=[parse_json(row, ("attribution_json",)) for row in rows],
    )


def build_consensus(
    conn: sqlite3.Connection,
    *,
    tenant_id: str = "default",
    ticker: str | None = None,
    limit: int | None = 25,
    offset: int | None = 0,
    offset_rankings: int | None = 0,
    offset_recommendations: int | None = 0,
    **_unused: Any,
) -> dict[str, Any]:
    symbol = (ticker or "").strip().upper()
    where = "ticker = ?" if symbol else ""
    params = (symbol,) if symbol else ()
    return envelope(
        "consensus",
        signals=paged(
            conn, table="consensus_signals", tenant_id=tenant_id, order="p_final DESC, created_at DESC",
            where=where, params=params, limit=limit, offset=offset, time_column="created_at",
            stale_after_hours=STALE_HOURS["consensus_signals"],
            select=evidence_select(conn, "consensus_signals"),
        ),
        rankings=_rankings(conn, tenant_id, symbol, limit, offset_rankings),
        recommendations=paged(
            conn, table="house_recommendations", tenant_id=tenant_id, order="confidence DESC, score DESC",
            where=where, params=params, limit=limit, offset=offset_recommendations, time_column="as_of",
            stale_after_hours=STALE_HOURS["house_recommendations"],
            json_keys=("thesis_json", "avoid_if_json", "source_json"),
        ),
    )
