"""Raw events, scored events, and MRA outcomes with their stored links."""

from __future__ import annotations

import sqlite3
from typing import Any

from app.internal_read_v1.research_console.common import (
    STALE_HOURS,
    bounds,
    classify,
    empty_page,
    envelope,
    fetch_all,
    fetch_one,
    page_dict,
    parse_json,
    table_present,
)

_RAW_JSON = ("tickers_json", "metadata_json")
_SCORED_JSON = ("concept_tags_json", "explanation_terms_json")
_MRA_JSON = ("market_context_json",)


def _page(rows, total, as_of, limit, offset, stale_after, json_keys):
    if rows is None or total is None:
        return empty_page("unavailable", limit, offset)
    return page_dict(
        dataset_status=classify(total, as_of, stale_after_hours=stale_after),
        as_of=as_of,
        total=total,
        limit=limit,
        offset=offset,
        rows=[parse_json(row, json_keys) for row in rows],
    )


def _raw(conn, tenant_id, ticker, limit, offset):
    limit, offset = bounds(limit, offset)
    if not table_present(conn, "raw_events"):
        return empty_page("unavailable", limit, offset)
    clause = "tenant_id = ?"
    bind: list[Any] = [tenant_id]
    if ticker:
        clause += " AND tickers_json LIKE ?"
        bind.append(f'%"{ticker}"%')
    counted = fetch_one(conn, f"SELECT COUNT(*) AS n, MAX(timestamp) AS as_of FROM raw_events WHERE {clause}", tuple(bind))
    rows = fetch_all(
        conn,
        f"SELECT * FROM raw_events WHERE {clause} ORDER BY timestamp DESC LIMIT ? OFFSET ?",
        (*bind, limit, offset),
    )
    as_of = None if not counted else counted.get("as_of")
    total = None if not counted else int(counted.get("n") or 0)
    return _page(rows, total, as_of, limit, offset, STALE_HOURS["raw_events"], _RAW_JSON)


def _scored(conn, tenant_id, ticker, limit, offset):
    limit, offset = bounds(limit, offset)
    if not table_present(conn, "scored_events"):
        return empty_page("unavailable", limit, offset)
    clause = "s.tenant_id = ?"
    bind: list[Any] = [tenant_id]
    if ticker:
        clause += " AND s.primary_ticker = ?"
        bind.append(ticker)
    counted = fetch_one(
        conn,
        f"""
        SELECT COUNT(*) AS n, MAX(r.timestamp) AS as_of
        FROM scored_events AS s
        LEFT JOIN raw_events AS r ON r.id = s.raw_event_id AND r.tenant_id = s.tenant_id
        WHERE {clause}
        """,
        tuple(bind),
    )
    rows = fetch_all(
        conn,
        f"""
        SELECT s.*, r.timestamp AS raw_timestamp, r.source AS raw_source
        FROM scored_events AS s
        LEFT JOIN raw_events AS r ON r.id = s.raw_event_id AND r.tenant_id = s.tenant_id
        WHERE {clause}
        ORDER BY r.timestamp DESC, s.id DESC
        LIMIT ? OFFSET ?
        """,
        (*bind, limit, offset),
    )
    total = None if counted is None else int(counted.get("n") or 0)
    as_of = None if counted is None else counted.get("as_of")
    stale_after = STALE_HOURS["scored_events"] if as_of else None
    return _page(rows, total, as_of, limit, offset, stale_after, _SCORED_JSON)


def _mra(conn, tenant_id, ticker, limit, offset):
    limit, offset = bounds(limit, offset)
    if not table_present(conn, "mra_outcomes"):
        return empty_page("unavailable", limit, offset)
    clause = "m.tenant_id = ?"
    bind: list[Any] = [tenant_id]
    if ticker:
        clause += " AND s.primary_ticker = ?"
        bind.append(ticker)
    counted = fetch_one(
        conn,
        f"""
        SELECT COUNT(*) AS n FROM mra_outcomes AS m
        LEFT JOIN scored_events AS s ON s.id = m.scored_event_id AND s.tenant_id = m.tenant_id
        WHERE {clause}
        """,
        tuple(bind),
    )
    rows = fetch_all(
        conn,
        f"""
        SELECT m.*, s.primary_ticker, s.raw_event_id, s.category, s.direction, s.materiality
        FROM mra_outcomes AS m
        LEFT JOIN scored_events AS s ON s.id = m.scored_event_id AND s.tenant_id = m.tenant_id
        WHERE {clause}
        ORDER BY m.mra_score DESC
        LIMIT ? OFFSET ?
        """,
        (*bind, limit, offset),
    )
    total = None if counted is None else int(counted.get("n") or 0)
    # MRA rows have no timestamp; age follows the linked raw event when present.
    return _page(rows, total, None, limit, offset, None, _MRA_JSON)


def build_events(
    conn: sqlite3.Connection,
    *,
    tenant_id: str = "default",
    ticker: str | None = None,
    limit: int | None = 25,
    offset: int | None = 0,
    offset_scored: int | None = 0,
    offset_mra: int | None = 0,
    **_unused: Any,
) -> dict[str, Any]:
    symbol = (ticker or "").strip().upper()
    return envelope(
        "events",
        raw_events=_raw(conn, tenant_id, symbol, limit, offset),
        scored_events=_scored(conn, tenant_id, symbol, limit, offset_scored),
        mra_outcomes=_mra(conn, tenant_id, symbol, limit, offset_mra),
    )
