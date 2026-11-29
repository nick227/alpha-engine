"""Discovery strategies, candidates, scores, metrics, and outcomes."""

from __future__ import annotations

import sqlite3
from typing import Any

from app.internal_read_v1.research_console.common import (
    STALE_HOURS,
    classify,
    envelope,
    evidence_select,
    fetch_all,
    paged,
    table_present,
)

# Native registry keys. tests/test_research_console.py asserts this matches STRATEGIES.
DISCOVERY_STRATEGIES = (
    "realness_repricer",
    "narrative_lag",
    "silent_compounder",
    "ownership_vacuum",
    "balance_sheet_survivor",
    "sniper_coil",
    "volatility_breakout",
)


def _configs():
    from app.discovery.strategies.registry import DEFAULT_STRATEGY_CONFIGS, THRESHOLDS

    return THRESHOLDS, DEFAULT_STRATEGY_CONFIGS


def _strategies(conn: sqlite3.Connection, tenant_id: str) -> dict[str, Any]:
    if not table_present(conn, "discovery_candidates"):
        return {"dataset_status": "unavailable", "rows": []}
    grouped_rows = fetch_all(
        conn,
        """
        SELECT strategy_type, COUNT(*) AS candidate_count, MAX(as_of_date) AS as_of, MAX(score) AS max_score
        FROM discovery_candidates WHERE tenant_id = ? GROUP BY strategy_type
        """,
        (tenant_id,),
    )
    if grouped_rows is None:
        return {"dataset_status": "unavailable", "rows": []}
    grouped = {row["strategy_type"]: row for row in grouped_rows}
    try:
        thresholds, configs = _configs()
    except Exception:
        thresholds, configs = {}, {}
    names = list(DISCOVERY_STRATEGIES) + [key for key in grouped if key not in DISCOVERY_STRATEGIES]
    rows = []
    for name in names:
        hit = grouped.get(name)
        count = 0 if hit is None else int(hit["candidate_count"])
        as_of = None if hit is None else hit.get("as_of")
        rows.append({
            "strategy_type": name,
            "candidate_count": count,
            "as_of": as_of,
            "max_score": None if hit is None else hit.get("max_score"),
            "threshold": thresholds.get(name),
            "config": configs.get(name),
            "dataset_status": classify(count, as_of, stale_after_hours=STALE_HOURS["discovery_candidates"]),
        })
    if all(row["dataset_status"] == "empty" for row in rows):
        status = "empty"
    elif any(row["dataset_status"] == "stale" for row in rows):
        status = "stale"
    else:
        status = "current"
    return {"dataset_status": status, "rows": rows}


def _where(strategy, symbol, as_of):
    filters, params = [], []
    if strategy:
        filters.append("strategy_type = ?")
        params.append(strategy)
    if symbol:
        filters.append("symbol = ?")
        params.append(symbol.strip().upper())
    if as_of:
        filters.append("as_of_date = ?")
        params.append(as_of)
    return " AND ".join(filters), tuple(params)


def build_discovery(
    conn: sqlite3.Connection,
    *,
    tenant_id: str = "default",
    strategy: str | None = None,
    symbol: str | None = None,
    as_of: str | None = None,
    limit: int | None = 25,
    offset: int | None = 0,
    offset_outcomes: int | None = 0,
    **_unused: Any,
) -> dict[str, Any]:
    where, params = _where(strategy, symbol, as_of)
    return envelope(
        "discovery",
        strategies=_strategies(conn, tenant_id),
        candidates=paged(
            conn, table="discovery_candidates", tenant_id=tenant_id, order="as_of_date DESC, score DESC",
            where=where, params=params, limit=limit, offset=offset, time_column="as_of_date",
            stale_after_hours=STALE_HOURS["discovery_candidates"], json_keys=("metadata_json",),
            select=evidence_select(conn, "discovery_candidates"),
        ),
        outcomes=paged(
            conn, table="discovery_candidate_outcomes", tenant_id=tenant_id, order="as_of_date DESC, symbol",
            where=where, params=params, limit=limit, offset=offset_outcomes, time_column="as_of_date",
            stale_after_hours=STALE_HOURS["discovery_candidate_outcomes"],
            select=evidence_select(conn, "discovery_candidate_outcomes"),
        ),
        stats=paged(
            conn, table="discovery_stats", tenant_id=tenant_id, order="computed_at DESC",
            limit=limit, offset=0, time_column="computed_at", stale_after_hours=None,
        ),
    )
