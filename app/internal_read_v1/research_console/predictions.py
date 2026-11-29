"""Prediction records, runs, predicted-versus-actual series, and scores."""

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
    paged,
    table_present,
)

_PRED_JSON = ("feature_snapshot_json", "ranking_context_json")
_SCORE_JSON = ("attribution_json",)


def _records(conn, tenant_id, ticker, limit, offset):
    symbol = (ticker or "").strip().upper()
    where = "ticker = ?" if symbol else ""
    params = (symbol,) if symbol else ()
    page = paged(
        conn, table="predictions", tenant_id=tenant_id, order="timestamp DESC",
        where=where, params=params, limit=limit, offset=offset, time_column="timestamp",
        stale_after_hours=STALE_HOURS["predictions"], json_keys=_PRED_JSON,
        select=evidence_select(conn, "predictions"),
    )
    if page["dataset_status"] == "unavailable" or not page["rows"]:
        return page
    ids = [row["id"] for row in page["rows"] if row.get("id")]
    if not ids or not table_present(conn, "prediction_outcomes"):
        return page
    marks = ",".join("?" * len(ids))
    outcomes = fetch_all(
        conn,
        f"SELECT * FROM prediction_outcomes WHERE tenant_id = ? AND prediction_id IN ({marks})",
        (tenant_id, *ids),
    ) or []
    by_id = {row["prediction_id"]: row for row in outcomes}
    for row in page["rows"]:
        row["outcome"] = by_id.get(row.get("id"))
    return page


def _series(conn, tenant_id, run_id, ticker):
    if not run_id or not ticker:
        return {"dataset_status": "empty", "run_id": run_id, "ticker": ticker, "predicted": [], "actual": []}
    if not table_present(conn, "predicted_series_points"):
        return {"dataset_status": "unavailable", "run_id": run_id, "ticker": ticker, "predicted": [], "actual": []}
    predicted = fetch_all(
        conn,
        """
        SELECT timestamp, value, strategy_id, strategy_version
        FROM predicted_series_points
        WHERE tenant_id = ? AND run_id = ? AND ticker = ?
        ORDER BY timestamp
        """,
        (tenant_id, run_id, ticker),
    )
    actual = fetch_all(
        conn,
        """
        SELECT timestamp, value FROM actual_series_points
        WHERE tenant_id = ? AND run_id = ? AND ticker = ?
        ORDER BY timestamp
        """,
        (tenant_id, run_id, ticker),
    ) if table_present(conn, "actual_series_points") else []
    if predicted is None or actual is None:
        return {"dataset_status": "unavailable", "run_id": run_id, "ticker": ticker, "predicted": [], "actual": []}
    as_of = predicted[-1]["timestamp"] if predicted else None
    return {
        "dataset_status": classify(len(predicted), as_of, stale_after_hours=None),
        "run_id": run_id,
        "ticker": ticker,
        "as_of": as_of,
        "predicted": predicted,
        "actual": actual or [],
    }


def _selection(conn, tenant_id, run_id, ticker):
    chosen_run = (run_id or "").strip()
    chosen = (ticker or "").strip().upper()
    if not chosen_run and table_present(conn, "prediction_runs"):
        latest = fetch_one(
            conn,
            "SELECT id FROM prediction_runs WHERE tenant_id = ? ORDER BY created_at DESC LIMIT 1",
            (tenant_id,),
        )
        chosen_run = "" if not latest else str(latest.get("id") or "")
    if chosen_run and not chosen and table_present(conn, "predicted_series_points"):
        first = fetch_one(
            conn,
            "SELECT ticker FROM predicted_series_points WHERE tenant_id = ? AND run_id = ? ORDER BY ticker LIMIT 1",
            (tenant_id, chosen_run),
        )
        chosen = "" if not first else str(first.get("ticker") or "")
    return chosen_run, chosen


def build_predictions(
    conn: sqlite3.Connection,
    *,
    tenant_id: str = "default",
    ticker: str | None = None,
    run_id: str | None = None,
    limit: int | None = 25,
    offset: int | None = 0,
    offset_runs: int | None = 0,
    offset_scores: int | None = 0,
    **_unused: Any,
) -> dict[str, Any]:
    symbol = (ticker or "").strip().upper()
    score_where = "ticker = ?" if symbol else ""
    score_params = (symbol,) if symbol else ()
    chosen_run, chosen = _selection(conn, tenant_id, run_id, symbol)
    return envelope(
        "predictions",
        selected_run_id=chosen_run or None,
        selected_ticker=chosen or None,
        records=_records(conn, tenant_id, symbol, limit, offset),
        runs=paged(
            conn, table="prediction_runs", tenant_id=tenant_id, order="created_at DESC",
            limit=limit, offset=offset_runs, time_column="created_at",
            stale_after_hours=STALE_HOURS["prediction_runs"],
        ),
        series=_series(conn, tenant_id, chosen_run, chosen),
        scores=paged(
            conn, table="prediction_scores", tenant_id=tenant_id, order="efficiency_rating DESC",
            where=score_where, params=score_params, limit=limit, offset=offset_scores,
            time_column="created_at", stale_after_hours=None, json_keys=_SCORE_JSON,
        ),
    )
