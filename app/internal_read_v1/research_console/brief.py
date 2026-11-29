"""Verified research brief from stored publications, discovery stats, and score rows."""

from __future__ import annotations

import math
import sqlite3
from typing import Any

from app.internal_read_v1.research_console.common import (
    STALE_HOURS,
    classify,
    columns,
    envelope,
    fetch_all,
    fetch_one,
    loads,
    table_present,
)

CALL_LIMIT = 12
GROUP_LIMIT = 8


def _num(value: Any) -> float | None:
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return number if math.isfinite(number) else None


def _verdict(edge: Any, out_of_sample: Any) -> str:
    if edge is None:
        return "not_evaluated"
    if edge is False:
        return "no_proven_edge"
    if out_of_sample is True:
        return "beat_baseline"
    return "edge_not_out_of_sample"


def _edge(gates: Any) -> dict[str, Any]:
    if not isinstance(gates, list):
        return {}
    for gate in gates:
        if isinstance(gate, dict) and gate.get("gate") == "edge_over_baseline" and isinstance(gate.get("detail"), dict):
            return gate["detail"]
    return {}


def _momentum(features: Any) -> float | None:
    if not isinstance(features, dict):
        return None
    for key in ("momentum20", "momentum"):
        if key in features:
            return _num(features[key])
    return None


def _missing(status: str) -> dict[str, Any]:
    return {"dataset_status": status, "as_of": None, "rows": []}


def _publication(conn: sqlite3.Connection, tenant_id: str) -> dict[str, Any]:
    blank: dict[str, Any] = {
        "dataset_status": "unavailable", "as_of": None, "strategy": None, "run_status": None,
        "direction": None, "horizon": None, "confidence": None, "verdict": "not_evaluated",
        "holdout": None, "call_count": None, "calls": [],
    }
    if not table_present(conn, "research_publications"):
        return blank
    row = fetch_one(
        conn,
        """
        SELECT id, market_date, run_status, strategy_key, gates_json, received_at
        FROM research_publications
        WHERE tenant_id = ? AND status = 'accepted'
        ORDER BY market_date DESC, received_at DESC LIMIT 1
        """,
        (tenant_id,),
    )
    if row is None:
        return blank
    if not row:
        blank["dataset_status"] = "empty"
        blank["call_count"] = 0
        return blank
    edge = _edge(loads(row.get("gates_json")))
    holdout = {
        "precision": _num(edge.get("holdoutPrecision")),
        "baseline_rate": _num(edge.get("baselineRate")),
        "signals": None, "samples": None, "start": None, "end": None,
    }
    calls = _calls(conn, tenant_id, str(row["id"]), holdout)
    directions = {call["direction"] for call in calls if call["direction"]}
    horizons = {call["horizon"] for call in calls if call["horizon"]}
    return {
        "dataset_status": classify(1, row.get("received_at"), stale_after_hours=STALE_HOURS["predictions"]),
        "as_of": row.get("market_date"),
        "strategy": row.get("strategy_key"),
        "run_status": row.get("run_status"),
        "direction": next(iter(directions)) if len(directions) == 1 else None,
        "horizon": next(iter(horizons)) if len(horizons) == 1 else None,
        "confidence": holdout["precision"],
        "verdict": _verdict(edge.get("edgeOverBaseline"), edge.get("genuineOutOfSample")),
        "holdout": holdout,
        "call_count": len(calls),
        "calls": calls[:CALL_LIMIT],
    }


def _calls(conn: sqlite3.Connection, tenant_id: str, publication_id: str, holdout: dict[str, Any]) -> list[dict[str, Any]]:
    if not table_present(conn, "predictions"):
        return []
    present = columns(conn, "predictions")
    link = "scored_event_id = ?" if "scored_event_id" in present else "id LIKE ?"
    key = publication_id if "scored_event_id" in present else f"{publication_id}:%"
    wanted = [name for name in ("ticker", "prediction", "confidence", "horizon", "entry_price", "feature_snapshot_json", "ranking_context_json", "predicted_return") if name in present]
    if "ticker" not in wanted:
        return []
    rows = fetch_all(
        conn,
        f"SELECT {', '.join(wanted)} FROM predictions WHERE tenant_id = ? AND {link}",
        (tenant_id, key),
    ) or []
    calls = []
    for row in rows:
        features = loads(row.get("feature_snapshot_json"))
        context = loads(row.get("ranking_context_json"))
        _fill_holdout(holdout, context)
        predicted = _num(row.get("predicted_return")) if "predicted_return" in row else None
        calls.append({
            "ticker": row.get("ticker"),
            "direction": row.get("prediction"),
            "horizon": row.get("horizon"),
            "confidence": _num(row.get("confidence")),
            "entry_price": _num(row.get("entry_price")),
            "momentum": _momentum(features),
            "predicted_return": predicted if predicted not in (None, 0, 0.0) else None,
        })
    calls.sort(key=lambda call: (call["momentum"] is None, -(call["momentum"] or 0)))
    return calls


def _fill_holdout(holdout: dict[str, Any], context: Any) -> None:
    if holdout["signals"] is not None or not isinstance(context, dict):
        return
    evaluation = context.get("evaluation") if isinstance(context.get("evaluation"), dict) else {}
    sample = evaluation.get("holdout") if isinstance(evaluation.get("holdout"), dict) else {}
    holdout["signals"] = sample.get("signals")
    holdout["samples"] = sample.get("samples")
    holdout["start"] = sample.get("start")
    holdout["end"] = sample.get("end")
    if holdout["precision"] is None:
        holdout["precision"] = _num(sample.get("precision"))
    if holdout["baseline_rate"] is None:
        holdout["baseline_rate"] = _num(sample.get("baselineRate"))


def _discovery(conn: sqlite3.Connection, tenant_id: str) -> dict[str, Any]:
    if not table_present(conn, "discovery_stats"):
        return _missing("unavailable")
    latest = fetch_one(
        conn,
        """
        SELECT MAX(computed_at) AS as_of FROM discovery_stats
        WHERE tenant_id = ? AND group_type = 'candidate_strategy'
        """,
        (tenant_id,),
    )
    as_of = None if not latest else latest.get("as_of")
    if latest is None:
        return _missing("unavailable")
    if not as_of:
        return _missing("empty")
    horizon = fetch_one(
        conn,
        """
        SELECT horizon_days FROM discovery_stats
        WHERE tenant_id = ? AND group_type = 'candidate_strategy' AND computed_at = ?
        ORDER BY CASE WHEN horizon_days = 5 THEN 0 ELSE 1 END, horizon_days LIMIT 1
        """,
        (tenant_id, as_of),
    )
    days = None if not horizon else horizon.get("horizon_days")
    rows = fetch_all(
        conn,
        """
        SELECT group_value AS strategy, n, win_rate, avg_return
        FROM discovery_stats
        WHERE tenant_id = ? AND group_type = 'candidate_strategy' AND computed_at = ? AND horizon_days = ?
        ORDER BY n DESC
        """,
        (tenant_id, as_of, days),
    ) or []
    return {
        "dataset_status": classify(len(rows), as_of, stale_after_hours=STALE_HOURS["discovery_candidates"]),
        "as_of": as_of,
        "horizon_days": days,
        "rows": rows,
    }


def _ranked(conn: sqlite3.Connection, tenant_id: str, table: str, select: str, order: str, when: str, hours: float | None) -> dict[str, Any]:
    if not table_present(conn, table):
        return _missing("unavailable")
    rows = fetch_all(conn, f"SELECT {select} FROM {table} WHERE tenant_id = ? ORDER BY {order} LIMIT {GROUP_LIMIT}", (tenant_id,))
    if rows is None:
        return _missing("unavailable")
    newest = fetch_one(conn, f"SELECT MAX({when}) AS as_of FROM {table} WHERE tenant_id = ?", (tenant_id,))
    as_of = None if newest is None else newest.get("as_of")
    if newest is None:
        return _missing("unavailable")
    return {
        "dataset_status": classify(len(rows), as_of, stale_after_hours=hours),
        "as_of": as_of,
        "rows": rows,
    }


def build_brief(conn: sqlite3.Connection, *, tenant_id: str = "default", **_unused: Any) -> dict[str, Any]:
    return envelope(
        "brief",
        publication=_publication(conn, tenant_id),
        discovery=_discovery(conn, tenant_id),
        strategies=_ranked(
            conn, tenant_id, "strategy_performance",
            "strategy_id, horizon, prediction_count, accuracy, avg_return, updated_at",
            "accuracy DESC", "updated_at", STALE_HOURS["strategy_performance"],
        ),
        scores=_ranked(
            conn, tenant_id, "prediction_scores",
            "ticker, strategy_id, timeframe, direction_hit_rate, total_return_pred, total_return_actual, created_at",
            "created_at DESC", "created_at", STALE_HOURS["prediction_runs"],
        ),
    )
