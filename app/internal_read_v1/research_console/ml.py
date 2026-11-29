"""Retained models, training windows, factors, weights, validation, operational status."""

from __future__ import annotations

import sqlite3
from typing import Any

from app.internal_read_v1.research_console.common import (
    STALE_HOURS,
    classify,
    columns,
    envelope,
    fetch_one,
    paged,
    table_present,
)

_HIDDEN = ("scaler_json", "clip_params_json")
_JSON = ("weights_json", "feature_importance_json", "group_weights_json")


def _select(conn) -> str:
    cols = columns(conn, "ml_models")
    visible = [name for name in cols if name not in _HIDDEN]
    return ", ".join(visible) if visible else "*"


def _annotate(page):
    for row in page["rows"]:
        passed = int(row.get("passed_gate") or 0) == 1
        if not passed:
            row["operational_status"] = "inactive"
        else:
            row["operational_status"] = classify(1, row.get("created_at"), stale_after_hours=STALE_HOURS["ml_models"])
    return page


def build_ml(
    conn: sqlite3.Connection,
    *,
    tenant_id: str = "default",
    horizon: str | None = None,
    limit: int | None = 25,
    offset: int | None = 0,
    **_unused: Any,
) -> dict[str, Any]:
    # Trained models are stored under the training tenant (ML_MODEL_TENANT, default ml_train), not the
    # serving tenant: when the requested tenant has no models, show the training tenant's.
    import os

    if table_present(conn, "ml_models"):
        own = fetch_one(conn, "SELECT COUNT(*) AS n FROM ml_models WHERE tenant_id = ?", (tenant_id,))
        if own is not None and int(own.get("n") or 0) == 0:
            tenant_id = os.getenv("ML_MODEL_TENANT") or "ml_train"
    where = "horizon = ?" if horizon else ""
    params = (horizon,) if horizon else ()
    if not table_present(conn, "ml_models"):
        models = paged(
            conn, table="ml_models", tenant_id=tenant_id, order="created_at DESC",
            limit=limit, offset=offset,
        )
        return envelope("ml", model_tenant=tenant_id, models=models)
    models = paged(
        conn, table="ml_models", tenant_id=tenant_id, order="created_at DESC",
        where=where, params=params, limit=limit, offset=offset, time_column="created_at",
        stale_after_hours=STALE_HOURS["ml_models"], json_keys=_JSON, select=_select(conn),
    )
    _annotate(models)
    if models["dataset_status"] not in {"unavailable", "empty"}:
        passed = fetch_one(
            conn,
            "SELECT COALESCE(SUM(passed_gate), 0) AS n FROM ml_models WHERE tenant_id = ?",
            (tenant_id,),
        )
        if passed is not None and int(passed.get("n") or 0) == 0 and models["total"]:
            models["dataset_status"] = "inactive"
    return envelope("ml", model_tenant=tenant_id, models=models)
