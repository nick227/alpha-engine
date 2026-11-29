"""GET /api/console/{section} — research-console-read-v1."""

from __future__ import annotations

from typing import Any

from fastapi import APIRouter, HTTPException, Request

from app.internal_read_v1.research_console.brief import build_brief
from app.internal_read_v1.research_console.summary import build_summary
from app.internal_read_v1.research_console.forecasts import build_forecasts
from app.internal_read_v1.research_console.consensus import build_consensus
from app.internal_read_v1.research_console.discovery import build_discovery
from app.internal_read_v1.research_console.events import build_events
from app.internal_read_v1.research_console.foundation import build_foundation
from app.internal_read_v1.research_console.market import build_market
from app.internal_read_v1.research_console.ml import build_ml
from app.internal_read_v1.research_console.predictions import build_predictions
from app.internal_read_v1.research_console.strategies import build_strategies
from app.internal_read_v1.research_console.task_control import set_task_enabled
from app.internal_read_v1.research_console.task_history import build_task
from app.internal_read_v1.research_console.tasks import build_tasks

router = APIRouter(prefix="/api/console", tags=["research-console"])

BUILDERS = {
    "brief": build_brief,
    "summary": build_summary,
    "forecasts": build_forecasts,
    "foundation": build_foundation,
    "market": build_market,
    "discovery": build_discovery,
    "events": build_events,
    "predictions": build_predictions,
    "strategies": build_strategies,
    "consensus": build_consensus,
    "ml": build_ml,
}


def _flag(value: str | None) -> bool:
    return str(value or "").strip().lower() in {"1", "true", "yes"}


def _query(request: Request) -> dict[str, Any]:
    src = request.query_params
    keys = (
        "tenant_id", "ticker", "timeframe", "strategy", "symbol", "as_of", "run_id",
        "horizon", "track", "status", "limit", "offset", "offset_outcomes", "offset_scored",
        "offset_mra", "offset_runs", "offset_scores", "offset_performance", "offset_evolution",
        "offset_rankings", "offset_recommendations", "offset_forward",
    )
    out: dict[str, Any] = {key: src.get(key) for key in keys if src.get(key) not in (None, "")}
    for key in list(out):
        if key == "limit" or key == "offset" or key.startswith("offset_"):
            try:
                out[key] = int(out[key])
            except ValueError as exc:
                raise HTTPException(status_code=422, detail="invalid_paging") from exc
    out["admin"] = _flag(src.get("admin"))
    out["tenant_id"] = out.get("tenant_id") or "default"
    return out


def _handler(section: str):
    def read(request: Request) -> dict[str, Any]:
        service = getattr(request.app.state, "service", None)
        if service is None:
            raise HTTPException(status_code=503, detail="console_unavailable")
        return BUILDERS[section](service.store.conn, **_query(request))

    read.__name__ = f"read_console_{section}"
    return read


for _section in BUILDERS:
    router.add_api_route(f"/{_section}", _handler(_section), methods=["GET"])


@router.get("/tasks")
def read_console_tasks(request: Request) -> dict[str, Any]:
    service = getattr(request.app.state, "service", None)
    if service is None:
        raise HTTPException(status_code=503, detail="console_unavailable")
    return build_tasks(service.store.conn, **_query(request))


@router.get("/tasks/{task_id}")
def read_console_task(task_id: str, request: Request) -> dict[str, Any]:
    service = getattr(request.app.state, "service", None)
    if service is None:
        raise HTTPException(status_code=503, detail="console_unavailable")
    body = build_task(service.store.conn, task_id, **_query(request))
    if body is None:
        raise HTTPException(status_code=404, detail="unknown_task")
    return body


@router.post("/tasks/{task_id}")
async def set_console_task(task_id: str, request: Request) -> dict[str, Any]:
    if not _flag(request.query_params.get("admin")):
        raise HTTPException(status_code=403, detail="admin_required")
    try:
        payload = await request.json()
    except Exception as exc:
        raise HTTPException(status_code=422, detail="enabled_boolean_required") from exc
    enabled = payload.get("enabled") if isinstance(payload, dict) else None
    if not isinstance(enabled, bool):
        raise HTTPException(status_code=422, detail="enabled_boolean_required")
    if not set_task_enabled(request.app, task_id, enabled):
        raise HTTPException(status_code=409, detail="control_unsupported")
    service = getattr(request.app.state, "service", None)
    if service is None:
        raise HTTPException(status_code=503, detail="console_unavailable")
    body = build_task(service.store.conn, task_id, **_query(request))
    if body is None:
        raise HTTPException(status_code=404, detail="unknown_task")
    return body
