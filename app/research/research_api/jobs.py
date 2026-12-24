"""Compare and Discover execution job routes."""
from __future__ import annotations

from typing import Any

from fastapi import APIRouter, HTTPException, Request
from pydantic import BaseModel

from app.research.correlation_spec import SpecError
from app.research.job_runtime import request_cancel
from app.research.job_store import connect, get_job, list_jobs
from app.research.job_submit import LimitError, public_job, submit
from app.research.research_api.auth import require_owner

router = APIRouter()


class JobBody(BaseModel):
    operation: str
    configuration: dict[str, Any]


@router.post("/jobs")
def api_submit_job(request: Request, body: JobBody) -> dict[str, Any]:
    owner_id = require_owner(request)
    configuration = dict(body.configuration)
    configuration.pop("owner_id", None)
    conn = connect()
    try:
        job = submit(owner_id, body.operation, configuration,
                     warehouse=request.app.state.warehouse, conn=conn)
        return public_job(job)
    except SpecError as exc:
        raise HTTPException(400, str(exc)) from exc
    except LimitError as exc:
        raise HTTPException(429, str(exc)) from exc
    finally:
        conn.close()


@router.get("/jobs")
def api_list_jobs(request: Request) -> dict[str, Any]:
    owner_id = require_owner(request)
    conn = connect()
    try:
        return {"jobs": [public_job(j) for j in list_jobs(conn, owner_id)]}
    finally:
        conn.close()


@router.get("/jobs/{job_id}")
def api_get_job(job_id: str, request: Request) -> dict[str, Any]:
    owner_id = require_owner(request)
    conn = connect()
    try:
        job = get_job(conn, job_id, owner_id)
        if job is None:
            raise HTTPException(404, "job not found")
        return public_job(job)
    finally:
        conn.close()


@router.post("/jobs/{job_id}/cancel")
def api_cancel_job(job_id: str, request: Request) -> dict[str, Any]:
    owner_id = require_owner(request)
    conn = connect()
    try:
        job = request_cancel(conn, job_id, owner_id)
        if job is None:
            raise HTTPException(404, "job not found")
        return public_job(job)
    finally:
        conn.close()
