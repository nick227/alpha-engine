"""Saved research routes."""
from __future__ import annotations

from typing import Any

from fastapi import APIRouter, HTTPException, Request
from pydantic import BaseModel, Field

from app.research.job_store import connect
from app.research.research_api.auth import require_owner
from app.research.saved_research import create_saved, delete_saved, get_saved, list_saved, update_saved

router = APIRouter()


class SaveBody(BaseModel):
    result_id: str
    title: str = Field(min_length=1)
    notes: str = ""


class SavePatch(BaseModel):
    title: str | None = None
    notes: str | None = None


@router.get("/saved")
def api_list_saved(request: Request) -> dict[str, Any]:
    owner_id = require_owner(request)
    conn = connect()
    try:
        return {"saved": list_saved(conn, owner_id)}
    finally:
        conn.close()


@router.post("/saved")
def api_create_saved(request: Request, body: SaveBody) -> dict[str, Any]:
    owner_id = require_owner(request)
    conn = connect()
    try:
        return create_saved(conn, owner_id, result_id=body.result_id, title=body.title, notes=body.notes)
    except KeyError as exc:
        raise HTTPException(404, "result not found") from exc
    finally:
        conn.close()


@router.get("/saved/{saved_id}")
def api_get_saved(saved_id: str, request: Request) -> dict[str, Any]:
    owner_id = require_owner(request)
    conn = connect()
    try:
        return get_saved(conn, owner_id, saved_id)
    except KeyError as exc:
        raise HTTPException(404, "saved research not found") from exc
    finally:
        conn.close()


@router.patch("/saved/{saved_id}")
def api_patch_saved(saved_id: str, request: Request, body: SavePatch) -> dict[str, Any]:
    owner_id = require_owner(request)
    conn = connect()
    try:
        return update_saved(conn, owner_id, saved_id, title=body.title, notes=body.notes)
    except KeyError as exc:
        raise HTTPException(404, "saved research not found") from exc
    finally:
        conn.close()


@router.delete("/saved/{saved_id}")
def api_delete_saved(saved_id: str, request: Request) -> dict[str, Any]:
    owner_id = require_owner(request)
    conn = connect()
    try:
        delete_saved(conn, owner_id, saved_id)
        return {"deleted": saved_id}
    except KeyError as exc:
        raise HTTPException(404, "saved research not found") from exc
    finally:
        conn.close()
