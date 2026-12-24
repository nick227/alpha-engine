"""research_result/v1 read and owner deletion routes."""
from __future__ import annotations

from typing import Any

from fastapi import APIRouter, HTTPException, Request

from app.research.job_store import connect
from app.research.research_api.auth import optional_owner, require_owner
from app.research.result_access import read_result, remove_result

router = APIRouter()


@router.get("/results/{result_id}")
def api_get_result(result_id: str, request: Request) -> dict[str, Any]:
    owner_id = optional_owner(request)
    conn = connect()
    try:
        return read_result(result_id, owner_id, conn)
    except KeyError as exc:
        raise HTTPException(404, "result not found") from exc
    finally:
        conn.close()


@router.delete("/results/{result_id}")
def api_delete_result(result_id: str, request: Request) -> dict[str, Any]:
    owner_id = require_owner(request)
    conn = connect()
    try:
        remove_result(result_id, owner_id, conn)
        return {"deleted": result_id}
    except PermissionError as exc:
        raise HTTPException(403, str(exc)) from exc
    except KeyError as exc:
        raise HTTPException(404, "result not found") from exc
    finally:
        conn.close()
