"""Service-to-service auth and CadenceDesk user mapping for the research API."""
from __future__ import annotations

import hmac
import os

from fastapi import HTTPException, Request

from app.research.owner_identity import owner_from_user_id
from app.research.owner_store import OwnerError

ENV_KEY = "INTERNAL_READ_KEY"
ENV_INSECURE = "INTERNAL_READ_INSECURE"


def require_service(request: Request) -> None:
    if request.url.path in {"/health", "/docs", "/openapi.json", "/redoc"}:
        return
    key = os.environ.get(ENV_KEY, "").strip()
    if not key:
        if os.environ.get(ENV_INSECURE) == "1":
            return
        raise HTTPException(503, f"Set {ENV_KEY} (or {ENV_INSECURE}=1 for local dev only)")
    incoming = request.headers.get("x-internal-key") or ""
    if len(incoming) != len(key) or not hmac.compare_digest(incoming, key):
        raise HTTPException(401, "unauthorized")


def optional_owner(request: Request) -> str:
    user_id = (request.headers.get("x-research-user") or "").strip()
    if not user_id:
        return ""
    try:
        return owner_from_user_id(user_id)
    except OwnerError as exc:
        raise HTTPException(401, str(exc)) from exc


def require_owner(request: Request) -> str:
    owner_id = optional_owner(request)
    if not owner_id:
        raise HTTPException(401, "research user required")
    return owner_id
