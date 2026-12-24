"""Dataset browsing, preview, import and lifecycle routes."""
from __future__ import annotations

import base64
from typing import Any

from fastapi import APIRouter, HTTPException, Request
from pydantic import BaseModel, Field

from app.research.dataset_browse import inspect_visible, list_catalog, preview_observations
from app.research.import_lifecycle import (
    LifecycleError, delete_dataset, import_dataset, preview, rename_dataset, replace_dataset,
)
from app.research.import_read import ImportError_
from app.research.research_api.auth import optional_owner, require_owner

router = APIRouter()


class UploadBody(BaseModel):
    filename: str = "upload.csv"
    content: str
    encoding: str = "utf-8"
    worksheet: str | None = None
    pasted: bool = False
    format: str | None = None
    name: str | None = None
    mapping: dict[str, Any] | None = None
    confirm: bool = False
    knowable: str | None = None


class RenameBody(BaseModel):
    title: str = Field(min_length=1)


def _source(body: UploadBody) -> bytes | str:
    if body.encoding == "base64":
        return base64.b64decode(body.content)
    return body.content


@router.get("/datasets")
def api_list_datasets(request: Request, start: str | None = None, end: str | None = None) -> dict[str, Any]:
    owner_id = optional_owner(request)
    return list_catalog(owner_id, warehouse=request.app.state.warehouse, start=start, end=end)


@router.post("/datasets/preview")
def api_preview_upload(request: Request, body: UploadBody) -> dict[str, Any]:
    owner_id = require_owner(request)
    try:
        return preview(owner_id, _source(body), worksheet=body.worksheet, pasted=body.pasted, fmt=body.format)
    except (LifecycleError, ImportError_) as exc:
        raise HTTPException(400, str(exc)) from exc


@router.post("/datasets")
def api_import_dataset(request: Request, body: UploadBody) -> dict[str, Any]:
    owner_id = require_owner(request)
    if not body.name:
        raise HTTPException(400, "name is required")
    try:
        return import_dataset(owner_id, _source(body), name=body.name, mapping=body.mapping,
                              confirm=body.confirm, worksheet=body.worksheet, pasted=body.pasted,
                              fmt=body.format, knowable=body.knowable)
    except (LifecycleError, ImportError_) as exc:
        raise HTTPException(400, str(exc)) from exc


@router.get("/datasets/{dataset_id:path}/preview")
def api_preview_dataset(dataset_id: str, request: Request, entity: str = "") -> dict[str, Any]:
    owner_id = optional_owner(request)
    try:
        return preview_observations(dataset_id, owner_id, warehouse=request.app.state.warehouse, entity=entity)
    except KeyError as exc:
        raise HTTPException(404, "dataset not found") from exc
    except Exception as exc:
        raise HTTPException(400, str(exc)) from exc


@router.get("/datasets/{dataset_id:path}")
def api_inspect_dataset(dataset_id: str, request: Request) -> dict[str, Any]:
    owner_id = optional_owner(request)
    try:
        return inspect_visible(dataset_id, owner_id, warehouse=request.app.state.warehouse)
    except KeyError as exc:
        raise HTTPException(404, "dataset not found") from exc


@router.patch("/datasets/{dataset_id:path}")
def api_rename_dataset(dataset_id: str, request: Request, body: RenameBody) -> dict[str, Any]:
    owner_id = require_owner(request)
    try:
        return rename_dataset(owner_id, dataset_id, body.title)
    except LifecycleError as exc:
        raise HTTPException(404, str(exc)) from exc


@router.put("/datasets/{dataset_id:path}")
def api_replace_dataset(dataset_id: str, request: Request, body: UploadBody) -> dict[str, Any]:
    owner_id = require_owner(request)
    try:
        return replace_dataset(owner_id, dataset_id, _source(body), mapping=body.mapping,
                               confirm=body.confirm, worksheet=body.worksheet, pasted=body.pasted,
                               fmt=body.format)
    except (LifecycleError, ImportError_) as exc:
        raise HTTPException(400, str(exc)) from exc


@router.delete("/datasets/{dataset_id:path}")
def api_delete_dataset(dataset_id: str, request: Request) -> dict[str, Any]:
    owner_id = require_owner(request)
    try:
        return delete_dataset(owner_id, dataset_id)
    except LifecycleError as exc:
        raise HTTPException(404, str(exc)) from exc
