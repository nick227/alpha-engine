"""Apply CadenceDesk upload tasks against local private owner storage."""
from __future__ import annotations

import base64
from typing import Any

from app.research.dataset_browse import inspect_visible, preview_observations
from app.research.import_lifecycle import (
    LifecycleError, delete_dataset, import_dataset, preview, rename_dataset, replace_dataset,
)
from app.research.import_read import ImportError_
from app.research.warehouse import DB


def apply_task(task: dict[str, Any]) -> dict[str, Any]:
    owner_id = task["owner_id"]
    kind = task["kind"]
    body = task.get("body") or {}
    try:
        if kind == "preview":
            return {"ok": True, "payload": preview(owner_id, _source(body),
                    worksheet=body.get("worksheet"), pasted=bool(body.get("pasted")),
                    fmt=body.get("format"))}
        if kind == "import":
            imported = import_dataset(owner_id, _source(body), name=body["name"],
                                      mapping=body.get("mapping"), confirm=bool(body.get("confirm")),
                                      worksheet=body.get("worksheet"), pasted=bool(body.get("pasted")),
                                      fmt=body.get("format"), knowable=body.get("knowable"))
            return {"ok": True, "payload": imported, "datasets": _private_records(owner_id, imported)}
        if kind == "replace":
            replaced = replace_dataset(owner_id, task["dataset_id"], _source(body),
                                       mapping=body.get("mapping"), confirm=bool(body.get("confirm")),
                                       worksheet=body.get("worksheet"), pasted=bool(body.get("pasted")),
                                       fmt=body.get("format"))
            return {"ok": True, "payload": replaced, "datasets": _private_records(owner_id, replaced)}
        if kind == "rename":
            renamed = rename_dataset(owner_id, task["dataset_id"], body["title"])
            return {"ok": True, "payload": renamed,
                    "datasets": _private_records(owner_id, {"datasets": [renamed]})}
        if kind == "delete":
            deleted = delete_dataset(owner_id, task["dataset_id"])
            return {"ok": True, "payload": deleted}
        raise ValueError(f"unknown task {kind}")
    except (LifecycleError, ImportError_, KeyError, ValueError) as exc:
        return {"ok": False, "error": str(exc)}


def _source(body: dict[str, Any]):
    content = body.get("content") or ""
    if body.get("encoding") == "base64":
        return base64.b64decode(content)
    return content


def _private_records(owner_id: str, payload: dict[str, Any]) -> list[dict[str, Any]]:
    rows = []
    for item in payload.get("datasets") or []:
        dataset_id = item["dataset_id"]
        detail = inspect_visible(dataset_id, owner_id, warehouse=DB)
        try:
            preview_rows = preview_observations(dataset_id, owner_id, warehouse=DB)
        except Exception:
            preview_rows = {"dataset_id": dataset_id, "preview_rows": []}
        rows.append({"dataset_id": dataset_id, "metadata": detail, "preview": preview_rows,
                     "title": detail.get("title") or detail.get("name")})
    return rows
