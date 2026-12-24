"""Load and delete owner-scoped research_result/v1 artifacts."""
from __future__ import annotations

import json
import shutil
from pathlib import Path
from typing import Any

from app.research.job_store import delete_result, get_result
from app.research.research_examples import load_example


def read_result(result_id: str, owner_id: str, conn) -> dict[str, Any]:
    example = load_example(result_id)
    if example is not None:
        return example["result"]
    rec = get_result(conn, result_id)
    if rec is None:
        raise KeyError(result_id)
    if rec["visibility"] == "private" and rec["owner_id"] != owner_id:
        raise KeyError(result_id)
    path = Path(rec["path"]) / "result.json"
    if not path.exists():
        raise KeyError(result_id)
    return json.loads(path.read_text())


def remove_result(result_id: str, owner_id: str, conn) -> None:
    if load_example(result_id) is not None:
        raise PermissionError("starter examples are immutable")
    rec = get_result(conn, result_id)
    if rec is None or rec["owner_id"] != owner_id or rec["visibility"] != "private":
        raise KeyError(result_id)
    folder = Path(rec["path"])
    if folder.exists():
        shutil.rmtree(folder)
    delete_result(conn, result_id, owner_id)
