"""Compact catalog metadata and previews for CadenceDesk without the warehouse."""
from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from app.research.dataset_browse import inspect_visible, list_catalog, preview_observations
from app.research.research_examples import list_examples, load_example
from app.research.result_compact import compact_result
from app.research.warehouse import DB


def build_catalog_snapshot(*, warehouse: Path | None = None) -> dict[str, Any]:
    warehouse = warehouse or DB
    catalog = list_catalog("", warehouse=warehouse)
    details: dict[str, Any] = {}
    previews: dict[str, Any] = {}
    for row in catalog["datasets"]:
        dataset_id = row["dataset_id"]
        try:
            details[dataset_id] = inspect_visible(dataset_id, "", warehouse=warehouse)
        except Exception as exc:
            details[dataset_id] = {**row, "inspect_error": str(exc)}
        try:
            previews[dataset_id] = preview_observations(dataset_id, "", warehouse=warehouse)
        except Exception as exc:
            previews[dataset_id] = {"dataset_id": dataset_id, "preview_rows": [],
                                    "preview_error": str(exc)}
    return {
        "contract": "research_catalog/v1",
        "published_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "catalog": catalog,
        "details": details,
        "previews": previews,
    }


def build_example_bundle() -> dict[str, Any]:
    examples = []
    for row in list_examples():
        loaded = load_example(row["id"])
        if loaded is None:
            continue
        examples.append({
            **row,
            "result": compact_result(loaded["result"]),
            "configuration": loaded["configuration"],
        })
    return {"contract": "research_examples/v1", "examples": examples}
