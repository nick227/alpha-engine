"""Committed starter catalog comparisons. Synthetic fixtures are excluded."""
from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import yaml

from app.research.job_config import editable_configuration

ROOT = Path(__file__).resolve().parents[2] / "research" / "examples"
EXCLUDED = frozenset({"rain_rides_v1", "synthetic_discover_v1"})


def list_examples() -> list[dict[str, Any]]:
    index = _index()
    return [row for row in index if row["id"] not in EXCLUDED]


def load_example(example_id: str) -> dict[str, Any] | None:
    if example_id in EXCLUDED:
        return None
    folder = ROOT / example_id
    result_path = folder / "result.json"
    spec_path = folder / "spec.yaml"
    if not result_path.exists() or not spec_path.exists():
        return None
    spec = yaml.safe_load(spec_path.read_text())
    meta = {}
    meta_path = folder / "meta.json"
    if meta_path.exists():
        meta = json.loads(meta_path.read_text())
    return {
        "id": example_id,
        "title": meta.get("title") or example_id,
        "result": json.loads(result_path.read_text()),
        "configuration": editable_configuration(spec),
        "supported": meta.get("supported"),
        "unsupported": meta.get("unsupported"),
    }


def _index() -> list[dict[str, Any]]:
    path = ROOT / "index.json"
    if not path.exists():
        return []
    return json.loads(path.read_text())
