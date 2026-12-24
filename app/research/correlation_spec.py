"""Freeze Compare and Discover specifications. Research periods live here, not in the engine."""
from __future__ import annotations

import hashlib
import json
from pathlib import Path
from typing import Any

import yaml

from app.research.series_panel import TRANSFORMS

ROOT = Path(__file__).resolve().parents[2]
SPECS = ROOT / "research" / "comparisons"
MODES = frozenset({"confirmatory", "exploratory"})


class SpecError(ValueError):
    pass


def load(path: Path | str) -> dict[str, Any]:
    path = Path(path)
    if not path.is_absolute():
        path = SPECS / path
    return freeze(yaml.safe_load(path.read_text()))


def freeze(spec: dict[str, Any]) -> dict[str, Any]:
    for key in ("id", "kind", "mode", "research_period", "methods", "lags", "validation", "promotion"):
        if key not in spec:
            raise SpecError(f"spec missing {key}")
    if spec["kind"] not in {"compare", "discover"}:
        raise SpecError("kind must be compare or discover")
    if spec["mode"] not in MODES:
        raise SpecError("mode must be confirmatory or exploratory")
    if spec["promotion"].get("allowed") is not False:
        raise SpecError("promotion.allowed must be false")
    if spec["kind"] == "compare":
        _side(spec, "left")
        _side(spec, "right")
    else:
        _side(spec, "left")
        if not spec.get("collection"):
            raise SpecError("discover needs a collection")
        for item in spec["collection"]:
            if "transform" not in item:
                raise SpecError("collection members need a recorded transform")
            if item["transform"] not in TRANSFORMS:
                raise SpecError(f"unknown transform {item['transform']}")
    hold = spec.get("holdout") or {}
    if hold.get("lock_from") and spec["research_period"]["end"] >= hold["lock_from"]:
        raise SpecError("research_period.end must be before holdout.lock_from")
    out = dict(spec)
    out["spec_sha256"] = spec_sha256(out)
    return out


def spec_sha256(spec: dict[str, Any]) -> str:
    body = {k: v for k, v in spec.items() if k != "spec_sha256"}
    return hashlib.sha256(json.dumps(body, sort_keys=True, default=str).encode()).hexdigest()


def _side(spec: dict[str, Any], name: str) -> None:
    side = spec.get(name) or {}
    if not side.get("dataset_id"):
        raise SpecError(f"{name} needs dataset_id")
    if side.get("transform") not in TRANSFORMS:
        raise SpecError(f"{name} needs a recorded transform")
