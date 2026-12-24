"""Load and freeze a versioned Study specification. Oil parameters live here, not in the engine."""
from __future__ import annotations

import hashlib
import json
from pathlib import Path
from typing import Any

import yaml

from app.research.conditions import parse

ROOT = Path(__file__).resolve().parents[2]
STUDIES = ROOT / "research" / "studies"
REQUIRED = (
    "id", "version", "family", "frozen_at", "clock", "study_period", "holdout",
    "hypotheses", "outcomes", "baseline", "validation", "promotion",
)


class SpecError(ValueError):
    pass


def load(path: Path | str) -> dict[str, Any]:
    path = Path(path)
    if not path.is_absolute():
        path = STUDIES / path
    spec = yaml.safe_load(path.read_text())
    return freeze(spec)


def freeze(spec: dict[str, Any]) -> dict[str, Any]:
    missing = [k for k in REQUIRED if k not in spec]
    if missing:
        raise SpecError(f"study spec missing {missing}")
    if spec["promotion"].get("allowed") is not False:
        raise SpecError("promotion.allowed must be false")
    if spec["holdout"].get("access") != "forbidden":
        raise SpecError("holdout.access must be forbidden")
    if spec["study_period"]["end"] >= spec["holdout"]["lock_from"]:
        raise SpecError("study_period.end must be before holdout.lock_from")
    defaults = spec.get("condition_defaults") or {}
    hyps = []
    for h in spec["hypotheses"]:
        cond = {**defaults, **(h.get("condition") or {})}
        h = dict(h)
        h["condition"] = parse(cond)
        if not h.get("expected_excess"):
            raise SpecError(f"{h.get('id')} needs expected_excess")
        hyps.append(h)
    out = dict(spec)
    out["hypotheses"] = hyps
    out["spec_sha256"] = spec_sha256(out)
    return out


def spec_sha256(spec: dict[str, Any]) -> str:
    body = {k: v for k, v in spec.items() if k != "spec_sha256"}
    blob = json.dumps(body, sort_keys=True, default=str).encode()
    return hashlib.sha256(blob).hexdigest()


def family_tests(spec: dict[str, Any]) -> list[tuple[str, str, int]]:
    tests = []
    for h in spec["hypotheses"]:
        for asset in spec["outcomes"]["assets"]:
            for hz in spec["outcomes"]["horizons"]:
                tests.append((h["id"], asset, int(hz)))
    return tests
