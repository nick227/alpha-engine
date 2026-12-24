"""Build frozen Compare and Discover specs from editable API configurations."""
from __future__ import annotations

from datetime import date
from pathlib import Path
from typing import Any

from app.research.catalog_discover import HOLD, VALIDATION as DISCOVER_VALIDATION
from app.research.correlation_spec import SpecError, freeze
from app.research.dataset_names import display_name
from app.research.owner_store import connect_owner, parse_provenance
from app.research.series_panel import TRANSFORMS
from app.research import warehouse as WH

COMPARE_VALIDATION = {
    "min_n": 40, "alpha": 0.05, "min_abs_r": 0.0, "block": 8, "rolling_window": 24,
    "require_ci_excludes_zero": False, "require_rolling_sign": False,
    "multiple_testing": "holm_across_family",
}
PROMOTION = {
    "allowed": False,
    "reason": "Correlation results never feed predictions, trading recommendations or execution.",
}
DEFAULT_PERIOD = {"start": "2015-07-01", "end": "2023-11-30"}


def build_spec(operation: str, configuration: dict[str, Any], *, owner_id: str,
               warehouse: Path, job_id: str) -> dict[str, Any]:
    if operation not in {"compare", "discover"}:
        raise SpecError("operation must be compare or discover")
    cfg = dict(configuration)
    cfg.pop("owner_id", None)
    period = dict(cfg.get("research_period") or DEFAULT_PERIOD)
    spec: dict[str, Any] = {
        "id": cfg.get("id") or job_id,
        "kind": operation,
        "mode": "exploratory" if operation == "discover" else (cfg.get("mode") or "exploratory"),
        "frozen_at": date.today().isoformat(),
        "methodology": "correlation/v2",
        "left": _side(cfg.get("left") or {}, warehouse, owner_id),
        "research_period": period,
        "holdout": dict(cfg.get("holdout") or HOLD),
        "methods": list(cfg.get("methods") or ["pearson", "spearman"]),
        "lags": list(cfg.get("lags") or [0, 1]),
        "validation": dict(cfg.get("validation") or (
            DISCOVER_VALIDATION if operation == "discover" else COMPARE_VALIDATION)),
        "promotion": dict(cfg.get("promotion") or PROMOTION),
    }
    if cfg.get("statement"):
        spec["statement"] = cfg["statement"]
    if operation == "compare":
        spec["right"] = _side(cfg.get("right") or {}, warehouse, owner_id)
        spec["expected_sign"] = cfg.get("expected_sign") or "either"
        if spec["mode"] == "confirmatory":
            spec["confirmation"] = dict(cfg.get("confirmation") or {"require_untouched": True})
    else:
        collection, excluded = _collection(cfg, spec["left"], owner_id, warehouse, period)
        spec["collection"] = collection
        spec["excluded"] = excluded
    return freeze(spec)


def editable_configuration(spec: dict[str, Any]) -> dict[str, Any]:
    out = {
        "kind": spec.get("kind"), "mode": "exploratory",
        "left": spec.get("left"), "research_period": spec.get("research_period"),
        "methods": spec.get("methods"), "lags": spec.get("lags"),
        "methodology": spec.get("methodology") or "correlation/v2",
    }
    if spec.get("kind") == "compare":
        out["right"] = spec.get("right")
        out["expected_sign"] = spec.get("expected_sign") or "either"
    else:
        out["collection"] = spec.get("collection")
    return out


def _side(side: dict[str, Any], warehouse: Path, owner_id: str) -> dict[str, Any]:
    dataset_id = side.get("dataset_id")
    if not dataset_id:
        raise SpecError("dataset_id is required")
    rec = _record(dataset_id, warehouse, owner_id)
    transform = side.get("transform") or rec.get("default_transform") or "pct_change"
    if transform not in TRANSFORMS:
        raise SpecError(f"unknown transform {transform}")
    return {"dataset_id": dataset_id, "transform": transform, "entity": side.get("entity") or ""}


def _record(dataset_id: str, warehouse: Path, owner_id: str) -> dict[str, Any]:
    conn = WH.connect(warehouse)
    try:
        rec = WH.get_dataset(conn, dataset_id)
        if rec is not None:
            return rec
    finally:
        conn.close()
    if not owner_id:
        raise SpecError(f"unknown dataset {dataset_id}")
    conn = connect_owner(owner_id)
    try:
        rec = WH.get_dataset(conn, dataset_id)
        if rec is None or (rec.get("owner_id") or "") != owner_id:
            raise SpecError(f"unknown dataset {dataset_id}")
        return rec
    finally:
        conn.close()


def _collection(cfg: dict[str, Any], left: dict[str, Any], owner_id: str, warehouse: Path,
                period: dict[str, str]) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    if cfg.get("collection"):
        collection = [_side(item, warehouse, owner_id) for item in cfg["collection"]]
        return collection, list(cfg.get("excluded") or [])
    inv = owner_inventory(warehouse, owner_id, period["start"], period["end"],
                          HOLD["lock_from"], cfg.get("entities") or {})
    collection = []
    for row in inv["eligible"]:
        if row["dataset_id"] == left["dataset_id"] and (row.get("entity") or "") == (left.get("entity") or ""):
            continue
        collection.append({"dataset_id": row["dataset_id"], "transform": row["transform"],
                           "entity": row.get("entity") or ""})
    if not collection:
        raise SpecError("discover needs a collection")
    return collection, inv["excluded"]


def owner_inventory(warehouse: Path, owner_id: str, start: str, end: str, lock_from: str,
                    entities: dict[str, str]) -> dict[str, Any]:
    from app.research.catalog_eligibility import inventory

    conn = WH.connect(warehouse)
    try:
        inv = inventory(conn, start=start, end=end, lock_from=lock_from, owner_id=owner_id, entities=entities)
    finally:
        conn.close()
    if not owner_id:
        return inv
    conn = connect_owner(owner_id)
    try:
        extra = inventory(conn, start=start, end=end, lock_from=lock_from, owner_id=owner_id, entities=entities)
    finally:
        conn.close()
    eligible = inv["eligible"] + extra["eligible"]
    excluded = inv["excluded"] + extra["excluded"]
    return {"eligible": eligible, "excluded": excluded,
            "n_eligible": len(eligible), "n_excluded": len(excluded)}


def dataset_title(rec: dict[str, Any]) -> str:
    return display_name(rec["dataset_id"], title=parse_provenance(rec).get("title") or "")
