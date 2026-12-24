"""Canonical job fingerprints and dataset-version snapshots for cache reuse."""
from __future__ import annotations

import hashlib
import json
from pathlib import Path
from typing import Any

from app.research import warehouse as WH
from app.research.correlation_io import content_sha256, logical_sha256
from app.research.owner_store import connect_owner, parse_provenance
from app.research.series_align import METHODOLOGY
from app.research.series_panel import ETF_BARS

SKIP = frozenset({"id", "frozen_at", "spec_sha256", "owner_id"})


def canonical_configuration(configuration: dict[str, Any]) -> dict[str, Any]:
    return {k: configuration[k] for k in sorted(configuration) if k not in SKIP}


def dataset_ids(configuration: dict[str, Any]) -> list[str]:
    ids = []
    for side in ("left", "right"):
        dataset_id = (configuration.get(side) or {}).get("dataset_id")
        if dataset_id:
            ids.append(dataset_id)
    for item in configuration.get("collection") or []:
        if item.get("dataset_id"):
            ids.append(item["dataset_id"])
    return ids


def dataset_versions(owner_id: str, configuration: dict[str, Any], warehouse: Path) -> dict[str, Any]:
    ids = dataset_ids(configuration)
    versions: dict[str, Any] = {
        "warehouse_logical_sha256": logical_sha256(warehouse) if warehouse.exists() else "",
        "private": {},
    }
    if any(dataset_id.startswith("etf:") for dataset_id in ids) and ETF_BARS.exists():
        versions["etf_bars_sha256"] = content_sha256(ETF_BARS)
    if owner_id:
        versions["private"] = _private_versions(owner_id, ids)
    return versions


def fingerprint(owner_id: str, operation: str, configuration: dict[str, Any],
                versions: dict[str, Any]) -> str:
    body = {
        "owner_id": owner_id, "operation": operation, "methodology": METHODOLOGY,
        "configuration": canonical_configuration(configuration), "dataset_versions": versions,
    }
    return hashlib.sha256(json.dumps(body, sort_keys=True, default=str).encode()).hexdigest()


def versions_match(stored: dict[str, Any], current: dict[str, Any]) -> bool:
    return json.dumps(stored, sort_keys=True, default=str) == json.dumps(current, sort_keys=True, default=str)


def _private_versions(owner_id: str, ids: list[str]) -> dict[str, int]:
    conn = connect_owner(owner_id)
    try:
        out = {}
        for dataset_id in ids:
            rec = WH.get_dataset(conn, dataset_id)
            if rec is None:
                continue
            out[dataset_id] = int(parse_provenance(rec).get("version") or 1)
        return out
    finally:
        conn.close()
