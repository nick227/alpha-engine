"""Catalog snapshots expose metadata without shipping the warehouse."""
from __future__ import annotations

from app.research.catalog_snapshot import build_catalog_snapshot, build_example_bundle

pytest_plugins = ["tests.research_api_support"]


def test_catalog_snapshot_lists_visible_datasets(api_env) -> None:
    snapshot = build_catalog_snapshot(warehouse=api_env["db"])
    ids = {row["dataset_id"] for row in snapshot["catalog"]["datasets"]}
    assert "synth:rainfall" in ids
    assert snapshot["details"]["synth:rainfall"]["dataset_id"] == "synth:rainfall"
    assert snapshot["previews"]["synth:rainfall"]["preview_rows"]
    assert snapshot["contract"] == "research_catalog/v1"


def test_example_bundle_is_compact() -> None:
    bundle = build_example_bundle()
    ids = {row["id"] for row in bundle["examples"]}
    assert "wti_xle_v2" in ids
    for row in bundle["examples"]:
        for rel in row["result"].get("relationships") or []:
            assert len((rel.get("chart") or {}).get("dates") or []) <= 80
