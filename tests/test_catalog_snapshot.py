"""Catalog snapshots expose metadata without shipping the warehouse."""
from __future__ import annotations

from app.research.catalog_snapshot import build_catalog_snapshot, build_example_bundle

pytest_plugins = ["tests.research_api_support"]


def test_catalog_snapshot_lists_visible_datasets(api_env) -> None:
    snapshot = build_catalog_snapshot(warehouse=api_env["db"])
    ids = {row["dataset_id"] for row in snapshot["catalog"]["datasets"]}
    assert "synth:rainfall" in ids
    assert snapshot["details"]["synth:rainfall"]["dataset_id"] == "synth:rainfall"
    preview = snapshot["previews"]["synth:rainfall"]
    assert preview["preview_rows"]
    assert preview["series"]["dates"][0] == preview["preview_rows"][0]["applies_at"]
    assert preview["series"]["dates"][-1] >= preview["preview_rows"][-1]["applies_at"]
    assert len(preview["series"]["dates"]) <= 80
    detail = snapshot["details"]["synth:rainfall"]
    assert detail["source"]
    assert "publication_delay" in detail
    rain = next(row for row in snapshot["catalog"]["datasets"] if row["dataset_id"] == "synth:rainfall")
    assert rain["source"]
    assert snapshot["contract"] == "research_catalog/v1"


def test_example_bundle_is_compact() -> None:
    bundle = build_example_bundle()
    ids = {row["id"] for row in bundle["examples"]}
    assert "wti_xle_v2" in ids
    for row in bundle["examples"]:
        for rel in row["result"].get("relationships") or []:
            assert len((rel.get("chart") or {}).get("dates") or []) <= 80
