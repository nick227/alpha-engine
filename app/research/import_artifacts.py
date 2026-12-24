"""Private upload markers, version snapshots and dependent artifact deletion."""
from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from app.research.owner_store import connect_owner, owner_root, parse_provenance


def snapshot_version(owner_id: str, dataset_id: str, version: int, rows: list[dict[str, Any]]) -> None:
    path = owner_root(owner_id) / "snapshots" / dataset_id.replace(":", "_") / f"v{version}.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(rows, sort_keys=True) + "\n")


def store_upload(owner_id: str, meta: dict[str, Any]) -> None:
    marker = owner_root(owner_id) / "uploads" / f"{meta['sha256']}.json"
    marker.write_text(json.dumps(meta, sort_keys=True) + "\n")


def purge_dataset_artifacts(owner_id: str, dataset_id: str) -> list[str]:
    root = owner_root(owner_id)
    removed = []
    snap = root / "snapshots" / dataset_id.replace(":", "_")
    if snap.exists():
        for p in snap.glob("*"):
            p.unlink()
        snap.rmdir()
        removed.append(str(snap))
    for folder in (root / "comparisons").glob("*"):
        finding = folder / "finding.json"
        discovery = folder / "discovery.json"
        payload_path = finding if finding.exists() else discovery
        if not payload_path.exists():
            continue
        payload = json.loads(payload_path.read_text())
        ids = {(payload.get("left") or {}).get("dataset_id"), (payload.get("right") or {}).get("dataset_id")}
        for assoc in payload.get("associations") or []:
            ids.add(assoc.get("right_dataset_id"))
        if dataset_id in ids:
            for p in folder.glob("*"):
                p.unlink()
            folder.rmdir()
            removed.append(str(folder))
    removed.extend(_purge_unused_uploads(owner_id))
    return removed


def _purge_unused_uploads(owner_id: str) -> list[str]:
    used = _used_upload_hashes(owner_id)
    folder = owner_root(owner_id) / "uploads"
    removed = []
    for path in folder.glob("*.json"):
        if path.stem not in used:
            path.unlink()
            removed.append(str(path))
    return removed


def _used_upload_hashes(owner_id: str) -> set[str]:
    conn = connect_owner(owner_id)
    try:
        rows = conn.execute("SELECT provenance FROM datasets WHERE owner_id = ?", (owner_id,)).fetchall()
        return {parse_provenance({"provenance": row[0]}).get("source_sha256") for row in rows} - {None}
    finally:
        conn.close()
