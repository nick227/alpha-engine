"""Local Compare/Discover artifacts, exposure ledger, and private-output routing."""
from __future__ import annotations

import hashlib
import json
from pathlib import Path
from typing import Any

from app.research.pit_data import WAREHOUSE
from app.research.warehouse import content_sha256, logical_sha256

WH = WAREHOUSE.parent
OUT = WH / "comparisons"
EXPOSURE = OUT / "exposure.json"


def finding_sha256(payload: dict[str, Any]) -> str:
    skip = {"executed_at", "finding_sha256", "code_commit", "charts", "execution_seconds"}
    body = {k: v for k, v in payload.items() if k not in skip}
    return hashlib.sha256(json.dumps(body, sort_keys=True, default=str).encode()).hexdigest()


def write_json(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, indent=1, sort_keys=True, default=str) + "\n")


def out_dir_for(spec_id: str, datasets: list[dict[str, Any]], owner_id: str) -> Path:
    private = [d for d in datasets if (d.get("visibility") or "catalog") == "private"]
    if private:
        if not owner_id or any((d.get("owner_id") or "") != owner_id for d in private):
            raise PermissionError("private results cannot be written to a shared artifact path")
        return WH / "private" / owner_id / "comparisons" / spec_id
    return OUT / spec_id


def load_exposure(path: Path = EXPOSURE) -> list[dict[str, Any]]:
    if not path.exists():
        return []
    return json.loads(path.read_text())


def record_exposure(entry: dict[str, Any], path: Path = EXPOSURE) -> None:
    rows = load_exposure(path)
    rows.append(entry)
    write_json(path, rows)


def overlaps_exposure(left: str, right: str, start: str, end: str, path: Path = EXPOSURE) -> bool:
    pair = tuple(sorted((left, right)))
    for row in load_exposure(path):
        if tuple(sorted((row["left"], row["right"]))) != pair:
            continue
        if row["start"] <= end and start <= row["end"]:
            return True
    return False


def input_hashes(warehouse: Path, uses_etf: bool, *, owner_id: str = "",
                 datasets: list[dict[str, Any]] | None = None,
                 versions: dict[str, Any] | None = None) -> dict[str, Any]:
    from app.research.series_panel import ETF_BARS

    out: dict[str, Any] = {"observations_logical_sha256": logical_sha256(warehouse)}
    if uses_etf:
        out["etf_bars_sha256"] = content_sha256(ETF_BARS)
    private = [d for d in (datasets or []) if (d.get("visibility") or "catalog") == "private"]
    if private:
        from app.research.owner_store import owner_db, parse_provenance

        out["private_logical_sha256"] = logical_sha256(owner_db(owner_id))
        versions = versions or {d["dataset_id"]: parse_provenance(d).get("version") for d in private}
        out["dataset_versions"] = versions
        out["dataset_version_hashes"] = _version_hashes(owner_id, versions)
    return out


def _version_hashes(owner_id: str, versions: dict[str, Any]) -> dict[str, str]:
    import hashlib
    from app.research.owner_store import connect_owner

    conn = connect_owner(owner_id)
    try:
        out = {}
        for dataset_id, version in versions.items():
            series = f"{dataset_id}#v{int(version)}"
            h = hashlib.sha256()
            for row in conn.execute(
                "SELECT entity, applies_at, available_at, value, vintage FROM observations "
                "WHERE series = ? ORDER BY entity, applies_at, vintage", (series,)
            ):
                h.update(repr(tuple(row)).encode())
            out[dataset_id] = h.hexdigest()
        return out
    finally:
        conn.close()
