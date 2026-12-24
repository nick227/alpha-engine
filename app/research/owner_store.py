"""Owner-scoped private storage. Paths are derived from validated owner ids, never from caller paths."""
from __future__ import annotations

import json
import re
import sqlite3
from pathlib import Path
from typing import Any

from app.research import warehouse as WH
from app.research.pit_data import WAREHOUSE
from app.research.series_panel import AccessError, PanelError, load_dataset

OWNER_RE = re.compile(r"^[a-z][a-z0-9_-]{1,31}$")
PRIVATE_ROOT = WAREHOUSE.parent / "private"
MAX_BYTES = 10 * 1024 * 1024
MAX_ROWS = 250_000
MAX_XLSX_UNCOMPRESSED = 40 * 1024 * 1024


class OwnerError(ValueError):
    pass


def validate_owner(owner_id: str) -> str:
    if not owner_id or not OWNER_RE.match(owner_id):
        raise OwnerError("owner_id must match [a-z][a-z0-9_-]{1,31}")
    return owner_id


def owner_root(owner_id: str) -> Path:
    owner_id = validate_owner(owner_id)
    root = (PRIVATE_ROOT / owner_id).resolve()
    if PRIVATE_ROOT.resolve() not in root.parents and root != PRIVATE_ROOT.resolve():
        raise OwnerError("owner path escaped the private root")
    root.mkdir(parents=True, exist_ok=True)
    (root / "uploads").mkdir(exist_ok=True)
    (root / "comparisons").mkdir(exist_ok=True)
    (root / "snapshots").mkdir(exist_ok=True)
    return root


def owner_db(owner_id: str) -> Path:
    return owner_root(owner_id) / "observations.db"


def connect_owner(owner_id: str) -> sqlite3.Connection:
    return WH.connect(owner_db(owner_id))


def resolve_dataset(dataset_id: str, *, owner_id: str, warehouse: Path) -> tuple[sqlite3.Connection, dict[str, Any]]:
    shared = WH.connect(warehouse)
    rec = WH.get_dataset(shared, dataset_id)
    if rec is not None:
        try:
            loaded = load_dataset(shared, dataset_id, owner_id=owner_id)
        except AccessError:
            shared.close()
            raise
        return shared, loaded
    shared.close()
    if not owner_id:
        raise PanelError(f"unknown dataset {dataset_id}")
    conn = connect_owner(owner_id)
    rec = WH.get_dataset(conn, dataset_id)
    if rec is None:
        conn.close()
        raise PanelError(f"unknown dataset {dataset_id}")
    if (rec.get("owner_id") or "") != owner_id:
        conn.close()
        raise AccessError("private dataset is not visible to this owner")
    return conn, rec


def parse_provenance(rec: dict[str, Any]) -> dict[str, Any]:
    prov = rec.get("provenance") or {}
    if isinstance(prov, str):
        return json.loads(prov or "{}")
    return dict(prov)


def close_all(*conns: sqlite3.Connection | None) -> None:
    seen = set()
    for conn in conns:
        if conn is None or id(conn) in seen:
            continue
        seen.add(id(conn))
        conn.close()
