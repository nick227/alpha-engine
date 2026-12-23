"""Dataset catalog columns, upsert and lookup. Ownership fields prepare MR 4 private data."""
from __future__ import annotations

import json
import sqlite3
from typing import Any

DATASET_COLUMNS = (
    ("owner_id", "TEXT NOT NULL DEFAULT ''"),
    ("visibility", "TEXT NOT NULL DEFAULT 'catalog'"),
    ("source_kind", "TEXT NOT NULL DEFAULT 'warehouse'"),
    ("aggregation", "TEXT NOT NULL DEFAULT ''"),
    ("default_transform", "TEXT NOT NULL DEFAULT ''"),
    ("max_rows", "INTEGER"),
    ("max_bytes", "INTEGER"),
)


def ensure_dataset_columns(conn: sqlite3.Connection, columns: set[str]) -> None:
    for name, decl in DATASET_COLUMNS:
        if name not in columns:
            conn.execute(f"ALTER TABLE datasets ADD COLUMN {name} {decl}")


def upsert_dataset(conn: sqlite3.Connection, spec: dict[str, Any], *, now: str) -> None:
    conn.execute(
        "INSERT OR REPLACE INTO datasets ("
        "dataset_id, kind, licence, knowable, unit, geography, frequency, provenance, quality_policy, updated_at, "
        "owner_id, visibility, source_kind, aggregation, default_transform, max_rows, max_bytes"
        ") VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        (spec["dataset_id"], spec["kind"], spec.get("licence", ""), spec["knowable"],
         spec.get("unit", ""), spec.get("geography", ""), spec.get("frequency", ""),
         json.dumps(spec.get("provenance") or {}, sort_keys=True),
         json.dumps(spec.get("quality_policy") or {}, sort_keys=True), now,
         spec.get("owner_id", ""), spec.get("visibility", "catalog"), spec.get("source_kind", "warehouse"),
         spec.get("aggregation", ""), spec.get("default_transform", ""),
         spec.get("max_rows"), spec.get("max_bytes")),
    )


def get_dataset(conn: sqlite3.Connection, dataset_id: str) -> dict[str, Any] | None:
    conn.row_factory = sqlite3.Row
    row = conn.execute("SELECT * FROM datasets WHERE dataset_id = ?", (dataset_id,)).fetchone()
    conn.row_factory = None
    return dict(row) if row else None
