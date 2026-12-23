"""Observation warehouse schema: extend observations.db, never a competing store.

Record kinds
  Dataset      a named source with licence, knowable rule, unit and geography
  Observation  a continuous or periodic numeric value (existing `observations` table)
  Event        a discrete occurrence (`events` table)

Timestamps
  applies_at    the period or instant the fact describes
  available_at  the first time that vintage was knowable
  ingested_at   when Alpha Engine wrote the row; audit only, never a research join key
  vintage       source revision id

    python -m app.research.warehouse ensure
    python -m app.research.warehouse snapshot [--note TEXT]
    python -m app.research.warehouse status
"""
from __future__ import annotations

import hashlib
import json
import sqlite3
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable

from app.research.pit_data import WAREHOUSE as PIT_DB

DB = PIT_DB.parent / "observations.db"

OBS_DDL = """
CREATE TABLE IF NOT EXISTS observations (
    series TEXT NOT NULL,
    entity TEXT NOT NULL DEFAULT '',
    applies_at TEXT NOT NULL,
    available_at TEXT NOT NULL,
    value REAL,
    vintage TEXT NOT NULL,
    meta TEXT NOT NULL DEFAULT '{}',
    PRIMARY KEY (series, entity, applies_at, vintage)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS idx_obs_avail ON observations(series, entity, available_at);
"""

EXTRA_DDL = """
CREATE TABLE IF NOT EXISTS datasets (
    dataset_id TEXT PRIMARY KEY,
    kind TEXT NOT NULL,
    licence TEXT NOT NULL DEFAULT '',
    knowable TEXT NOT NULL,
    unit TEXT NOT NULL DEFAULT '',
    geography TEXT NOT NULL DEFAULT '',
    frequency TEXT NOT NULL DEFAULT '',
    provenance TEXT NOT NULL DEFAULT '{}',
    quality_policy TEXT NOT NULL DEFAULT '{}',
    updated_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS events (
    event_id TEXT PRIMARY KEY,
    dataset_id TEXT NOT NULL,
    event_type TEXT NOT NULL,
    entity TEXT NOT NULL DEFAULT '',
    geography TEXT NOT NULL DEFAULT '',
    applies_at TEXT NOT NULL,
    available_at TEXT NOT NULL,
    ingested_at TEXT NOT NULL,
    vintage TEXT NOT NULL,
    quality TEXT NOT NULL DEFAULT 'ok',
    payload TEXT NOT NULL DEFAULT '{}',
    provenance TEXT NOT NULL DEFAULT '{}'
);
CREATE INDEX IF NOT EXISTS idx_events_avail ON events(dataset_id, event_type, available_at);
CREATE TABLE IF NOT EXISTS snapshots (
    snapshot_id TEXT PRIMARY KEY,
    created_at TEXT NOT NULL,
    content_sha256 TEXT NOT NULL,
    code_commit TEXT,
    watermarks TEXT NOT NULL,
    note TEXT NOT NULL DEFAULT ''
);
"""


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def _columns(conn: sqlite3.Connection, table: str) -> set[str]:
    return {r[1] for r in conn.execute(f"PRAGMA table_info({table})")}


def ensure(conn: sqlite3.Connection) -> None:
    conn.executescript(OBS_DDL)
    if "ingested_at" not in _columns(conn, "observations"):
        conn.execute("ALTER TABLE observations ADD COLUMN ingested_at TEXT")
    conn.executescript(EXTRA_DDL)
    from app.research.warehouse_catalog import ensure_dataset_columns
    ensure_dataset_columns(conn, _columns(conn, "datasets"))


def connect(path: Path = DB) -> sqlite3.Connection:
    conn = sqlite3.connect(path, timeout=120)
    ensure(conn)
    return conn


def write_observations(conn: sqlite3.Connection, rows: Iterable[tuple], *, ingested_at: str | None = None) -> int:
    """Accept the historical 7-tuple (series, entity, applies_at, available_at, value, vintage, meta)."""
    stamp = ingested_at or _now()
    packed = []
    for row in rows:
        if len(row) == 7:
            packed.append((*row, stamp))
        elif len(row) == 8:
            packed.append(tuple(row))
        else:
            raise ValueError(f"observation row needs 7 or 8 fields, got {len(row)}")
    conn.executemany(
        "INSERT OR REPLACE INTO observations "
        "(series, entity, applies_at, available_at, value, vintage, meta, ingested_at) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
        packed,
    )
    return len(packed)


def write_events(conn: sqlite3.Connection, rows: Iterable[dict[str, Any]], *, ingested_at: str | None = None) -> int:
    stamp = ingested_at or _now()
    packed = []
    for r in rows:
        packed.append((
            r["event_id"], r["dataset_id"], r["event_type"], r.get("entity", ""), r.get("geography", ""),
            r["applies_at"], r["available_at"], r.get("ingested_at", stamp), r["vintage"],
            r.get("quality", "ok"), json.dumps(r.get("payload") or {}, sort_keys=True),
            json.dumps(r.get("provenance") or {}, sort_keys=True),
        ))
    conn.executemany(
        "INSERT OR REPLACE INTO events VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)", packed)
    return len(packed)


def upsert_dataset(conn: sqlite3.Connection, spec: dict[str, Any]) -> None:
    from app.research.warehouse_catalog import upsert_dataset as upsert

    upsert(conn, spec, now=_now())


def get_dataset(conn: sqlite3.Connection, dataset_id: str) -> dict[str, Any] | None:
    from app.research.warehouse_catalog import get_dataset as get

    return get(conn, dataset_id)


def watermarks(conn: sqlite3.Connection) -> dict[str, Any]:
    obs = conn.execute(
        "SELECT COUNT(*), COUNT(DISTINCT series), MAX(available_at), MAX(applies_at) FROM observations"
    ).fetchone()
    ev = conn.execute(
        "SELECT COUNT(*), COUNT(DISTINCT dataset_id), MAX(available_at), MAX(applies_at) FROM events"
    ).fetchone()
    return {
        "observations": {"rows": obs[0], "series": obs[1], "max_available_at": obs[2], "max_applies_at": obs[3]},
        "events": {"rows": ev[0], "datasets": ev[1], "max_available_at": ev[2], "max_applies_at": ev[3]},
    }


def content_sha256(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def logical_sha256(path: Path) -> str:
    """Hash scientific observation and event fields. ingested_at is audit-only and excluded."""
    conn = sqlite3.connect(f"file:{Path(path).resolve()}?mode=ro", uri=True)
    try:
        h = hashlib.sha256()
        obs_cols = "series, entity, applies_at, available_at, value, vintage, meta"
        for row in conn.execute(f"SELECT {obs_cols} FROM observations ORDER BY series, entity, applies_at, vintage"):
            h.update(repr(tuple(row)).encode())
        tables = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        if "events" in tables:
            for row in conn.execute(
                "SELECT event_id, dataset_id, event_type, entity, geography, applies_at, available_at, "
                "vintage, quality, payload, provenance FROM events ORDER BY event_id"
            ):
                h.update(repr(tuple(row)).encode())
        return h.hexdigest()
    finally:
        conn.close()


def snapshot(conn: sqlite3.Connection, path: Path, *, note: str = "", code_commit: str | None = None) -> dict[str, Any]:
    conn.commit()
    digest = content_sha256(path)
    created = _now()
    rec = {
        "snapshot_id": f"snap_{digest[:16]}",
        "created_at": created,
        "content_sha256": digest,
        "code_commit": code_commit,
        "watermarks": watermarks(conn),
        "note": note,
    }
    conn.execute(
        "INSERT OR REPLACE INTO snapshots VALUES (?, ?, ?, ?, ?, ?)",
        (rec["snapshot_id"], created, digest, code_commit, json.dumps(rec["watermarks"], sort_keys=True), note),
    )
    conn.commit()
    return rec


if __name__ == "__main__":
    from app.research.warehouse_cli import main
    raise SystemExit(main())
