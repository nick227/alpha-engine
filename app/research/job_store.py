"""Persistent research job queue. Paths stay under the warehouse, never caller-supplied."""
from __future__ import annotations

import json
import sqlite3
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from uuid import uuid4

from app.research.pit_data import WAREHOUSE

JOBS_DB = WAREHOUSE.parent / "jobs.db"
STATUSES = frozenset({"queued", "running", "completed", "failed", "cancelled"})
MAX_RUNNING_PER_USER = 1
MAX_QUEUED_PER_USER = 3
HEARTBEAT_STALE_SECONDS = 30

DDL = """
CREATE TABLE IF NOT EXISTS jobs (
    job_id TEXT PRIMARY KEY,
    owner_id TEXT NOT NULL,
    operation TEXT NOT NULL,
    configuration TEXT NOT NULL,
    spec TEXT NOT NULL,
    dataset_versions TEXT NOT NULL,
    methodology TEXT NOT NULL,
    fingerprint TEXT NOT NULL,
    status TEXT NOT NULL,
    progress TEXT NOT NULL DEFAULT '{}',
    heartbeat_at TEXT,
    cancel_requested INTEGER NOT NULL DEFAULT 0,
    result_id TEXT,
    error TEXT,
    created_at TEXT NOT NULL,
    started_at TEXT,
    finished_at TEXT
);
CREATE INDEX IF NOT EXISTS idx_jobs_owner ON jobs(owner_id, created_at);
CREATE INDEX IF NOT EXISTS idx_jobs_fp ON jobs(owner_id, fingerprint, status);
CREATE TABLE IF NOT EXISTS results (
    result_id TEXT PRIMARY KEY,
    owner_id TEXT NOT NULL,
    job_id TEXT NOT NULL,
    path TEXT NOT NULL,
    visibility TEXT NOT NULL,
    created_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS saved (
    saved_id TEXT PRIMARY KEY,
    owner_id TEXT NOT NULL,
    title TEXT NOT NULL,
    notes TEXT NOT NULL DEFAULT '',
    result_id TEXT NOT NULL,
    configuration TEXT NOT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
"""


def now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def connect(path: Path | None = None) -> sqlite3.Connection:
    db = path or JOBS_DB
    db.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(db, timeout=30)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.executescript(DDL)
    return conn


def insert_job(conn: sqlite3.Connection, job: dict[str, Any]) -> dict[str, Any]:
    conn.execute(
        "INSERT INTO jobs (job_id, owner_id, operation, configuration, spec, dataset_versions, "
        "methodology, fingerprint, status, progress, created_at) VALUES (?,?,?,?,?,?,?,?,?,?,?)",
        (job["job_id"], job["owner_id"], job["operation"], json.dumps(job["configuration"], sort_keys=True),
         json.dumps(job["spec"], sort_keys=True), json.dumps(job["dataset_versions"], sort_keys=True),
         job["methodology"], job["fingerprint"], "queued", json.dumps({"phase": "queued"}), job["created_at"]),
    )
    conn.commit()
    return get_job(conn, job["job_id"], job["owner_id"])


def get_job(conn: sqlite3.Connection, job_id: str, owner_id: str) -> dict[str, Any] | None:
    row = conn.execute("SELECT * FROM jobs WHERE job_id = ? AND owner_id = ?", (job_id, owner_id)).fetchone()
    return _job(row) if row else None


def list_jobs(conn: sqlite3.Connection, owner_id: str) -> list[dict[str, Any]]:
    rows = conn.execute("SELECT * FROM jobs WHERE owner_id = ? ORDER BY created_at DESC", (owner_id,)).fetchall()
    return [_job(r) for r in rows]


def find_active(conn: sqlite3.Connection, owner_id: str, fingerprint: str) -> dict[str, Any] | None:
    row = conn.execute(
        "SELECT * FROM jobs WHERE owner_id = ? AND fingerprint = ? AND status IN ('queued','running') "
        "ORDER BY created_at DESC LIMIT 1", (owner_id, fingerprint)).fetchone()
    return _job(row) if row else None


def find_completed(conn: sqlite3.Connection, owner_id: str, fingerprint: str) -> dict[str, Any] | None:
    row = conn.execute(
        "SELECT * FROM jobs WHERE owner_id = ? AND fingerprint = ? AND status = 'completed' "
        "ORDER BY finished_at DESC LIMIT 1", (owner_id, fingerprint)).fetchone()
    return _job(row) if row else None


def counts(conn: sqlite3.Connection, owner_id: str) -> dict[str, int]:
    rows = conn.execute(
        "SELECT status, COUNT(*) FROM jobs WHERE owner_id = ? AND status IN ('queued','running') GROUP BY status",
        (owner_id,)).fetchall()
    out = {"queued": 0, "running": 0}
    for status, n in rows:
        out[status] = n
    return out


def put_result(conn: sqlite3.Connection, *, result_id: str, owner_id: str, job_id: str,
               path: str, visibility: str = "private") -> None:
    conn.execute(
        "INSERT OR REPLACE INTO results (result_id, owner_id, job_id, path, visibility, created_at) "
        "VALUES (?,?,?,?,?,?)", (result_id, owner_id, job_id, path, visibility, now()))
    conn.commit()


def get_result(conn: sqlite3.Connection, result_id: str) -> dict[str, Any] | None:
    row = conn.execute("SELECT * FROM results WHERE result_id = ?", (result_id,)).fetchone()
    return dict(row) if row else None


def delete_result(conn: sqlite3.Connection, result_id: str, owner_id: str) -> bool:
    cur = conn.execute("DELETE FROM results WHERE result_id = ? AND owner_id = ? AND visibility = 'private'",
                       (result_id, owner_id))
    conn.commit()
    return cur.rowcount > 0


def new_job_id() -> str:
    return f"job_{uuid4().hex[:12]}"


def _job(row: sqlite3.Row) -> dict[str, Any]:
    return {
        "job_id": row["job_id"], "owner_id": row["owner_id"], "operation": row["operation"],
        "configuration": json.loads(row["configuration"]), "spec": json.loads(row["spec"]),
        "dataset_versions": json.loads(row["dataset_versions"]), "methodology": row["methodology"],
        "fingerprint": row["fingerprint"], "status": row["status"],
        "progress": json.loads(row["progress"] or "{}"), "heartbeat_at": row["heartbeat_at"],
        "cancel_requested": bool(row["cancel_requested"]), "result_id": row["result_id"],
        "error": row["error"], "created_at": row["created_at"], "started_at": row["started_at"],
        "finished_at": row["finished_at"], "contract": "research_job/v1",
    }
