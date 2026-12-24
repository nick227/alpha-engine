"""Claim, heartbeat, recover and finish research jobs."""
from __future__ import annotations

import json
import sqlite3
from datetime import datetime, timedelta, timezone
from typing import Any

from app.research.job_store import HEARTBEAT_STALE_SECONDS, _job, get_job, now


def request_cancel(conn: sqlite3.Connection, job_id: str, owner_id: str) -> dict[str, Any] | None:
    job = get_job(conn, job_id, owner_id)
    if job is None:
        return None
    if job["status"] == "queued":
        conn.execute("UPDATE jobs SET status = 'cancelled', cancel_requested = 1, finished_at = ?, "
                     "progress = ? WHERE job_id = ?",
                     (now(), json.dumps({"phase": "cancelled"}), job_id))
    elif job["status"] == "running":
        conn.execute("UPDATE jobs SET cancel_requested = 1 WHERE job_id = ?", (job_id,))
    conn.commit()
    return get_job(conn, job_id, owner_id)


def recover(conn: sqlite3.Connection, *, stale_seconds: int = HEARTBEAT_STALE_SECONDS) -> int:
    cutoff = (datetime.now(timezone.utc) - timedelta(seconds=stale_seconds)).isoformat(timespec="seconds")
    rows = conn.execute("SELECT job_id, cancel_requested, heartbeat_at FROM jobs WHERE status = 'running'").fetchall()
    n = 0
    for row in rows:
        beat = row["heartbeat_at"] or ""
        if beat and beat >= cutoff:
            continue
        if row["cancel_requested"]:
            conn.execute("UPDATE jobs SET status = 'cancelled', finished_at = ?, progress = ? WHERE job_id = ?",
                         (now(), json.dumps({"phase": "cancelled"}), row["job_id"]))
        else:
            conn.execute("UPDATE jobs SET status = 'queued', started_at = NULL, heartbeat_at = NULL, "
                         "progress = ? WHERE job_id = ?",
                         (json.dumps({"phase": "queued", "recovered": True}), row["job_id"]))
        n += 1
    conn.commit()
    return n


def claim(conn: sqlite3.Connection) -> dict[str, Any] | None:
    running = conn.execute("SELECT owner_id, operation FROM jobs WHERE status = 'running'").fetchall()
    busy_owners = {r["owner_id"] for r in running}
    discover_running = any(r["operation"] == "discover" for r in running)
    rows = conn.execute("SELECT * FROM jobs WHERE status = 'queued' ORDER BY created_at").fetchall()
    for row in rows:
        if row["owner_id"] in busy_owners:
            continue
        if row["operation"] == "discover" and (discover_running or running):
            continue
        if row["operation"] == "compare" and discover_running:
            continue
        stamp = now()
        conn.execute("UPDATE jobs SET status = 'running', started_at = ?, heartbeat_at = ?, progress = ? "
                     "WHERE job_id = ? AND status = 'queued'",
                     (stamp, stamp, json.dumps({"phase": "running"}), row["job_id"]))
        conn.commit()
        claimed = conn.execute("SELECT * FROM jobs WHERE job_id = ?", (row["job_id"],)).fetchone()
        return _job(claimed)
    return None


def heartbeat(conn: sqlite3.Connection, job_id: str, progress: dict[str, Any]) -> bool:
    row = conn.execute("SELECT cancel_requested FROM jobs WHERE job_id = ?", (job_id,)).fetchone()
    conn.execute("UPDATE jobs SET heartbeat_at = ?, progress = ? WHERE job_id = ?",
                 (now(), json.dumps(progress, sort_keys=True), job_id))
    conn.commit()
    return bool(row and row["cancel_requested"])


def finish(conn: sqlite3.Connection, job_id: str, *, status: str, result_id: str | None = None,
           error: str | None = None) -> None:
    conn.execute("UPDATE jobs SET status = ?, result_id = ?, error = ?, finished_at = ?, heartbeat_at = ? "
                 "WHERE job_id = ?",
                 (status, result_id, error, now(), now(), job_id))
    conn.commit()
