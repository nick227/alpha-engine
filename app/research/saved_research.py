"""Owner-scoped saved research records that reopen editable configurations."""
from __future__ import annotations

import json
from typing import Any
from uuid import uuid4

from app.research.job_config import editable_configuration
from app.research.job_store import now
from app.research.result_access import read_result


def create_saved(conn, owner_id: str, *, result_id: str, title: str, notes: str = "") -> dict[str, Any]:
    result = read_result(result_id, owner_id, conn)
    configuration = _configuration_for(conn, owner_id, result_id)
    saved_id = f"saved_{uuid4().hex[:12]}"
    stamp = now()
    conn.execute(
        "INSERT INTO saved (saved_id, owner_id, title, notes, result_id, configuration, created_at, updated_at) "
        "VALUES (?,?,?,?,?,?,?,?)",
        (saved_id, owner_id, title, notes, result_id, json.dumps(configuration, sort_keys=True), stamp, stamp))
    conn.commit()
    item = get_saved(conn, owner_id, saved_id)
    item["result"] = result
    return item


def list_saved(conn, owner_id: str) -> list[dict[str, Any]]:
    rows = conn.execute("SELECT * FROM saved WHERE owner_id = ? ORDER BY updated_at DESC", (owner_id,)).fetchall()
    return [_row(r) for r in rows]


def get_saved(conn, owner_id: str, saved_id: str) -> dict[str, Any]:
    row = conn.execute("SELECT * FROM saved WHERE saved_id = ? AND owner_id = ?",
                       (saved_id, owner_id)).fetchone()
    if row is None:
        raise KeyError(saved_id)
    item = _row(row)
    item["result"] = read_result(item["result_id"], owner_id, conn)
    return item


def update_saved(conn, owner_id: str, saved_id: str, *, title: str | None = None,
                 notes: str | None = None) -> dict[str, Any]:
    item = get_saved(conn, owner_id, saved_id)
    conn.execute("UPDATE saved SET title = ?, notes = ?, updated_at = ? WHERE saved_id = ? AND owner_id = ?",
                 (title if title is not None else item["title"],
                  notes if notes is not None else item["notes"], now(), saved_id, owner_id))
    conn.commit()
    return get_saved(conn, owner_id, saved_id)


def delete_saved(conn, owner_id: str, saved_id: str) -> None:
    cur = conn.execute("DELETE FROM saved WHERE saved_id = ? AND owner_id = ?", (saved_id, owner_id))
    conn.commit()
    if cur.rowcount == 0:
        raise KeyError(saved_id)


def _configuration_for(conn, owner_id: str, result_id: str) -> dict[str, Any]:
    from app.research.research_examples import load_example
    from app.research.job_store import get_job, get_result

    example = load_example(result_id)
    if example is not None:
        return example["configuration"]
    rec = get_result(conn, result_id)
    if rec is None or rec["owner_id"] != owner_id:
        raise KeyError(result_id)
    job = get_job(conn, rec["job_id"], owner_id)
    if job:
        return editable_configuration(job["spec"])
    raise KeyError(result_id)


def _row(row) -> dict[str, Any]:
    return {
        "saved_id": row["saved_id"], "title": row["title"], "notes": row["notes"],
        "result_id": row["result_id"], "configuration": json.loads(row["configuration"]),
        "created_at": row["created_at"], "updated_at": row["updated_at"],
        "contract": "saved_research/v1",
    }
