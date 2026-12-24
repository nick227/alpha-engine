"""Run one claimed Compare or Discover job and persist research_result/v1."""
from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from app.research import correlation as C
from app.research.job_cancel import JobCancelled
from app.research.job_runtime import finish, heartbeat
from app.research.job_store import put_result
from app.research.owner_store import owner_root
from app.research.warehouse import DB


def execute(job: dict[str, Any], *, warehouse: Path | None = None, conn=None) -> dict[str, Any]:
    from app.research import job_store as JS

    warehouse = warehouse or DB
    own = conn is None
    db = conn or JS.connect()
    progress = {"phase": "running"}

    def on_progress(update: dict[str, Any]) -> None:
        progress.clear()
        progress.update(update)
        heartbeat(db, job["job_id"], progress)

    def should_cancel() -> bool:
        return heartbeat(db, job["job_id"], progress)

    dest = owner_root(job["owner_id"]) / "comparisons" / job["job_id"]
    dest.mkdir(parents=True, exist_ok=True)
    versions = (job.get("dataset_versions") or {}).get("private") or None
    try:
        if should_cancel():
            raise JobCancelled()
        if job["operation"] == "compare":
            C.compare(job["spec"], warehouse=warehouse, owner_id=job["owner_id"],
                      out_dir=dest, versions=versions, on_progress=on_progress,
                      should_cancel=should_cancel)
        else:
            C.discover(job["spec"], warehouse=warehouse, owner_id=job["owner_id"],
                       out_dir=dest, on_progress=on_progress, should_cancel=should_cancel)
        (dest / "spec.json").write_text(json.dumps(job["spec"], indent=1, sort_keys=True) + "\n")
        (dest / "configuration.json").write_text(
            json.dumps(job["configuration"], indent=1, sort_keys=True) + "\n")
        put_result(db, result_id=job["job_id"], owner_id=job["owner_id"], job_id=job["job_id"],
                   path=str(dest), visibility="private")
        finish(db, job["job_id"], status="completed", result_id=job["job_id"])
    except JobCancelled:
        finish(db, job["job_id"], status="cancelled")
    except Exception as exc:
        finish(db, job["job_id"], status="failed", error=str(exc))
    finally:
        if own:
            db.close()
    from app.research.job_store import get_job
    db2 = JS.connect() if own else db
    try:
        return get_job(db2, job["job_id"], job["owner_id"])
    finally:
        if own:
            db2.close()
