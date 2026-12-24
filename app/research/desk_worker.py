"""Poll CadenceDesk for research jobs and upload tasks.

    python -m app.research.desk_worker
    python -m app.research.desk_worker --once
"""
from __future__ import annotations

import argparse
import time
from pathlib import Path

from app.research.catalog_snapshot import build_catalog_snapshot, build_example_bundle
from app.research.desk_client import TRANSIENT, request
from app.research.desk_execute import execute_remote
from app.research.desk_imports import apply_task
from app.research.job_cancel import JobCancelled
from app.research.warehouse import DB


def publish_catalog(*, warehouse: Path | None = None) -> None:
    request("POST", "/api/internal/research/catalog", build_catalog_snapshot(warehouse=warehouse or DB))
    request("POST", "/api/internal/research/examples", build_example_bundle())


def run_once(*, warehouse: Path | None = None) -> str:
    request("POST", "/api/internal/research/heartbeat", {})
    status, task = request("POST", "/api/internal/research/tasks/claim", {})
    if status == 200 and task and task.get("task_id"):
        result = apply_task(task)
        request("POST", f"/api/internal/research/tasks/{task['task_id']}/complete", result)
        return task["task_id"]
    status, job = request("POST", "/api/internal/research/jobs/claim", {})
    if status != 200 or not job or not job.get("job_id"):
        return "idle"
    return _run_job(job, warehouse=warehouse or DB)


def loop(*, warehouse: Path | None = None, idle_seconds: float = 1.0) -> None:
    published = False
    while True:
        try:
            if not published:
                publish_catalog(warehouse=warehouse)
                published = True
            worked = run_once(warehouse=warehouse)
            if worked == "idle":
                time.sleep(idle_seconds)
        except TRANSIENT:
            time.sleep(idle_seconds)


def _run_job(job: dict, *, warehouse: Path) -> str:
    job_id = job["job_id"]

    def on_progress(progress: dict) -> None:
        request("POST", f"/api/internal/research/jobs/{job_id}/progress", {"progress": progress})

    def should_cancel() -> bool:
        status, payload = request("GET", f"/api/internal/research/jobs/{job_id}")
        return status == 200 and bool(payload and payload.get("cancel_requested"))

    try:
        done = execute_remote(job, warehouse=warehouse, on_progress=on_progress,
                              should_cancel=should_cancel)
        request("POST", f"/api/internal/research/jobs/{job_id}/complete",
                {"result": done["result"], "result_id": job_id})
    except JobCancelled:
        request("POST", f"/api/internal/research/jobs/{job_id}/complete",
                {"status": "cancelled"})
    except Exception as exc:
        request("POST", f"/api/internal/research/jobs/{job_id}/complete",
                {"status": "failed", "error": str(exc)})
    return job_id


def main() -> int:
    ap = argparse.ArgumentParser(description="CadenceDesk outbound research worker")
    ap.add_argument("--once", action="store_true")
    ap.add_argument("--warehouse", type=Path, default=DB)
    args = ap.parse_args()
    if args.once:
        publish_catalog(warehouse=args.warehouse)
        print(run_once(warehouse=args.warehouse))
        return 0
    loop(warehouse=args.warehouse)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
