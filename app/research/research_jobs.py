"""Local research execution jobs. HTTP API is MR 6; this is the job seam."""
from __future__ import annotations

import argparse
import json
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from uuid import uuid4

from app.research.correlation_io import WH, write_json

JOBS = WH / "jobs"
KINDS = frozenset({"compare", "discover", "event_analysis", "catalog_discover"})


def submit(kind: str, spec_id: str, *, owner_id: str = "", params: dict[str, Any] | None = None) -> dict[str, Any]:
    if kind not in KINDS:
        raise ValueError(f"unknown job kind {kind}")
    job = {
        "job_id": f"job_{uuid4().hex[:12]}", "kind": kind, "spec_id": spec_id,
        "owner_id": owner_id, "params": params or {}, "status": "queued",
        "created_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "contract": "research_job/v1",
    }
    write_json(_path(job["job_id"], owner_id), job)
    return job


def run_job(job_id: str, *, owner_id: str = "") -> dict[str, Any]:
    path = _path(job_id, owner_id)
    job = json.loads(path.read_text())
    job["status"] = "running"
    job["started_at"] = datetime.now(timezone.utc).isoformat(timespec="seconds")
    write_json(path, job)
    t0 = time.perf_counter()
    try:
        job["result"] = _execute(job)
        job["status"] = "succeeded"
    except Exception as exc:
        job["status"] = "failed"
        job["error"] = str(exc)
    job["execution_seconds"] = time.perf_counter() - t0
    job["finished_at"] = datetime.now(timezone.utc).isoformat(timespec="seconds")
    write_json(path, job)
    return job


def _execute(job: dict[str, Any]) -> dict[str, Any]:
    from app.research.correlation_spec import load as load_compare
    from app.research.warehouse import DB

    if job["kind"] == "compare":
        from app.research import correlation as C
        payload = C.compare(load_compare(job["spec_id"]), warehouse=DB, owner_id=job["owner_id"])
        return {"id": payload["id"], "finding_sha256": payload["finding_sha256"]}
    if job["kind"] == "discover":
        from app.research import correlation as C
        payload = C.discover(load_compare(job["spec_id"]), warehouse=DB, owner_id=job["owner_id"])
        return {"id": payload["id"], "finding_sha256": payload["finding_sha256"]}
    if job["kind"] == "catalog_discover":
        from app.research.catalog_discover import run_study
        left = job["params"]["left"]
        payload = run_study(job["spec_id"], left, warehouse=DB, owner_id=job["owner_id"],
                            start=job["params"].get("start", "2015-07-01"),
                            end=job["params"].get("end", "2023-11-30"),
                            entities=job["params"].get("entities"))
        return {"id": payload["id"], "finding_sha256": payload["finding_sha256"],
                "execution_seconds": payload.get("execution_seconds")}
    raise ValueError("event_analysis jobs run through event_study CLI in MR 5")


def _path(job_id: str, owner_id: str) -> Path:
    root = WH / "private" / owner_id / "jobs" if owner_id else JOBS
    return root / f"{job_id}.json"


def main() -> int:
    ap = argparse.ArgumentParser(description="Local research jobs")
    sub = ap.add_subparsers(dest="cmd", required=True)
    s = sub.add_parser("submit")
    s.add_argument("--kind", required=True)
    s.add_argument("--spec", required=True)
    s.add_argument("--owner", default="")
    r = sub.add_parser("run")
    r.add_argument("--job", required=True)
    r.add_argument("--owner", default="")
    a = ap.parse_args()
    if a.cmd == "submit":
        print(json.dumps(submit(a.kind, a.spec, owner_id=a.owner), indent=1))
        return 0
    print(json.dumps(run_job(a.job, owner_id=a.owner), indent=1, default=str))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
