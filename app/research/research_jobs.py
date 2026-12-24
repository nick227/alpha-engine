"""Local research execution jobs. HTTP API uses the same persistent queue."""
from __future__ import annotations

import argparse
import json

from app.research.job_store import connect, get_job
from app.research.job_submit import public_job, submit
from app.research.research_worker import run_once

KINDS = frozenset({"compare", "discover", "catalog_discover"})


def submit_job(kind: str, spec_id: str, *, owner_id: str = "", params: dict | None = None) -> dict:
    if kind not in KINDS:
        raise ValueError(f"unknown job kind {kind}")
    operation = "discover" if kind in {"discover", "catalog_discover"} else "compare"
    configuration = dict(params or {})
    configuration.setdefault("id", spec_id)
    if kind == "catalog_discover":
        configuration.setdefault("left", {"dataset_id": (params or {}).get("left") or spec_id})
    return submit(owner_id or "localcli", operation, configuration)


def run_job(job_id: str, *, owner_id: str = "") -> dict:
    owner = owner_id or "localcli"
    conn = connect()
    try:
        job = get_job(conn, job_id, owner)
    finally:
        conn.close()
    if job is None:
        raise ValueError(f"unknown job {job_id}")
    ran = run_once()
    return ran or job


def main() -> int:
    ap = argparse.ArgumentParser(description="Local research jobs")
    sub = ap.add_subparsers(dest="cmd", required=True)
    s = sub.add_parser("submit")
    s.add_argument("--kind", required=True)
    s.add_argument("--spec", required=True)
    s.add_argument("--owner", default="localcli")
    r = sub.add_parser("run")
    r.add_argument("--job", required=True)
    r.add_argument("--owner", default="localcli")
    a = ap.parse_args()
    if a.cmd == "submit":
        print(json.dumps(public_job(submit_job(a.kind, a.spec, owner_id=a.owner)), indent=1))
        return 0
    print(json.dumps(public_job(run_job(a.job, owner_id=a.owner)), indent=1, default=str))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
