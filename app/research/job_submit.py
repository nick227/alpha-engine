"""Submit Compare and Discover jobs with duplicate detection, limits and cache reuse."""
from __future__ import annotations

from pathlib import Path
from typing import Any

from app.research.job_config import build_spec
from app.research.job_fingerprint import dataset_versions, fingerprint, versions_match
from app.research.job_store import (
    MAX_QUEUED_PER_USER, MAX_RUNNING_PER_USER, counts, find_active, find_completed,
    insert_job, new_job_id, now,
)
from app.research.owner_store import validate_owner
from app.research.series_align import METHODOLOGY
from app.research.warehouse import DB


class LimitError(ValueError):
    pass


def submit(owner_id: str, operation: str, configuration: dict[str, Any], *,
           warehouse: Path | None = None, conn=None) -> dict[str, Any]:
    owner_id = validate_owner(owner_id)
    warehouse = warehouse or DB
    configuration = dict(configuration)
    configuration.pop("owner_id", None)
    job_id = new_job_id()
    spec = build_spec(operation, configuration, owner_id=owner_id, warehouse=warehouse, job_id=job_id)
    versions = dataset_versions(owner_id, spec, warehouse)
    digest = fingerprint(owner_id, operation, spec, versions)
    own = conn is None
    from app.research import job_store as JS
    db = conn or JS.connect()
    try:
        active = find_active(db, owner_id, digest)
        if active:
            return active
        cached = find_completed(db, owner_id, digest)
        if cached and versions_match(cached["dataset_versions"], versions):
            return cached
        tally = counts(db, owner_id)
        if tally["queued"] >= MAX_QUEUED_PER_USER:
            raise LimitError("per-user queued job limit reached")
        if tally["running"] >= MAX_RUNNING_PER_USER and tally["queued"] >= MAX_QUEUED_PER_USER:
            raise LimitError("per-user job limit reached")
        return insert_job(db, {
            "job_id": job_id, "owner_id": owner_id, "operation": operation,
            "configuration": configuration, "spec": spec, "dataset_versions": versions,
            "methodology": METHODOLOGY, "fingerprint": digest, "created_at": now(),
        })
    finally:
        if own:
            db.close()


def public_job(job: dict[str, Any]) -> dict[str, Any]:
    return {k: job[k] for k in (
        "job_id", "operation", "status", "progress", "result_id", "error",
        "created_at", "started_at", "finished_at", "methodology", "contract",
        "cancel_requested")}
