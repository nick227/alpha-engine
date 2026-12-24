"""Execute a CadenceDesk-claimed Compare or Discover job on the local warehouse."""
from __future__ import annotations

import json
import time
from pathlib import Path
from typing import Any, Callable

from app.research import correlation as C
from app.research.job_cancel import JobCancelled
from app.research.job_config import build_spec
from app.research.owner_store import owner_root
from app.research.result_compact import compact_result
from app.research.warehouse import DB

COMPARE_TIMEOUT = 15 * 60
DISCOVER_TIMEOUT = 45 * 60


def execute_remote(job: dict[str, Any], *, warehouse: Path | None = None,
                   on_progress: Callable[[dict[str, Any]], None] | None = None,
                   should_cancel: Callable[[], bool] | None = None) -> dict[str, Any]:
    warehouse = warehouse or DB
    owner_id = job["owner_id"]
    operation = job["operation"]
    timeout = DISCOVER_TIMEOUT if operation == "discover" else COMPARE_TIMEOUT
    started = time.monotonic()
    progress: dict[str, Any] = {"phase": "running"}

    def report(update: dict[str, Any]) -> None:
        progress.clear()
        progress.update(update)
        if on_progress:
            on_progress(dict(progress))

    def cancelled() -> bool:
        if time.monotonic() - started > timeout:
            raise TimeoutError(f"{operation} exceeded {timeout}s")
        return bool(should_cancel and should_cancel())

    spec = build_spec(operation, job["configuration"], owner_id=owner_id,
                      warehouse=warehouse, job_id=job["job_id"])
    dest = owner_root(owner_id) / "comparisons" / job["job_id"]
    dest.mkdir(parents=True, exist_ok=True)
    if cancelled():
        raise JobCancelled()
    if operation == "compare":
        C.compare(spec, warehouse=warehouse, owner_id=owner_id, out_dir=dest,
                  on_progress=report, should_cancel=cancelled)
    else:
        C.discover(spec, warehouse=warehouse, owner_id=owner_id, out_dir=dest,
                   on_progress=report, should_cancel=cancelled)
    (dest / "spec.json").write_text(json.dumps(spec, indent=1, sort_keys=True) + "\n")
    payload = json.loads((dest / "result.json").read_text())
    return {"result": compact_result(payload), "local_path": str(dest), "spec": spec}
