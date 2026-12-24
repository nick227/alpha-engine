"""Discover execution: catalog collections, pair exclusions, BH adjustment, result contract."""
from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from app.research import correlation as C
from app.research import correlation_io as IO
from app.research.correlation_spec import SpecError, freeze
from app.research.owner_store import close_all, resolve_dataset
from app.research.result_io import chart_from_panel, write_discover_result
from app.research.series_align import align_pair
from app.research.series_panel import AccessError, PanelError


def discover(spec: dict[str, Any], *, warehouse: Path, owner_id: str = "",
             out_dir: Path | None = None, exposure_path: Path | None = None,
             persist: bool = True, on_progress=None, should_cancel=None) -> dict[str, Any]:
    spec = freeze(spec) if "spec_sha256" not in spec else spec
    if spec["kind"] != "discover":
        raise SpecError("discover() requires kind=discover")
    if spec["mode"] != "exploratory":
        raise SpecError("discover is exploratory; confirmation needs untouched data")
    started = datetime.now(timezone.utc)
    left_conn, left_rec = resolve_dataset(spec["left"]["dataset_id"], owner_id=owner_id, warehouse=warehouse)
    recs = [left_rec]
    associations: list[dict[str, Any]] = []
    statuses: list[str] = []
    excluded = list(spec.get("excluded") or [])
    charts: dict[str, Any] = {}
    opened = [left_conn]
    try:
        total = len(spec["collection"])
        for index, item in enumerate(spec["collection"], 1):
            if should_cancel and should_cancel():
                from app.research.job_cancel import JobCancelled
                raise JobCancelled()
            if on_progress:
                on_progress({"phase": "pair", "completed": index - 1, "total": total,
                             "current": item["dataset_id"],
                             "message": f"pair {index} of {total}"})
            try:
                right_conn, right_rec = resolve_dataset(
                    item["dataset_id"], owner_id=owner_id, warehouse=warehouse)
                opened.append(right_conn)
                recs.append(right_rec)
                pair_spec = dict(spec)
                pair_spec["kind"] = "compare"
                pair_spec["mode"] = "exploratory"
                pair_spec["right"] = item
                panel = align_pair(left_conn, spec["left"]["dataset_id"], item["dataset_id"], pair_spec,
                                   owner_id=owner_id, left_entity=spec["left"].get("entity", ""),
                                   right_entity=item.get("entity", ""),
                                   left_conn=left_conn, right_conn=right_conn)
            except (PanelError, AccessError) as exc:
                excluded.append({"dataset_id": item["dataset_id"], "reason": str(exc)})
                continue
            statuses.append(panel.get("pit_status") or "pit_validated")
            for row in C._family(panel, spec):
                row["pit_status"] = statuses[-1]
                row["right_dataset_id"] = item["dataset_id"]
                row["right_entity"] = item.get("entity", "")
                associations.append(row)
            charts[item["dataset_id"]] = chart_from_panel(panel)
            C._record_pair(spec, item["dataset_id"], exposure_path)
    finally:
        close_all(*opened)
    if should_cancel and should_cancel():
        from app.research.job_cancel import JobCancelled
        raise JobCancelled()
    if on_progress:
        on_progress({"phase": "multiple_testing", "completed": len(spec["collection"]),
                     "total": len(spec["collection"]), "message": "multiple testing"})
    C._adjust(associations, method="bh")
    payload = C._payload(spec, warehouse, {"coverage": {}, "left_meta": {
        "dataset_id": left_rec["dataset_id"], "entity": spec["left"].get("entity", ""),
        "frequency": left_rec.get("frequency"), "transform": spec["left"]["transform"],
    }, "right_meta": {}, "publication": {}, "frequency": None, "pit_status": _weakest(statuses)},
                         associations, owner_id, kind="discover", recs=recs)
    payload["associations"] = [C._assoc(spec, row) for row in associations]
    payload["eligible"] = [item["dataset_id"] for item in spec["collection"]]
    payload["excluded"] = excluded
    payload["execution_seconds"] = (datetime.now(timezone.utc) - started).total_seconds()
    payload["finding_sha256"] = IO.finding_sha256(payload)
    if persist:
        if on_progress:
            on_progress({"phase": "write", "completed": len(spec["collection"]),
                         "total": len(spec["collection"]), "message": "write"})
        dest = out_dir or IO.out_dir_for(spec["id"], recs, owner_id)
        IO.write_json(dest / "discovery.json", payload)
        write_discover_result(dest, payload, charts)
    return payload


def _weakest(statuses: list[str]) -> str:
    for status in ("descriptive_only", "pit_estimated"):
        if status in statuses:
            return status
    return "pit_validated"
