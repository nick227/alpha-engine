"""Catalog and owner-scoped dataset listing, inspect and observation previews."""
from __future__ import annotations

from pathlib import Path
from typing import Any

from app.research import warehouse as WH
from app.research.catalog_eligibility import ENTITY_DATASETS, classify
from app.research.dataset_meta import entity_ids, last_updated
from app.research.dataset_names import display_name
from app.research.import_lifecycle import inspect_dataset, list_datasets
from app.research.job_config import DEFAULT_PERIOD, owner_inventory
from app.research.owner_store import connect_owner, parse_provenance
from app.research.series_panel import native_panel
from app.research.warehouse import DB

PREVIEW_ROWS = 20
PREVIEW_POINTS = 80
HOLD_LOCK = "2023-12-01"


def list_catalog(owner_id: str = "", *, warehouse: Path | None = None,
                 start: str | None = None, end: str | None = None) -> dict[str, Any]:
    warehouse = warehouse or DB
    start = start or DEFAULT_PERIOD["start"]
    end = end or DEFAULT_PERIOD["end"]
    inv = owner_inventory(warehouse, owner_id, start, end, HOLD_LOCK, {})
    datasets = []
    conn = WH.connect(warehouse)
    try:
        for row in inv["eligible"] + inv["excluded"]:
            rec = WH.get_dataset(conn, row["dataset_id"])
            extra = {"entities": entity_ids(conn, rec)} if rec and row["dataset_id"] in ENTITY_DATASETS else {}
            datasets.append({**row, **extra, "visibility": "private" if str(row["dataset_id"]).startswith("user:")
                             else "catalog"})
    finally:
        conn.close()
    private = list_datasets(owner_id) if owner_id else []
    return {"datasets": datasets, "private": private, "n_eligible": inv["n_eligible"],
            "n_excluded": inv["n_excluded"], "research_period": {"start": start, "end": end}}


def inspect_visible(dataset_id: str, owner_id: str = "", *, warehouse: Path | None = None) -> dict[str, Any]:
    warehouse = warehouse or DB
    rec, conn, owned = _open(dataset_id, owner_id, warehouse)
    try:
        entity = ""
        classified = classify(conn, rec, start=DEFAULT_PERIOD["start"], end=DEFAULT_PERIOD["end"],
                              lock_from=HOLD_LOCK, entity=entity)
        if owned:
            detail = inspect_dataset(owner_id, dataset_id)
            return {**classified, **{k: detail[k] for k in ("n", "start", "end", "entities") if k in detail},
                    "visibility": "private", "title": parse_provenance(rec).get("title")}
        entities = entity_ids(conn, rec)
        frame = native_panel(conn, rec, entity=entity) if classified.get("reason") != "entity_required" else None
        n = 0 if frame is None else int(len(frame))
        start = None if frame is None or frame.empty else str(frame["applies_at"].iloc[0])[:10]
        end = None if frame is None or frame.empty else str(frame["applies_at"].iloc[-1])[:10]
        return {**classified, "n": n, "start": start, "end": end, "visibility": rec.get("visibility") or "catalog",
                "name": display_name(dataset_id, title=parse_provenance(rec).get("title") or ""),
                "entities": entities, "last_updated": last_updated(frame)}
    finally:
        conn.close()


def preview_observations(dataset_id: str, owner_id: str = "", *, warehouse: Path | None = None,
                         entity: str = "", limit: int = PREVIEW_ROWS) -> dict[str, Any]:
    warehouse = warehouse or DB
    rec, conn, _owned = _open(dataset_id, owner_id, warehouse)
    try:
        if dataset_id in ENTITY_DATASETS and not entity:
            return {"dataset_id": dataset_id, "n": 0, "preview_rows": [],
                    "series": {"dates": [], "values": [], "sampled_every": 1},
                    "entities": entity_ids(conn, rec), "preview_error": "entity_required",
                    "name": display_name(dataset_id, title=parse_provenance(rec).get("title") or "")}
        frame = native_panel(conn, rec, entity=entity)
        sample = frame.head(limit)
        rows = [{"applies_at": str(r.applies_at)[:10], "available_at": str(r.available_at)[:10],
                 "value": None if r.value != r.value else float(r.value)}
                for r in sample.itertuples(index=False)]
        return {"dataset_id": dataset_id, "n": int(len(frame)), "preview_rows": rows,
                "series": downsample_series(frame),
                "name": display_name(dataset_id, entity=entity, title=parse_provenance(rec).get("title") or "")}
    finally:
        conn.close()


def downsample_series(frame, limit: int = PREVIEW_POINTS) -> dict[str, Any]:
    dates = [str(v)[:10] for v in frame["applies_at"].tolist()]
    values = [None if v != v else float(v) for v in frame["value"].tolist()]
    if len(dates) <= limit:
        return {"dates": dates, "values": values, "sampled_every": 1}
    step = max(1, (len(dates) + limit - 1) // limit)
    picked_dates = dates[::step]
    picked_values = values[::step]
    if picked_dates[-1] != dates[-1]:
        if len(picked_dates) >= limit:
            picked_dates[-1] = dates[-1]
            picked_values[-1] = values[-1]
        else:
            picked_dates.append(dates[-1])
            picked_values.append(values[-1])
    return {"dates": picked_dates, "values": picked_values, "sampled_every": step}


def _open(dataset_id: str, owner_id: str, warehouse: Path):
    conn = WH.connect(warehouse)
    rec = WH.get_dataset(conn, dataset_id)
    if rec is not None:
        vis = rec.get("visibility") or "catalog"
        if vis == "private" and (rec.get("owner_id") or "") != owner_id:
            conn.close()
            raise KeyError(dataset_id)
        return rec, conn, False
    conn.close()
    if not owner_id:
        raise KeyError(dataset_id)
    conn = connect_owner(owner_id)
    rec = WH.get_dataset(conn, dataset_id)
    if rec is None or rec.get("owner_id") != owner_id or rec.get("visibility") != "private":
        conn.close()
        raise KeyError(dataset_id)
    return rec, conn, True
