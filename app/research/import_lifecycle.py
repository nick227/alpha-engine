"""Owner-scoped dataset preview, import, list, inspect, rename, replace and delete."""
from __future__ import annotations

import re
from typing import Any

from app.research import warehouse as WH
from app.research.dataset_adapter import DatasetSpec
from app.research.import_detect import propose_mapping
from app.research.import_read import list_worksheets, read_source
from app.research.import_validate import validate_mapping
from app.research.import_artifacts import purge_dataset_artifacts, snapshot_version, store_upload
from app.research.owner_store import connect_owner, parse_provenance, validate_owner

SLUG = re.compile(r"^[a-z][a-z0-9_]{0,47}$")


class LifecycleError(ValueError):
    pass


def preview(owner_id: str, source, *, worksheet: str | None = None, pasted: bool = False,
            fmt: str | None = None) -> dict[str, Any]:
    validate_owner(owner_id)
    frame, meta = read_source(source, fmt=fmt, worksheet=worksheet, pasted=pasted)
    proposal = propose_mapping(frame)
    sheets = meta.get("worksheets")
    if meta["format"] == "xlsx" and sheets is None:
        sheets = list_worksheets(source)
    return {"owner_id": owner_id, "source": meta, "proposal": proposal,
            "preview_rows": frame.head(8).fillna("").to_dict(orient="records"),
            "duplicate": _duplicate(owner_id, meta["sha256"]), "worksheets": sheets}


def import_dataset(owner_id: str, source, *, name: str, mapping: dict[str, Any] | None = None,
                   confirm: bool = False, worksheet: str | None = None, pasted: bool = False,
                   fmt: str | None = None, replace: bool = False,
                   knowable: str | None = None, target_id: str | None = None) -> dict[str, Any]:
    owner_id = validate_owner(owner_id)
    slug = _slug(name)
    frame, meta = read_source(source, fmt=fmt, worksheet=worksheet, pasted=pasted)
    proposal = propose_mapping(frame)
    mapping = mapping or proposal["mapping"]
    if proposal["requires_confirmation"] and not confirm:
        raise LifecycleError("ambiguous mapping requires explicit confirmation")
    if mapping.get("availability") == "unknown" and not confirm:
        raise LifecycleError("unknown availability requires explicit confirmation")
    if _duplicate(owner_id, meta["sha256"]) and not replace:
        raise LifecycleError("duplicate file already imported for this owner")
    checked = validate_mapping(frame, mapping)
    return _write(owner_id, slug, name, mapping, checked, meta, proposal, replace=replace,
                  knowable=knowable, target_id=target_id)


def list_datasets(owner_id: str) -> list[dict[str, Any]]:
    conn = connect_owner(validate_owner(owner_id))
    try:
        rows = conn.execute("SELECT dataset_id, frequency, knowable, provenance FROM datasets "
                            "WHERE owner_id = ? AND visibility = 'private' ORDER BY dataset_id",
                            (owner_id,)).fetchall()
        return [{"dataset_id": r[0], "frequency": r[1], "knowable": r[2],
                 **{k: parse_provenance({"provenance": r[3]}).get(k)
                    for k in ("title", "version", "source_sha256")}} for r in rows]
    finally:
        conn.close()


def inspect_dataset(owner_id: str, dataset_id: str) -> dict[str, Any]:
    conn, rec = _owned(owner_id, dataset_id)
    try:
        prov = parse_provenance(rec)
        series = prov.get("series") or dataset_id
        n, start, end = conn.execute(
            "SELECT COUNT(*), MIN(applies_at), MAX(applies_at) FROM observations WHERE series = ?",
            (series,)).fetchone()
        entities = [r[0] for r in conn.execute(
            "SELECT DISTINCT entity FROM observations WHERE series = ? ORDER BY entity", (series,))]
        return {**rec, "provenance": prov, "n": n, "start": start, "end": end, "entities": entities}
    finally:
        conn.close()


def rename_dataset(owner_id: str, dataset_id: str, title: str) -> dict[str, Any]:
    conn, rec = _owned(owner_id, dataset_id)
    try:
        prov = parse_provenance(rec)
        prov["title"] = title
        rec = dict(rec)
        rec["provenance"] = prov
        WH.upsert_dataset(conn, rec)
        conn.commit()
        return {"dataset_id": dataset_id, "title": title}
    finally:
        conn.close()


def replace_dataset(owner_id: str, dataset_id: str, source, **kw) -> dict[str, Any]:
    rec = inspect_dataset(owner_id, dataset_id)
    prov = rec["provenance"]
    mapping = kw.pop("mapping", None) or prov.get("mapping")
    name = dataset_id.split(":")[1]
    column = prov.get("column")
    if column:
        mapping = dict(mapping)
        mapping["values"] = [column]
    return import_dataset(owner_id, source, name=name, mapping=mapping, replace=True,
                          confirm=kw.pop("confirm", True), target_id=dataset_id, **kw)


def delete_dataset(owner_id: str, dataset_id: str) -> dict[str, Any]:
    owner_id = validate_owner(owner_id)
    conn, rec = _owned(owner_id, dataset_id)
    try:
        versions = parse_provenance(rec).get("versions") or [parse_provenance(rec).get("version") or 1]
        for ver in versions:
            conn.execute("DELETE FROM observations WHERE series = ?", (f"{dataset_id}#v{ver}",))
        conn.execute("DELETE FROM observations WHERE series = ?", (dataset_id,))
        conn.execute("DELETE FROM datasets WHERE dataset_id = ?", (dataset_id,))
        conn.commit()
    finally:
        conn.close()
    removed = purge_dataset_artifacts(owner_id, dataset_id)
    return {"deleted": dataset_id, "artifacts_removed": removed}


def _write(owner_id, slug, name, mapping, checked, meta, proposal, *, replace, knowable, target_id):
    conn = connect_owner(owner_id)
    created = []
    try:
        for col in mapping["values"]:
            dataset_id = target_id or (
                f"user:{slug}" if len(mapping["values"]) == 1 else f"user:{slug}:{_slug(col)}")
            existing = WH.get_dataset(conn, dataset_id)
            if existing and not replace:
                raise LifecycleError(f"{dataset_id} already exists; replace to create a new version")
            version = 1
            versions = [1]
            if existing:
                prev = parse_provenance(existing)
                version = int(prev.get("version") or 1) + 1
                versions = list(prev.get("versions") or [prev.get("version") or 1]) + [version]
            series = f"{dataset_id}#v{version}"
            rows = [r for r in checked["rows"] if r["column"] == col]
            WH.write_observations(conn, [
                (series, r["entity"], r["applies_at"], r["available_at"], r["value"], r["vintage"], "{}")
                for r in rows
            ])
            avail = mapping.get("availability") or "unknown"
            rule = knowable or ("unknown_availability" if avail == "unknown" else "available_at")
            spec = DatasetSpec(
                dataset_id=dataset_id, kind="observation", knowable=rule, licence="owner upload",
                unit="", geography=mapping.get("geography") or "", frequency=proposal.get("frequency") or "irregular",
                aggregation="last", default_transform="pct_change", owner_id=owner_id, visibility="private",
                source_kind="user_upload", provenance={
                    "title": name, "series": series, "version": version, "versions": versions,
                    "source_sha256": meta["sha256"], "filename": meta["filename"], "format": meta["format"],
                    "mapping": mapping, "worksheet": meta.get("worksheet"), "availability": avail,
                    "column": col,
                },
                quality_policy={"missing": "reject", "duplicates": "reject", "repair": "none"},
            )
            WH.upsert_dataset(conn, spec.as_row())
            snapshot_version(owner_id, dataset_id, version, rows)
            created.append({"dataset_id": dataset_id, "version": version, "n": len(rows),
                            "knowable": rule, "research_claim": "descriptive_only" if rule == "unknown_availability"
                            else "pit_validated"})
        conn.commit()
    finally:
        conn.close()
    store_upload(owner_id, meta)
    return {"owner_id": owner_id, "datasets": created, "source_sha256": meta["sha256"]}


def _owned(owner_id: str, dataset_id: str):
    owner_id = validate_owner(owner_id)
    conn = connect_owner(owner_id)
    rec = WH.get_dataset(conn, dataset_id)
    if rec is None or rec.get("owner_id") != owner_id or rec.get("visibility") != "private":
        conn.close()
        raise LifecycleError(f"dataset {dataset_id} is not visible to this owner")
    return conn, rec


def _duplicate(owner_id: str, digest: str) -> dict[str, Any] | None:
    for row in list_datasets(owner_id):
        if row.get("source_sha256") == digest:
            return row
    return None


def _slug(name: str) -> str:
    slug = re.sub(r"[^a-z0-9_]+", "_", name.strip().lower()).strip("_")
    if not SLUG.match(slug):
        raise LifecycleError("dataset name must yield slug [a-z][a-z0-9_]{0,47}")
    return slug


