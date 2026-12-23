"""Existing research loaders wrapped as DatasetAdapters. Fetch stays here; studies never call sources."""
from __future__ import annotations

import os
from typing import Any

from app.research import observations as O
from app.research.dataset_adapter import DatasetSpec, IngestBatch


class AlfredAdapter:
    def __init__(self, series: str = "DCOILWTICO") -> None:
        self.series = series
        self.spec = self.spec_for(series)

    def spec_for(self, series: str) -> DatasetSpec:
        return DatasetSpec(
            dataset_id=f"alfred:{series}", kind="observation", knowable="realtime_start",
            licence="FRED terms of use; research use", geography="US", frequency="source",
            provenance={"source": "ALFRED", "series": series},
            quality_policy={"revisions": "vintage", "missing": "null"},
        )

    def backfill(self, *, start: str, end: str | None = None) -> IngestBatch:
        key = os.environ.get("FRED_API_KEY", "").strip()
        if not key:
            raise SystemExit("FRED_API_KEY is not set")
        rows = O.fetch_alfred(self.series, start, key=key)
        if end:
            rows = [r for r in rows if r[2] <= end]
        return IngestBatch(observations=rows)

    def incremental(self, *, since: str) -> IngestBatch:
        return self.backfill(start=since)


class CatalogAdapter:
    """Declares an already-loaded warehouse series. Does not fetch."""

    def __init__(self, spec: DatasetSpec) -> None:
        self.spec = spec

    def backfill(self, *, start: str, end: str | None = None) -> IngestBatch:
        return IngestBatch()

    def incremental(self, *, since: str) -> IngestBatch:
        return IngestBatch()


def _catalog_specs() -> list[DatasetSpec]:
    reg = O.registry()
    out: list[DatasetSpec] = []
    for e in reg["series"]["fred"]["entries"]:
        out.append(AlfredAdapter(e["id"]).spec)
    for series in ("DCOILWTICO", "DCOILBRENTEU", "DHHNGSP", "DGS3MO", "DTWEXBGS",
                   "DEXUSEU", "DEXJPUS", "DEXUSUK"):
        if series not in {s.dataset_id.removeprefix("alfred:") for s in out}:
            out.append(AlfredAdapter(series).spec)
    for e in reg["series"].get("entity_series") or []:
        out.append(DatasetSpec(
            dataset_id=e["id"], kind="observation", knowable=str(e.get("knowable", "")),
            licence=str(e.get("licence", "")), geography="", frequency=str(e.get("frequency", "")),
            provenance={"source": e.get("source", e["id"])},
        ))
    out.append(DatasetSpec(
        dataset_id="sec_edgar_xbrl", kind="observation", knowable="sec_filed",
        licence="SEC EDGAR public filings", geography="US", frequency="quarterly",
        provenance={"source": "SEC EDGAR XBRL", "available_at": "filed"},
    ))
    return out


def adapters() -> dict[str, Any]:
    out: dict[str, Any] = {"alfred": AlfredAdapter()}
    for spec in _catalog_specs():
        out[spec.dataset_id] = CatalogAdapter(spec)
    return out


def seed_catalog(conn) -> int:
    from app.research import warehouse as WH
    n = 0
    for spec in _catalog_specs():
        WH.upsert_dataset(conn, spec.as_row())
        n += 1
    conn.commit()
    return n
