"""Research DatasetAdapter contract. Independent of the study engine and of news ingest.

A DatasetAdapter declares one Dataset and yields Observation or Event records.
The warehouse writer persists them. Studies never fetch sources directly.

    python -m app.research.dataset_adapter list
    python -m app.research.dataset_adapter seed      # register every catalog dataset spec
    python -m app.research.dataset_adapter ingest alfred --series DCOILWTICO --start 2014-01-01
"""
from __future__ import annotations

import argparse
import json
from dataclasses import dataclass, field
from typing import Any, Protocol

from app.research import warehouse as WH


@dataclass(frozen=True)
class DatasetSpec:
    dataset_id: str
    kind: str                          # observation | event
    knowable: str
    licence: str = ""
    unit: str = ""
    geography: str = ""
    frequency: str = ""
    provenance: dict[str, Any] = field(default_factory=dict)
    quality_policy: dict[str, Any] = field(default_factory=dict)
    owner_id: str = ""
    visibility: str = "catalog"
    source_kind: str = "warehouse"
    aggregation: str = ""
    default_transform: str = ""
    max_rows: int | None = None
    max_bytes: int | None = None

    def as_row(self) -> dict[str, Any]:
        return {
            "dataset_id": self.dataset_id, "kind": self.kind, "knowable": self.knowable,
            "licence": self.licence, "unit": self.unit, "geography": self.geography,
            "frequency": self.frequency, "provenance": self.provenance,
            "quality_policy": self.quality_policy, "owner_id": self.owner_id,
            "visibility": self.visibility, "source_kind": self.source_kind,
            "aggregation": self.aggregation, "default_transform": self.default_transform,
            "max_rows": self.max_rows, "max_bytes": self.max_bytes,
        }


@dataclass
class IngestBatch:
    observations: list[tuple] = field(default_factory=list)
    events: list[dict[str, Any]] = field(default_factory=list)


class DatasetAdapter(Protocol):
    spec: DatasetSpec

    def backfill(self, *, start: str, end: str | None = None) -> IngestBatch: ...
    def incremental(self, *, since: str) -> IngestBatch: ...


def ingest(adapter: DatasetAdapter, conn, batch: IngestBatch) -> dict[str, int]:
    WH.upsert_dataset(conn, adapter.spec.as_row())
    n_obs = WH.write_observations(conn, batch.observations) if batch.observations else 0
    n_ev = WH.write_events(conn, batch.events) if batch.events else 0
    conn.commit()
    return {"observations": n_obs, "events": n_ev}


def registry() -> dict[str, DatasetAdapter]:
    from app.research.research_adapters import adapters
    return adapters()


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("list")
    sub.add_parser("seed")
    ing = sub.add_parser("ingest")
    ing.add_argument("adapter")
    ing.add_argument("--series")
    ing.add_argument("--start", default="2014-01-01")
    ing.add_argument("--end")
    ing.add_argument("--since")
    a = ap.parse_args()
    if a.cmd == "seed":
        from app.research.research_adapters import seed_catalog
        conn = WH.connect()
        print(json.dumps({"seeded": seed_catalog(conn)}))
        return 0
    ads = registry()
    if a.cmd == "list":
        print(json.dumps({k: v.spec.dataset_id for k, v in ads.items()}, indent=1))
        return 0
    adapter = ads[a.adapter]
    if a.series and hasattr(adapter, "series"):
        adapter.series = a.series
        adapter.spec = adapter.spec_for(a.series)
    batch = adapter.incremental(since=a.since) if a.since else adapter.backfill(start=a.start, end=a.end)
    conn = WH.connect()
    print(json.dumps({"adapter": a.adapter, **ingest(adapter, conn, batch)}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
