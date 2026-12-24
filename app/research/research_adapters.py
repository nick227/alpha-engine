"""Existing research loaders wrapped as DatasetAdapters. Fetch stays here; studies never call sources."""
from __future__ import annotations

import os
from typing import Any

from app.research import observations as O
from app.research.catalog_meta import ENTITY_META, alfred_meta, apply_meta, etf_spec, ETFS
from app.research.dataset_adapter import DatasetSpec, IngestBatch


class AlfredAdapter:
    def __init__(self, series: str = "DCOILWTICO") -> None:
        self.series = series
        self.spec = self.spec_for(series)

    def spec_for(self, series: str) -> DatasetSpec:
        spec = DatasetSpec(
            dataset_id=f"alfred:{series}", kind="observation", knowable="realtime_start",
            licence="FRED terms of use; research use", geography="US", frequency="source",
            provenance={"source": "ALFRED", "series": series},
            quality_policy={"revisions": "vintage", "missing": "null"},
        )
        return apply_meta(spec, alfred_meta(series))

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
        spec = DatasetSpec(
            dataset_id=e["id"], kind="observation", knowable=str(e.get("knowable", "")),
            licence=str(e.get("licence", "")), geography="", frequency=str(e.get("frequency", "")),
            provenance={"source": e.get("source", e["id"])},
        )
        out.append(apply_meta(spec, ENTITY_META.get(e["id"], {})))
    out.append(apply_meta(DatasetSpec(
        dataset_id="sec_edgar_xbrl", kind="observation", knowable="sec_filed",
        licence="SEC EDGAR public filings", geography="US", frequency="quarterly",
        provenance={"source": "SEC EDGAR XBRL", "available_at": "filed"},
    ), ENTITY_META["sec_edgar_xbrl"]))
    out.extend(_etf_specs())
    from app.research.noaa_ghcn import catalog_specs as noaa_specs
    out.extend(noaa_specs())
    from app.research.gdelt import catalog_specs as gdelt_specs
    out.extend(gdelt_specs())
    from app.research.eia import catalog_specs as eia_specs
    out.extend(eia_specs())
    from app.research.bts_t100 import catalog_specs as bts_specs
    out.extend(bts_specs())
    from app.research.noaa_storms import catalog_specs as storm_specs
    out.extend(storm_specs())
    from app.research.drought_monitor import catalog_specs as drought_specs
    out.extend(drought_specs())
    from app.research.usgs_quakes import catalog_specs as quake_specs
    out.extend(quake_specs())
    from app.research.bts_fares import catalog_specs as fare_specs
    out.extend(fare_specs())
    from app.research.usaspending import catalog_specs as spending_specs
    out.extend(spending_specs())
    return out


def _etf_specs() -> list[DatasetSpec]:
    from app.research.pit_data import WAREHOUSE
    from app.research.warehouse import content_sha256

    etf = WAREHOUSE.parent / "etf" / "etf_bars.parquet"
    path = str(etf)
    digest = content_sha256(etf) if etf.exists() else ""
    return [etf_spec(t, sha256=digest, path=path) for t in ETFS]


def adapters() -> dict[str, Any]:
    from app.research.noaa_ghcn import NoaaGhcnAdapter, NoaaGhcnBundle, catalog_specs as noaa_specs
    out: dict[str, Any] = {"alfred": AlfredAdapter(), "noaa": NoaaGhcnBundle()}
    for spec in _catalog_specs():
        out[spec.dataset_id] = CatalogAdapter(spec)
    for spec in noaa_specs():
        station, element = spec.provenance["station"], spec.provenance["element"]
        out[spec.dataset_id] = NoaaGhcnAdapter(station, element)
    from app.research.gdelt import GLOBAL, GdeltAdapter, GdeltBundle, catalog_specs as gdelt_specs
    out["gdelt"] = GdeltBundle()
    for spec in gdelt_specs():
        out[spec.dataset_id] = GdeltAdapter(spec.provenance["country_fips"] or GLOBAL)
    from app.research.eia import EiaAdapter, EiaBundle, catalog_specs as eia_specs
    out["eia"] = EiaBundle()
    for spec in eia_specs():
        out[spec.dataset_id] = EiaAdapter(spec.provenance["eia_series_id"])
    from app.research.bts_t100 import BtsT100Bundle
    out["bts_t100"] = BtsT100Bundle()
    from app.research.noaa_storms import NoaaStormsBundle
    out["noaa_storms"] = NoaaStormsBundle()
    from app.research.drought_monitor import DroughtMonitorBundle
    out["drought_monitor"] = DroughtMonitorBundle()
    from app.research.usgs_quakes import UsgsQuakesBundle
    out["usgs_quakes"] = UsgsQuakesBundle()
    from app.research.bts_fares import BtsFaresBundle
    out["bts_fares"] = BtsFaresBundle()
    from app.research.usaspending import UsaSpendingBundle
    out["usaspending"] = UsaSpendingBundle()
    return out


def seed_catalog(conn) -> int:
    from app.research import warehouse as WH
    n = 0
    for spec in _catalog_specs():
        WH.upsert_dataset(conn, spec.as_row())
        n += 1
    conn.commit()
    return n
