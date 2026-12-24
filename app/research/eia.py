"""EIA weekly energy series (petroleum supply, retail diesel, natural gas storage). Studies never fetch EIA.

Source: EIA bulk archives https://api.eia.gov/bulk/PET.zip and NG.zip (one JSON object per line,
`data` = [["YYYYMMDD", value], ...]).

Availability (`available_at`, studies join strictly: usable from the next session):
- Weekly Petroleum Status Report: week ending Friday, released the following Wednesday -> week end + 5 days.
- Weekly Natural Gas Storage Report: week ending Friday, released the following Thursday -> week end + 6 days.
- Retail diesel price: dated Monday, released Monday afternoon (Tuesday after holidays) -> date + 1 day.
Holiday weeks release one day later, still before that session's close.

Revisions: the bulk files hold only the latest revised values. Historical revisions are not captured, so
each value is stored as if first published at its normal delay. Retail gasoline is not loaded here because
ALFRED already carries it with vintages (`alfred:GASREGW`), as it does WTI and Henry Hub spot prices.
"""
from __future__ import annotations

import io
import json
import zipfile
from dataclasses import dataclass
from datetime import date, timedelta
from urllib.request import urlopen

from app.research.dataset_adapter import DatasetSpec, IngestBatch

BULK = "https://api.eia.gov/bulk/{archive}.zip"
WPSR, STORAGE, RETAIL = "wpsr", "ng_storage", "retail"
DELAY_DAYS = {WPSR: 5, STORAGE: 6, RETAIL: 1}
RELEASE = {
    WPSR: "Weekly Petroleum Status Report (Wednesday after the week ending Friday)",
    STORAGE: "Weekly Natural Gas Storage Report (Thursday after the week ending Friday)",
    RETAIL: "Gasoline and Diesel Fuel Update (Monday afternoon)",
}


@dataclass(frozen=True)
class Series:
    eia_id: str
    name: str
    unit: str
    release: str
    transform: str = "pct_change"

    @property
    def archive(self) -> str:
        return self.eia_id.split(".", 1)[0]

    @property
    def dataset_id(self) -> str:
        return f"eia:{self.eia_id.split('.')[1]}"


SERIES = (
    Series("PET.WCESTUS1.W", "US crude oil stocks excluding SPR", "thousand_barrels", WPSR),
    Series("PET.WCSSTUS1.W", "US Strategic Petroleum Reserve stocks", "thousand_barrels", WPSR),
    Series("PET.WTTSTUS1.W", "US crude and petroleum product stocks", "thousand_barrels", WPSR),
    Series("PET.WGTSTUS1.W", "US gasoline stocks", "thousand_barrels", WPSR),
    Series("PET.WDISTUS1.W", "US distillate fuel stocks", "thousand_barrels", WPSR),
    Series("PET.WKJSTUS1.W", "US jet fuel stocks", "thousand_barrels", WPSR),
    Series("PET.WPRSTUS1.W", "US propane stocks", "thousand_barrels", WPSR),
    Series("PET.W_EPC0_SAX_YCUOK_MBBL.W", "Cushing, Oklahoma crude oil stocks", "thousand_barrels", WPSR),
    Series("PET.WCRFPUS2.W", "US crude oil production", "thousand_barrels_per_day", WPSR),
    Series("PET.WCRIMUS2.W", "US crude oil imports", "thousand_barrels_per_day", WPSR),
    Series("PET.WCREXUS2.W", "US crude oil exports", "thousand_barrels_per_day", WPSR),
    Series("PET.WTTNTUS2.W", "US net petroleum imports", "thousand_barrels_per_day", WPSR, "diff"),
    Series("PET.WRPEXUS2.W", "US petroleum product exports", "thousand_barrels_per_day", WPSR),
    Series("PET.WCRRIUS2.W", "US refinery crude oil input", "thousand_barrels_per_day", WPSR),
    Series("PET.WPULEUS3.W", "US refinery utilization", "percent", WPSR, "rate_pp"),
    Series("PET.WGFUPUS2.W", "US gasoline demand", "thousand_barrels_per_day", WPSR),
    Series("PET.WDIUPUS2.W", "US distillate fuel demand", "thousand_barrels_per_day", WPSR),
    Series("PET.WKJUPUS2.W", "US jet fuel demand", "thousand_barrels_per_day", WPSR),
    Series("PET.WRPUPUS2.W", "US total petroleum demand", "thousand_barrels_per_day", WPSR),
    Series("PET.EMD_EPD2D_PTE_NUS_DPG.W", "US retail diesel price", "usd_per_gallon", RETAIL),
    Series("NG.NW2_EPG0_SWO_R48_BCF.W", "US natural gas in storage (lower 48)", "bcf", STORAGE),
    Series("NG.NW2_EPG0_SWO_R31_BCF.W", "East natural gas in storage", "bcf", STORAGE),
    Series("NG.NW2_EPG0_SWO_R32_BCF.W", "Midwest natural gas in storage", "bcf", STORAGE),
    Series("NG.NW2_EPG0_SWO_R33_BCF.W", "South Central natural gas in storage", "bcf", STORAGE),
    Series("NG.NW2_EPG0_SWO_R34_BCF.W", "Mountain natural gas in storage", "bcf", STORAGE),
    Series("NG.NW2_EPG0_SWO_R35_BCF.W", "Pacific natural gas in storage", "bcf", STORAGE),
)
BY_EIA_ID = {s.eia_id: s for s in SERIES}


def available_at(applies: str, release: str) -> str:
    return (date.fromisoformat(applies) + timedelta(days=DELAY_DAYS[release])).isoformat()


def spec_for(series: Series) -> DatasetSpec:
    return DatasetSpec(
        dataset_id=series.dataset_id, kind="observation", knowable="publication_lag",
        licence="US government work (EIA); public domain with attribution",
        unit=series.unit, geography="United States", frequency="weekly", aggregation="last",
        default_transform=series.transform, source_kind="eia",
        provenance={
            "source": "US Energy Information Administration", "series": series.dataset_id,
            "eia_series_id": series.eia_id, "archive": f"{series.archive}.zip", "release": RELEASE[series.release],
            "available_at": f"applies_at+{DELAY_DAYS[series.release]}d",
            "availability_basis": "estimated", "value_basis": "latest_revised",
            "note": "Latest revised values; historical revisions are not captured.",
        },
        quality_policy={"missing": "skip non-numeric values", "revisions": "latest only (bulk archive)"},
    )


def catalog_specs() -> list[DatasetSpec]:
    return [spec_for(s) for s in SERIES]


def _iso(yyyymmdd: str) -> str | None:
    if len(yyyymmdd) != 8 or not yyyymmdd.isdigit():
        return None
    return f"{yyyymmdd[:4]}-{yyyymmdd[4:6]}-{yyyymmdd[6:]}"


def parse_bulk(lines, *, wanted=BY_EIA_ID, start: str = "1900-01-01", end: str | None = None) -> list[tuple]:
    """Bulk JSON lines -> observations for the selected series only."""
    rows = []
    for line in lines:
        if isinstance(line, bytes):
            line = line.decode("utf-8")
        if '"series_id"' not in line:
            continue
        try:
            rec = json.loads(line)
        except ValueError:
            continue
        series = wanted.get(rec.get("series_id"))
        if series is None:
            continue
        for stamp, value in rec.get("data") or []:
            applies = _iso(str(stamp))
            if not applies or applies < start or (end and applies > end):
                continue
            if isinstance(value, bool) or not isinstance(value, (int, float)):
                continue
            avail = available_at(applies, series.release)
            rows.append((series.dataset_id, "", applies, avail, float(value), avail, "{}"))
    return sorted(rows)


def read_archive(data: bytes) -> list[bytes]:
    with zipfile.ZipFile(io.BytesIO(data)) as z, z.open(z.namelist()[0]) as f:
        return f.readlines()


def fetch(archive: str) -> bytes:
    with urlopen(BULK.format(archive=archive), timeout=600) as resp:
        return resp.read()


class EiaAdapter:
    def __init__(self, eia_id: str) -> None:
        self.series = BY_EIA_ID[eia_id]
        self.spec = spec_for(self.series)

    def backfill(self, *, start: str, end: str | None = None) -> IngestBatch:
        lines = read_archive(fetch(self.series.archive))
        return IngestBatch(observations=parse_bulk(lines, wanted={self.series.eia_id: self.series},
                                                   start=start, end=end))

    def incremental(self, *, since: str) -> IngestBatch:
        return self.backfill(start=since)


class EiaBundle:
    """Every selected series from PET.zip and NG.zip (archives may be supplied as bytes)."""

    spec = spec_for(SERIES[0])

    def __init__(self, archives: dict[str, bytes] | None = None) -> None:
        self._archives = archives or {}

    def backfill(self, *, start: str, end: str | None = None) -> IngestBatch:
        rows: list[tuple] = []
        for archive in sorted({s.archive for s in SERIES}):
            data = self._archives.get(archive) or fetch(archive)
            rows.extend(parse_bulk(read_archive(data), start=start, end=end))
        return IngestBatch(observations=rows)

    def incremental(self, *, since: str) -> IngestBatch:
        return self.backfill(start=since)
