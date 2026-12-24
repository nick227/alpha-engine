"""US Drought Monitor: weekly share of land area in each drought category (D0..D4). Studies never fetch it.

Source: usdmdataservices.unl.edu (National Drought Mitigation Center with USDA and NOAA), cumulative area
percentages (statisticsType=1: D1 includes D2..D4). Maps start 2000-01-04.

Availability: each map is valid as of Tuesday and released on Thursday, so `available_at` = map date + 2 days.
The schedule is published, not recorded per map (estimated). Maps are not revised after release (as published).
"""
from __future__ import annotations

import csv
import io
from datetime import date, timedelta
from urllib.request import Request, urlopen

from app.research.dataset_adapter import DatasetSpec, IngestBatch

US_URL = ("https://usdmdataservices.unl.edu/api/USStatistics/GetDroughtSeverityStatisticsByAreaPercent"
          "?aoi=us&startdate={start}&enddate={end}&statisticsType=1")
STATE_URL = ("https://usdmdataservices.unl.edu/api/StateStatistics/GetDroughtSeverityStatisticsByAreaPercent"
             "?aoi={fips}&startdate={start}&enddate={end}&statisticsType=1")
FIRST_MAP = "2000-01-04"
RELEASE_DAYS = 2
LEVELS = {"D1": "moderate drought or worse", "D2": "severe drought or worse",
          "D3": "extreme drought or worse", "D4": "exceptional drought"}
# region key -> (API area code, plain name, levels loaded). States: FIPS codes of major farm states.
REGIONS = {
    "conus": ("CONUS", "Contiguous US", ("D1", "D2", "D3", "D4")),
    "IA": ("19", "Iowa", ("D2",)), "IL": ("17", "Illinois", ("D2",)), "NE": ("31", "Nebraska", ("D2",)),
    "KS": ("20", "Kansas", ("D2",)), "TX": ("48", "Texas", ("D2",)), "CA": ("06", "California", ("D2",)),
}


def dataset_id(region: str, level: str) -> str:
    return f"usdm:{region}:{level}"


def name(region: str, level: str) -> str:
    return f"{REGIONS[region][1]} area in {LEVELS[level]}"


def available_at(map_date: str) -> str:
    return (date.fromisoformat(map_date) + timedelta(days=RELEASE_DAYS)).isoformat()


def spec_for(region: str, level: str) -> DatasetSpec:
    return DatasetSpec(
        dataset_id=dataset_id(region, level), kind="observation", knowable="publication_lag",
        licence="US Drought Monitor; free use with credit to NDMC, USDA and NOAA",
        unit="percent", geography=REGIONS[region][1], frequency="weekly", aggregation="last",
        default_transform="rate_pp", source_kind="drought_monitor",
        provenance={
            "source": "US Drought Monitor", "series": dataset_id(region, level), "region": region,
            "level": level, "statistic": "cumulative percent of area",
            "available_at": f"map date (Tuesday)+{RELEASE_DAYS}d (Thursday release)",
            "availability_basis": "estimated", "value_basis": "as_published",
        },
        quality_policy={"missing": "skip", "revisions": "maps are not revised"},
    )


def catalog_specs() -> list[DatasetSpec]:
    return [spec_for(region, level) for region, (_, _, levels) in REGIONS.items() for level in levels]


def parse(text: str, region: str, *, start: str = FIRST_MAP, end: str | None = None) -> list[tuple]:
    """CSV rows -> observations for the region's loaded levels. The US endpoint mixes CONUS and Total rows."""
    area, _, levels = REGIONS[region]
    rows = []
    for rec in csv.DictReader(io.StringIO(text.replace("\r", ""))):
        if region == "conus" and (rec.get("AreaOfInterest") or "") != area:
            continue
        stamp = (rec.get("MapDate") or "").strip()
        if len(stamp) != 8 or not stamp.isdigit():
            continue
        applies = f"{stamp[:4]}-{stamp[4:6]}-{stamp[6:]}"
        if applies < start or (end and applies > end):
            continue
        avail = available_at(applies)
        for level in levels:
            try:
                value = float(rec[level])
            except (KeyError, TypeError, ValueError):
                continue
            rows.append((dataset_id(region, level), "", applies, avail, value, avail, "{}"))
    return sorted(rows)


def _us_date(iso: str) -> str:
    d = date.fromisoformat(iso)
    return f"{d.month}/{d.day}/{d.year}"


def fetch(region: str, start: str, end: str) -> str:
    template = US_URL if region == "conus" else STATE_URL
    url = template.format(fips=REGIONS[region][0], start=_us_date(start), end=_us_date(end))
    with urlopen(Request(url, headers={"Accept": "text/csv"}), timeout=180) as resp:
        return resp.read().decode("utf-8")


class DroughtMonitorBundle:
    """Every loaded region and level (CSV text may be supplied per region)."""

    spec = spec_for("conus", "D1")

    def __init__(self, texts: dict[str, str] | None = None) -> None:
        self._texts = texts or {}

    def backfill(self, *, start: str, end: str | None = None) -> IngestBatch:
        lo, hi = max(start, FIRST_MAP), end or date.today().isoformat()
        rows: list[tuple] = []
        for region in REGIONS:
            text = self._texts.get(region)
            if text is None:
                text = fetch(region, lo, hi)
            rows.extend(parse(text, region, start=lo, end=hi))
        return IngestBatch(observations=rows)

    def incremental(self, *, since: str) -> IngestBatch:
        return self.backfill(start=since)
