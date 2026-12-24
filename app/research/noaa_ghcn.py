"""NOAA GHCN-Daily station adapter. Studies never fetch NOAA directly."""
from __future__ import annotations

import csv
import gzip
import io
from datetime import date, timedelta
from urllib.request import urlopen

from app.research.dataset_adapter import DatasetSpec, IngestBatch

BASE = "https://www.ncei.noaa.gov/pub/data/ghcn/daily/by_station/{station}.csv.gz"
LAG_DAYS = 2
STATIONS = {
    "USW00094728": "New York Central Park",
    "USW00023183": "Phoenix Airport",
    "USW00094846": "Chicago O'Hare",
    "USW00023234": "San Francisco Airport",
    "USW00012960": "Houston Bush Airport",
    "USW00024233": "Seattle-Tacoma Airport",
    "USW00014922": "Minneapolis-St Paul Airport",
    "USC00186350": "Des Moines agriculture",
    "USW00013874": "Atlanta Airport",
    "USW00003927": "Dallas-Fort Worth Airport",
    "USW00012839": "Miami Airport",
    "USC00118740": "Champaign, Illinois agriculture",
    "UKM00003772": "London Heathrow",
    "JA000047662": "Tokyo",
    "CHM00054511": "Beijing",
    "IN012070800": "Mumbai Santacruz",
    "BR00E3-0520": "Sao Paulo Airport",
}
# Daily values roll up to weeks or months by element: temperature is averaged, rain and snow are summed.
ELEMENTS = {
    "TMAX": {"unit": "celsius", "scale": 0.1, "transform": "diff", "aggregation": "mean", "label": "max temperature"},
    "PRCP": {"unit": "mm", "scale": 0.1, "transform": "level", "aggregation": "sum", "label": "precipitation"},
    "SNOW": {"unit": "mm", "scale": 1.0, "transform": "level", "aggregation": "sum", "label": "snowfall"},
}
EXTRA_ELEMENTS = {"USW00094728": ("SNOW",), "USW00094846": ("SNOW",), "USW00014922": ("SNOW",)}


def station_elements(station: str) -> tuple[str, ...]:
    return ("TMAX", "PRCP") + EXTRA_ELEMENTS.get(station, ())


def name(station: str, element: str) -> str:
    return f"{STATIONS[station]} {ELEMENTS[element]['label']}"


def dataset_id(station: str, element: str) -> str:
    return f"noaa:{station}:{element}"


def spec_for(station: str, element: str) -> DatasetSpec:
    meta = ELEMENTS[element]
    return DatasetSpec(
        dataset_id=dataset_id(station, element), kind="observation",
        knowable="publication_lag", licence="NOAA GHCN-Daily CC0; some non-US WMO limits",
        unit=meta["unit"], geography=STATIONS.get(station, station), frequency="daily",
        aggregation=meta["aggregation"], default_transform=meta["transform"], source_kind="noaa_ghcn",
        provenance={"source": "NOAA GHCN-Daily", "station": station, "element": element,
                    "series": dataset_id(station, element), "available_at": f"applies_at+{LAG_DAYS}d"},
        quality_policy={"missing": "null", "quality_flag": "reject"},
    )


def catalog_specs() -> list[DatasetSpec]:
    return [spec_for(station, element) for station in STATIONS for element in station_elements(station)]


def parse_station_csv(text: str, station: str, element: str, *, start: str,
                      end: str | None = None) -> list[tuple]:
    scale = ELEMENTS[element]["scale"]
    series = dataset_id(station, element)
    rows = []
    for rec in csv.reader(io.StringIO(text)):
        if len(rec) < 4 or rec[0] != station or rec[2] != element:
            continue
        if rec[5].strip():
            continue
        raw = rec[3].strip()
        if raw in {"", "-9999"}:
            continue
        applies = f"{rec[1][:4]}-{rec[1][4:6]}-{rec[1][6:8]}"
        if applies < start or (end and applies > end):
            continue
        available = (date.fromisoformat(applies) + timedelta(days=LAG_DAYS)).isoformat()
        rows.append((series, "", applies, available, float(raw) * scale, available, "{}"))
    return rows


def fetch_station(station: str) -> str:
    with urlopen(BASE.format(station=station), timeout=60) as resp:
        return gzip.decompress(resp.read()).decode("utf-8")


class NoaaGhcnAdapter:
    def __init__(self, station: str = "USW00094728", element: str = "TMAX") -> None:
        self.station = station
        self.element = element
        self.spec = spec_for(station, element)

    def backfill(self, *, start: str, end: str | None = None) -> IngestBatch:
        text = fetch_station(self.station)
        return IngestBatch(observations=parse_station_csv(
            text, self.station, self.element, start=start, end=end))

    def incremental(self, *, since: str) -> IngestBatch:
        return self.backfill(start=since)


class NoaaGhcnBundle:
    spec = spec_for("USW00094728", "TMAX")

    def backfill(self, *, start: str, end: str | None = None) -> IngestBatch:
        rows: list[tuple] = []
        cache: dict[str, str] = {}
        for station in STATIONS:
            cache[station] = fetch_station(station)
            for element in station_elements(station):
                rows.extend(parse_station_csv(cache[station], station, element, start=start, end=end))
        return IngestBatch(observations=rows)

    def incremental(self, *, since: str) -> IngestBatch:
        return self.backfill(start=since)


def specs_by_id() -> dict[str, DatasetSpec]:
    return {spec.dataset_id: spec for spec in catalog_specs()}
