"""USGS earthquake catalog: daily counts by magnitude class and region. Studies never fetch USGS directly.

Source: USGS ComCat FDSN event service (https://earthquake.usgs.gov/fdsnws/event/1/query), eventtype
earthquake, one CSV query per region and year. Days with no earthquakes are stored as 0.

Availability (estimated): since 2000 USGS posts events within minutes to hours, so a day's count is treated as
known the next day. Earlier events reached the public in the Preliminary Determination of Epicenters bulletins
weeks later, so event dates before 2000 are treated as known 45 days later. Magnitudes and locations are
revised after review, so stored values are the latest revised catalog (`updated` timestamps can be years later).
Oklahoma counts include the wastewater-injection earthquakes that rose sharply after 2009.
"""
from __future__ import annotations

import csv
import io
from dataclasses import dataclass
from datetime import date, timedelta
from urllib.parse import urlencode
from urllib.request import urlopen

from app.research.dataset_adapter import DatasetSpec, IngestBatch

QUERY = "https://earthquake.usgs.gov/fdsnws/event/1/query?"
FIRST_DATE = "1973-01-01"
REALTIME_FROM = "2000-01-01"
BULLETIN_DAYS = 45


@dataclass(frozen=True)
class Region:
    key: str
    name: str
    min_mag: float
    box: tuple[float, float, float, float] | None = None   # min lat, max lat, min lon, max lon

    @property
    def dataset_id(self) -> str:
        return f"usgs:quakes:{self.key}"


REGIONS = (
    Region("global_m5", "Earthquakes of magnitude 5 or more worldwide", 5.0),
    Region("global_m6", "Earthquakes of magnitude 6 or more worldwide", 6.0),
    Region("global_m7", "Earthquakes of magnitude 7 or more worldwide", 7.0),
    Region("oklahoma_m3", "Oklahoma-area earthquakes of magnitude 3 or more", 3.0, (33.6, 37.0, -103.0, -94.4)),
    Region("california_m4", "California-area earthquakes of magnitude 4 or more", 4.0, (32.5, 42.0, -124.5, -114.1)),
)
BY_KEY = {r.key: r for r in REGIONS}


def available_at(applies: str) -> str:
    days = 1 if applies >= REALTIME_FROM else BULLETIN_DAYS
    return (date.fromisoformat(applies) + timedelta(days=days)).isoformat()


def spec_for(region: Region) -> DatasetSpec:
    return DatasetSpec(
        dataset_id=region.dataset_id, kind="observation", knowable="publication_lag",
        licence="US government work (USGS); public domain", unit="earthquakes per day",
        geography="Global" if region.box is None else region.name.split("-area")[0],
        frequency="daily", aggregation="sum", default_transform="count_change", source_kind="usgs_quakes",
        provenance={
            "source": "USGS ComCat earthquake catalog", "series": region.dataset_id,
            "min_magnitude": region.min_mag, "box": list(region.box) if region.box else None,
            "available_at": f"applies_at+1d from {REALTIME_FROM}; +{BULLETIN_DAYS}d before (PDE bulletins)",
            "availability_basis": "estimated", "value_basis": "latest_revised",
            "note": "Magnitudes and locations are revised after review; catalog completeness improves over time.",
        },
        quality_policy={"missing": "days without events are 0", "revisions": "latest catalog only"},
    )


def catalog_specs() -> list[DatasetSpec]:
    return [spec_for(r) for r in REGIONS]


def daily_counts(csv_text: str, region: Region, *, start: str, end: str) -> list[tuple]:
    """Event CSV -> one row per day in [start, end], zero-filled."""
    counts: dict[str, int] = {}
    for rec in csv.DictReader(io.StringIO(csv_text)):
        try:
            mag = float(rec.get("mag") or "nan")
        except ValueError:
            continue
        day = (rec.get("time") or "")[:10]
        if not (mag >= region.min_mag) or not (start <= day <= end):
            continue
        counts[day] = counts.get(day, 0) + 1
    rows = []
    d, last = date.fromisoformat(start), date.fromisoformat(end)
    while d <= last:
        day = d.isoformat()
        avail = available_at(day)
        rows.append((region.dataset_id, "", day, avail, float(counts.get(day, 0)), avail, "{}"))
        d += timedelta(days=1)
    return rows


def fetch(region: Region, start: str, end: str) -> str:
    params = {"format": "csv", "eventtype": "earthquake", "orderby": "time-asc",
              "starttime": start, "endtime": (date.fromisoformat(end) + timedelta(days=1)).isoformat(),
              "minmagnitude": region.min_mag}
    if region.box:
        params.update(dict(zip(("minlatitude", "maxlatitude", "minlongitude", "maxlongitude"), region.box)))
    with urlopen(QUERY + urlencode(params), timeout=300) as resp:
        return resp.read().decode("utf-8")


class UsgsQuakesBundle:
    """Every region; one query per (query region, year). Global M6/M7 reuse the global M5 events.

    `texts` may supply {(query_key, year): csv_text} for tests or saved raw downloads."""

    spec = spec_for(REGIONS[0])

    def __init__(self, texts: dict[tuple[str, int], str] | None = None) -> None:
        self._texts = texts or {}

    def _events(self, key: str, year: int, start: str, end: str) -> str:
        if (key, year) in self._texts:
            return self._texts[(key, year)]
        return fetch(BY_KEY[key], start, end)

    def backfill(self, *, start: str, end: str | None = None) -> IngestBatch:
        lo = max(start, FIRST_DATE)
        hi = min(end or date.today().isoformat(), (date.today() - timedelta(days=1)).isoformat())
        rows: list[tuple] = []
        for year in range(int(lo[:4]), int(hi[:4]) + 1):
            y_lo, y_hi = max(lo, f"{year}-01-01"), min(hi, f"{year}-12-31")
            global_text = self._events("global_m5", year, y_lo, y_hi)
            for region in REGIONS:
                text = global_text if region.box is None else self._events(region.key, year, y_lo, y_hi)
                rows.extend(daily_counts(text, region, start=y_lo, end=y_hi))
        return IngestBatch(observations=rows)

    def incremental(self, *, since: str) -> IngestBatch:
        return self.backfill(start=since)
