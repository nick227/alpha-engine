"""NOAA Storm Events: US monthly counts of classified severe-weather events, deaths and property damage.

Source: NCEI Storm Events Database, `StormEvents_details-ftp_v1.0_dYYYY_cYYYYMMDD.csv.gz` (one file per event
year; the `c` date is that file version's creation date; the latest version per year is used).

Event-type coverage changed over time, so each class starts when NOAA began recording it:
- 1950-1954 tornadoes only; 1955-1995 tornado, thunderstorm wind and hail; from 1996 all 48 types.
Report counts also grow with spotter networks and radar, so long-run trends partly reflect reporting.

Availability (estimated): NCEI publishes a month's events roughly 75-120 days after it ends, so a month is
treated as available on the first day of the fifth month after it (January -> June 1). Files are re-issued
as events are corrected, so stored values are the latest version (latest revised).
"""
from __future__ import annotations

import csv
import gzip
import io
import re
from dataclasses import dataclass
from datetime import date
from urllib.request import urlopen

from app.research.dataset_adapter import DatasetSpec, IngestBatch

BASE = "https://www.ncei.noaa.gov/pub/data/swdi/stormevents/csvfiles/"
FILE = re.compile(r"StormEvents_details-ftp_v1\.0_d(\d{4})_c(\d{8})\.csv\.gz")
RELEASE_MONTHS = 5
ALL_TYPES_FROM = 1996


@dataclass(frozen=True)
class StormClass:
    key: str
    name: str
    unit: str
    from_year: int
    types: frozenset[str] = frozenset()
    measure: str = "count"          # count | deaths | damage | strong_tornado

    @property
    def dataset_id(self) -> str:
        return f"storms:{self.key}"


CLASSES = (
    StormClass("tornado", "US tornadoes", "events", 1950, frozenset({"Tornado"})),
    StormClass("strong_tornado", "US strong tornadoes (F2/EF2 or stronger)", "events", 1950,
               frozenset({"Tornado"}), "strong_tornado"),
    StormClass("hail", "US hail reports", "events", 1955, frozenset({"Hail"})),
    StormClass("thunderstorm_wind", "US damaging thunderstorm winds", "events", 1955,
               frozenset({"Thunderstorm Wind"})),
    StormClass("flash_flood", "US flash floods", "events", ALL_TYPES_FROM, frozenset({"Flash Flood"})),
    StormClass("flood", "US river and areal floods", "events", ALL_TYPES_FROM,
               frozenset({"Flood", "Coastal Flood", "Lakeshore Flood"})),
    StormClass("winter_storm", "US winter storms, blizzards and ice storms", "events", ALL_TYPES_FROM,
               frozenset({"Winter Storm", "Blizzard", "Ice Storm", "Heavy Snow"})),
    StormClass("heat", "US heat and excessive heat events", "events", ALL_TYPES_FROM,
               frozenset({"Heat", "Excessive Heat"})),
    StormClass("extreme_cold", "US extreme cold and frost events", "events", ALL_TYPES_FROM,
               frozenset({"Cold/Wind Chill", "Extreme Cold/Wind Chill", "Frost/Freeze"})),
    StormClass("drought", "US drought reports", "events", ALL_TYPES_FROM, frozenset({"Drought"})),
    StormClass("wildfire", "US wildfires", "events", ALL_TYPES_FROM, frozenset({"Wildfire"})),
    StormClass("tropical", "US hurricane and tropical storm impacts", "events", ALL_TYPES_FROM,
               frozenset({"Hurricane", "Hurricane (Typhoon)", "Tropical Storm", "Tropical Depression",
                          "Storm Surge/Tide"})),
    StormClass("deaths", "US deaths directly caused by storms", "deaths", ALL_TYPES_FROM, measure="deaths"),
    StormClass("property_damage", "US storm property damage", "usd_nominal", ALL_TYPES_FROM, measure="damage"),
)
BY_KEY = {c.key: c for c in CLASSES}
SCALE = {"": 1.0, "K": 1e3, "M": 1e6, "B": 1e9}


def available_at(year: int, month: int) -> str:
    m = month + RELEASE_MONTHS
    return date(year + (m - 1) // 12, (m - 1) % 12 + 1, 1).isoformat()


def damage_usd(text: str) -> float:
    """'10.00K' -> 10000.0; blank or malformed -> 0."""
    raw = (text or "").strip().upper()
    if not raw:
        return 0.0
    unit = raw[-1] if raw[-1] in SCALE else ""
    try:
        return float(raw[:-1] if unit else raw or 0) * SCALE[unit]
    except ValueError:
        return 0.0


def _strong(rec: dict) -> bool:
    scale = (rec.get("TOR_F_SCALE") or "").strip().upper()
    digits = scale.lstrip("EF")
    return digits.isdigit() and int(digits) >= 2


def spec_for(cls: StormClass) -> DatasetSpec:
    return DatasetSpec(
        dataset_id=cls.dataset_id, kind="observation", knowable="publication_lag",
        licence="US government work (NOAA NCEI); public domain", unit=cls.unit, geography="United States",
        frequency="monthly", aggregation="published", default_transform="count_change" if cls.unit != "usd_nominal"
        else "pct_change", source_kind="noaa_storms",
        provenance={
            "source": "NOAA NCEI Storm Events Database", "series": cls.dataset_id, "class": cls.key,
            "event_types": sorted(cls.types), "measure": cls.measure, "coverage_from": cls.from_year,
            "available_at": f"first day of month+{RELEASE_MONTHS}",
            "availability_basis": "estimated", "value_basis": "latest_revised",
            "note": "Recorded event types expanded in 1955 and 1996; report counts also grow with observing networks.",
        },
        quality_policy={"missing": "months in coverage with no events are 0",
                        "revisions": "latest file version per year"},
    )


def catalog_specs() -> list[DatasetSpec]:
    return [spec_for(c) for c in CLASSES]


def monthly(csv_text: str, year: int, *, last_month: int = 12) -> list[tuple]:
    """One details file -> zero-filled monthly rows for every class in coverage that year."""
    totals = {c.key: [0.0] * 13 for c in CLASSES if year >= c.from_year}
    for rec in csv.DictReader(io.StringIO(csv_text)):
        ym = (rec.get("BEGIN_YEARMONTH") or "").strip()
        if len(ym) != 6 or not ym.isdigit() or int(ym[:4]) != year:
            continue
        month = int(ym[4:])
        etype = (rec.get("EVENT_TYPE") or "").strip()
        for cls in CLASSES:
            if cls.key not in totals:
                continue
            if cls.measure == "deaths":
                totals[cls.key][month] += float(rec.get("DEATHS_DIRECT") or 0)
            elif cls.measure == "damage":
                totals[cls.key][month] += damage_usd(rec.get("DAMAGE_PROPERTY") or "")
            elif etype in cls.types and (cls.measure != "strong_tornado" or _strong(rec)):
                totals[cls.key][month] += 1
    rows = []
    for key, values in totals.items():
        for month in range(1, last_month + 1):
            avail = available_at(year, month)
            rows.append((BY_KEY[key].dataset_id, "", date(year, month, 1).isoformat(), avail, values[month],
                         avail, "{}"))
    return rows


def latest_files(index_html: str) -> dict[int, str]:
    out: dict[int, tuple[str, str]] = {}
    for m in FILE.finditer(index_html):
        year, created = int(m.group(1)), m.group(2)
        if year not in out or created > out[year][1]:
            out[year] = (m.group(0), created)
    return {year: name for year, (name, _) in out.items()}


def read_gz(data: bytes) -> str:
    return gzip.decompress(data).decode("utf-8", "replace")


def fetch(name: str = "") -> bytes:
    with urlopen(BASE + name, timeout=600) as resp:
        return resp.read()


class NoaaStormsBundle:
    """Every class for every year (gzipped files may be supplied as {year: bytes})."""

    spec = spec_for(CLASSES[0])

    def __init__(self, files: dict[int, bytes] | None = None, *, today: date | None = None) -> None:
        self._files = files or {}
        self._today = today or date.today()

    def backfill(self, *, start: str, end: str | None = None) -> IngestBatch:
        hi = date.fromisoformat(end) if end else self._today
        names = {} if self._files else latest_files(fetch().decode("utf-8", "replace"))
        rows: list[tuple] = []
        for year in range(max(int(start[:4]), 1950), hi.year + 1):
            data = self._files.get(year) or (fetch(names[year]) if year in names else None)
            if data is None:
                continue
            text = read_gz(data)
            last = 12
            if year == hi.year:
                months = [int(r[4:6]) for r in re.findall(r"\n\"?(\d{6})", text) if r[:4] == str(year)]
                last = max(months) if months else 0   # current year: through the latest month with events
            rows.extend(r for r in monthly(text, year, last_month=last) if r[2] >= start[:7] + "-01"
                        and (end is None or r[2] <= end))
        return IngestBatch(observations=rows)

    def incremental(self, *, since: str) -> IngestBatch:
        return self.backfill(start=since)
