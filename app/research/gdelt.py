"""GDELT daily event counts (global and by country). Studies never fetch GDELT directly.

Source: GDELT 1.0 normalization files, the total number of coded events per event date
(https://data.gdeltproject.org/normfiles/daily.csv and daily_country.csv; country codes are FIPS 10-4).

Availability (both clocks are stored; studies join on `available_at`):
- GDELT published its 1979–2013 backfile and began daily updates on 2013-04-01, so counts for event
  dates before then were not knowable until 2013-04-01.
- From 2013-04-01 an event date's count is knowable the next day.
- Six rows dated 1920-01-01..06 are date-parsing artifacts and are dropped (coverage starts 1979-01-01).
Counts for past dates can still grow as late reports arrive; the file is taken as downloaded (no vintages).
"""
from __future__ import annotations

import csv
import io
from datetime import date, timedelta
from urllib.request import urlopen

from app.research.dataset_adapter import DatasetSpec, IngestBatch

BASE = "https://data.gdeltproject.org/normfiles/{name}"
FIRST_DATE = "1979-01-01"
DAILY_UPDATES_FROM = "2013-04-01"
GLOBAL = "global"
# FIPS 10-4 codes: major economies, energy and conflict regions, every inhabited continent.
COUNTRIES = {
    "US": "United States", "UK": "United Kingdom", "CH": "China", "IN": "India", "JA": "Japan",
    "GM": "Germany", "FR": "France", "IT": "Italy", "CA": "Canada", "MX": "Mexico", "BR": "Brazil",
    "AS": "Australia", "KS": "South Korea", "TW": "Taiwan", "RS": "Russia", "UP": "Ukraine",
    "IS": "Israel", "IR": "Iran", "SA": "Saudi Arabia", "TU": "Turkey", "EG": "Egypt",
    "PK": "Pakistan", "AF": "Afghanistan", "NI": "Nigeria", "SF": "South Africa",
}


def dataset_id(region: str) -> str:
    return f"gdelt:events:{region}"


def available_at(applies: str) -> str:
    if applies < DAILY_UPDATES_FROM:
        return DAILY_UPDATES_FROM
    return (date.fromisoformat(applies) + timedelta(days=1)).isoformat()


def spec_for(region: str) -> DatasetSpec:
    geography = "Global" if region == GLOBAL else COUNTRIES[region]
    return DatasetSpec(
        dataset_id=dataset_id(region), kind="observation", knowable="publication_lag",
        licence="GDELT open data; free use with attribution to the GDELT Project",
        unit="events per day", geography=geography, frequency="daily", aggregation="mean",
        default_transform="pct_change", source_kind="gdelt",
        provenance={
            "source": "GDELT 1.0 daily event counts", "series": dataset_id(region),
            "file": "daily.csv" if region == GLOBAL else "daily_country.csv",
            "country_fips": None if region == GLOBAL else region,
            "available_at": f"{DAILY_UPDATES_FROM} for event dates before it (backfile); applies_at+1d after",
            "availability_basis": "estimated", "value_basis": "latest_revised",
            "note": "Counts of all coded events; total volume grows with news coverage over time.",
        },
        quality_policy={"missing": "null", "dropped": "event dates before 1979-01-01 (artifacts)",
                        "revisions": "not versioned; late reports can raise past counts"},
    )


def catalog_specs() -> list[DatasetSpec]:
    return [spec_for(GLOBAL)] + [spec_for(code) for code in COUNTRIES]


def _iso(yyyymmdd: str) -> str | None:
    if len(yyyymmdd) != 8 or not yyyymmdd.isdigit():
        return None
    return f"{yyyymmdd[:4]}-{yyyymmdd[4:6]}-{yyyymmdd[6:]}"


def _row(series: str, applies: str, count: str) -> tuple:
    avail = available_at(applies)
    return (series, "", applies, avail, float(int(count)), avail, "{}")


def parse_daily(text: str, *, start: str = FIRST_DATE, end: str | None = None) -> list[tuple]:
    """daily.csv: `YYYYMMDD,count` (no header) -> global observations."""
    rows = []
    lo = max(start, FIRST_DATE)
    for rec in csv.reader(io.StringIO(text)):
        if len(rec) < 2:
            continue
        applies = _iso(rec[0].strip())
        if not applies or applies < lo or (end and applies > end) or not rec[1].strip().isdigit():
            continue
        rows.append(_row(dataset_id(GLOBAL), applies, rec[1].strip()))
    return rows


def parse_daily_country(text: str, *, countries=COUNTRIES, start: str = FIRST_DATE,
                        end: str | None = None) -> list[tuple]:
    """daily_country.csv: `YYYYMMDD,FIPS,count` (no header) -> one series per selected country."""
    rows = []
    lo = max(start, FIRST_DATE)
    for rec in csv.reader(io.StringIO(text)):
        if len(rec) < 3:
            continue
        code = rec[1].strip()
        if code not in countries:
            continue
        applies = _iso(rec[0].strip())
        if not applies or applies < lo or (end and applies > end) or not rec[2].strip().isdigit():
            continue
        rows.append(_row(dataset_id(code), applies, rec[2].strip()))
    return rows


def fetch(name: str) -> str:
    with urlopen(BASE.format(name=name), timeout=120) as resp:
        return resp.read().decode("utf-8")


class GdeltAdapter:
    def __init__(self, region: str = GLOBAL) -> None:
        self.region = region
        self.spec = spec_for(region)

    def backfill(self, *, start: str, end: str | None = None) -> IngestBatch:
        if self.region == GLOBAL:
            return IngestBatch(observations=parse_daily(fetch("daily.csv"), start=start, end=end))
        return IngestBatch(observations=parse_daily_country(
            fetch("daily_country.csv"), countries={self.region: COUNTRIES[self.region]}, start=start, end=end))

    def incremental(self, *, since: str) -> IngestBatch:
        return self.backfill(start=since)


class GdeltBundle:
    """Global plus every selected country from the two files."""

    spec = spec_for(GLOBAL)

    def __init__(self, *, daily_text: str | None = None, country_text: str | None = None) -> None:
        self._daily = daily_text
        self._country = country_text

    def backfill(self, *, start: str, end: str | None = None) -> IngestBatch:
        daily = self._daily if self._daily is not None else fetch("daily.csv")
        country = self._country if self._country is not None else fetch("daily_country.csv")
        return IngestBatch(observations=parse_daily(daily, start=start, end=end)
                           + parse_daily_country(country, start=start, end=end))

    def incremental(self, *, since: str) -> IngestBatch:
        return self.backfill(start=since)


def specs_by_id() -> dict[str, DatasetSpec]:
    return {spec.dataset_id: spec for spec in catalog_specs()}
