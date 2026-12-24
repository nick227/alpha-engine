"""BTS T-100 Segment (all carriers): US monthly air traffic totals. Studies never fetch BTS directly.

Source: BTS TranStats "T-100 Segment (All Carriers)" table, downloaded one year at a time by replaying
the TranStats download form (DL_SelectFields.aspx) with fields YEAR, MONTH, DEPARTURES_PERFORMED,
SEATS, PASSENGERS, FREIGHT, MAIL. Each zip holds T_T100_SEGMENT_ALL_CARRIER.csv (one row per carrier
segment); this module sums every row per month. Totals include foreign carriers' segments to and from
the US.

Availability: BTS releases a month's T-100 data about three months later, so a month's totals are
treated as available on the first day of the fourth month after it (January -> May 1). Values are the
latest revised figures; historical revisions are not captured.
"""
from __future__ import annotations

import csv
import io
import re
import zipfile
from collections import defaultdict
from datetime import date
from http.cookiejar import CookieJar
from urllib.parse import urlencode
from urllib.request import HTTPCookieProcessor, Request, build_opener

from app.research.dataset_adapter import DatasetSpec, IngestBatch

FORM_URL = "https://www.transtats.bts.gov/DL_SelectFields.aspx?gnoyr_VQ=FMG&QO_fu146_anzr=Nv4%20Pn44vr45"
FIELDS = ("YEAR", "MONTH", "DEPARTURES_PERFORMED", "SEATS", "PASSENGERS", "FREIGHT", "MAIL")
FIRST_YEAR = 1990
RELEASE_MONTHS = 4
# dataset suffix -> (CSV column, plain name, unit)
MEASURES = {
    "passengers": ("PASSENGERS", "US air passengers", "passengers"),
    "seats": ("SEATS", "US airline seats offered", "seats"),
    "departures": ("DEPARTURES_PERFORMED", "US airline flights", "departures"),
    "freight": ("FREIGHT", "US air freight", "pounds"),
}


def dataset_id(measure: str) -> str:
    return f"bts:t100:{measure}"


def available_at(year: int, month: int) -> str:
    m = month + RELEASE_MONTHS
    return date(year + (m - 1) // 12, (m - 1) % 12 + 1, 1).isoformat()


def spec_for(measure: str) -> DatasetSpec:
    _, name, unit = MEASURES[measure]
    return DatasetSpec(
        dataset_id=dataset_id(measure), kind="observation", knowable="publication_lag",
        licence="US government work (BTS); public domain with attribution",
        unit=unit, geography="United States", frequency="monthly", aggregation="published",
        default_transform="pct_change", source_kind="bts_t100",
        provenance={
            "source": "BTS TranStats T-100 Segment (All Carriers)", "series": dataset_id(measure),
            "column": MEASURES[measure][0], "aggregation": "sum of all carrier segments per month",
            "available_at": f"first day of month+{RELEASE_MONTHS}",
            "availability_basis": "estimated", "value_basis": "latest_revised",
            "note": "Latest revised values; historical revisions are not captured. Includes foreign carriers.",
        },
        quality_policy={"missing": "month omitted when no rows", "revisions": "latest only"},
    )


def catalog_specs() -> list[DatasetSpec]:
    return [spec_for(m) for m in MEASURES]


def monthly_totals(csv_text: str) -> dict[tuple[int, int], dict[str, float]]:
    totals: dict[tuple[int, int], dict[str, float]] = defaultdict(lambda: defaultdict(float))
    for rec in csv.DictReader(io.StringIO(csv_text)):
        try:
            key = (int(float(rec["YEAR"])), int(float(rec["MONTH"])))
        except (KeyError, TypeError, ValueError):
            continue
        for measure, (column, _, _) in MEASURES.items():
            raw = (rec.get(column) or "").strip()
            if raw:
                totals[key][measure] += float(raw)
    return totals


def parse_zip(data: bytes, *, start: str = "1900-01-01", end: str | None = None) -> list[tuple]:
    with zipfile.ZipFile(io.BytesIO(data)) as z:
        name = next(n for n in z.namelist() if n.upper().startswith("T_T100"))
        text = z.read(name).decode("utf-8-sig")
    rows = []
    for (year, month), values in sorted(monthly_totals(text).items()):
        applies = date(year, month, 1).isoformat()
        if applies < start or (end and applies > end):
            continue
        avail = available_at(year, month)
        for measure in MEASURES:
            if measure in values:
                rows.append((dataset_id(measure), "", applies, avail, values[measure], avail, "{}"))
    return rows


def _hidden(html: str, name: str) -> str:
    m = re.search(r'name="%s"[^>]*value="([^"]*)"' % re.escape(name), html) or re.search(
        r'value="([^"]*)"[^>]*name="%s"' % re.escape(name), html)
    if not m:
        raise RuntimeError(f"TranStats form changed: {name} missing")
    return m.group(1)


def fetch_year(year: int) -> bytes:
    """Replay the TranStats download form for one year; returns the zip bytes."""
    opener = build_opener(HTTPCookieProcessor(CookieJar()))
    with opener.open(FORM_URL, timeout=120) as resp:
        html = resp.read().decode("utf-8", "replace")
    form = {name: _hidden(html, name) for name in ("__VIEWSTATE", "__VIEWSTATEGENERATOR", "__EVENTVALIDATION")}
    form.update({"cboGeography": "All", "cboYear": str(year), "cboPeriod": "All",
                 "chkDownloadZip": "on", "btnDownload": "Download"})
    form.update({field: "on" for field in FIELDS})
    req = Request(FORM_URL, data=urlencode(form).encode(), method="POST",
                  headers={"Content-Type": "application/x-www-form-urlencoded", "Referer": FORM_URL})
    with opener.open(req, timeout=600) as resp:
        data = resp.read()
    if not data.startswith(b"PK"):
        raise RuntimeError(f"TranStats returned no zip for {year}")
    return data


class BtsT100Bundle:
    """All four measures for every year in range (zips may be supplied as {year: bytes})."""

    spec = spec_for("passengers")

    def __init__(self, zips: dict[int, bytes] | None = None) -> None:
        self._zips = zips or {}

    def backfill(self, *, start: str, end: str | None = None) -> IngestBatch:
        first = max(int(start[:4]), FIRST_YEAR)
        last = int(end[:4]) if end else date.today().year
        rows: list[tuple] = []
        for year in range(first, last + 1):
            data = self._zips.get(year) or fetch_year(year)
            rows.extend(parse_zip(data, start=start, end=end))
        return IngestBatch(observations=rows)

    def incremental(self, *, since: str) -> IngestBatch:
        return self.backfill(start=since)
