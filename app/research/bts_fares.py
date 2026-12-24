"""BTS average domestic airline itinerary fares, quarterly from 1993 (built from the DB1B 10% ticket sample).

Source: BTS TranStats "Average Domestic Airline Itinerary Fares" (https://www.transtats.bts.gov/AverageFare/).
Its "Download Data" button returns one spreadsheet per quarter: fares by origin airport plus a national
average. Fares are nominal dollars (the inflation-adjusted column is rebased every release and is not kept).

Availability (estimated): BTS publishes a quarter's fares about four months after it ends, so a quarter is
treated as available on the first day of the sixth month after the quarter's last month (Q1 -> September 1,
Q2 -> December 1, Q3 -> March 1, Q4 -> June 1). Stored values are the latest published figures.
"""
from __future__ import annotations

import html
import re
from datetime import date
from http.cookiejar import CookieJar
from urllib.parse import urlencode
from urllib.request import HTTPCookieProcessor, Request, build_opener

from app.research.dataset_adapter import DatasetSpec, IngestBatch

URL = "https://www.transtats.bts.gov/AverageFare/"
FIRST_YEAR = 1993
RELEASE_MONTHS = 6
NATIONAL = "national"
# origin airports: the largest hubs, one per major region
AIRPORTS = {"ATL": "Atlanta", "ORD": "Chicago O'Hare", "DFW": "Dallas-Fort Worth", "DEN": "Denver",
            "LAX": "Los Angeles", "JFK": "New York JFK"}


def dataset_id(key: str) -> str:
    return f"bts:fare:{key}"


def name(key: str) -> str:
    return "US average domestic airfare" if key == NATIONAL else f"Average domestic airfare from {AIRPORTS[key]}"


def quarter_start(year: int, quarter: int) -> str:
    return date(year, 3 * quarter - 2, 1).isoformat()


def available_at(year: int, quarter: int) -> str:
    m = 3 * quarter + RELEASE_MONTHS
    return date(year + (m - 1) // 12, (m - 1) % 12 + 1, 1).isoformat()


def spec_for(key: str) -> DatasetSpec:
    return DatasetSpec(
        dataset_id=dataset_id(key), kind="observation", knowable="publication_lag",
        licence="US government work (BTS); public domain with attribution", unit="usd_nominal",
        geography="United States" if key == NATIONAL else AIRPORTS[key], frequency="quarterly",
        aggregation="published", default_transform="pct_change", source_kind="bts_fares",
        provenance={
            "source": "BTS Average Domestic Airline Itinerary Fares (DB1B 10% sample)", "series": dataset_id(key),
            "airport": None if key == NATIONAL else key,
            "available_at": f"first day of quarter's last month+{RELEASE_MONTHS}",
            "availability_basis": "estimated", "value_basis": "latest_revised",
            "note": "Nominal dollars; itinerary fares (round trip or one way) by origin airport.",
        },
        quality_policy={"missing": "quarter skipped", "revisions": "latest published"},
    )


def catalog_specs() -> list[DatasetSpec]:
    return [spec_for(NATIONAL)] + [spec_for(code) for code in AIRPORTS]


def parse(sheet: str, year: int, quarter: int) -> list[tuple]:
    """One quarter's XML spreadsheet (regex-parsed: its footnotes are not well-formed XML) -> observations."""
    applies, avail = quarter_start(year, quarter), available_at(year, quarter)
    rows = []
    for row in re.findall(r"<Row.*?</Row>", sheet, re.S):
        cells = [html.unescape(c).strip() for c in re.findall(r"<Data[^>]*>(.*?)</Data>", row, re.S)]
        if len(cells) >= 2 and cells[0] == "National Average":
            key, raw = NATIONAL, cells[1]
        elif len(cells) >= 6 and cells[1] in AIRPORTS:
            key, raw = cells[1], cells[5]
        else:
            continue
        try:
            value = round(float(raw), 2)
        except ValueError:
            continue
        rows.append((dataset_id(key), "", applies, avail, value, avail, "{}"))
    return rows


def fetch_quarter(year: int, quarter: int) -> str:
    opener = build_opener(HTTPCookieProcessor(CookieJar()))
    with opener.open(URL, timeout=120) as resp:
        page = resp.read().decode("utf-8", "replace")
    form = {}
    for field in ("__VIEWSTATE", "__VIEWSTATEGENERATOR", "__EVENTVALIDATION", "__VIEWSTATEENCRYPTED"):
        m = re.search(r'name="%s"[^>]*value="([^"]*)"' % field, page)
        form[field] = m.group(1) if m else ""
    form.update({"dlstQuarter": str(quarter), "dlstYear": str(year), "Button1": "Download Data"})
    with opener.open(Request(URL, data=urlencode(form).encode(), method="POST"), timeout=300) as resp:
        data = resp.read().decode("utf-8-sig", "replace")
    if "<Workbook" not in data:
        raise RuntimeError(f"TranStats returned no fare sheet for {year} Q{quarter}")
    if f"for Q{quarter} {year}" not in data:
        raise RuntimeError(f"TranStats fare sheet is not for Q{quarter} {year}")
    return data


class BtsFaresBundle:
    """National and hub fares for every quarter (sheets may be supplied as {(year, quarter): text})."""

    spec = spec_for(NATIONAL)

    def __init__(self, sheets: dict[tuple[int, int], str] | None = None) -> None:
        self._sheets = sheets or {}

    def backfill(self, *, start: str, end: str | None = None) -> IngestBatch:
        hi = end or date.today().isoformat()
        rows: list[tuple] = []
        for year in range(max(int(start[:4]), FIRST_YEAR), int(hi[:4]) + 1):
            for quarter in range(1, 5):
                q_start = quarter_start(year, quarter)
                if q_start < start[:7] + "-01" or available_at(year, quarter) > hi and not self._sheets:
                    continue
                sheet = self._sheets.get((year, quarter))
                if sheet is None and self._sheets:
                    continue
                rows.extend(parse(sheet if sheet is not None else fetch_quarter(year, quarter), year, quarter))
        return IngestBatch(observations=rows)

    def incremental(self, *, since: str) -> IngestBatch:
        return self.backfill(start=since)
