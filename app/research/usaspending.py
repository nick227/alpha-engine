"""USAspending.gov: monthly federal award obligations (contracts by agency, grants, loans). Studies never fetch it.

Source: USAspending API `POST /api/v2/search/spending_over_time/` grouped by month (fiscal-year months:
month 1 = October). Coverage starts October 2007 (fiscal 2008). Values are nominal dollars of new obligations,
net of modifications and deobligations recorded so far.

Availability (estimated from reporting rules): civilian contracts reach FPDS within days and grants within 30
days, so a month is treated as available on the first day of the second month after it. The Department of
Defense delays public contract reporting by 90 days, so its contracts are treated as available on the first day
of the fourth month after. Later modifications revise past months, so stored values are the latest figures.
"""
from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import date
from urllib.request import Request, urlopen

from app.research.dataset_adapter import DatasetSpec, IngestBatch

URL = "https://api.usaspending.gov/api/v2/search/spending_over_time/"
FIRST = "2007-10-01"
CONTRACTS = ("A", "B", "C", "D")
GRANTS = ("02", "03", "04", "05")
LOANS = ("07", "08")


@dataclass(frozen=True)
class Spend:
    key: str
    name: str
    award_types: tuple[str, ...]
    agency: str | None = None
    release_months: int = 2

    @property
    def dataset_id(self) -> str:
        return f"usaspending:{self.key}"


SERIES = (
    Spend("contracts_all", "Federal contract obligations", CONTRACTS),
    Spend("contracts_dod", "Defense Department contract obligations", CONTRACTS, "Department of Defense", 4),
    Spend("contracts_hhs", "Health and Human Services contract obligations", CONTRACTS,
          "Department of Health and Human Services"),
    Spend("contracts_doe", "Energy Department contract obligations", CONTRACTS, "Department of Energy"),
    Spend("contracts_nasa", "NASA contract obligations", CONTRACTS, "National Aeronautics and Space Administration"),
    Spend("contracts_dhs", "Homeland Security contract obligations", CONTRACTS, "Department of Homeland Security"),
    Spend("contracts_va", "Veterans Affairs contract obligations", CONTRACTS, "Department of Veterans Affairs"),
    Spend("grants_all", "Federal grant obligations", GRANTS),
    Spend("loans_all", "Federal loan obligations (face value)", LOANS),
)
BY_KEY = {s.key: s for s in SERIES}


def calendar_month(fiscal_year: int, fiscal_month: int) -> tuple[int, int]:
    month = (fiscal_month + 8) % 12 + 1
    return (fiscal_year - 1 if fiscal_month <= 3 else fiscal_year), month


def available_at(year: int, month: int, release_months: int) -> str:
    m = month + release_months
    return date(year + (m - 1) // 12, (m - 1) % 12 + 1, 1).isoformat()


def spec_for(spend: Spend) -> DatasetSpec:
    return DatasetSpec(
        dataset_id=spend.dataset_id, kind="observation", knowable="publication_lag",
        licence="US government work (USAspending.gov); public domain", unit="usd_nominal",
        geography="United States", frequency="monthly", aggregation="published", default_transform="pct_change",
        source_kind="usaspending",
        provenance={
            "source": "USAspending.gov spending over time", "series": spend.dataset_id,
            "award_type_codes": list(spend.award_types), "awarding_agency": spend.agency,
            "available_at": f"first day of month+{spend.release_months}",
            "availability_basis": "estimated", "value_basis": "latest_revised",
            "note": "Obligations by action date; later modifications and deobligations revise past months.",
        },
        quality_policy={"missing": "month skipped", "revisions": "latest figures"},
    )


def catalog_specs() -> list[DatasetSpec]:
    return [spec_for(s) for s in SERIES]


def parse(payload: dict, spend: Spend, *, start: str = FIRST, end: str | None = None) -> list[tuple]:
    rows = []
    for rec in payload.get("results") or []:
        period = rec.get("time_period") or {}
        try:
            year, month = calendar_month(int(period["fiscal_year"]), int(period["month"]))
            value = float(rec.get("aggregated_amount"))
        except (KeyError, TypeError, ValueError):
            continue
        applies = date(year, month, 1).isoformat()
        if applies < start or (end and applies > end):
            continue
        avail = available_at(year, month, spend.release_months)
        rows.append((spend.dataset_id, "", applies, avail, value, avail, "{}"))
    return sorted(rows)


def fetch(spend: Spend, start: str, end: str) -> dict:
    filters: dict = {"time_period": [{"start_date": start, "end_date": end}],
                     "award_type_codes": list(spend.award_types)}
    if spend.agency:
        filters["agencies"] = [{"type": "awarding", "tier": "toptier", "name": spend.agency}]
    body = json.dumps({"group": "month", "filters": filters}).encode()
    req = Request(URL, data=body, method="POST", headers={"Content-Type": "application/json"})
    with urlopen(req, timeout=300) as resp:
        return json.loads(resp.read())


class UsaSpendingBundle:
    """Every series (payloads may be supplied as {key: json dict})."""

    spec = spec_for(SERIES[0])

    def __init__(self, payloads: dict[str, dict] | None = None, *, today: date | None = None) -> None:
        self._payloads = payloads or {}
        self._today = today or date.today()

    def backfill(self, *, start: str, end: str | None = None) -> IngestBatch:
        lo = max(start, FIRST)
        last_full = date(self._today.year, self._today.month, 1).isoformat()   # drop the month in progress
        hi = min(end or last_full, last_full)
        today = self._today.isoformat()
        rows: list[tuple] = []
        for spend in SERIES:
            payload = self._payloads.get(spend.key) or fetch(spend, lo, hi)
            # months whose estimated release is still ahead are incomplete today (DoD's 90-day delay)
            rows.extend(r for r in parse(payload, spend, start=lo) if r[2] < hi and r[3] <= today)
        return IngestBatch(observations=rows)

    def incremental(self, *, since: str) -> IngestBatch:
        return self.backfill(start=since)
