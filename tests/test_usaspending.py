"""USAspending: fiscal-to-calendar months, agency release delays, incomplete months and registration."""
from __future__ import annotations

from datetime import date
from pathlib import Path

from app.research import warehouse as WH
from app.research.dataset_names import display_name
from app.research.research_adapters import adapters, seed_catalog
from app.research.series_panel import native_panel
from app.research.usaspending import BY_KEY, UsaSpendingBundle, available_at, calendar_month, catalog_specs, parse


def _payload(*months: tuple[int, int, float]) -> dict:
    return {"results": [{"aggregated_amount": v, "time_period": {"fiscal_year": str(fy), "month": str(m)}}
                        for fy, m, v in months]}


def test_fiscal_months_map_to_calendar() -> None:
    assert calendar_month(2008, 1) == (2007, 10)
    assert calendar_month(2008, 3) == (2007, 12)
    assert calendar_month(2008, 4) == (2008, 1)
    assert calendar_month(2008, 12) == (2008, 9)


def test_release_delays() -> None:
    assert available_at(2025, 9, 2) == "2025-11-01"
    assert available_at(2025, 11, 4) == "2026-03-01"
    rows = parse(_payload((2026, 1, 5e9)), BY_KEY["contracts_dod"])
    assert rows == [("usaspending:contracts_dod", "", "2025-10-01", "2026-02-01", 5e9, "2026-02-01", "{}")]


def test_bundle_drops_unreleased_and_in_progress_months(tmp_path: Path) -> None:
    payload = _payload((2026, 1, 1.0), (2026, 2, 2.0), (2026, 3, 3.0))   # Oct, Nov, Dec 2025
    payloads = {s.key: payload for s in catalog_specs_keys()}
    batch = UsaSpendingBundle(payloads, today=date(2025, 12, 15)).backfill(start="2007-10-01")
    by = {}
    for r in batch.observations:
        by.setdefault(r[0], []).append(r[2])
    assert by["usaspending:contracts_all"] == ["2025-10-01"]       # Nov available 2026-01-01; Dec in progress
    assert "usaspending:contracts_dod" not in by                     # Oct available 2026-02-01
    conn = WH.connect(tmp_path / "obs.db")
    seed_catalog(conn)
    WH.write_observations(conn, batch.observations)
    conn.commit()
    assert list(native_panel(conn, WH.get_dataset(conn, "usaspending:grants_all"))["value"]) == [1.0]
    conn.close()


def catalog_specs_keys():
    return [BY_KEY[s.dataset_id.split(":")[1]] for s in catalog_specs()]


def test_catalog_and_names() -> None:
    assert len(catalog_specs()) == 9
    assert display_name("usaspending:contracts_dod") == "Defense Department contract obligations"
    assert "usaspending" in adapters()
