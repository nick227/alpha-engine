"""US Drought Monitor: CONUS row filter, cumulative levels, Thursday release and catalog registration."""
from __future__ import annotations

from pathlib import Path

from app.research import warehouse as WH
from app.research.dataset_names import display_name
from app.research.drought_monitor import DroughtMonitorBundle, available_at, catalog_specs, parse
from app.research.research_adapters import adapters, seed_catalog
from app.research.series_panel import native_panel

US = """MapDate,AreaOfInterest,None,D0,D1,D2,D3,D4,ValidStart,ValidEnd,StatisticFormatID\r
20261215,CONUS,46.97,53.03,32.67,14.75,6.36,1.59,2026-12-15,2026-12-21,1\r
20261215,Total,50.00,50.00,30.00,13.00,5.00,1.00,2026-12-15,2026-12-21,1\r
19991228,CONUS,0,0,0,0,0,0,1999-12-28,2000-01-03,1\r
"""
IA = """MapDate,AreaOfInterest,None,D0,D1,D2,D3,D4,ValidStart,ValidEnd,StatisticFormatID
20000118,IA,0.00,100.00,89.00,27.87,0.00,0.00,2000-01-18,2000-01-24,1
"""


def test_tuesday_map_released_thursday() -> None:
    assert available_at("2026-12-15") == "2026-12-17"


def test_conus_rows_only_and_pre_2000_dropped() -> None:
    rows = parse(US, "conus")
    assert [(r[0], r[4]) for r in rows] == [
        ("usdm:conus:D1", 32.67), ("usdm:conus:D2", 14.75), ("usdm:conus:D3", 6.36), ("usdm:conus:D4", 1.59)]
    assert {r[3] for r in rows} == {"2026-12-17"}


def test_states_load_severe_or_worse() -> None:
    assert parse(IA, "IA") == [("usdm:IA:D2", "", "2000-01-18", "2000-01-20", 27.87, "2000-01-20", "{}")]


def test_catalog_names_and_basis() -> None:
    specs = catalog_specs()
    assert len(specs) == 10
    assert all(s.provenance["value_basis"] == "as_published" for s in specs)
    assert display_name("usdm:conus:D2") == "Contiguous US area in severe drought or worse"
    assert display_name("usdm:TX:D2") == "Texas area in severe drought or worse"
    assert "drought_monitor" in adapters()


def test_bundle_and_panel(tmp_path: Path) -> None:
    conn = WH.connect(tmp_path / "obs.db")
    seed_catalog(conn)
    texts = {region: "" for region in ("IL", "NE", "KS", "TX", "CA")}
    batch = DroughtMonitorBundle({"conus": US, "IA": IA, **texts}).backfill(start="2000-01-01", end="2026-12-31")
    WH.write_observations(conn, batch.observations)
    conn.commit()
    assert list(native_panel(conn, WH.get_dataset(conn, "usdm:IA:D2"))["value"]) == [27.87]
    conn.close()
