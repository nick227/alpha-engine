"""GDELT daily event counts: parse, artifact rows, both availability clocks and catalog registration."""
from __future__ import annotations

from pathlib import Path

from app.research import warehouse as WH
from app.research.gdelt import (
    COUNTRIES, GdeltBundle, available_at, catalog_specs, dataset_id, parse_daily, parse_daily_country,
)
from app.research.dataset_names import display_name
from app.research.research_adapters import adapters, seed_catalog
from app.research.series_panel import native_panel

DAILY = """19200101,87765
19200106,85
19790101,661
20130331,90000
20130401,91000
20261222,140000
bad,1
20261223,
"""
COUNTRY = """19200101,US,10
19790101,US,100
19790101,,55
19790101,ZZ,7
20130401,CH,300
20261222,US,5000
"""


def test_drops_1920_artifacts_and_applies_both_clocks() -> None:
    rows = parse_daily(DAILY)
    assert [r[2] for r in rows] == ["1979-01-01", "2013-03-31", "2013-04-01", "2026-12-22"]
    by_day = {r[2]: r for r in rows}
    # Backfile event dates become knowable when daily publication began.
    assert by_day["1979-01-01"][3] == "2013-04-01"
    assert by_day["2013-03-31"][3] == "2013-04-01"
    # From then on, the next day.
    assert by_day["2013-04-01"][3] == "2013-04-02"
    assert by_day["2026-12-22"] == (dataset_id("global"), "", "2026-12-22", "2026-12-23", 140000.0, "2026-12-23", "{}")


def test_country_file_keeps_selected_fips_codes_only() -> None:
    rows = parse_daily_country(COUNTRY)
    assert {(r[0], r[2], r[4]) for r in rows} == {
        ("gdelt:events:US", "1979-01-01", 100.0),
        ("gdelt:events:CH", "2013-04-01", 300.0),
        ("gdelt:events:US", "2026-12-22", 5000.0),
    }
    assert parse_daily_country(COUNTRY, start="2014-01-01") == [rows[-1]]


def test_availability_boundary() -> None:
    assert available_at("2013-03-31") == "2013-04-01"
    assert available_at("2013-04-01") == "2013-04-02"
    assert available_at("2020-02-29") == "2020-03-01"


def test_catalog_has_global_plus_25_named_countries() -> None:
    specs = catalog_specs()
    assert len(COUNTRIES) == 25 and len(specs) == 26
    assert all(s.knowable == "publication_lag" and s.aggregation == "mean" for s in specs)
    assert display_name("gdelt:events:CH") == "China news events (GDELT)"
    assert display_name("gdelt:events:global") == "Global news events (GDELT)"
    reg = adapters()
    assert "gdelt" in reg and "gdelt:events:US" in reg


def test_bundle_ingests_and_panel_reads_series(tmp_path: Path) -> None:
    conn = WH.connect(tmp_path / "obs.db")
    seed_catalog(conn)
    rec = WH.get_dataset(conn, "gdelt:events:US")
    assert rec["source_kind"] == "gdelt" and rec["unit"] == "events per day"
    batch = GdeltBundle(daily_text=DAILY, country_text=COUNTRY).backfill(start="1979-01-01")
    WH.write_observations(conn, batch.observations)
    conn.commit()
    frame = native_panel(conn, rec)
    assert list(frame["value"]) == [100.0, 5000.0]
    conn.close()
