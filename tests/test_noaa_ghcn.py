"""NOAA GHCN-Daily parse, availability lag and catalog registration."""
from __future__ import annotations

from pathlib import Path

from app.research import warehouse as WH
from app.research.noaa_ghcn import parse_station_csv
from app.research.research_adapters import seed_catalog
from app.research.series_panel import native_panel


SAMPLE = """USW00094728,20180102,TMAX,50,,,W,
USW00094728,20180102,PRCP,25,,,W,
USW00094728,20180103,TMAX,-9999,,,W,
USW00094728,20180104,TMAX,40,,X,W,
USW00094728,20180105,TMIN,10,,,W,
"""


def test_parse_skips_missing_and_quality_flags_and_lags_availability() -> None:
    rows = parse_station_csv(SAMPLE, "USW00094728", "TMAX", start="2018-01-01")
    assert rows == [("noaa:USW00094728:TMAX", "", "2018-01-02", "2018-01-04", 5.0, "2018-01-04", "{}")]
    rain = parse_station_csv(SAMPLE, "USW00094728", "PRCP", start="2018-01-01")
    assert rain[0][4] == 2.5


def test_seed_catalog_registers_noaa_and_panel_reads_series(tmp_path: Path) -> None:
    conn = WH.connect(tmp_path / "obs.db")
    seed_catalog(conn)
    rec = WH.get_dataset(conn, "noaa:USW00094728:TMAX")
    assert rec["knowable"] == "publication_lag"
    WH.write_observations(conn, parse_station_csv(SAMPLE, "USW00094728", "TMAX", start="2018-01-01"))
    conn.commit()
    frame = native_panel(conn, rec)
    assert list(frame["value"]) == [5.0]
    conn.close()


def test_expanded_stations_elements_and_rollups() -> None:
    from app.research.dataset_names import display_name
    from app.research.noaa_ghcn import catalog_specs, specs_by_id

    specs = specs_by_id()
    assert len(catalog_specs()) == 17 * 2 + 3
    assert specs["noaa:USW00094728:TMAX"].aggregation == "mean"
    assert specs["noaa:USW00094728:PRCP"].aggregation == "sum"
    assert specs["noaa:USW00094846:SNOW"].aggregation == "sum"
    assert "noaa:USW00023183:SNOW" not in specs
    assert display_name("noaa:JA000047662:TMAX") == "Tokyo max temperature"
    assert display_name("noaa:USW00094728:TMAX") == "New York Central Park max temperature"


def test_snow_is_whole_millimetres() -> None:
    sample = "USW00094846,20180102,SNOW,51,,,W,\n"
    assert parse_station_csv(sample, "USW00094846", "SNOW", start="2018-01-01")[0][4] == 51.0
