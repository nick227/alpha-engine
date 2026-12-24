"""NOAA Storm Events: class coverage by era, strong tornadoes, damage parsing, zero-filled months."""
from __future__ import annotations

import gzip
from datetime import date
from pathlib import Path

from app.research import warehouse as WH
from app.research.dataset_names import display_name
from app.research.noaa_storms import (
    NoaaStormsBundle, available_at, catalog_specs, damage_usd, latest_files, monthly,
)
from app.research.research_adapters import adapters, seed_catalog
from app.research.series_panel import native_panel

HEAD = "BEGIN_YEARMONTH,BEGIN_DAY,EVENT_TYPE,DEATHS_DIRECT,DAMAGE_PROPERTY,TOR_F_SCALE\n"
Y1960 = HEAD + "196004,3,Tornado,2,,F3\n196004,4,Tornado,0,,F1\n196005,1,Hail,0,,\n196005,2,Flood,0,,\n"
Y2024 = HEAD + ("202401,9,Tornado,0,1.50M,EF2\n202401,9,Flash Flood,1,10.00K,\n"
                "202402,1,Excessive Heat,3,,\n202402,2,Hurricane,0,2B,\n")


def test_release_and_damage() -> None:
    assert available_at(2024, 1) == "2024-06-01"
    assert available_at(2024, 9) == "2025-02-01"
    assert [damage_usd(x) for x in ("10.00K", "1.5M", "2B", "", "0", "bad")] == [1e4, 1.5e6, 2e9, 0, 0, 0]


def test_pre_1996_only_records_classes_in_coverage() -> None:
    rows = monthly(Y1960, 1960)
    series = {r[0] for r in rows}
    assert series == {"storms:tornado", "storms:strong_tornado", "storms:hail", "storms:thunderstorm_wind"}
    by = {(r[0], r[2]): r[4] for r in rows}
    assert by[("storms:tornado", "1960-04-01")] == 2.0
    assert by[("storms:strong_tornado", "1960-04-01")] == 1.0
    assert by[("storms:hail", "1960-05-01")] == 1.0
    assert by[("storms:tornado", "1960-12-01")] == 0.0     # zero-filled within coverage
    assert len(rows) == 4 * 12


def test_modern_year_counts_deaths_and_damage() -> None:
    by = {(r[0], r[2]): r[4] for r in monthly(Y2024, 2024, last_month=2)}
    assert by[("storms:flash_flood", "2024-01-01")] == 1.0
    assert by[("storms:heat", "2024-02-01")] == 1.0
    assert by[("storms:tropical", "2024-02-01")] == 1.0
    assert by[("storms:deaths", "2024-02-01")] == 3.0
    assert by[("storms:property_damage", "2024-01-01")] == 1_510_000.0
    assert ("storms:tornado", "2024-03-01") not in by


def test_latest_file_version_per_year() -> None:
    html = ('"StormEvents_details-ftp_v1.0_d2024_c20260728.csv.gz" '
            '"StormEvents_details-ftp_v1.0_d2024_c20261119.csv.gz" "StormEvents_details-ftp_v1.0_d1950_c20260323.csv.gz"')
    assert latest_files(html) == {2024: "StormEvents_details-ftp_v1.0_d2024_c20261119.csv.gz",
                                  1950: "StormEvents_details-ftp_v1.0_d1950_c20260323.csv.gz"}


def test_catalog_and_panel(tmp_path: Path) -> None:
    specs = catalog_specs()
    assert len(specs) == 14 and all(s.provenance["availability_basis"] == "estimated" for s in specs)
    assert display_name("storms:strong_tornado") == "US strong tornadoes (F2/EF2 or stronger)"
    assert "noaa_storms" in adapters()
    conn = WH.connect(tmp_path / "obs.db")
    seed_catalog(conn)
    files = {1960: gzip.compress(Y1960.encode()), 2024: gzip.compress(Y2024.encode())}
    batch = NoaaStormsBundle(files, today=date(2024, 12, 1)).backfill(start="1960-01-01", end="2024-12-31")
    WH.write_observations(conn, batch.observations)
    conn.commit()
    tornado = native_panel(conn, WH.get_dataset(conn, "storms:tornado"))
    assert len(tornado) == 12 + 2 and float(tornado["value"].iloc[3]) == 2.0
    conn.close()
