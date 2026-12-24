"""USGS earthquakes: magnitude classes, zero-filled days, two availability eras and catalog registration."""
from __future__ import annotations

from pathlib import Path

from app.research import warehouse as WH
from app.research.dataset_names import display_name
from app.research.research_adapters import adapters, seed_catalog
from app.research.series_panel import native_panel
from app.research.usgs_quakes import BY_KEY, UsgsQuakesBundle, available_at, catalog_specs, daily_counts

GLOBAL = """time,latitude,longitude,depth,mag,magType
2015-01-01T03:00:00.000Z,0,0,10,5.2,mb
2015-01-01T09:00:00.000Z,0,0,10,6.4,mww
2015-01-03T01:00:00.000Z,0,0,10,7.1,mww
2015-01-03T02:00:00.000Z,0,0,10,,mb
"""
OK = """time,latitude,longitude,depth,mag,magType
2015-01-02T00:00:00.000Z,36,-97,5,3.4,ml
"""


def test_availability_eras() -> None:
    assert available_at("1999-12-31") == "2000-02-14"
    assert available_at("2000-01-01") == "2000-01-02"


def test_magnitude_classes_and_zero_fill() -> None:
    m5 = daily_counts(GLOBAL, BY_KEY["global_m5"], start="2015-01-01", end="2015-01-04")
    assert [(r[2], r[4]) for r in m5] == [("2015-01-01", 2.0), ("2015-01-02", 0.0),
                                         ("2015-01-03", 1.0), ("2015-01-04", 0.0)]
    m7 = daily_counts(GLOBAL, BY_KEY["global_m7"], start="2015-01-01", end="2015-01-04")
    assert [r[4] for r in m7] == [0.0, 0.0, 1.0, 0.0]


def test_catalog_and_names() -> None:
    specs = catalog_specs()
    assert len(specs) == 5 and all(s.provenance["value_basis"] == "latest_revised" for s in specs)
    assert display_name("usgs:quakes:oklahoma_m3") == "Oklahoma-area earthquakes of magnitude 3 or more"
    assert "usgs_quakes" in adapters()


def test_bundle_reuses_global_events_and_panel_reads(tmp_path: Path) -> None:
    conn = WH.connect(tmp_path / "obs.db")
    seed_catalog(conn)
    texts = {("global_m5", 2015): GLOBAL, ("oklahoma_m3", 2015): OK, ("california_m4", 2015): "time,mag\n"}
    batch = UsgsQuakesBundle(texts).backfill(start="2015-01-01", end="2015-01-03")
    WH.write_observations(conn, batch.observations)
    conn.commit()
    assert list(native_panel(conn, WH.get_dataset(conn, "usgs:quakes:oklahoma_m3"))["value"]) == [0.0, 1.0, 0.0]
    assert list(native_panel(conn, WH.get_dataset(conn, "usgs:quakes:global_m6"))["value"]) == [1.0, 0.0, 1.0]
    conn.close()
