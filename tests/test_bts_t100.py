"""BTS T-100: monthly sums over carrier segments, release lag and catalog registration."""
from __future__ import annotations

import io
import zipfile
from pathlib import Path

from app.research import warehouse as WH
from app.research.bts_t100 import BtsT100Bundle, available_at, catalog_specs, parse_zip
from app.research.dataset_names import display_name
from app.research.research_adapters import adapters, seed_catalog
from app.research.series_panel import native_panel

CSV = """YEAR,MONTH,DEPARTURES_PERFORMED,SEATS,PASSENGERS,FREIGHT,MAIL,
1990,1,10.00,1500.00,1000.00,200.00,5.00,
1990,1,5.00,500.00,400.00,,1.00,
1990,2,7.00,700.00,600.00,50.00,0.00,
bad,row,1,1,1,1,1,
"""


def _zip(text: str) -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        z.writestr("Documentation.csv", "SYS_FIELD_NAME,FIELD_DESC\n")
        z.writestr("T_T100_SEGMENT_ALL_CARRIER.csv", text)
    return buf.getvalue()


def test_release_lag_rolls_over_year_end() -> None:
    assert available_at(1990, 1) == "1990-05-01"
    assert available_at(2025, 9) == "2026-01-01"
    assert available_at(2025, 12) == "2026-04-01"


def test_sums_segments_per_month() -> None:
    rows = {(r[0], r[2]): (r[3], r[4]) for r in parse_zip(_zip(CSV))}
    assert rows[("bts:t100:passengers", "1990-01-01")] == ("1990-05-01", 1400.0)
    assert rows[("bts:t100:departures", "1990-01-01")][1] == 15.0
    assert rows[("bts:t100:freight", "1990-01-01")][1] == 200.0
    assert rows[("bts:t100:seats", "1990-02-01")] == ("1990-06-01", 700.0)
    assert len(rows) == 8


def test_catalog_and_names() -> None:
    specs = catalog_specs()
    assert [s.dataset_id for s in specs] == [
        "bts:t100:passengers", "bts:t100:seats", "bts:t100:departures", "bts:t100:freight"]
    assert all(s.frequency == "monthly" and s.knowable == "publication_lag" for s in specs)
    assert display_name("bts:t100:passengers") == "US air passengers"
    assert "bts_t100" in adapters()


def test_bundle_and_panel(tmp_path: Path) -> None:
    conn = WH.connect(tmp_path / "obs.db")
    seed_catalog(conn)
    rec = WH.get_dataset(conn, "bts:t100:passengers")
    batch = BtsT100Bundle({1990: _zip(CSV)}).backfill(start="1990-01-01", end="1990-12-31")
    WH.write_observations(conn, batch.observations)
    conn.commit()
    assert list(native_panel(conn, rec)["value"]) == [1400.0, 600.0]
    conn.close()
