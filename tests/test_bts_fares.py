"""BTS average fares: spreadsheet parse (malformed footnotes tolerated), release lag and registration."""
from __future__ import annotations

from pathlib import Path

from app.research import warehouse as WH
from app.research.bts_fares import BtsFaresBundle, available_at, catalog_specs, parse
from app.research.dataset_names import display_name
from app.research.research_adapters import adapters, seed_catalog
from app.research.series_panel import native_panel


def _row(*cells: str) -> str:
    return "<Row>" + "".join(f'<Cell><Data ss:Type="String">{c}</Data></Cell>' for c in cells) + "</Row>"


SHEET = ("<Workbook><Table>" + _row("b&gt;Average Fares&lt;/b")
         + _row("Rank", "Airport Code", "Airport Name", "City Name", "State Name", "Average Fare ($)")
         + _row("1", "LAX", "Los Angeles International", "Los Angeles", "CA", "499.6011955")
         + _row("2", "XYZ", "Elsewhere", "Somewhere", "ZZ", "100.0")
         + _row("4", "ATL", "Atlanta", "Atlanta", "GA", "n/a")
         + _row("National Average", "445.26")
         + "<Row><Cell><Data>Fares & taxes <unescaped</Data></Cell></Row></Table></Workbook>")


def test_release_lag_by_quarter() -> None:
    assert [available_at(2025, q) for q in (1, 2, 3, 4)] == ["2025-09-01", "2025-12-01", "2026-03-01", "2026-06-01"]


def test_parse_keeps_national_and_listed_hubs() -> None:
    assert parse(SHEET, 2026, 2) == [
        ("bts:fare:LAX", "", "2026-04-01", "2026-12-01", 499.6, "2026-12-01", "{}"),
        ("bts:fare:national", "", "2026-04-01", "2026-12-01", 445.26, "2026-12-01", "{}"),
    ]


def test_catalog_and_panel(tmp_path: Path) -> None:
    assert len(catalog_specs()) == 7
    assert display_name("bts:fare:national") == "US average domestic airfare"
    assert display_name("bts:fare:JFK") == "Average domestic airfare from New York JFK"
    assert "bts_fares" in adapters()
    conn = WH.connect(tmp_path / "obs.db")
    seed_catalog(conn)
    batch = BtsFaresBundle({(2026, 1): SHEET, (2026, 2): SHEET}).backfill(start="2026-01-01", end="2026-12-31")
    WH.write_observations(conn, batch.observations)
    conn.commit()
    assert list(native_panel(conn, WH.get_dataset(conn, "bts:fare:national"))["value"]) == [445.26, 445.26]
    conn.close()
