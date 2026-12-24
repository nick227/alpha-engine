"""EIA weekly series: bulk parse, release-specific availability, revisions note and catalog registration."""
from __future__ import annotations

import io
import json
import zipfile
from pathlib import Path

from app.research import warehouse as WH
from app.research.dataset_names import display_name
from app.research.eia import SERIES, EiaBundle, available_at, catalog_specs, parse_bulk
from app.research.research_adapters import adapters, seed_catalog
from app.research.series_panel import native_panel


def _line(series_id: str, data) -> str:
    return json.dumps({"series_id": series_id, "name": "x", "data": data})


PET = [
    _line("PET.WCESTUS1.W", [["20261211", 420000], ["20261204", 421500], ["19820820", "w"], ["19820813", None]]),
    _line("PET.EMD_EPD2D_PTE_NUS_DPG.W", [["20261221", 3.81]]),
    _line("PET.EMM_EPMR_PTE_NUS_DPG.W", [["20261221", 3.1]]),   # on ALFRED: not selected
    '{"category_id": 1, "childseries": []}',
]
NG = [_line("NG.NW2_EPG0_SWO_R48_BCF.W", [["20261211", 3500]])]


def _zip(name: str, lines: list[str]) -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        z.writestr(name, "\n".join(lines) + "\n")
    return buf.getvalue()


def test_release_delays() -> None:
    assert available_at("2026-12-11", "wpsr") == "2026-12-16"        # Friday -> Wednesday
    assert available_at("2026-12-11", "ng_storage") == "2026-12-17"  # Friday -> Thursday
    assert available_at("2026-12-21", "retail") == "2026-12-22"      # Monday -> Tuesday


def test_parse_selects_series_and_skips_withheld_values() -> None:
    rows = parse_bulk(PET)
    assert [(r[0], r[2], r[3], r[4]) for r in rows] == [
        ("eia:EMD_EPD2D_PTE_NUS_DPG", "2026-12-21", "2026-12-22", 3.81),
        ("eia:WCESTUS1", "2026-12-04", "2026-12-09", 421500.0),
        ("eia:WCESTUS1", "2026-12-11", "2026-12-16", 420000.0),
    ]
    assert all(r[5] == r[3] for r in rows)   # vintage = assumed first publication
    assert parse_bulk(PET, start="2026-12-10") == [rows[0], rows[2]]


def test_catalog_specs_note_revisions_and_skip_alfred_duplicates() -> None:
    specs = catalog_specs()
    assert len(specs) == len(SERIES) == 26
    ids = {s.dataset_id for s in specs}
    assert "eia:EMM_EPMR_PTE_NUS_DPG" not in ids and len(ids) == 26
    assert all(s.quality_policy["revisions"].startswith("latest only") for s in specs)
    assert display_name("eia:WCESTUS1") == "US crude oil stocks excluding SPR"
    assert "eia" in adapters() and "eia:WPULEUS3" in adapters()


def test_bundle_reads_both_archives_and_panel_reads_series(tmp_path: Path) -> None:
    conn = WH.connect(tmp_path / "obs.db")
    seed_catalog(conn)
    rec = WH.get_dataset(conn, "eia:NW2_EPG0_SWO_R48_BCF")
    assert rec["source_kind"] == "eia" and rec["frequency"] == "weekly"
    batch = EiaBundle({"PET": _zip("PET.txt", PET), "NG": _zip("NG.txt", NG)}).backfill(start="1980-01-01")
    WH.write_observations(conn, batch.observations)
    conn.commit()
    frame = native_panel(conn, rec)
    assert list(frame["value"]) == [3500.0] and list(frame["available_at"]) == ["2026-12-17"]
    conn.close()
