"""Private import, lifecycle, privacy, and Compare integration."""
from __future__ import annotations

import io
import json
from pathlib import Path

import numpy as np
import pandas as pd
import pytest
import yaml
from openpyxl import Workbook

from app.research import correlation as C
from app.research import import_lifecycle as L
from app.research import warehouse as WH
from app.research.correlation_spec import SPECS, load
from app.research.dataset_adapter import DatasetSpec
from app.research.import_read import ImportError_, read_source
from app.research.owner_store import OwnerError, validate_owner
from app.research.series_panel import AccessError


def _days(n: int = 80) -> list[str]:
    return [d.date().isoformat() for d in pd.bdate_range("2018-01-01", periods=n)]


def _csv(dates: list[str], values: np.ndarray, *, formatted: bool = False) -> str:
    lines = ["date,value"]
    for d, v in zip(dates, values):
        cell = f"${v:,.2f}" if formatted else f"{v:.4f}"
        lines.append(f"{d},{cell}")
    return "\n".join(lines) + "\n"


@pytest.fixture
def roots(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    monkeypatch.setattr("app.research.owner_store.PRIVATE_ROOT", tmp_path / "private")
    return tmp_path


def _catalog(tmp: Path) -> Path:
    dates = _days()
    rng = np.random.default_rng(2)
    rain = rng.normal(5, 2, len(dates)).clip(0)
    db = tmp / "obs.db"
    conn = WH.connect(db)
    spec = DatasetSpec(dataset_id="synth:rainfall", kind="observation", knowable="session_close",
                       frequency="daily", aggregation="last", default_transform="diff", visibility="catalog")
    WH.upsert_dataset(conn, spec.as_row())
    WH.write_observations(conn, [("synth:rainfall", "", d, d, float(v), d, "{}") for d, v in zip(dates, rain)])
    conn.commit()
    conn.close()
    (tmp / "rain.csv").write_text(_csv(dates, rain))
    return db


def test_owner_id_and_path_are_validated() -> None:
    with pytest.raises(OwnerError):
        validate_owner("../etc")
    with pytest.raises(OwnerError):
        validate_owner("Alice")


def test_preview_proposes_mapping_and_parses_formatted_numbers(roots: Path) -> None:
    dates = _days(12)
    text = _csv(dates, np.arange(12, dtype=float) + 1, formatted=True)
    preview = L.preview("alice", text, pasted=True)
    assert preview["proposal"]["mapping"]["applies_at"] == "date"
    assert preview["proposal"]["mapping"]["values"] == ["value"]
    imported = L.import_dataset("alice", text, name="prices", pasted=True, confirm=True,
                                mapping=preview["proposal"]["mapping"])
    rec = L.inspect_dataset("alice", imported["datasets"][0]["dataset_id"])
    assert rec["n"] == 12
    assert rec["knowable"] == "unknown_availability"


def test_excel_worksheet_formulas_and_macros(roots: Path, tmp_path: Path) -> None:
    path = tmp_path / "book.xlsx"
    wb = Workbook()
    wb.active.title = "Ignore"
    ws = wb.create_sheet("Data")
    ws.append(["date", "value"])
    ws.append(["2018-01-02", 1.5])
    wb.save(path)
    with pytest.raises(ImportError_, match="multiple worksheets"):
        read_source(path)
    frame, meta = read_source(path, worksheet="Data")
    assert meta["worksheet"] == "Data" and list(frame.columns) == ["date", "value"]
    bad = tmp_path / "formula.xlsx"
    wb = Workbook()
    wb.active.append(["date", "value"])
    wb.active.append(["2018-01-02", "=1+1"])
    wb.save(bad)
    with pytest.raises(ImportError_, match="formulas"):
        read_source(bad)
    import zipfile
    macro = tmp_path / "macro.xlsx"
    with zipfile.ZipFile(macro, "w") as zf:
        zf.writestr("xl/vbaProject.bin", b"macro")
        zf.writestr("[Content_Types].xml", "<Types></Types>")
    with pytest.raises(ImportError_, match="macros"):
        read_source(macro)


def test_json_multiseries_and_entity_dimension(roots: Path) -> None:
    rows = []
    for d in _days(10):
        rows.append({"date": d, "route": "a", "rides": 10, "rain": 1})
        rows.append({"date": d, "route": "b", "rides": 20, "rain": 2})
    payload = json.dumps(rows)
    mapping = {"applies_at": "date", "available_at": None, "values": ["rides", "rain"],
               "entity": "route", "availability": "unknown"}
    out = L.import_dataset("alice", payload, name="transit", pasted=True, fmt="json",
                           mapping=mapping, confirm=True)
    ids = {d["dataset_id"] for d in out["datasets"]}
    assert ids == {"user:transit:rides", "user:transit:rain"}
    rec = L.inspect_dataset("alice", "user:transit:rides")
    assert rec["entities"] == ["a", "b"]
    assert rec["n"] == 20


def test_malformed_duplicates_and_duplicate_files(roots: Path) -> None:
    with pytest.raises(Exception, match="unparseable"):
        L.import_dataset("alice", "date,value\nnot-a-date,1\n", name="bad", pasted=True, confirm=True,
                         mapping={"applies_at": "date", "values": ["value"], "availability": "unknown"})
    text = "date,value\n2018-01-02,1\n2018-01-02,2\n"
    with pytest.raises(Exception, match="duplicate"):
        L.import_dataset("alice", text, name="dup", pasted=True, confirm=True,
                         mapping={"applies_at": "date", "values": ["value"], "availability": "unknown"})
    good = "date,value\n2018-01-02,1\n2018-01-03,2\n"
    L.import_dataset("alice", good, name="ok", pasted=True, confirm=True,
                     mapping={"applies_at": "date", "values": ["value"], "availability": "unknown"})
    with pytest.raises(L.LifecycleError, match="duplicate file"):
        L.import_dataset("alice", good, name="ok2", pasted=True, confirm=True,
                         mapping={"applies_at": "date", "values": ["value"], "availability": "unknown"})


def test_lifecycle_replace_keeps_prior_version_and_delete_is_owner_scoped(roots: Path) -> None:
    db = _catalog(roots)
    first = "date,available_at,value\n2018-01-02,2018-01-02,1\n2018-01-03,2018-01-03,2\n"
    second = "date,available_at,value\n2018-01-02,2018-01-02,9\n2018-01-03,2018-01-03,8\n"
    mapping = {"applies_at": "date", "available_at": "available_at", "values": ["value"],
               "availability": "declared"}
    L.import_dataset("alice", first, name="series", pasted=True, mapping=mapping, confirm=True)
    L.import_dataset("bob", first, name="series", pasted=True, mapping=mapping, confirm=True)
    L.rename_dataset("alice", "user:series", "Alice series")
    replaced = L.replace_dataset("alice", "user:series", second, pasted=True, mapping=mapping)
    assert replaced["datasets"][0]["version"] == 2
    snap = roots / "private" / "alice" / "snapshots" / "user_series" / "v1.json"
    assert snap.exists()
    with pytest.raises(L.LifecycleError):
        L.inspect_dataset("bob", "user:missing")
    L.delete_dataset("alice", "user:series")
    assert L.list_datasets("alice") == []
    assert list((roots / "private" / "alice" / "uploads").glob("*.json")) == []
    assert list((roots / "private" / "bob" / "uploads").glob("*.json"))
    assert L.inspect_dataset("bob", "user:series")["n"] == 2
    conn = WH.connect(db)
    assert WH.get_dataset(conn, "synth:rainfall") is not None
    conn.close()


def test_private_compare_paths_and_descriptive_guard(roots: Path) -> None:
    db = _catalog(roots)
    dates = _days()
    rain = pd.read_csv(roots / "rain.csv")
    rides = 1000 - 40 * rain["value"].to_numpy()
    other = _csv(dates, rides)
    mapping_u = {"applies_at": "date", "values": ["value"], "availability": "unknown"}
    L.import_dataset("alice", (roots / "rain.csv").read_text(), name="rain", pasted=True,
                     mapping=mapping_u, confirm=True)
    declared = "date,available_at,value\n" + "\n".join(
        f"{d},{d},{v:.4f}" for d, v in zip(dates, rain["value"])) + "\n"
    L.import_dataset("alice", declared, name="rainpit", pasted=True, confirm=True,
                     mapping={"applies_at": "date", "available_at": "available_at",
                              "values": ["value"], "availability": "declared"})
    L.import_dataset("alice", other, name="rides", pasted=True, mapping=mapping_u, confirm=True)
    spec = yaml.safe_load((SPECS / "rain_rides_v1.yaml").read_text())
    spec["mode"] = "exploratory"
    spec["id"] = "priv_priv"
    spec["left"] = {"dataset_id": "user:rain", "transform": "diff"}
    spec["right"] = {"dataset_id": "user:rides", "transform": "diff"}
    spec["research_period"] = {"start": dates[0], "end": dates[-10]}
    spec["holdout"] = {"lock_from": dates[-9], "access": "forbidden"}
    priv = C.compare(spec, warehouse=db, owner_id="alice", persist=False, exposure_path=roots / "e.json")
    assert priv["research_claim"] == "descriptive_only"
    assert priv["methodology"] == "correlation/v2"
    assert "n_paired" in priv["sample"]
    spec["id"] = "priv_cat"
    spec["left"] = {"dataset_id": "user:rainpit", "transform": "diff"}
    spec["right"] = {"dataset_id": "synth:rainfall", "transform": "diff"}
    mixed = C.compare(spec, warehouse=db, owner_id="alice", persist=False, exposure_path=roots / "e.json")
    assert mixed["research_claim"] == "pit_validated"
    spec["mode"] = "confirmatory"
    spec["left"] = {"dataset_id": "user:rain", "transform": "diff"}
    with pytest.raises(Exception, match="point-in-time"):
        C.compare(spec, warehouse=db, owner_id="alice", persist=False, exposure_path=roots / "e.json")
    with pytest.raises(Exception):
        C.compare(spec, warehouse=db, owner_id="bob", persist=False, exposure_path=roots / "e.json")


def test_imported_series_compares_against_live_catalog(roots: Path) -> None:
    from app.research.warehouse import DB

    if not DB.exists():
        pytest.skip("catalog warehouse is not present")
    dates = [d.date().isoformat() for d in pd.bdate_range("2018-01-02", periods=90)]
    values = np.linspace(10, 20, len(dates))
    text = "date,available_at,value\n" + "\n".join(f"{d},{d},{v:.4f}" for d, v in zip(dates, values)) + "\n"
    L.import_dataset("alice", text, name="trend", pasted=True, confirm=True,
                     mapping={"applies_at": "date", "available_at": "available_at",
                              "values": ["value"], "availability": "declared"})
    spec = yaml.safe_load((SPECS / "rain_rides_v1.yaml").read_text())
    spec["id"] = "private_catalog_live"
    spec["mode"] = "exploratory"
    spec["left"] = {"dataset_id": "user:trend", "transform": "pct_change"}
    spec["right"] = {"dataset_id": "alfred:DCOILWTICO", "transform": "pct_change"}
    spec["research_period"] = {"start": "2018-01-02", "end": "2018-06-29"}
    spec["holdout"] = {"lock_from": "2018-07-02", "access": "forbidden"}
    spec["validation"]["min_n"] = 20
    payload = C.compare(spec, warehouse=DB, owner_id="alice", persist=False, exposure_path=roots / "e.json")
    assert payload["research_claim"] == "pit_validated"
    assert payload["left"]["dataset_id"] == "user:trend"
    assert payload["right"]["dataset_id"] == "alfred:DCOILWTICO"
    assert payload["sample"]["n_paired"] >= 1
    assert payload["methodology"] == "correlation/v2"
