"""Observation warehouse: additive schema, 7-tuple writes, snapshots, adapter ingest."""
from __future__ import annotations

import sqlite3
from pathlib import Path

from app.research import observations as O
from app.research import warehouse as WH
from app.research.dataset_adapter import DatasetSpec, IngestBatch, ingest
from app.research.research_adapters import CatalogAdapter, seed_catalog


def test_legacy_seven_column_table_gains_ingested_at_and_keeps_asof(tmp_path: Path) -> None:
    path = tmp_path / "obs.db"
    conn = sqlite3.connect(path)
    conn.executescript(
        "CREATE TABLE observations (series TEXT NOT NULL, entity TEXT NOT NULL DEFAULT '',"
        "applies_at TEXT NOT NULL, available_at TEXT NOT NULL, value REAL, vintage TEXT NOT NULL,"
        "meta TEXT NOT NULL DEFAULT '{}', PRIMARY KEY (series, entity, applies_at, vintage));"
    )
    conn.execute("INSERT INTO observations VALUES ('VIXCLS','','2024-01-02','2024-01-02',15.0,'2024-01-02','{}')")
    conn.commit()
    conn.close()

    conn = O.connect(path)
    cols = {r[1] for r in conn.execute("PRAGMA table_info(observations)")}
    assert "ingested_at" in cols
    O.upsert(conn, [("VIXCLS", "", "2024-01-03", "2024-01-03", 16.0, "2024-01-03", "{}")])
    conn.commit()
    row = conn.execute("SELECT value, ingested_at FROM observations WHERE applies_at='2024-01-03'").fetchone()
    assert row[0] == 16.0 and row[1]
    loaded = O.load(conn, "VIXCLS")
    s = O.asof(loaded, ["2024-01-03", "2024-01-04"])
    assert s.loc["2024-01-03"] == 15.0
    assert s.loc["2024-01-04"] == 16.0
    tables = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    assert {"datasets", "events", "snapshots"} <= tables
    conn.close()


def test_snapshot_hash_changes_when_a_row_is_written(tmp_path: Path) -> None:
    path = tmp_path / "obs.db"
    conn = WH.connect(path)
    O.upsert(conn, [("DGS10", "", "2024-01-02", "2024-01-03", 4.0, "2024-01-03", "{}")])
    first = WH.snapshot(conn, path, note="a")
    O.upsert(conn, [("DGS10", "", "2024-01-03", "2024-01-04", 4.1, "2024-01-04", "{}")])
    second = WH.snapshot(conn, path, note="b")
    assert first["content_sha256"] != second["content_sha256"]
    assert WH.logical_sha256(path) != first["content_sha256"]
    assert first["watermarks"]["observations"]["rows"] == 1
    conn.close()


def test_catalog_adapter_registers_dataset_without_fetching(tmp_path: Path) -> None:
    conn = WH.connect(tmp_path / "obs.db")
    spec = DatasetSpec(dataset_id="wiki_pageviews", kind="observation", knowable="next_session",
                       licence="CC0", geography="", frequency="daily")
    adapter = CatalogAdapter(spec)
    counts = ingest(adapter, conn, adapter.backfill(start="2015-07-01"))
    assert counts == {"observations": 0, "events": 0}
    row = conn.execute("SELECT kind, licence FROM datasets WHERE dataset_id='wiki_pageviews'").fetchone()
    assert row == ("observation", "CC0")
    conn.close()


def test_seed_catalog_covers_alfred_wiki_and_sec(tmp_path: Path) -> None:
    conn = WH.connect(tmp_path / "obs.db")
    n = seed_catalog(conn)
    ids = {r[0] for r in conn.execute("SELECT dataset_id FROM datasets")}
    assert n >= 3
    assert "alfred:DCOILWTICO" in ids and "wiki_pageviews" in ids and "sec_edgar_xbrl" in ids
    assert "etf:SPY" in ids and "etf:XLE" in ids
    cols = {r[1] for r in conn.execute("PRAGMA table_info(datasets)")}
    assert {"owner_id", "visibility", "aggregation", "default_transform"} <= cols
    conn.close()


def test_events_round_trip(tmp_path: Path) -> None:
    conn = WH.connect(tmp_path / "obs.db")
    WH.write_events(conn, [{
        "event_id": "e1", "dataset_id": "demo", "event_type": "notice",
        "applies_at": "2024-03-01", "available_at": "2024-03-04", "vintage": "v1",
        "geography": "US", "payload": {"n": 1},
    }])
    conn.commit()
    row = conn.execute("SELECT applies_at, available_at, geography FROM events WHERE event_id='e1'").fetchone()
    assert row == ("2024-03-01", "2024-03-04", "US")
    conn.close()
