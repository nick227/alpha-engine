"""Legacy archive: copies legacy outputs' tables with checksums; never deletes or overwrites (P5)."""
from __future__ import annotations

import sqlite3
from datetime import datetime, timezone

import pytest

from app.ops import legacy_archive as LA

NOW = datetime(2026, 12, 8, 6, tzinfo=timezone.utc)


@pytest.fixture()
def db(tmp_path):
    path = str(tmp_path / "alpha.db")
    c = sqlite3.connect(path)
    c.execute("CREATE TABLE IF NOT EXISTS ranking_snapshots (id TEXT PRIMARY KEY, ticker TEXT, score REAL)")
    c.executemany("INSERT INTO ranking_snapshots VALUES (?, ?, ?)", [("a", "AAPL", 0.5), ("b", "MSFT", None)])
    c.execute('CREATE TABLE "ml_models" (id TEXT, blob BLOB)')
    c.execute("INSERT INTO ml_models VALUES ('m1', x'00ff')")
    c.execute("CREATE TABLE price_bars (ticker TEXT)")  # not legacy: never archived
    c.commit()
    c.close()
    return path


def test_tables_come_from_the_inventory():
    t = LA.legacy_tables()
    assert "ranking_snapshots" in t and "consensus_signals" in t
    assert "price_bars" not in t and "price_range_forecasts" not in t


def test_export_copies_verifies_and_leaves_source_unchanged(db, tmp_path):
    before = sqlite3.connect(db).execute("SELECT * FROM ranking_snapshots ORDER BY id").fetchall()
    m = LA.export(db, str(tmp_path / "archive"), now=NOW)
    assert m["tables"]["ranking_snapshots"]["rows"] == 2
    assert m["tables"]["ml_models"]["rows"] == 1
    assert m["tables"]["consensus_signals"]["state"] == "absent"
    assert "price_bars" not in m["tables"]
    assert m["verify"]["archive_ok"] and m["verify"]["tables"]["ranking_snapshots"]["source_unchanged"]
    assert sqlite3.connect(db).execute("SELECT * FROM ranking_snapshots ORDER BY id").fetchall() == before
    with pytest.raises(FileExistsError):
        LA.export(db, str(tmp_path / "archive"), now=NOW)


def test_verify_detects_source_drift(db, tmp_path):
    m = LA.export(db, str(tmp_path / "archive"), now=NOW)
    c = sqlite3.connect(db)
    c.execute("INSERT INTO ranking_snapshots VALUES ('c', 'NVDA', 1)")
    c.commit()
    v = LA.verify(db, m["archive"])
    assert v["archive_ok"] and v["tables"]["ranking_snapshots"]["source_unchanged"] is False


def test_restore_fills_only_missing_or_empty_tables(db, tmp_path):
    m = LA.export(db, str(tmp_path / "archive"), now=NOW)
    with pytest.raises(RuntimeError):
        LA.restore(db, m["archive"], "ranking_snapshots")
    c = sqlite3.connect(db)
    c.execute("DROP TABLE ranking_snapshots")
    c.commit()
    c.close()
    assert LA.restore(db, m["archive"], "ranking_snapshots")["restored_rows"] == 2
    with pytest.raises(KeyError):
        LA.restore(db, m["archive"], "price_bars")
