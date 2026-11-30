"""app.research.data_inventory: read-only, deterministic, and it measures what Phase 1 depends on."""
from __future__ import annotations

import hashlib
import sqlite3
from pathlib import Path

from app.research import data_inventory as I


def _store(path: Path) -> Path:
    conn = sqlite3.connect(path)
    conn.executescript("""
    CREATE TABLE price_bars (tenant_id TEXT, ticker TEXT, timeframe TEXT, timestamp TEXT, open REAL, high REAL,
        low REAL, close REAL, volume REAL, PRIMARY KEY (tenant_id, ticker, timeframe, timestamp));
    CREATE TABLE macro_series (series_id TEXT, date TEXT, value REAL, source TEXT, fetched_at TEXT);
    CREATE TABLE events (id TEXT PRIMARY KEY, source TEXT, timestamp TEXT, ticker TEXT, text TEXT, tags TEXT,
        weight REAL, numeric_json TEXT, created_at TEXT);
    CREATE TABLE feature_snapshot (id INTEGER PRIMARY KEY, symbol TEXT, as_of_date TEXT, close REAL,
        return_63d REAL, volatility_20d REAL, price_percentile_252d REAL, dollar_volume REAL, volume_zscore_20d REAL);
    CREATE TABLE fundamentals_snapshot (tenant_id TEXT, ticker TEXT, as_of_date TEXT);
    """)
    rows = [("A", "2026-11-23T00:00:00+00:00", 10), ("A", "2026-11-23", 90),      # duplicate, 9x apart
            ("A", "2026-11-24T00:00:00+00:00", 11), ("A", "2026-11-24", 11),      # duplicate, agrees
            ("A", "2026-11-22T00:00:00+00:00", 12),                               # Sunday
            ("B", "2026-11-24 16:00:00", 5)]
    conn.executemany("INSERT INTO price_bars VALUES ('default', ?, '1d', ?, ?, ?, ?, ?, 1)",
                     [(t, ts, c, c, c, c) for t, ts, c in rows])
    conn.executemany("INSERT INTO macro_series VALUES ('ICSA', ?, 1, 'fred', '2026-11-27T00:00:00+00:00')",
                     [("2026-11-15",), ("2026-11-22",)])
    conn.executemany("INSERT INTO events VALUES (?, 'news', ?, 'A', '', '', 1, '{}', ?)",
                     [("e1", "2026-11-20T10:00:00+00:00", "2026-11-20T12:00:00+00:00"),
                      ("e2", "2031-01-03T00:00:00+00:00", "2026-11-20T12:00:00+00:00")])    # dated in the future
    conn.executemany("INSERT INTO feature_snapshot (symbol, as_of_date, close) VALUES (?, ?, 1)",
                     [("A", "2026-11-23"), ("B", "2026-11-23"), ("A", "2026-11-24")])
    conn.commit()
    conn.close()
    return path


def _sha(p: Path) -> str:
    return hashlib.sha256(p.read_bytes()).hexdigest()


def test_measures_duplicates_formats_future_events_and_empty_tables(tmp_path: Path) -> None:
    f = I.inventory(_store(tmp_path / "a.db"))["facts"]
    pb = f["price_bars"]["default/1d"]
    assert (pb["rows"], pb["duplicate_sessions"], pb["duplicate_sessions_close_disagrees"],
            pb["duplicate_sessions_close_disagrees_gt_2pct"], pb["weekend_rows"]) == (6, 2, 1, 1, 1)
    assert pb["timestamp_formats"] == {"date": 2, "midnight_utc_offset": 3, "space_naive": 1}
    assert f["macro_series"]["ICSA"]["rows"] == 2 and f["macro_series"]["ICSA"]["last"] == "2026-11-22"
    assert f["events_time_quality"]["dated_after_created_day"] == 1
    assert f["feature_snapshot"]["sessions"] == 2 and f["feature_snapshot"]["rows_per_session"]["max"] == 2
    assert f["empty_tables"] == ["fundamentals_snapshot"]


def test_read_only_and_reproducible(tmp_path: Path) -> None:
    db = _store(tmp_path / "a.db")
    before = _sha(db)
    a, b = I.inventory(db, hash_file=True), I.inventory(db, hash_file=True)
    assert _sha(db) == before and a == b and a["sha256"] == before
    # same facts in a byte-different copy (different insertion order) give the same fingerprint
    other = sqlite3.connect(tmp_path / "b.db")
    sqlite3.connect(db).backup(other)
    other.execute("VACUUM")
    other.close()
    assert I.inventory(tmp_path / "b.db")["fingerprint"] == a["fingerprint"]


def test_cannot_write_through_its_connection(tmp_path: Path) -> None:
    conn = I.open_readonly(_store(tmp_path / "a.db"))
    try:
        conn.execute("DELETE FROM events")
        raise AssertionError("write succeeded")
    except sqlite3.OperationalError:
        pass


def test_missing_dump_folder_is_reported_not_skipped(tmp_path: Path) -> None:
    assert I.scan_files(tmp_path / "nope") == {"path": str(tmp_path / "nope"), "exists": False}
    (tmp_path / "d" / "fred").mkdir(parents=True)
    (tmp_path / "d" / "fred" / "x.parquet").write_bytes(b"1234")
    assert I.scan_files(tmp_path / "d")["folders"] == {"fred": {"files": 1, "bytes": 4}}
