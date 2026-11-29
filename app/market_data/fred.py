"""FRED macro series: keyless CSV download, persisted in `macro_series` on the data volume."""
from __future__ import annotations

import csv
import io
import sqlite3
from datetime import datetime, timezone
from typing import Callable

FRED_CSV_URL = "https://fred.stlouisfed.org/graph/fredgraph.csv?id={series}&cosd={start}"

DDL = """
CREATE TABLE IF NOT EXISTS macro_series (
    series_id TEXT NOT NULL,
    date TEXT NOT NULL,
    value REAL NOT NULL,
    source TEXT NOT NULL,
    fetched_at TEXT NOT NULL,
    PRIMARY KEY (series_id, date)
) WITHOUT ROWID
"""

Fetcher = Callable[[str, str], list[tuple[str, float]]]


def ensure_table(conn: sqlite3.Connection) -> None:
    conn.execute(DDL)


def parse_fred_csv(text: str) -> list[tuple[str, float]]:
    """[(YYYY-MM-DD, value)] ascending; FRED marks missing observations with '.'."""
    reader = csv.reader(io.StringIO(text))
    header = next(reader, None)
    if not header or len(header) < 2:
        raise ValueError("unexpected FRED CSV header")
    out = []
    for row in reader:
        if len(row) < 2 or row[1].strip() in ("", "."):
            continue
        try:
            d = datetime.strptime(row[0].strip(), "%Y-%m-%d").date().isoformat()
            out.append((d, float(row[1])))
        except ValueError:
            continue
    return sorted(out)


def fetch_fred(series: str, start: str) -> list[tuple[str, float]]:
    import requests

    resp = requests.get(FRED_CSV_URL.format(series=series, start=start), timeout=30,
                        headers={"User-Agent": "alpha-engine-market-data/1"})
    resp.raise_for_status()
    return parse_fred_csv(resp.text)


def upsert_series(conn: sqlite3.Connection, series: str, rows: list[tuple[str, float]]) -> tuple[int, int]:
    """Returns (written, unchanged). FRED revises history, so changed values are replaced."""
    existing = dict(conn.execute("SELECT date, value FROM macro_series WHERE series_id = ?", (series,)).fetchall())
    now = datetime.now(timezone.utc).isoformat()
    written = unchanged = 0
    for d, v in rows:
        old = existing.get(d)
        if old is not None and abs(old - v) <= 1e-12 * max(1.0, abs(v)):
            unchanged += 1
            continue
        conn.execute("INSERT OR REPLACE INTO macro_series VALUES (?, ?, ?, 'fred', ?)", (series, d, v, now))
        written += 1
    return written, unchanged


def latest_dates(conn: sqlite3.Connection) -> dict[str, str]:
    try:
        return {s: d for s, d in conn.execute("SELECT series_id, MAX(date) FROM macro_series GROUP BY 1")}
    except sqlite3.OperationalError:
        return {}
