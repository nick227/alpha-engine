"""FRED macro series: keyless CSV download, persisted in `macro_series` on the data volume."""
from __future__ import annotations

import csv
import io
import sqlite3
from datetime import datetime, timezone
from typing import Callable

import os
import re

FRED_CSV_URL = "https://fred.stlouisfed.org/graph/fredgraph.csv?id={series}&cosd={start}"
FRED_API_URL = "https://api.stlouisfed.org/fred/series/observations"
_KEY_RE = re.compile(r"(api_key=)[^&\s'\"]+")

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


def redact(text: str) -> str:
    """Error text is stored in status files and research_runs: never let the API key into it."""
    return _KEY_RE.sub(r"\1<redacted>", str(text))


def parse_fred_api(payload: dict) -> list[tuple[str, float]]:
    out = []
    for o in payload.get("observations") or []:
        v = str(o.get("value", "")).strip()
        if v in ("", "."):
            continue
        try:
            out.append((datetime.strptime(o["date"], "%Y-%m-%d").date().isoformat(), float(v)))
        except (KeyError, ValueError):
            continue
    return sorted(out)


def fetch_fred(series: str, start: str) -> list[tuple[str, float]]:
    """Official FRED API when FRED_API_KEY is set (the keyless CSV endpoint times out from Railway),
    else the keyless CSV. Exceptions carry no key."""
    import requests

    key = os.environ.get("FRED_API_KEY", "").strip()
    try:
        if key:
            resp = requests.get(FRED_API_URL, timeout=30, params={
                "series_id": series, "api_key": key, "file_type": "json", "observation_start": start})
            resp.raise_for_status()
            return parse_fred_api(resp.json())
        resp = requests.get(FRED_CSV_URL.format(series=series, start=start), timeout=30,
                            headers={"User-Agent": "alpha-engine-market-data/1"})
        resp.raise_for_status()
        return parse_fred_csv(resp.text)
    except requests.RequestException as exc:
        raise RuntimeError(redact(f"{type(exc).__name__}: {exc}")) from None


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
