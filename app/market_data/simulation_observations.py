"""Immutable daily execution evidence captured by the known live-bars writer.

Never backfill provenance from price_bars. The calendar is an exported artifact of
TradeLoom's versioned daily simulation calendar, not an independently inferred one.
"""
from __future__ import annotations

import hashlib
import json
import math
import sqlite3
from datetime import datetime, timezone
from pathlib import Path

CALENDAR = json.loads((Path(__file__).parent / "contracts/xnys_2020_2028_v1.json").read_text())
SESSIONS = CALENDAR["sessions"]
MODEL = "daily_session_v1"
SOURCE = "alpha-engine/live_bars/yfinance"
BASIS = "split_dividend_adjusted"


def _at(value: str | datetime) -> datetime:
    result = value if isinstance(value, datetime) else datetime.fromisoformat(value.replace("Z", "+00:00"))
    if result.tzinfo is None:
        raise ValueError("explicit timezone required")
    return result.astimezone(timezone.utc)


def ensure_schema(conn: sqlite3.Connection) -> None:
    conn.execute("""CREATE TABLE IF NOT EXISTS simulation_observations_v1 (
        symbol TEXT NOT NULL, session TEXT NOT NULL, model_version TEXT NOT NULL,
        evidence_json TEXT NOT NULL, PRIMARY KEY (symbol, session, model_version)
    )""")


def capture(conn: sqlite3.Connection, fetched: dict, *, fetch_started: datetime, observed_at: datetime) -> int:
    """Capture only a completed session before its next-opening receipt cutoff.

    Caller supplies timestamps from this ingestion run. An old bar, weekend retry,
    correction or another price_bars writer cannot relabel historical evidence.
    """
    started, observed = _at(fetch_started), _at(observed_at)
    if observed < started:
        raise ValueError("observation precedes fetch")
    eligible = next((row for row, following in zip(SESSIONS, SESSIONS[1:])
                     if _at(row[2]) <= started and observed < _at(following[1])), None)
    if eligible is None:
        return 0
    session = eligible[0]
    ensure_schema(conn)
    inserted = 0
    for symbol, bars in fetched.items():
        row = next((bar for bar in reversed(bars) if str(bar[0])[:10] == session), None)
        if row is None or not all(math.isfinite(float(x)) and float(x) > 0 for x in row[1:5]):
            continue
        # This is the exact snapshot returned by the auto_adjust=True writer.
        revision = hashlib.sha256(json.dumps([symbol, list(row), BASIS], separators=(",", ":")).encode()).hexdigest()
        evidence = {"ticker": symbol, "symbol": symbol, "session": session, "timeframe": "1d",
                    "open": format(float(row[1]), ".6f"), "complete": True,
                    "source": SOURCE, "sourceVersion": "live_bars_v1:" + revision,
                    "adjustmentBasis": BASIS, "observedAt": observed.isoformat(),
                    "calendarVersion": CALENDAR["version"], "modelVersion": MODEL}
        cur = conn.execute("INSERT OR IGNORE INTO simulation_observations_v1 VALUES (?, ?, ?, ?)",
                           (symbol, session, MODEL, json.dumps(evidence, sort_keys=True)))
        inserted += cur.rowcount
    return inserted


def read(conn: sqlite3.Connection, symbol: str, session: str) -> dict | None:
    # Reads never create schema or synthesize receipts from legacy rows.
    try:
        row = conn.execute("SELECT evidence_json FROM simulation_observations_v1 WHERE symbol=? AND session=? AND model_version=?",
                           (symbol, session, MODEL)).fetchone()
    except sqlite3.OperationalError as exc:
        if "no such table" in str(exc):
            return None
        raise
    return json.loads(row[0]) if row else None


def read_range(conn: sqlite3.Connection, symbol: str, start: str, end: str) -> list[dict]:
    try:
        rows = conn.execute("SELECT evidence_json FROM simulation_observations_v1 WHERE symbol=? AND session>=? AND session<=? AND model_version=? ORDER BY session LIMIT 1600",
                            (symbol, start, end, MODEL)).fetchall()
    except sqlite3.OperationalError as exc:
        if "no such table" in str(exc):
            return []
        raise
    return [json.loads(row[0]) for row in rows]
