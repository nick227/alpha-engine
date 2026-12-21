"""Earnings dates for the day-trading universe (alpha-engine-earnings/v1).

Source: FMP's earnings calendar (``/stable/earnings-calendar``), refreshed once per New York day by the day-trade
scheduler for the window [today − 3 days, today + 90 days]. FMP gives the date only, not before-open/after-close.
Calculation, not a finding: dates can move, so every response carries when they were fetched.
"""
from __future__ import annotations

import json
import os
import sqlite3
import urllib.parse
import urllib.request
from datetime import date, datetime, timedelta, timezone
from typing import Any, Callable

from app.market_data.intraday_bars import UNIVERSE

CONTRACT = "alpha-engine-earnings/v1"
URL = "https://financialmodelingprep.com/stable/earnings-calendar"
BACK_DAYS, AHEAD_DAYS = 3, 90

DDL = """
CREATE TABLE IF NOT EXISTS daytrade_earnings (
  symbol TEXT NOT NULL, date TEXT NOT NULL, eps_estimated REAL, revenue_estimated REAL,
  fetched_at TEXT NOT NULL, PRIMARY KEY (symbol, date)
);
CREATE TABLE IF NOT EXISTS daytrade_earnings_fetches (
  fetched_at TEXT PRIMARY KEY, window_from TEXT NOT NULL, window_to TEXT NOT NULL, rows INTEGER NOT NULL
);
"""


def ensure_schema(conn: sqlite3.Connection) -> None:
    conn.executescript(DDL)


def fetch_fmp(start: str, end: str, *, api_key: str | None = None, timeout: float = 20) -> list[dict[str, Any]]:
    key = api_key or os.environ.get("FMP_API_KEY", "").strip()
    if not key:
        raise RuntimeError("FMP_API_KEY is not set")
    q = urllib.parse.urlencode({"from": start, "to": end, "apikey": key})
    with urllib.request.urlopen(f"{URL}?{q}", timeout=timeout) as r:  # noqa: S310 (fixed https host)
        body = json.loads(r.read().decode("utf-8"))
    if not isinstance(body, list):
        raise RuntimeError(f"FMP earnings calendar: unexpected response ({str(body)[:120]})")
    return body


def last_fetch(conn: sqlite3.Connection) -> dict[str, Any] | None:
    ensure_schema(conn)
    r = conn.execute("SELECT fetched_at, window_from, window_to, rows FROM daytrade_earnings_fetches "
                     "ORDER BY fetched_at DESC LIMIT 1").fetchone()
    return dict(zip(("fetched_at", "window_from", "window_to", "rows"), r)) if r else None


def refresh(conn: sqlite3.Connection, today: str, *, now: datetime | None = None,
            fetch: Callable[[str, str], list[dict[str, Any]]] = fetch_fmp) -> dict[str, Any]:
    """Replace the window's dates for the universe with FMP's current view."""
    ensure_schema(conn)
    d = date.fromisoformat(today)
    start, end = (d - timedelta(days=BACK_DAYS)).isoformat(), (d + timedelta(days=AHEAD_DAYS)).isoformat()
    rows = [r for r in fetch(start, end) if r.get("symbol") in UNIVERSE and r.get("date")]
    at = (now or datetime.now(timezone.utc)).isoformat()
    conn.execute("BEGIN")
    try:
        conn.execute("DELETE FROM daytrade_earnings WHERE date BETWEEN ? AND ?", (start, end))
        conn.executemany(
            "INSERT OR REPLACE INTO daytrade_earnings VALUES (?,?,?,?,?)",
            [(r["symbol"], r["date"][:10], r.get("epsEstimated"), r.get("revenueEstimated"), at) for r in rows])
        conn.execute("INSERT INTO daytrade_earnings_fetches VALUES (?,?,?,?)", (at, start, end, len(rows)))
        conn.execute("COMMIT")
    except Exception:
        conn.execute("ROLLBACK")
        raise
    return {"state": "refreshed", "rows": len(rows), "window": [start, end]}


def due(conn: sqlite3.Connection, today: str) -> bool:
    last = last_fetch(conn)
    if not last:
        return True
    from zoneinfo import ZoneInfo
    fetched_day = datetime.fromisoformat(last["fetched_at"]).astimezone(ZoneInfo("America/New_York")).date().isoformat()
    return fetched_day < today


def earnings_response(conn: sqlite3.Connection, symbols: list[str], today: str) -> dict[str, Any]:
    ensure_schema(conn)
    last = last_fetch(conn)
    marks = ",".join("?" * len(symbols)) or "''"
    items = [
        {"symbol": s, "date": dt, "eps_estimated": eps, "revenue_estimated": rev, "time_of_day": None}
        for s, dt, eps, rev in conn.execute(
            f"SELECT symbol, date, eps_estimated, revenue_estimated FROM daytrade_earnings WHERE symbol IN ({marks}) "
            "AND date >= ? ORDER BY date, symbol",
            (*symbols, (date.fromisoformat(today) - timedelta(days=BACK_DAYS)).isoformat()))
    ]
    return {
        "contract": CONTRACT, "as_of": today, "source": "fmp:/stable/earnings-calendar",
        "fetched_at": last["fetched_at"] if last else None,
        "window": [last["window_from"], last["window_to"]] if last else None,
        "note": "Date only; FMP does not say before the open or after the close. ETFs have no earnings.",
        "items": items,
    }
