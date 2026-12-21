"""One-minute bars for the day-trading universe (TradeLoom v2), kept apart from legacy `price_bars`.

Legacy `price_bars` rows with timeframe '1m' are test fixtures (open 100 / close 100.5 / volume 1000),
so real intraday bars live in their own table with the feed they came from:

    intraday_bars(ticker, feed, ts, session, open, high, low, close, volume, vwap, trade_count, fetched_at)

`ts` is the bar's start minute in UTC ISO-8601 (`YYYY-MM-DDTHH:MM:00+00:00`); `session` is the
exchange date in America/New_York. Only bars inside the display window (08:00–17:00 ET, the
calendar's 7 AM–4 PM CT grid) are stored. Rows are upserted, never deleted.
"""
from __future__ import annotations

import json
import sqlite3
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

ET = ZoneInfo("America/New_York")
# Day-trading launch universe (blueprint §2). Order is display order.
UNIVERSE: tuple[str, ...] = ("SPY", "QQQ", "IWM", "NVDA", "AMD", "AAPL", "MSFT", "TSLA", "META", "AMZN")
FEEDS = ("sip", "iex")
WINDOW_START_ET = (8, 0)   # 7:00 AM CT
WINDOW_END_ET = (17, 0)    # 4:00 PM CT (exclusive)

_CALENDAR_PATH = Path(__file__).parent / "contracts/xnys_2020_2028_v1.json"
_SESSIONS: dict[str, tuple[str, str]] | None = None


def sessions() -> dict[str, tuple[str, str]]:
    """XNYS sessions from the pinned contract: date -> (open UTC ISO, close UTC ISO)."""
    global _SESSIONS
    if _SESSIONS is None:
        data = json.loads(_CALENDAR_PATH.read_text(encoding="utf-8"))
        _SESSIONS = {d: (o, c) for d, o, c in data["sessions"]}
    return _SESSIONS


SCHEMA = """
CREATE TABLE IF NOT EXISTS intraday_bars (
    ticker      TEXT NOT NULL,
    feed        TEXT NOT NULL,
    ts          TEXT NOT NULL,
    session     TEXT NOT NULL,
    open        REAL NOT NULL,
    high        REAL NOT NULL,
    low         REAL NOT NULL,
    close       REAL NOT NULL,
    volume      REAL NOT NULL,
    vwap        REAL,
    trade_count INTEGER,
    fetched_at  TEXT NOT NULL,
    PRIMARY KEY (ticker, feed, ts)
);
CREATE INDEX IF NOT EXISTS idx_intraday_bars_session ON intraday_bars (session, ticker, feed);
"""


def ensure_schema(conn: sqlite3.Connection) -> None:
    conn.executescript(SCHEMA)


@dataclass(frozen=True)
class Bar:
    ts: datetime  # bar start, aware UTC
    open: float
    high: float
    low: float
    close: float
    volume: float
    vwap: float | None = None
    trade_count: int | None = None


def in_window(ts_utc: datetime) -> bool:
    local = ts_utc.astimezone(ET)
    hm = (local.hour, local.minute)
    return WINDOW_START_ET <= hm < WINDOW_END_ET


def session_of(ts_utc: datetime) -> str:
    return ts_utc.astimezone(ET).date().isoformat()


def _iso_minute(ts_utc: datetime) -> str:
    return ts_utc.astimezone(timezone.utc).replace(second=0, microsecond=0).isoformat()


def upsert(conn: sqlite3.Connection, ticker: str, feed: str, bars: list[Bar], *, fetched_at: datetime) -> tuple[int, int]:
    """Upsert bars inside the display window; returns (written, skipped_outside_window)."""
    if feed not in FEEDS:
        raise ValueError(f"unknown feed {feed!r}")
    stamp = fetched_at.astimezone(timezone.utc).isoformat()
    written = skipped = 0
    for b in bars:
        if not in_window(b.ts):
            skipped += 1
            continue
        conn.execute(
            "INSERT OR REPLACE INTO intraday_bars "
            "(ticker, feed, ts, session, open, high, low, close, volume, vwap, trade_count, fetched_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (ticker, feed, _iso_minute(b.ts), session_of(b.ts), b.open, b.high, b.low, b.close, b.volume,
             b.vwap, b.trade_count, stamp),
        )
        written += 1
    return written, skipped


def last_ts(conn: sqlite3.Connection, ticker: str, feed: str) -> str | None:
    row = conn.execute("SELECT MAX(ts) FROM intraday_bars WHERE ticker = ? AND feed = ?", (ticker, feed)).fetchone()
    return row[0] if row and row[0] else None


def read_session(conn: sqlite3.Connection, ticker: str, session: str, feed: str = "sip") -> list[dict]:
    cur = conn.execute(
        "SELECT ts, open, high, low, close, volume, vwap, trade_count FROM intraday_bars "
        "WHERE ticker = ? AND feed = ? AND session = ? ORDER BY ts",
        (ticker, feed, session),
    )
    cols = [d[0] for d in cur.description]
    return [dict(zip(cols, r)) for r in cur.fetchall()]


def gap_check(conn: sqlite3.Connection, ticker: str, session: str, feed: str = "sip",
              *, min_coverage: float = 0.98, tolerance: float = 0.005) -> dict:
    """Regular-session completeness and agreement with the stored daily bar.

    coverage = minutes with a bar / scheduled minutes (half-days use the calendar's close).
    contained = the session's 1-minute high/low lie within the daily bar's high/low ± tolerance.
    Daily bars are split/dividend adjusted like Alpaca's `adjustment=all`, so they compare directly.
    """
    cal = sessions().get(session)
    if cal is None:
        return {"session": session, "ticker": ticker, "status": "not_a_session"}
    open_s, close_s = (datetime.fromisoformat(x.replace("Z", "+00:00")) for x in cal)
    scheduled = int((close_s - open_s).total_seconds() // 60)
    row = conn.execute(
        "SELECT COUNT(1), MIN(low), MAX(high), SUM(volume) FROM intraday_bars "
        "WHERE ticker = ? AND feed = ? AND ts >= ? AND ts < ?",
        (ticker, feed, _iso_minute(open_s), _iso_minute(close_s)),
    ).fetchone()
    n, lo, hi, vol = (row[0] or 0), row[1], row[2], row[3]
    daily = conn.execute(
        "SELECT high, low FROM price_bars WHERE tenant_id = 'default' AND ticker = ? AND timeframe = '1d' "
        "AND timestamp = ?",
        (ticker, f"{session}T00:00:00+00:00"),
    ).fetchone()
    coverage = n / scheduled if scheduled else 0.0
    contained = None
    if daily and lo is not None and hi is not None:
        d_hi, d_lo = float(daily[0]), float(daily[1])
        contained = hi <= d_hi * (1 + tolerance) and lo >= d_lo * (1 - tolerance)
    ok = coverage >= min_coverage and contained is not False
    return {
        "session": session, "ticker": ticker, "feed": feed, "scheduled_minutes": scheduled, "minutes": n,
        "coverage": round(coverage, 4), "contained_in_daily": contained, "daily_bar": bool(daily),
        "volume": vol, "status": "ok" if ok else "gap",
    }
