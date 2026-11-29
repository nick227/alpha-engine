"""Daily-bar persistence shared by the live and research refresh jobs."""
from __future__ import annotations

import sqlite3

TENANT = "default"
REL_EPS = 1e-9


def upsert_daily_bars(conn: sqlite3.Connection, ticker: str, rows: list[tuple]) -> tuple[int, int, int]:
    """Upsert canonical daily bars [(ts, o, h, l, c, v)] sorted ascending; returns (inserted, corrected, unchanged).

    One row per session: legacy rows use several timestamp formats for the same date. The row that
    already represents a date (canonical format preferred) is updated in place; a canonical row is
    inserted only for new dates. Never deletes rows.
    """
    if not rows:
        return 0, 0, 0
    by_date: dict[str, tuple[str, tuple]] = {}
    for r in conn.execute(
        "SELECT timestamp, open, high, low, close, volume FROM price_bars "
        "WHERE tenant_id = ? AND ticker = ? AND timeframe = '1d' AND timestamp >= ?",
        (TENANT, ticker, rows[0][0][:10]),
    ):
        d = str(r[0])[:10]
        if d not in by_date or str(r[0]).endswith("T00:00:00+00:00"):
            by_date[d] = (str(r[0]), tuple(r[1:]))
    inserted = corrected = unchanged = 0
    for row in rows:
        key, old = by_date.get(row[0][:10], (row[0], None))
        if old is None:
            inserted += 1
        elif any(abs(float(a) - b) > REL_EPS * max(1.0, abs(b)) for a, b in zip(old, row[1:])):
            corrected += 1
        else:
            unchanged += 1
            continue
        conn.execute(
            "INSERT OR REPLACE INTO price_bars (tenant_id, ticker, timeframe, timestamp, open, high, low, close, volume) "
            "VALUES (?, ?, '1d', ?, ?, ?, ?, ?, ?)",
            (TENANT, ticker, key, *row[1:]),
        )
    return inserted, corrected, unchanged


def last_bar_dates(conn: sqlite3.Connection, tickers: list[str]) -> dict[str, str]:
    out: dict[str, str] = {}
    for i in range(0, len(tickers), 500):
        chunk = tickers[i:i + 500]
        marks = ",".join("?" * len(chunk))
        for t, ts in conn.execute(
            f"SELECT ticker, MAX(timestamp) FROM price_bars WHERE tenant_id = ? AND timeframe = '1d' "
            f"AND close > 0 AND ticker IN ({marks}) GROUP BY ticker",
            (TENANT, *chunk),
        ):
            out[str(t)] = str(ts)[:10]
    return out
