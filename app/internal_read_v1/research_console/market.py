"""Stock universe, latest prices, timeframes, and stored OHLCV bars."""

from __future__ import annotations

import sqlite3
from typing import Any

from app.internal_read_v1.research_console.common import (
    STALE_HOURS,
    bounds,
    classify,
    empty_page,
    envelope,
    fetch_all,
    fetch_one,
    page_dict,
    table_present,
)


def _hours(timeframe: str) -> float:
    if timeframe in {"1m", "5m", "15m"}:
        return 6
    if timeframe in {"1h", "60m"}:
        return 48
    return STALE_HOURS["price_bars"]


def _latest(conn, tenant_id, timeframe, ticker, limit, offset):
    if not table_present(conn, "price_bars"):
        return empty_page("unavailable", limit, offset)
    ticker_sql = "AND ticker = ?" if ticker else ""
    bind = (tenant_id, timeframe, ticker) if ticker else (tenant_id, timeframe)
    counted = fetch_one(
        conn,
        f"""
        SELECT COUNT(*) AS n FROM (
          SELECT ticker FROM price_bars
          WHERE tenant_id = ? AND timeframe = ? {ticker_sql}
          GROUP BY ticker
        )
        """,
        bind,
    )
    if counted is None:
        return empty_page("unavailable", limit, offset)
    total = int(counted.get("n") or 0)
    rows = fetch_all(
        conn,
        f"""
        SELECT ticker, timeframe, timestamp, open, high, low, close, volume
        FROM price_bars AS bar
        WHERE tenant_id = ? AND timeframe = ? {ticker_sql}
          AND timestamp = (
            SELECT MAX(timestamp) FROM price_bars
            WHERE tenant_id = bar.tenant_id AND ticker = bar.ticker AND timeframe = bar.timeframe
          )
        ORDER BY ticker LIMIT ? OFFSET ?
        """,
        (*bind, limit, offset),
    )
    if rows is None:
        return empty_page("unavailable", limit, offset)
    as_of = None
    if total:
        newest = fetch_one(
            conn,
            f"SELECT MAX(timestamp) AS as_of FROM price_bars WHERE tenant_id = ? AND timeframe = ? {ticker_sql}",
            bind,
        )
        as_of = None if newest is None else newest.get("as_of")
    return page_dict(
        dataset_status=classify(total, as_of, stale_after_hours=_hours(timeframe)),
        as_of=as_of,
        total=total,
        limit=limit,
        offset=offset,
        rows=rows,
    )


def _bars(conn, tenant_id, ticker, timeframe):
    if not ticker:
        return {"dataset_status": "empty", "ticker": None, "timeframe": timeframe, "rows": []}
    rows = fetch_all(
        conn,
        """
        SELECT timestamp, open, high, low, close, volume
        FROM price_bars
        WHERE tenant_id = ? AND ticker = ? AND timeframe = ?
        ORDER BY timestamp DESC LIMIT 260
        """,
        (tenant_id, ticker, timeframe),
    )
    if rows is None:
        return {"dataset_status": "unavailable", "ticker": ticker, "timeframe": timeframe, "rows": []}
    ordered = list(reversed(rows))
    as_of = ordered[-1]["timestamp"] if ordered else None
    return {
        "dataset_status": classify(len(ordered), as_of, stale_after_hours=_hours(timeframe)),
        "ticker": ticker,
        "timeframe": timeframe,
        "as_of": as_of,
        "rows": ordered,
    }


def build_market(
    conn: sqlite3.Connection,
    *,
    tenant_id: str = "default",
    ticker: str | None = None,
    timeframe: str | None = None,
    limit: int | None = 25,
    offset: int | None = 0,
    **_unused: Any,
) -> dict[str, Any]:
    limit, offset = bounds(limit, offset)
    frame = (timeframe or "1d").strip() or "1d"
    symbol = (ticker or "").strip().upper()
    prices = _latest(conn, tenant_id, frame, symbol, limit, offset)
    if table_present(conn, "price_bars"):
        frames = fetch_all(
            conn,
            """
            SELECT timeframe, COUNT(*) AS row_count,
                   MIN(timestamp) AS coverage_start, MAX(timestamp) AS coverage_end
            FROM price_bars WHERE tenant_id = ? GROUP BY timeframe ORDER BY timeframe
            """,
            (tenant_id,),
        )
    else:
        frames = None
    if frames is None:
        timeframes = {"dataset_status": "unavailable", "rows": []}
    else:
        for row in frames:
            row["dataset_status"] = classify(
                int(row["row_count"]), row.get("coverage_end"), stale_after_hours=_hours(str(row["timeframe"]))
            )
        if not frames:
            frame_status = "empty"
        elif any(row["dataset_status"] == "stale" for row in frames):
            frame_status = "stale"
        else:
            frame_status = "current"
        timeframes = {"dataset_status": frame_status, "rows": frames}
    if not symbol and table_present(conn, "price_bars"):
        first = fetch_one(
            conn,
            "SELECT ticker FROM price_bars WHERE tenant_id = ? AND timeframe = ? ORDER BY ticker LIMIT 1",
            (tenant_id, frame),
        )
        symbol = "" if not first else str(first.get("ticker") or "")
    return envelope(
        "market",
        selected_ticker=symbol or None,
        selected_timeframe=frame,
        prices=prices,
        timeframes=timeframes,
        bars=_bars(conn, tenant_id, symbol, frame),
    )
