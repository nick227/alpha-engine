"""Data-quality checks for one-minute bars, per ticker and session.

A session is
  ok       every OHLC bar is internally consistent and >= MIN_COVERAGE of scheduled regular minutes have a bar;
  gap      consistent, but minutes are missing (thin trading or a feed gap);
  invalid  at least one bar breaks OHLC consistency, has a non-positive price, or is duplicated / out of order;
  reference_mismatch  the bars are consistent but the session's 1-minute high or low lies outside the stored daily
           bar (± tolerance): the two sources disagree (often a different dividend-adjustment basis in the daily
           store), so neither is silently trusted;
  missing  a scheduled session with no bars at all.
"""
from __future__ import annotations

import sqlite3
from datetime import datetime
from typing import Callable, Iterable

from app.market_data import intraday_bars as store

MIN_COVERAGE = 0.98
DAILY_TOLERANCE = 0.005

DailyLookup = Callable[[str, str], tuple[float, float] | None]  # (ticker, session) -> (high, low)


def _utc(x: str) -> datetime:
    return datetime.fromisoformat(x.replace("Z", "+00:00"))


def session_quality(bars: list[dict], session: str, *, daily: tuple[float, float] | None = None) -> dict:
    cal = store.sessions().get(session)
    if cal is None:
        return {"session": session, "status": "not_a_session"}
    open_s, close_s = (_utc(x) for x in cal)
    scheduled = int((close_s - open_s).total_seconds() // 60)
    rth = [b for b in bars if open_s <= _utc(b["ts"]) < close_s]
    bad = [b["ts"] for b in bars
           if min(b["open"], b["high"], b["low"], b["close"]) <= 0
           or b["low"] > min(b["open"], b["close"]) + 1e-9 or b["high"] < max(b["open"], b["close"]) - 1e-9]
    ts = [b["ts"] for b in bars]
    duplicates = len(ts) - len(set(ts))
    out_of_order = sum(1 for a, b in zip(ts, ts[1:]) if b <= a)
    zero_volume = sum(1 for b in rth if not b["volume"])
    coverage = len({b["ts"] for b in rth}) / scheduled if scheduled else 0.0
    contained = None
    if daily and rth:
        hi, lo = max(b["high"] for b in rth), min(b["low"] for b in rth)
        contained = hi <= daily[0] * (1 + DAILY_TOLERANCE) and lo >= daily[1] * (1 - DAILY_TOLERANCE)
    if not bars:
        status = "missing"
    elif bad or duplicates or out_of_order:
        status = "invalid"
    elif contained is False:
        status = "reference_mismatch"
    elif coverage < MIN_COVERAGE:
        status = "gap"
    else:
        status = "ok"
    return {"session": session, "status": status, "scheduled_minutes": scheduled, "regular_minutes": len(rth),
            "coverage": round(coverage, 4), "bad_bars": len(bad), "duplicates": duplicates, "out_of_order": out_of_order,
            "zero_volume_minutes": zero_volume, "contained_in_daily": contained}


def report(conn: sqlite3.Connection, tickers: Iterable[str], start: str, end: str, *, feed: str = "sip",
           daily: DailyLookup | None = None, worst: int = 20) -> dict:
    """Quality over every scheduled session in [start, end] for each ticker."""
    days = [d for d in sorted(store.sessions()) if start <= d <= end]
    per_ticker: dict[str, dict] = {}
    problems: list[dict] = []
    for t in tickers:
        counts = {"ok": 0, "gap": 0, "invalid": 0, "reference_mismatch": 0, "missing": 0}
        coverage_sum = 0.0
        for d in days:
            q = session_quality(store.read_session(conn, t, d, feed), d, daily=daily(t, d) if daily else None)
            counts[q["status"]] = counts.get(q["status"], 0) + 1
            coverage_sum += q.get("coverage", 0.0)
            if q["status"] != "ok":
                problems.append({"ticker": t, **q})
        per_ticker[t] = {**counts, "mean_coverage": round(coverage_sum / len(days), 4) if days else None}
    problems.sort(key=lambda q: ({"invalid": 0, "missing": 1, "reference_mismatch": 2, "gap": 3}.get(q["status"], 4), q.get("coverage", 0)))
    totals = {k: sum(v[k] for v in per_ticker.values()) for k in ("ok", "gap", "invalid", "reference_mismatch", "missing")}
    return {"start": start, "end": end, "feed": feed, "sessions": len(days), "tickers": list(per_ticker),
            "totals": totals, "per_ticker": per_ticker, "worst": problems[:worst],
            "rules": {"min_coverage": MIN_COVERAGE, "daily_tolerance": DAILY_TOLERANCE}}


def daily_from_alpha_db(path: str) -> DailyLookup:
    """Daily high/low from Alpha Engine's price_bars (split-adjusted, like Alpaca adjustment=all). Each ticker's
    bars are read once and kept (one query per ticker, not per session)."""
    conn = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
    cache: dict[str, dict[str, tuple[float, float]]] = {}

    def lookup(ticker: str, session: str) -> tuple[float, float] | None:
        if ticker not in cache:
            rows = conn.execute("SELECT timestamp, high, low FROM price_bars WHERE tenant_id = 'default' AND ticker = ? "
                                "AND timeframe = '1d' AND timestamp LIKE '____-__-__T00:00:00+00:00'", (ticker,))
            cache[ticker] = {ts[:10]: (float(h), float(lo)) for ts, h, lo in rows}
        return cache[ticker].get(session)
    return lookup
