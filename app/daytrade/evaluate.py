"""Replays the v1 setups over stored 1-minute bars in session order, and summarises the results as evidence.

Strictly chronological: a session's prior (yesterday's levels, typical day) and its evidence come only from
earlier sessions. Results are a backtest (`evidence_kind: backtest`) and are never merged with live forward
results (`source=live`), per docs/contracts/OUTPUTS.md §2.
"""
from __future__ import annotations

import math
import sqlite3
from dataclasses import asdict
from datetime import datetime
from typing import Iterable

from app.daytrade import setups as S
from app.market_data import intraday_bars as store

BREAKEVEN_HIT_RATE = 1 / (1 + S.REWARD_R)  # a 2R goal against a 1R stop breaks even at 33% (before friction)


def clock_for(session: str) -> S.SessionClock | None:
    cal = store.sessions().get(session)
    if cal is None:
        return None
    o, c = (datetime.fromisoformat(x.replace("Z", "+00:00")) for x in cal)
    return S.SessionClock(session, o, c)


def stored_sessions(conn: sqlite3.Connection, ticker: str, feed: str = "sip") -> list[str]:
    rows = conn.execute("SELECT DISTINCT session FROM intraday_bars WHERE ticker = ? AND feed = ? ORDER BY session",
                        (ticker, feed)).fetchall()
    cal = store.sessions()
    return [r[0] for r in rows if r[0] in cal]


def replay_ticker(conn: sqlite3.Connection, ticker: str, *, feed: str = "sip", setups: Iterable[str] = S.SETUPS,
                  until: str | None = None) -> list[dict]:
    """One row per (session, setup). The first sessions have no prior and are skipped for history-based setups."""
    rows: list[dict] = []
    history: list[dict] = []
    calendar = sorted(store.sessions())
    previous = {d: calendar[i - 1] for i, d in enumerate(calendar) if i}
    last = None
    for session in stored_sessions(conn, ticker, feed):
        if until and session > until:
            break
        clock = clock_for(session)
        bars = store.read_session(conn, ticker, session, feed)
        # A missing session would make an older day pose as "yesterday": no prior then, never a guess.
        prior = S.prior_from_history(history) if last == previous.get(session) else None
        for setup in setups:
            o = S.replay(setup, bars, prior, clock)
            rows.append(row(ticker, session, o))
        summary = S.summarize(S.regular(bars, clock))
        if summary:
            history.append(summary)
            last = session
    return rows


def row(ticker: str, session: str, o: S.Outcome) -> dict:
    d = asdict(o)
    for k in ("triggered_at", "exited_at"):
        d[k] = d[k].isoformat() if d[k] else None
    return {"ticker": ticker, "session": session, **d}


def wilson_lower(k: int, n: int, z: float = 1.96) -> float | None:
    if n == 0:
        return None
    p = k / n
    den = 1 + z * z / n
    centre = p + z * z / (2 * n)
    spread = z * math.sqrt(p * (1 - p) / n + z * z / (4 * n * n))
    return (centre - spread) / den


def evidence(rows: list[dict], *, before: str | None = None) -> dict:
    """Summary of resolved triggers in rows (optionally only sessions before `before`)."""
    use = [r for r in rows if (before is None or r["session"] < before) and r["result"] in ("goal", "stopped", "closed_out")]
    seen = [r for r in rows if before is None or r["session"] < before]
    sessions = {r["session"] for r in seen}
    stock_days = {(r.get("ticker"), r["session"]) for r in seen}
    n = len(use)
    wins = sum(1 for r in use if r["r"] > 0)
    goals = sum(1 for r in use if r["result"] == "goal")
    total_r = sum(r["r"] for r in use)
    lower = wilson_lower(wins, n)
    return {
        "n": n,
        "sessions_seen": len(sessions),
        "independent_sessions": len({r["session"] for r in use}),
        "stock_days": len(stock_days),
        "trigger_rate": round(n / len(stock_days), 4) if stock_days else None,  # triggers per stock per session
        "hit_rate": round(wins / n, 4) if n else None,
        "goal_rate": round(goals / n, 4) if n else None,
        "hit_rate_lower95": round(lower, 4) if lower is not None else None,
        "baseline": round(BREAKEVEN_HIT_RATE, 4),
        "baseline_kind": "breakeven_for_2R_goal",
        "avg_r": round(total_r / n, 4) if n else None,
        "total_r": round(total_r, 2),
        "worst_streak": _worst_streak(use),
        "friction_per_share": S.FRICTION_PER_SHARE,
        "evidence_kind": "backtest",
        "validated": False,  # only forward (live) results can validate, OUTPUTS.md §5
    }


def _worst_streak(rows: list[dict]) -> int:
    worst = cur = 0
    for r in sorted(rows, key=lambda x: (x["session"], x["triggered_at"] or "")):
        cur = cur + 1 if r["r"] <= 0 else 0
        worst = max(worst, cur)
    return worst
