"""Storage for the day-trade setups (TradeLoom v2). Backtest replays and forward outcomes live in separate
tables so the two kinds of evidence are never merged (docs/contracts/OUTPUTS.md §2).

    daytrade_replays      backtest: every (ticker, session, setup, version) replayed on stored SIP bars
    daytrade_dayplans     one published plan per session (the dayplan/v1 payload, frozen once written)
    daytrade_predictions  the menu items of each plan (prediction_id is stable: dp1:{session}:{ticker}:{setup}:{version})
    daytrade_outcomes     forward: each published prediction scored after its session, basis sip_final
"""
from __future__ import annotations

import json
import sqlite3
from typing import Any, Iterable

SCHEMA = """
CREATE TABLE IF NOT EXISTS daytrade_replays (
    ticker TEXT NOT NULL, session TEXT NOT NULL, setup TEXT NOT NULL, version TEXT NOT NULL,
    result TEXT NOT NULL, entry REAL, stop REAL, goal REAL, fill REAL, exit REAL, r REAL,
    triggered_at TEXT, exited_at TEXT, reason TEXT, levels TEXT, replayed_at TEXT NOT NULL,
    PRIMARY KEY (ticker, session, setup, version)
);
CREATE TABLE IF NOT EXISTS daytrade_dayplans (
    session TEXT PRIMARY KEY, generated_at TEXT NOT NULL, payload TEXT NOT NULL, payload_hash TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS daytrade_predictions (
    prediction_id TEXT PRIMARY KEY, session TEXT NOT NULL, ticker TEXT NOT NULL, setup TEXT NOT NULL,
    version TEXT NOT NULL, window_start TEXT NOT NULL, window_end TEXT NOT NULL, published_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_daytrade_predictions_session ON daytrade_predictions (session);
CREATE TABLE IF NOT EXISTS daytrade_outcomes (
    prediction_id TEXT NOT NULL, basis TEXT NOT NULL, result TEXT NOT NULL, entry REAL, stop REAL, goal REAL,
    fill REAL, exit REAL, r REAL, triggered_at TEXT, exited_at TEXT, reason TEXT, scored_at TEXT NOT NULL,
    PRIMARY KEY (prediction_id, basis)
);
"""

_REPLAY_COLS = ("ticker", "session", "setup", "version", "result", "entry", "stop", "goal", "fill", "exit", "r",
                "triggered_at", "exited_at", "reason", "levels", "replayed_at")


def ensure_schema(conn: sqlite3.Connection) -> None:
    conn.executescript(SCHEMA)


def replayed_sessions(conn: sqlite3.Connection, ticker: str, version: str) -> set[str]:
    return {r[0] for r in conn.execute("SELECT DISTINCT session FROM daytrade_replays WHERE ticker = ? AND version = ?", (ticker, version))}


def write_replays(conn: sqlite3.Connection, rows: Iterable[dict], *, version: str, at: str) -> int:
    n = 0
    for r in rows:
        levels = dict(r.get("levels") or {})
        vals = (r["ticker"], r["session"], r["setup"], version, r["result"], r.get("entry"), r.get("stop"), r.get("goal"),
                levels.get("fill"), r.get("exit"), r.get("r"), r.get("triggered_at"), r.get("exited_at"), r.get("reason"),
                json.dumps(levels, sort_keys=True), at)
        conn.execute(f"INSERT OR REPLACE INTO daytrade_replays ({', '.join(_REPLAY_COLS)}) VALUES ({', '.join('?' * len(_REPLAY_COLS))})", vals)
        n += 1
    return n


def read_replays(conn: sqlite3.Connection, *, version: str, before: str | None = None,
                 tickers: Iterable[str] | None = None, setup: str | None = None) -> list[dict]:
    q = "SELECT ticker, session, setup, result, r, triggered_at FROM daytrade_replays WHERE version = ?"
    args: list[Any] = [version]
    if before:
        q += " AND session < ?"; args.append(before)
    if setup:
        q += " AND setup = ?"; args.append(setup)
    ts = list(tickers) if tickers is not None else None
    if ts:
        q += f" AND ticker IN ({', '.join('?' * len(ts))})"; args += ts
    cur = conn.execute(q, args)
    cols = [d[0] for d in cur.description]
    return [dict(zip(cols, row)) for row in cur.fetchall()]


def read_dayplan(conn: sqlite3.Connection, session: str) -> dict | None:
    row = conn.execute("SELECT payload FROM daytrade_dayplans WHERE session = ?", (session,)).fetchone()
    return json.loads(row[0]) if row else None


def write_dayplan(conn: sqlite3.Connection, payload: dict, payload_hash: str) -> bool:
    """Frozen once written: a second publish for the same session is refused (returns False)."""
    session = payload["session"]
    if conn.execute("SELECT 1 FROM daytrade_dayplans WHERE session = ?", (session,)).fetchone():
        return False
    conn.execute("INSERT INTO daytrade_dayplans (session, generated_at, payload, payload_hash) VALUES (?, ?, ?, ?)",
                 (session, payload["generated_at"], json.dumps(payload, sort_keys=True), payload_hash))
    for t in payload["tickers"]:
        for s in t["setups"]:
            conn.execute("INSERT INTO daytrade_predictions (prediction_id, session, ticker, setup, version, window_start, "
                         "window_end, published_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                         (s["prediction_id"], session, t["ticker"], s["setup_id"], s["version"], s["window_start"],
                          s["window_end"], payload["generated_at"]))
    return True


def predictions_for(conn: sqlite3.Connection, session: str) -> list[dict]:
    cur = conn.execute("SELECT prediction_id, ticker, setup, version FROM daytrade_predictions WHERE session = ?", (session,))
    cols = [d[0] for d in cur.description]
    return [dict(zip(cols, row)) for row in cur.fetchall()]


def write_outcome(conn: sqlite3.Connection, prediction_id: str, o: dict, *, basis: str, at: str) -> None:
    conn.execute("INSERT OR REPLACE INTO daytrade_outcomes (prediction_id, basis, result, entry, stop, goal, fill, exit, r, "
                 "triggered_at, exited_at, reason, scored_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                 (prediction_id, basis, o["result"], o.get("entry"), o.get("stop"), o.get("goal"),
                  (o.get("levels") or {}).get("fill"), o.get("exit"), o.get("r"), o.get("triggered_at"),
                  o.get("exited_at"), o.get("reason"), at))


def read_outcomes(conn: sqlite3.Connection, session: str, basis: str = "sip_final") -> list[dict]:
    cur = conn.execute("SELECT p.prediction_id, p.ticker, p.setup, p.version, o.result, o.entry, o.stop, o.goal, o.fill, "
                       "o.exit, o.r, o.triggered_at, o.exited_at, o.reason, o.scored_at FROM daytrade_predictions p "
                       "JOIN daytrade_outcomes o ON o.prediction_id = p.prediction_id AND o.basis = ? WHERE p.session = ?",
                       (basis, session))
    cols = [d[0] for d in cur.description]
    return [dict(zip(cols, row)) for row in cur.fetchall()]


def forward_rows(conn: sqlite3.Connection, *, version: str, before: str, ticker: str | None = None,
                 setup: str | None = None, basis: str = "sip_final") -> list[dict]:
    """Scored live predictions before a session, in the shape evaluate.evidence() reads."""
    q = ("SELECT p.ticker, p.session, p.setup, o.result, o.r, o.triggered_at FROM daytrade_predictions p "
         "JOIN daytrade_outcomes o ON o.prediction_id = p.prediction_id AND o.basis = ? WHERE p.version = ? AND p.session < ?")
    args: list[Any] = [basis, version, before]
    if ticker:
        q += " AND p.ticker = ?"; args.append(ticker)
    if setup:
        q += " AND p.setup = ?"; args.append(setup)
    cur = conn.execute(q, args)
    cols = [d[0] for d in cur.description]
    return [dict(zip(cols, row)) for row in cur.fetchall()]
