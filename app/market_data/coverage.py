"""Durable data subscriptions, separate from ranking/trading admission.

The existing daily downloader consumes these symbols. Failed synchronization leaves
last-known coverage intact; removing coverage never deletes price history.
"""
from __future__ import annotations
import re
import sqlite3
from datetime import datetime, timezone

_SYMBOL = re.compile(r"^[A-Z][A-Z0-9.-]{0,14}$")


def normalize_symbols(values: list[str]) -> list[str]:
    if not isinstance(values, list) or len(values) > 10000:
        raise ValueError("expected at most 10000 symbols")
    if any(not isinstance(s, str) or not _SYMBOL.fullmatch(s.strip().upper()) for s in values):
        raise ValueError("invalid security symbol")
    return sorted({s.strip().upper().replace('.', '-') for s in values})


def replace_coverage(conn: sqlite3.Connection, symbols: list[str]) -> None:
    symbols = normalize_symbols(symbols)
    if coverage_symbols(conn) == symbols:
        return
    with conn:
        conn.execute('''CREATE TABLE IF NOT EXISTS market_data_coverage (
            ticker TEXT PRIMARY KEY, requested_at TEXT NOT NULL)''')
        conn.execute('DELETE FROM market_data_coverage')
        now = datetime.now(timezone.utc).isoformat()
        conn.executemany('INSERT INTO market_data_coverage VALUES (?, ?)', [(s, now) for s in symbols])


def coverage_symbols(conn: sqlite3.Connection) -> list[str]:
    try:
        return [r[0] for r in conn.execute('SELECT ticker FROM market_data_coverage ORDER BY ticker')]
    except sqlite3.OperationalError as exc:
        if 'no such table' in str(exc):
            return []
        raise


def core_symbols() -> list[str]:
    from app.core.target_stocks import get_target_stocks
    from app.core.active_universe import get_consumer_universe_tickers
    from app.research_publication.live_universe import live_universe
    return normalize_symbols(list(set(get_target_stocks()) | set(get_consumer_universe_tickers()) | set(live_universe())))


def observations(conn: sqlite3.Connection, symbols: list[str]) -> list[dict]:
    from app.internal_read_v1.chart_market import load_company_profile_json
    now = datetime.now(timezone.utc).isoformat()
    result = []
    for symbol in normalize_symbols(symbols):
        row = conn.execute('''SELECT timestamp, close, timeframe FROM price_bars
            WHERE tenant_id = 'default' AND ticker = ? AND timestamp <= ? AND close > 0
            ORDER BY timestamp DESC LIMIT 1''', (symbol, now)).fetchone()
        history = conn.execute('''SELECT MAX(timestamp), COUNT(*) FROM price_bars
            WHERE tenant_id = 'default' AND ticker = ? AND timeframe = '1d' AND timestamp <= ?''', (symbol, now)).fetchone()
        result.append(dict(symbol=symbol, price=float(row[1]) if row else None,
                           observedAt=row[0] if row else None, timeframe=row[2] if row else None,
                           source='alpha-engine', feed='price_bars',
                           historyThrough=history[0], historyBars=history[1],
                           researchAvailable=bool(load_company_profile_json(symbol)),
                           ingestion=ingestion_health(conn, symbol)))
    return result


def record_ingestion(conn: sqlite3.Connection, symbols: list[str], successful: set[str]) -> None:
    """Persist downloader outcomes, including failures, without touching last-known bars."""
    now = datetime.now(timezone.utc).isoformat()
    with conn:
        conn.execute('''CREATE TABLE IF NOT EXISTS market_data_ingestion (
            ticker TEXT PRIMARY KEY, last_attempt_at TEXT, last_success_at TEXT, last_error TEXT)''')
        for symbol in symbols:
            ok = symbol in successful
            conn.execute('''INSERT INTO market_data_ingestion VALUES (?, ?, ?, ?)
                ON CONFLICT(ticker) DO UPDATE SET last_attempt_at=excluded.last_attempt_at,
                last_success_at=COALESCE(excluded.last_success_at, market_data_ingestion.last_success_at),
                last_error=excluded.last_error''', (symbol, now, now if ok else None, None if ok else 'provider_returned_no_valid_bars'))


def ingestion_health(conn: sqlite3.Connection, symbol: str) -> dict:
    try:
        row = conn.execute('SELECT last_attempt_at, last_success_at, last_error FROM market_data_ingestion WHERE ticker=?', (symbol,)).fetchone()
        return dict(lastAttemptAt=row[0], lastSuccessAt=row[1], lastError=row[2]) if row else {}
    except sqlite3.OperationalError as exc:
        if 'no such table' in str(exc):
            return {}
        raise


# ── One-minute research coverage (CadenceDesk users' own stocks) ────────────────────────────────────────────
# One shared list from Trading Platform (no user identities), stored apart from daily coverage. The intraday job
# fetches the core day-trading universe plus these, capped, so cost stays bounded whatever is requested.

def intraday_cap() -> int:
    import os
    try:
        n = int(os.environ.get("ALPHA_INTRADAY_COVERAGE_MAX", "50"))
    except ValueError:
        return 50
    return n if 0 <= n <= 500 else 50


def replace_intraday_coverage(conn: sqlite3.Connection, symbols: list[str]) -> list[str]:
    """Stores the requested list in the order given (most-requested first), capped; returns what is stored."""
    if not isinstance(symbols, list):
        raise ValueError("intraday_symbols must be a list")
    ordered = list(dict.fromkeys(normalize_symbols([s])[0] for s in symbols))[: intraday_cap()]
    with conn:
        conn.execute("""CREATE TABLE IF NOT EXISTS intraday_research_coverage (
            ticker TEXT PRIMARY KEY, rank INTEGER NOT NULL, requested_at TEXT NOT NULL)""")
        if intraday_coverage_symbols(conn) == ordered:
            return ordered
        conn.execute("DELETE FROM intraday_research_coverage")
        now = datetime.now(timezone.utc).isoformat()
        conn.executemany("INSERT INTO intraday_research_coverage VALUES (?, ?, ?)", [(s, i, now) for i, s in enumerate(ordered)])
    return ordered


def intraday_coverage_symbols(conn: sqlite3.Connection) -> list[str]:
    try:
        return [r[0] for r in conn.execute("SELECT ticker FROM intraday_research_coverage ORDER BY rank")]
    except sqlite3.OperationalError as exc:
        if "no such table" in str(exc):
            return []
        raise
