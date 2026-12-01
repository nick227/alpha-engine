"""Survivorship-free, point-in-time research data (local research lab only).

Source: Polygon grouped daily bars — every US-listed ticker that traded on a date, as of that date, so
stocks that later delisted are present on the days they traded (no survivorship by construction).
Ticker reference data (type, active/delisted) classifies common stocks. Stored in a dedicated warehouse
(`~/alpha-research/warehouse/pit.db`), never production. Resumable; paced to the plan's 5 requests/min.

    python -m app.research.pit_data download --start 2024-12-02 --end 2026-11-27
    python -m app.research.pit_data probe --day 2022-06-15 --tickers SIVB,FRC,BBBY
    python -m app.research.pit_data status
"""
from __future__ import annotations

import argparse
import json
import os
import re
import sqlite3
import time
import urllib.error
import urllib.request
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any

WAREHOUSE = Path(os.path.expanduser("~/alpha-research/warehouse/pit.db"))
ENV_FILE = Path(os.path.expanduser("~/web/alpha-trading-platform/alpha-engine/.env"))
PACE_SECONDS = 12.5
BASE = "https://api.polygon.io"

DDL = """
CREATE TABLE IF NOT EXISTS pit_bars (
    d TEXT NOT NULL, ticker TEXT NOT NULL, o REAL, h REAL, l REAL, c REAL NOT NULL, v REAL, vw REAL, n INTEGER,
    PRIMARY KEY (d, ticker)) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS idx_pit_bars_ticker ON pit_bars(ticker, d);
CREATE TABLE IF NOT EXISTS pit_days (d TEXT PRIMARY KEY, rows INTEGER NOT NULL, fetched_at TEXT NOT NULL, status TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS pit_tickers (
    ticker TEXT NOT NULL, type TEXT, active INTEGER, delisted_utc TEXT, name TEXT, primary_exchange TEXT,
    cik TEXT, PRIMARY KEY (ticker, active, delisted_utc));
"""


def _key() -> str:
    key = os.environ.get("POLYGON_API_KEY", "").strip()
    if not key and ENV_FILE.is_file():
        for line in ENV_FILE.read_text().splitlines():
            m = re.match(r"^POLYGON_API_KEY=(.*)$", line.strip())
            if m:
                key = m.group(1).strip().strip('"').strip("'")
    if not key:
        raise SystemExit("POLYGON_API_KEY not set")
    return key


def _redact(text: str) -> str:
    return re.sub(r"apiKey=[^&\s\"']+", "apiKey=<redacted>", str(text))


def _get(url: str, key: str, *, retries: int = 6) -> dict[str, Any]:
    sep = "&" if "?" in url else "?"
    for attempt in range(retries):
        try:
            req = urllib.request.Request(f"{url}{sep}apiKey={key}", headers={"User-Agent": "research-client/1"})
            with urllib.request.urlopen(req, timeout=60) as r:
                return json.loads(r.read())
        except urllib.error.HTTPError as e:
            if e.code == 429:
                time.sleep(20 * (attempt + 1))
                continue
            raise RuntimeError(_redact(f"HTTP {e.code}: {e.read()[:200]!r}")) from None
        except Exception as e:  # network
            time.sleep(10 * (attempt + 1))
            last = _redact(str(e))
    raise RuntimeError(f"giving up: {last if 'last' in dir() else 'rate limited'}")


def connect() -> sqlite3.Connection:
    WAREHOUSE.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(WAREHOUSE), timeout=60)
    conn.executescript(DDL)
    return conn


def download_tickers(conn: sqlite3.Connection, key: str, log=print) -> int:
    """Common stocks, active and delisted (Polygon reference). Paged; paced."""
    n = 0
    for active in ("true", "false"):
        url = f"{BASE}/v3/reference/tickers?market=stocks&type=CS&active={active}&limit=1000"
        while url:
            page = _get(url, key)
            rows = [(r["ticker"], r.get("type"), int(bool(r.get("active"))), r.get("delisted_utc") or "",
                     r.get("name"), r.get("primary_exchange"), r.get("cik")) for r in page.get("results", [])]
            with conn:
                conn.executemany("INSERT OR REPLACE INTO pit_tickers VALUES (?,?,?,?,?,?,?)", rows)
            n += len(rows)
            log(f"tickers active={active}: +{len(rows)} (total {n})")
            nxt = page.get("next_url")
            url = nxt.split("&apiKey=")[0] if nxt else None
            time.sleep(PACE_SECONDS)
    return n


def download_days(conn: sqlite3.Connection, key: str, start: date, end: date, log=print,
                  pace: float = PACE_SECONDS) -> int:
    have = {r[0] for r in conn.execute("SELECT d FROM pit_days WHERE status IN ('ok', 'holiday')")}
    d, done = end, 0
    days = []
    while d >= start:
        if d.weekday() < 5 and d.isoformat() not in have:
            days.append(d)
        d -= timedelta(days=1)
    for d in days:  # newest first: the most recent data is useful soonest
        page = _get(f"{BASE}/v2/aggs/grouped/locale/us/market/stocks/{d.isoformat()}?adjusted=true", key)
        res = page.get("results") or []
        rows = [(d.isoformat(), r["T"], r.get("o"), r.get("h"), r.get("l"), r["c"], r.get("v"), r.get("vw"), r.get("n"))
                for r in res if r.get("c")]
        with conn:
            conn.executemany("INSERT OR REPLACE INTO pit_bars VALUES (?,?,?,?,?,?,?,?,?)", rows)
            conn.execute("INSERT OR REPLACE INTO pit_days VALUES (?,?,?,?)",
                         (d.isoformat(), len(rows), datetime.now(timezone.utc).isoformat(), "ok" if rows else "holiday"))
        done += 1
        log(f"{d}: {len(rows)} bars ({done}/{len(days)})")
        time.sleep(pace)
    return done


def probe(key: str, day: str, tickers: list[str]) -> dict[str, Any]:
    """Entitlement and survivorship check: is `day` reachable on this key, and do `tickers` (names that later
    delisted) appear in that day's grouped bars? Stores nothing."""
    try:
        page = _get(f"{BASE}/v2/aggs/grouped/locale/us/market/stocks/{day}?adjusted=true", key, retries=1)
    except RuntimeError as exc:
        return {"day": day, "authorized": False, "error": str(exc)[:200]}
    got = {r["T"]: r.get("c") for r in page.get("results") or []}
    return {"day": day, "authorized": True, "bars": len(got), "present": {t: got.get(t) for t in tickers}}


def status(conn: sqlite3.Connection) -> dict[str, Any]:
    r = conn.execute("SELECT COUNT(*), MIN(d), MAX(d), SUM(rows) FROM pit_days WHERE status = 'ok'").fetchone()
    t = conn.execute("SELECT COUNT(*), SUM(active = 0) FROM pit_tickers").fetchone()
    return {"days": r[0], "first": r[1], "last": r[2], "bars": r[3], "tickers": t[0], "delisted_tickers": t[1]}


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    dl = sub.add_parser("download")
    dl.add_argument("--start", required=True)
    dl.add_argument("--end", required=True)
    dl.add_argument("--skip-tickers", action="store_true")
    dl.add_argument("--pace", type=float, default=PACE_SECONDS, help="seconds between requests (paid plans: ~0.2)")
    pr = sub.add_parser("probe")
    pr.add_argument("--day", required=True)
    pr.add_argument("--tickers", default="SIVB,FRC,BBBY")
    sub.add_parser("status")
    a = ap.parse_args()
    conn = connect()
    if a.cmd == "download":
        key = _key()
        log = lambda m: print(m, flush=True)  # noqa: E731
        if not a.skip_tickers:
            download_tickers(conn, key, log)
        download_days(conn, key, date.fromisoformat(a.start), date.fromisoformat(a.end), log, pace=a.pace)
    elif a.cmd == "probe":
        print(json.dumps(probe(_key(), a.day, a.tickers.split(","))))
        return 0
    print(json.dumps(status(conn)))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
