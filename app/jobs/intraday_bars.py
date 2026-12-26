"""One-minute bars for the day-trading universe: backfill and nightly incremental (Alpaca historical).

Alpaca's free (Basic) market-data plan serves full-market (SIP) history since 2016 except the most
recent 15 minutes, so requests end at least 16 minutes in the past. Bars are written to
`intraday_bars` (see app.market_data.intraday_bars), never to legacy `price_bars`.

    python -m app.jobs.intraday_bars --backfill-days 365        # one-off (e.g. via railway ssh)
    python -m app.jobs.intraday_bars --incremental              # from each ticker's last stored bar
    python -m app.jobs.intraday_bars --check-days 30            # gap report only, no fetch
    ALPHA_INTRADAY_BARS_ENABLED=true                            # nightly in-process schedule

Every request failure is recorded in the status file; nothing is swallowed. The shared writer lock is
taken per ticker, so the nightly lifecycle is never blocked for the whole run.
"""
from __future__ import annotations

import argparse
import json
import logging
import os
import shutil
import sqlite3
import threading
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable, Iterable
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from app.jobs import pipeline_control
from app.market_data import intraday_bars as store

logger = logging.getLogger("intraday_bars")

BASE_URL = os.environ.get("ALPACA_DATA_BASE_URL", "https://data.alpaca.markets")
FEED = os.environ.get("ALPHA_INTRADAY_FEED", "sip")
SIP_DELAY = timedelta(minutes=16)
CHUNK = timedelta(days=5)
REQUEST_SPACING_S = float(os.environ.get("ALPHA_INTRADAY_REQUEST_SPACING_S", "0.35"))  # Basic: 200 req/min
MIN_FREE_MB = int(os.environ.get("ALPHA_INTRADAY_MIN_FREE_MB", "512"))
UTC_HOUR = int(os.environ.get("ALPHA_INTRADAY_UTC_HOUR", "23"))
LOCK_WAIT_S = float(os.environ.get("ALPHA_INTRADAY_LOCK_WAIT_S", "1800"))

Fetch = Callable[[str, datetime, datetime], list[store.Bar]]


def status_path(db_path: str) -> Path:
    return Path(db_path).resolve().parent / "intraday-bars-status.json"


def read_status(db_path: str) -> dict[str, Any] | None:
    try:
        return json.loads(status_path(db_path).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None


def _write_status(db_path: str, record: dict[str, Any]) -> None:
    p = status_path(db_path)
    tmp = p.with_suffix(".json.tmp")
    tmp.write_text(json.dumps(record, indent=2, sort_keys=True), encoding="utf-8")
    os.replace(tmp, p)


def _credentials() -> tuple[str, str]:
    key = os.environ.get("ALPACA_API_KEY") or os.environ.get("APCA_API_KEY_ID")
    secret = os.environ.get("ALPACA_API_SECRET") or os.environ.get("APCA_API_SECRET_KEY")
    if not key or not secret:
        raise RuntimeError("missing Alpaca credentials (ALPACA_API_KEY/ALPACA_API_SECRET)")
    return key, secret


def fetch_alpaca(ticker: str, start: datetime, end: datetime, *, feed: str = FEED) -> list[store.Bar]:
    """All 1-minute bars in [start, end), following next_page_token. Raises on HTTP errors."""
    key, secret = _credentials()
    headers = {"APCA-API-KEY-ID": key, "APCA-API-SECRET-KEY": secret}
    out: list[store.Bar] = []
    token: str | None = None
    while True:
        params = {"timeframe": "1Min", "start": start.isoformat().replace("+00:00", "Z"),
                  "end": end.isoformat().replace("+00:00", "Z"), "limit": 10000,
                  "adjustment": "all", "feed": feed, "sort": "asc"}
        if token:
            params["page_token"] = token
        req = Request(f"{BASE_URL}/v2/stocks/{ticker}/bars?{urlencode(params)}", headers=headers, method="GET")
        with urlopen(req, timeout=60) as resp:
            payload = json.loads(resp.read().decode("utf-8"))
        for b in payload.get("bars") or []:
            out.append(store.Bar(
                ts=datetime.fromisoformat(str(b["t"]).replace("Z", "+00:00")),
                open=float(b["o"]), high=float(b["h"]), low=float(b["l"]), close=float(b["c"]),
                volume=float(b.get("v", 0.0)), vwap=float(b["vw"]) if b.get("vw") is not None else None,
                trade_count=int(b["n"]) if b.get("n") is not None else None,
            ))
        token = payload.get("next_page_token")
        if not token:
            return out
        time.sleep(REQUEST_SPACING_S)


def _chunks(start: datetime, end: datetime) -> Iterable[tuple[datetime, datetime]]:
    cur = start
    while cur < end:
        nxt = min(cur + CHUNK, end)
        yield cur, nxt
        cur = nxt


def _acquire(db_path: str, wait_s: float):
    deadline = time.monotonic() + wait_s
    while True:
        lock = pipeline_control.try_lock(db_path)
        if lock is not None or time.monotonic() >= deadline:
            return lock
        time.sleep(10)


def run(db_path: str, *, tickers: Iterable[str] = store.UNIVERSE, start_for: Callable[[sqlite3.Connection, str], datetime],
        now: datetime | None = None, fetch: Fetch | None = None, feed: str = FEED, trigger: str = "manual",
        lock_wait_s: float = LOCK_WAIT_S) -> dict[str, Any]:
    """Fetch [start_for(ticker), now − 16 min) per ticker in 5-day chunks and upsert. Records every failure."""
    now = now or datetime.now(timezone.utc)
    end = (now - SIP_DELAY).replace(second=0, microsecond=0)
    fetch = fetch or (lambda t, s, e: fetch_alpaca(t, s, e, feed=feed))
    tickers = list(tickers)
    free_mb = int(shutil.disk_usage(Path(db_path).resolve().parent).free / (1024 * 1024))
    rec: dict[str, Any] = {"trigger": trigger, "feed": feed, "tickers": tickers, "end": end.isoformat(),
                           "free_mb": free_mb, "started_at": datetime.now(timezone.utc).isoformat(), "per_ticker": {}}
    if free_mb < MIN_FREE_MB:
        rec.update(state="skipped", reason="insufficient_storage", finished_at=datetime.now(timezone.utc).isoformat())
        _write_status(db_path, rec)
        return rec
    errors = 0
    for ticker in tickers:
        lock = _acquire(db_path, lock_wait_s)
        if lock is None:
            rec["per_ticker"][ticker] = {"state": "skipped", "reason": "writer_lock_held"}
            errors += 1
            continue
        t_rec: dict[str, Any] = {"written": 0, "outside_window": 0, "requests": 0, "errors": []}
        try:
            conn = sqlite3.connect(db_path, timeout=60, isolation_level=None)
            try:
                store.ensure_schema(conn)
                start = start_for(conn, ticker)
                t_rec["start"] = start.isoformat()
                for s, e in _chunks(start, end):
                    t_rec["requests"] += 1
                    try:
                        bars = fetch(ticker, s, e)
                    except (HTTPError, URLError, TimeoutError, OSError, ValueError, KeyError) as exc:
                        t_rec["errors"].append({"from": s.isoformat(), "to": e.isoformat(), "error": f"{type(exc).__name__}: {exc}"[:300]})
                        continue
                    conn.execute("BEGIN IMMEDIATE")
                    try:
                        w, o = store.upsert(conn, ticker, feed, bars, fetched_at=datetime.now(timezone.utc))
                        conn.execute("COMMIT")
                    except Exception:
                        conn.execute("ROLLBACK")
                        raise
                    t_rec["written"] += w
                    t_rec["outside_window"] += o
                    if REQUEST_SPACING_S > 0:
                        time.sleep(REQUEST_SPACING_S)
                t_rec["last_ts"] = store.last_ts(conn, ticker, feed)
            finally:
                conn.close()
        except Exception as exc:  # recorded, never silent
            t_rec["errors"].append({"error": f"{type(exc).__name__}: {exc}"[:300]})
        finally:
            pipeline_control._release(lock)
        t_rec["state"] = "failed" if t_rec["errors"] and not t_rec["written"] else ("partial" if t_rec["errors"] else "succeeded")
        errors += 1 if t_rec["errors"] else 0
        rec["per_ticker"][ticker] = t_rec
    rec["state"] = "succeeded" if errors == 0 else ("partial" if any(v.get("written") for v in rec["per_ticker"].values()) else "failed")
    rec["finished_at"] = datetime.now(timezone.utc).isoformat()
    _write_status(db_path, rec)
    return rec


def backfill(db_path: str, days: int, **kw) -> dict[str, Any]:
    now = kw.pop("now", None) or datetime.now(timezone.utc)
    start = (now - timedelta(days=days)).replace(hour=0, minute=0, second=0, microsecond=0)
    return run(db_path, start_for=lambda _c, _t: start, now=now, trigger=kw.pop("trigger", "backfill"), **kw)


NEW_SYMBOL_DAYS = int(os.environ.get("ALPHA_INTRADAY_NEW_SYMBOL_DAYS", "365"))


def universe(db_path: str) -> list[str]:
    """The day-trading universe, then CadenceDesk users' requested stocks (market_data.coverage, capped)."""
    from app.market_data.coverage import intraday_coverage_symbols
    try:
        conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
        try:
            extra = intraday_coverage_symbols(conn)
        finally:
            conn.close()
    except sqlite3.Error:
        extra = []
    return list(dict.fromkeys([*store.UNIVERSE, *extra]))


def incremental(db_path: str, *, default_days: int = 7, **kw) -> dict[str, Any]:
    now = kw.pop("now", None) or datetime.now(timezone.utc)
    feed = kw.get("feed", FEED)

    def start_for(conn: sqlite3.Connection, ticker: str) -> datetime:
        last = store.last_ts(conn, ticker, feed)
        if last:
            return datetime.fromisoformat(last) + timedelta(minutes=1)
        # A stock with no bars yet: the core universe catches up a week; a newly requested stock gets a year.
        days = default_days if ticker in store.UNIVERSE else NEW_SYMBOL_DAYS
        return (now - timedelta(days=days)).replace(hour=0, minute=0, second=0, microsecond=0)

    return run(db_path, start_for=start_for, now=now, trigger=kw.pop("trigger", "incremental"), **kw)


def check(db_path: str, days: int, *, tickers: Iterable[str] = store.UNIVERSE, feed: str = FEED,
          today: str | None = None) -> dict[str, Any]:
    """Gap report over the last `days` calendar days of completed sessions (no fetch)."""
    today = today or datetime.now(store.ET).date().isoformat()
    first = (datetime.fromisoformat(today) - timedelta(days=days)).date().isoformat()
    days_list = [d for d in store.sessions() if first <= d < today]
    conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
    try:
        has_table = conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='intraday_bars'").fetchone()
        if not has_table:
            return {"sessions": len(days_list), "rows": [], "gaps": [], "state": "no_table"}
        rows = [store.gap_check(conn, t, d, feed) for d in days_list for t in tickers]
    finally:
        conn.close()
    gaps = [r for r in rows if r["status"] != "ok"]
    return {"feed": feed, "sessions": len(days_list), "checked": len(rows), "gaps": gaps,
            "state": "ok" if not gaps else "gaps"}


class IntradayBarsScheduler:
    """Once per UTC day after UTC_HOUR; incremental from the last stored bar. Idempotent via the status file."""

    def __init__(self, db_path: str) -> None:
        self.db_path = db_path
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None

    @staticmethod
    def is_enabled() -> bool:
        return os.environ.get("ALPHA_INTRADAY_BARS_ENABLED", "").strip().lower() == "true"

    def _due(self, now: datetime) -> bool:
        s = read_status(self.db_path) or {}
        done_today = (s.get("trigger") == "scheduler" and s.get("state") == "succeeded"
                      and str(s.get("finished_at", "")).startswith(now.date().isoformat()))
        return now.hour >= UTC_HOUR and not done_today

    def _loop(self) -> None:
        while not self._stop.is_set():
            try:
                if self._due(datetime.now(timezone.utc)):
                    logger.info("intraday_bars incremental: %s", incremental(self.db_path, tickers=universe(self.db_path), trigger="scheduler").get("state"))
            except Exception as exc:
                logger.error("intraday_bars scheduler error: %s", exc)
            self._stop.wait(300)

    def start(self) -> None:
        if self._thread is None or not self._thread.is_alive():
            self._stop.clear()
            self._thread = threading.Thread(target=self._loop, daemon=True, name="intraday_bars_scheduler")
            self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        if self._thread is not None and self._thread.is_alive():
            self._thread.join(timeout=5.0)


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    mode = ap.add_mutually_exclusive_group(required=True)
    mode.add_argument("--backfill-days", type=int)
    mode.add_argument("--incremental", action="store_true")
    mode.add_argument("--check-days", type=int)
    ap.add_argument("--tickers", default=",".join(store.UNIVERSE))
    ap.add_argument("--db", default=os.environ.get("ALPHA_DB_PATH", "data/alpha.db"))
    args = ap.parse_args()
    tickers = [t.strip().upper() for t in args.tickers.split(",") if t.strip()]
    if args.check_days is not None:
        rec = check(args.db, args.check_days, tickers=tickers)
        print(json.dumps({k: v for k, v in rec.items() if k != "rows"}, indent=2))
        return 0 if rec["state"] in ("ok", "gaps") else 1
    rec = backfill(args.db, args.backfill_days, tickers=tickers) if args.backfill_days else incremental(args.db, tickers=tickers)
    print(json.dumps(rec, indent=2))
    return 0 if rec.get("state") in ("succeeded", "partial") else 1


if __name__ == "__main__":
    raise SystemExit(main())
