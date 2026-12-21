"""Day-trade plans and outcomes for TradeLoom v2 (alpha-engine-dayplan/v1, alpha-engine-setup-outcomes/v1).

    python -m app.jobs.daytrade --replays                 # backtest table, every stored session not replayed yet
    python -m app.jobs.daytrade --publish 2026-12-22      # one session's plan (frozen once written)
    python -m app.jobs.daytrade --score 2026-12-22        # forward outcomes after that session
    ALPHA_DAYTRADE_ENABLED=true                           # in-process schedule (below)

Schedule (America/New_York), checked every two minutes:
- plan: for the next session, as soon as the previous session's bars are stored (the nightly 1-minute job runs at
  23:00 UTC, so normally the evening before). From 07:00 ET on the session day it fetches the menu's bars itself
  if they are still missing. A plan is never published after its first window opens (09:35 ET).
- earnings: once per New York day, FMP's earnings calendar for the universe (app/daytrade/earnings.py).
- outcomes: from 16:20 ET on a session day with a plan, fetch the menu's full-market bars (Alpaca serves them
  16 minutes after the fact) and score every prediction. Retries until complete.
Every run is recorded in /data/daytrade-status.json; failures are recorded, never swallowed.
"""
from __future__ import annotations

import argparse
import json
import logging
import os
import sqlite3
import threading
from datetime import datetime, time as dtime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable
from zoneinfo import ZoneInfo

from app.daytrade import dayplan as D
from app.daytrade import earnings as E
from app.daytrade import store as DS
from app.jobs import intraday_bars as bars_job
from app.jobs import pipeline_control

logger = logging.getLogger("daytrade")
ET = ZoneInfo("America/New_York")
LOCK_WAIT_S = float(os.environ.get("ALPHA_DAYTRADE_LOCK_WAIT_S", "600"))
SELF_FETCH_FROM = dtime(7, 0)
LAST_PUBLISH = dtime(9, 35)
SCORE_FROM = dtime(16, 20)


def status_path(db_path: str) -> Path:
    return Path(db_path).resolve().parent / "daytrade-status.json"


def read_status(db_path: str) -> dict[str, Any]:
    p = status_path(db_path)
    try:
        return json.loads(p.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {}


def _write_status(db_path: str, key: str, rec: dict[str, Any]) -> None:
    s = read_status(db_path)
    s[key] = rec
    status_path(db_path).write_text(json.dumps(s, indent=2, sort_keys=True), encoding="utf-8")


def _locked(db_path: str, fn: Callable[[sqlite3.Connection], dict]) -> dict:
    lock = bars_job._acquire(db_path, LOCK_WAIT_S)
    if lock is None:
        return {"state": "skipped", "reason": "writer_lock_held"}
    try:
        conn = sqlite3.connect(db_path, timeout=60, isolation_level=None)
        try:
            return fn(conn)
        finally:
            conn.close()
    finally:
        pipeline_control._release(lock)


def publish(db_path: str, session: str, *, now: datetime | None = None) -> dict:
    def go(conn: sqlite3.Connection) -> dict:
        D.refresh_replays(conn)
        return D.publish(conn, session, now=now)
    try:
        rec = _locked(db_path, go)
    except D.NotReady as exc:
        rec = {"state": "waiting", "session": session, "reason": str(exc)}
    except Exception as exc:  # recorded, never silent
        rec = {"state": "failed", "session": session, "error": f"{type(exc).__name__}: {exc}"[:300]}
    rec["at"] = datetime.now(timezone.utc).isoformat()
    _write_status(db_path, "publish", rec)
    return rec


def score(db_path: str, session: str) -> dict:
    try:
        rec = _locked(db_path, lambda conn: D.score_session(conn, session))
    except D.NotReady as exc:
        rec = {"state": "waiting", "session": session, "reason": str(exc)}
    except Exception as exc:
        rec = {"state": "failed", "session": session, "error": f"{type(exc).__name__}: {exc}"[:300]}
    rec["at"] = datetime.now(timezone.utc).isoformat()
    _write_status(db_path, "score", rec)
    return rec


def refresh_earnings(db_path: str, *, now: datetime | None = None, fetch: Callable[..., list] = E.fetch_fmp) -> dict | None:
    """Once per New York day. Returns None when not due."""
    now = now or datetime.now(timezone.utc)
    today = now.astimezone(ET).date().isoformat()
    conn = sqlite3.connect(db_path, timeout=30)
    try:
        if not E.due(conn, today):
            return None
    finally:
        conn.close()
    try:
        rec = _locked(db_path, lambda conn: E.refresh(conn, today, now=now, fetch=fetch))
    except Exception as exc:
        rec = {"state": "failed", "error": f"{type(exc).__name__}: {exc}"[:300]}
    rec["at"] = now.isoformat()
    _write_status(db_path, "earnings", rec)
    return rec


def fetch_menu_bars(db_path: str, *, now: datetime | None = None) -> dict:
    return bars_job.incremental(db_path, tickers=D.MENU, now=now, trigger="daytrade")


def _has_plan(db_path: str, session: str) -> bool:
    conn = sqlite3.connect(db_path, timeout=30)
    try:
        DS.ensure_schema(conn)
        return DS.read_dayplan(conn, session) is not None
    finally:
        conn.close()


def _scored(db_path: str, session: str) -> bool:
    conn = sqlite3.connect(db_path, timeout=30)
    try:
        DS.ensure_schema(conn)
        preds = DS.predictions_for(conn, session)
        return bool(preds) and len(DS.read_outcomes(conn, session)) >= len(preds)
    finally:
        conn.close()


def tick(db_path: str, now: datetime | None = None, *, fetch: Callable[..., dict] = fetch_menu_bars) -> list[str]:
    """One scheduler step. Returns what it did (for logs and tests)."""
    now = now or datetime.now(timezone.utc)
    local = now.astimezone(ET)
    today = local.date().isoformat()
    did: list[str] = []
    # Outcomes for today's session.
    if today in D.bars_store.sessions() and local.time() >= SCORE_FROM and _has_plan(db_path, today) and not _scored(db_path, today):
        fetch(db_path, now=now)
        did.append(f"score:{score(db_path, today)['state']}")
    # The next plan: today's until its first window opens, otherwise the next session's.
    target = D.next_session(today)
    if target == today and local.time() >= LAST_PUBLISH:
        target = D.next_session((local.date() + timedelta(days=1)).isoformat())
    if target and not _has_plan(db_path, target):
        rec = publish(db_path, target, now=now)
        if rec["state"] == "waiting" and target == today and local.time() >= SELF_FETCH_FROM:
            fetch(db_path, now=now)
            rec = publish(db_path, target, now=now)
        did.append(f"publish:{rec['state']}")
    return did


class DaytradeScheduler:
    def __init__(self, db_path: str) -> None:
        self.db_path = db_path
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None

    @staticmethod
    def is_enabled() -> bool:
        return os.environ.get("ALPHA_DAYTRADE_ENABLED", "").strip().lower() == "true"

    def _loop(self) -> None:
        while not self._stop.is_set():
            try:
                did = tick(self.db_path)
                e = refresh_earnings(self.db_path)
                if e is not None:
                    did.append(f"earnings:{e['state']}")
                if did:
                    logger.info("daytrade: %s", ", ".join(did))
            except Exception as exc:
                logger.error("daytrade scheduler error: %s", exc)
            self._stop.wait(120)

    def start(self) -> None:
        if self._thread is None or not self._thread.is_alive():
            self._stop.clear()
            self._thread = threading.Thread(target=self._loop, daemon=True, name="daytrade_scheduler")
            self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        if self._thread is not None and self._thread.is_alive():
            self._thread.join(timeout=5.0)


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    mode = ap.add_mutually_exclusive_group(required=True)
    mode.add_argument("--replays", action="store_true")
    mode.add_argument("--publish")
    mode.add_argument("--score")
    mode.add_argument("--status", action="store_true")
    mode.add_argument("--earnings", action="store_true")
    ap.add_argument("--db", default=os.environ.get("ALPHA_DB_PATH", "data/alpha.db"))
    a = ap.parse_args()
    logging.basicConfig(level=logging.INFO)
    if a.replays:
        out = _locked(a.db, lambda conn: {"replayed": D.refresh_replays(conn)})
    elif a.publish:
        out = publish(a.db, a.publish)
    elif a.score:
        out = score(a.db, a.score)
    elif a.earnings:
        out = refresh_earnings(a.db) or {"state": "not_due"}
    else:
        out = read_status(a.db)
    print(json.dumps(out, indent=2, sort_keys=True))
    return 0 if out.get("state") not in ("failed",) else 1


if __name__ == "__main__":
    raise SystemExit(main())
