"""1-minute bars for the day-trading universe: storage, gap check, backfill and incremental (no network)."""
from __future__ import annotations

import sqlite3
from datetime import datetime, timedelta, timezone
from urllib.error import HTTPError

import pytest

from app.jobs import intraday_bars as job
from app.market_data import intraday_bars as store


@pytest.fixture(autouse=True)
def _no_sleep(monkeypatch):
    monkeypatch.setattr(job, "REQUEST_SPACING_S", 0.0)
    monkeypatch.setattr(job, "MIN_FREE_MB", 0)


def _db(tmp_path) -> str:
    path = tmp_path / "alpha.db"
    conn = sqlite3.connect(path)
    conn.executescript(
        "CREATE TABLE price_bars (tenant_id TEXT, ticker TEXT, timeframe TEXT, timestamp TEXT, open REAL, high REAL,"
        " low REAL, close REAL, volume REAL, PRIMARY KEY (tenant_id, ticker, timeframe, timestamp));"
    )
    conn.close()
    return str(path)


def _minutes(start: datetime, n: int, base: float = 100.0) -> list[store.Bar]:
    return [store.Bar(ts=start + timedelta(minutes=i), open=base, high=base + 0.5, low=base - 0.5, close=base + 0.1,
                      volume=1000.0, vwap=base + 0.05, trade_count=10) for i in range(n)]


def _session_fetch(calls: list):
    """Fake Alpaca: a full 04:00–20:00 ET day of minute bars for each XNYS session in [s, e)."""
    def fetch(ticker, s, e):
        calls.append((ticker, s, e))
        out = []
        for day, (open_iso, _close_iso) in store.sessions().items():
            open_utc = datetime.fromisoformat(open_iso.replace("Z", "+00:00"))
            day_start = open_utc - timedelta(hours=5, minutes=30)  # 04:00 ET
            for b in _minutes(day_start, 16 * 60):
                if s <= b.ts < e:
                    out.append(b)
        return out
    return fetch


def test_window_keeps_only_8am_to_5pm_et():
    winter_open = datetime(2026, 12, 18, 14, 30, tzinfo=timezone.utc)  # 09:30 ET
    assert store.in_window(winter_open)
    assert store.in_window(datetime(2026, 12, 18, 13, 0, tzinfo=timezone.utc))      # 08:00 ET
    assert not store.in_window(datetime(2026, 12, 18, 12, 59, tzinfo=timezone.utc))  # 07:59 ET
    assert not store.in_window(datetime(2026, 12, 18, 22, 0, tzinfo=timezone.utc))   # 17:00 ET
    summer = datetime(2026, 7, 1, 12, 0, tzinfo=timezone.utc)                        # 08:00 EDT
    assert store.in_window(summer) and store.session_of(summer) == "2026-07-01"


def test_upsert_is_idempotent_and_filters_window(tmp_path):
    conn = sqlite3.connect(_db(tmp_path))
    store.ensure_schema(conn)
    bars = _minutes(datetime(2026, 12, 18, 12, 50, tzinfo=timezone.utc), 20)  # 07:50–08:09 ET
    now = datetime(2026, 12, 19, tzinfo=timezone.utc)
    assert store.upsert(conn, "SPY", "sip", bars, fetched_at=now) == (10, 10)
    assert store.upsert(conn, "SPY", "sip", bars, fetched_at=now) == (10, 10)
    assert conn.execute("SELECT COUNT(*) FROM intraday_bars").fetchone()[0] == 10
    assert store.last_ts(conn, "SPY", "sip") == "2026-12-18T13:09:00+00:00"
    with pytest.raises(ValueError):
        store.upsert(conn, "SPY", "polygon", bars, fetched_at=now)


def test_gap_check_full_session_half_day_and_daily_containment(tmp_path):
    db = _db(tmp_path)
    conn = sqlite3.connect(db)
    store.ensure_schema(conn)
    now = datetime(2026, 12, 1, tzinfo=timezone.utc)
    # 2026-11-27 is a half-day (close 13:00 ET = 18:00 UTC): 210 scheduled minutes.
    open_s, close_s = store.sessions()["2026-11-27"]
    assert close_s.startswith("2026-11-27T18:00")
    store.upsert(conn, "SPY", "sip", _minutes(datetime(2026, 11, 27, 14, 30, tzinfo=timezone.utc), 210), fetched_at=now)
    conn.execute("INSERT INTO price_bars VALUES ('default','SPY','1d','2026-11-27T00:00:00+00:00',100,100.6,99.4,100.1,1)")
    r = store.gap_check(conn, "SPY", "2026-11-27")
    assert (r["scheduled_minutes"], r["minutes"], r["status"], r["contained_in_daily"]) == (210, 210, "ok", True)
    # A daily bar that disagrees with the minute bars is a gap even at full coverage.
    conn.execute("UPDATE price_bars SET high = 99.0 WHERE timestamp = '2026-11-27T00:00:00+00:00'")
    assert store.gap_check(conn, "SPY", "2026-11-27")["status"] == "gap"
    # Missing minutes: coverage below 98%.
    store.upsert(conn, "QQQ", "sip", _minutes(datetime(2026, 11, 27, 14, 30, tzinfo=timezone.utc), 150), fetched_at=now)
    q = store.gap_check(conn, "QQQ", "2026-11-27")
    assert q["status"] == "gap" and q["contained_in_daily"] is None
    assert store.gap_check(conn, "SPY", "2026-11-28")["status"] == "not_a_session"


def test_backfill_then_incremental_resumes_after_last_bar(tmp_path):
    db = _db(tmp_path)
    calls: list = []
    now = datetime(2026, 12, 18, 23, 0, tzinfo=timezone.utc)
    rec = job.backfill(db, 10, tickers=["SPY"], now=now, fetch=_session_fetch(calls), lock_wait_s=0)
    assert rec["state"] == "succeeded"
    t = rec["per_ticker"]["SPY"]
    assert t["written"] > 0 and t["errors"] == []
    # Requests end 16 minutes before now (SIP delay on the free plan), in 5-day chunks.
    assert max(e for _, _, e in calls) == now - timedelta(minutes=16)
    assert all(e - s <= timedelta(days=5) for _, s, e in calls)
    conn = sqlite3.connect(db)
    assert store.gap_check(conn, "SPY", "2026-12-17")["coverage"] == 1.0
    last = store.last_ts(conn, "SPY", "sip")
    calls.clear()
    later = now + timedelta(days=1)
    rec2 = job.incremental(db, tickers=["SPY"], now=later, fetch=_session_fetch(calls), lock_wait_s=0)
    assert rec2["state"] == "succeeded"
    assert calls[0][1] == datetime.fromisoformat(last) + timedelta(minutes=1)


def test_fetch_failures_are_recorded_not_swallowed(tmp_path):
    db = _db(tmp_path)

    def failing(ticker, s, e):
        raise HTTPError("https://data.alpaca.markets", 403, "subscription does not permit querying recent SIP data", None, None)

    rec = job.backfill(db, 3, tickers=["SPY"], now=datetime(2026, 12, 18, 23, tzinfo=timezone.utc), fetch=failing, lock_wait_s=0)
    assert rec["state"] == "failed"
    errs = rec["per_ticker"]["SPY"]["errors"]
    assert errs and "403" in errs[0]["error"]
    assert job.read_status(db)["state"] == "failed"


def test_writer_lock_held_skips_ticker(tmp_path, monkeypatch):
    db = _db(tmp_path)
    monkeypatch.setattr(job.pipeline_control, "try_lock", lambda _db: None)
    rec = job.backfill(db, 1, tickers=["SPY"], now=datetime(2026, 12, 18, 23, tzinfo=timezone.utc),
                       fetch=_session_fetch([]), lock_wait_s=0)
    assert rec["per_ticker"]["SPY"] == {"state": "skipped", "reason": "writer_lock_held"}
    assert rec["state"] == "failed"


def test_check_reports_without_fetching(tmp_path):
    db = _db(tmp_path)
    job.backfill(db, 6, tickers=["SPY"], now=datetime(2026, 12, 18, 23, tzinfo=timezone.utc),
                 fetch=_session_fetch([]), lock_wait_s=0)
    rep = job.check(db, 6, tickers=["SPY"], today="2026-12-18")
    assert rep["checked"] == rep["sessions"] >= 3
    assert rep["state"] == "ok" and rep["gaps"] == []


def test_scheduler_due_once_per_utc_day(tmp_path):
    db = _db(tmp_path)
    s = job.IntradayBarsScheduler(db)
    now = datetime(2026, 12, 18, job.UTC_HOUR, 5, tzinfo=timezone.utc)
    assert s._due(now)
    job._write_status(db, {"trigger": "scheduler", "state": "succeeded", "finished_at": now.isoformat()})
    assert not s._due(now)
    assert not s._due(now.replace(hour=job.UTC_HOUR - 1))
