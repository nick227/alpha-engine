import sqlite3
from datetime import datetime, timezone

from app.daytrade import earnings as E
from app.jobs import daytrade as J

ROWS = [
    {"symbol": "NVDA", "date": "2027-02-24", "epsEstimated": 1.1, "revenueEstimated": 1e9},
    {"symbol": "MSFT", "date": "2027-01-27", "epsEstimated": 3.2, "revenueEstimated": None},
    {"symbol": "ZZZZ", "date": "2027-01-05"},  # not in the universe: dropped
]


def test_refresh_keeps_universe_and_replaces_window():
    c = sqlite3.connect(":memory:", isolation_level=None)
    seen = []
    out = E.refresh(c, "2026-12-21", fetch=lambda a, b: seen.append((a, b)) or ROWS)
    assert out["rows"] == 2 and seen == [("2026-12-18", "2027-03-21")]
    # A moved date replaces the old one inside the window.
    E.refresh(c, "2026-12-21", fetch=lambda a, b: [{**ROWS[0], "date": "2027-02-25"}])
    r = E.earnings_response(c, ["NVDA", "MSFT", "SPY"], "2026-12-21")
    assert [(i["symbol"], i["date"]) for i in r["items"]] == [("NVDA", "2027-02-25")]
    assert r["contract"] == "alpha-engine-earnings/v1" and r["fetched_at"] and r["items"][0]["time_of_day"] is None


def test_job_refreshes_once_per_new_york_day_and_records_failures(tmp_path, monkeypatch):
    monkeypatch.setattr(J, "LOCK_WAIT_S", 1)
    db = str(tmp_path / "alpha.db")
    sqlite3.connect(db).close()
    t = datetime(2026, 12, 21, 12, 0, tzinfo=timezone.utc)
    assert J.refresh_earnings(db, now=t, fetch=lambda a, b: ROWS)["state"] == "refreshed"
    assert J.refresh_earnings(db, now=t, fetch=lambda a, b: ROWS) is None
    def boom(a, b):
        raise RuntimeError("FMP down")
    rec = J.refresh_earnings(db, now=datetime(2026, 12, 22, 12, 0, tzinfo=timezone.utc), fetch=boom)
    assert rec["state"] == "failed" and "FMP down" in rec["error"]
    assert J.read_status(db)["earnings"]["state"] == "failed"
