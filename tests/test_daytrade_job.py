import sqlite3
from datetime import datetime, timezone

from app.daytrade import dayplan as D
from app.jobs import daytrade as J
from tests.test_daytrade_dayplan import seed
from app.market_data import intraday_bars as bars_store


def _db(tmp_path, monkeypatch, until="2026-12-18"):
    monkeypatch.setattr(D, "MENU", ("SPY",))
    monkeypatch.setattr(J, "LOCK_WAIT_S", 1)
    p = str(tmp_path / "alpha.db")
    c = sqlite3.connect(p, isolation_level=None)
    seed(c, "SPY", [s for s in sorted(bars_store.sessions()) if "2026-11-01" <= s <= until])
    c.close()
    return p


def et(y, mo, d, h, mi):
    from zoneinfo import ZoneInfo
    return datetime(y, mo, d, h, mi, tzinfo=ZoneInfo("America/New_York")).astimezone(timezone.utc)


def test_evening_publishes_the_next_session(tmp_path, monkeypatch):
    db = _db(tmp_path, monkeypatch)
    fetched = []
    did = J.tick(db, et(2026, 12, 18, 19, 5), fetch=lambda *a, **k: fetched.append(1) or {})
    assert did == ["publish:published"] and fetched == []
    assert J._has_plan(db, "2026-12-21")
    assert J.read_status(db)["publish"]["session"] == "2026-12-21"


def test_morning_fetches_missing_bars_and_never_publishes_after_the_first_window(tmp_path, monkeypatch):
    db = _db(tmp_path, monkeypatch, until="2026-12-16")  # 12-17 missing
    fetched = []
    did = J.tick(db, et(2026, 12, 18, 6, 30), fetch=lambda *a, **k: fetched.append(1) or {})
    assert did == ["publish:waiting"] and fetched == []  # before 07:00 ET: wait for the nightly job
    did = J.tick(db, et(2026, 12, 18, 7, 10), fetch=lambda *a, **k: fetched.append(1) or {})
    assert fetched == [1] and did == ["publish:waiting"]
    did = J.tick(db, et(2026, 12, 18, 9, 40), fetch=lambda *a, **k: {})
    assert did == ["publish:waiting"] and J.read_status(db)["publish"]["session"] == "2026-12-21"


def test_scores_after_the_close(tmp_path, monkeypatch):
    db = _db(tmp_path, monkeypatch)
    J.publish(db, "2026-12-18")
    assert J.tick(db, et(2026, 12, 18, 16, 0), fetch=lambda *a, **k: {}) == ["publish:published"]  # 12-21 plan
    assert J.tick(db, et(2026, 12, 18, 16, 25), fetch=lambda *a, **k: {}) == ["score:scored"]
    assert J.tick(db, et(2026, 12, 18, 16, 30), fetch=lambda *a, **k: {}) == []
