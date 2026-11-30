"""research-lifecycle/v1: dependency order, per-session keys, history, retries, interruption and storage blocks."""
from __future__ import annotations

import sqlite3
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import pytest

from app.jobs import research_lifecycle as R

NOW = datetime(2026, 11, 30, 22, 30, tzinfo=timezone.utc)


def _db(tmp_path: Path, sessions: list[str]) -> str:
    path = str(tmp_path / "alpha.db")
    conn = sqlite3.connect(path)
    conn.execute("CREATE TABLE price_bars (tenant_id TEXT, ticker TEXT, timeframe TEXT, timestamp TEXT, open REAL, "
                 "high REAL, low REAL, close REAL, volume REAL, PRIMARY KEY (tenant_id, ticker, timeframe, timestamp))")
    for d in sessions:
        conn.execute("INSERT INTO price_bars VALUES ('default','SPY','1d',?,1,1,1,1,1)", (f"{d}T00:00:00+00:00",))
    conn.commit()
    conn.close()
    return path


class Recorder:
    """Fake stages: record call order; scripted results per stage."""

    def __init__(self, results: dict[str, list[dict]] | None = None, on_market=None):
        self.calls: list[str] = []
        self.results = results or {}
        self.on_market = on_market

    def stage(self, name: str):
        def run(db: str):
            self.calls.append(name)
            if name == "market_data" and self.on_market:
                self.on_market(db)
            queue = self.results.get(name)
            return queue.pop(0) if queue else {"state": "succeeded"}
        return R.Stage(name, run, ("succeeded",))

    def stages(self):
        return tuple(self.stage(n) for n in R.STAGE_NAMES)


@pytest.fixture(autouse=True)
def _floor(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setattr(R, "_floor_mb", lambda: 0)


def test_runs_in_dependency_order_and_completes_the_session(tmp_path: Path) -> None:
    db = _db(tmp_path, ["2026-11-27"])
    rec = Recorder()
    out = R.run_due(db, now=NOW, stages=rec.stages())
    assert rec.calls == ["market_data", "discovery", "predictions", "ranges", "evaluation"]
    assert out["market_session"] == "2026-11-27" and out["complete"] is True
    # a second tick the same day: nothing is due
    rec2 = Recorder()
    out2 = R.run_due(db, now=NOW + timedelta(minutes=10), stages=rec2.stages())
    assert rec2.calls == [] and set(v["state"] for v in out2["stages"].values()) == {"done"}


def test_failure_stops_downstream_and_is_retried_then_exhausted(tmp_path: Path) -> None:
    db = _db(tmp_path, ["2026-11-27"])
    fail = {"state": "failed", "error": "boom"}
    rec = Recorder({"predictions": [fail, fail, fail]})
    R.run_due(db, now=NOW, stages=rec.stages())
    assert rec.calls == ["market_data", "discovery", "predictions", "ranges"]  # ranges need bars only; evaluation waits
    R.run_due(db, now=NOW, stages=rec.stages())
    R.run_due(db, now=NOW, stages=rec.stages())
    out = R.run_due(db, now=NOW, stages=rec.stages())
    assert out["stages"]["predictions"] == {"state": "exhausted", "attempts": 3, "key": "2026-11-27"}
    assert rec.calls.count("predictions") == 3 and "evaluation" not in rec.calls
    conn = sqlite3.connect(db)
    states = [r[0] for r in conn.execute("SELECT state FROM research_runs WHERE stage='predictions' ORDER BY attempt")]
    assert states == ["failed", "failed", "failed"]
    assert R.report(db)["complete"] is False


def test_recovery_resumes_from_the_failed_stage(tmp_path: Path) -> None:
    db = _db(tmp_path, ["2026-11-27"])
    rec = Recorder({"discovery": [{"state": "blocked", "reason": "stale_inputs"}]})
    R.run_due(db, now=NOW, stages=rec.stages())
    R.run_due(db, now=NOW, stages=rec.stages())
    assert rec.calls == ["market_data", "discovery", "ranges", "discovery", "predictions", "evaluation"]
    assert R.report(db)["stages"]["discovery"]["attempts"] == 2


def test_failed_discovery_does_not_withhold_ranges_but_session_stays_incomplete(tmp_path: Path) -> None:
    db = _db(tmp_path, ["2026-11-27"])
    fail = {"state": "failed", "error": "boom"}
    rec = Recorder({"discovery": [fail, fail, fail]})
    for _ in range(4):
        out = R.run_due(db, now=NOW, stages=rec.stages())
    assert rec.calls.count("ranges") == 1 and "predictions" not in rec.calls and "evaluation" not in rec.calls
    assert out["stages"]["ranges"] == {"state": "done", "key": "2026-11-27"}
    assert out["stages"]["predictions"] == {"state": "waiting", "reason": "needs discovery"}
    assert out["stages"]["evaluation"]["state"] == "waiting" and out["complete"] is False
    conn = sqlite3.connect(db)
    conn.row_factory = sqlite3.Row
    assert R.lifecycle_qualification(conn, run_id="x", now=NOW) == ["LIFECYCLE_INCOMPLETE"]


def test_lock_waits_do_not_exhaust_retries(tmp_path: Path) -> None:
    db = _db(tmp_path, ["2026-11-27"])
    skipped = {"state": "skipped", "reason": "writer_lock_held"}
    rec = Recorder({"market_data": [skipped] * 5})
    for _ in range(6):
        R.run_due(db, now=NOW, stages=rec.stages())
    assert rec.calls.count("market_data") == 6 and R.report(db)["complete"] is True


def test_new_session_runs_again_but_weekend_does_not(tmp_path: Path) -> None:
    db = _db(tmp_path, ["2026-11-27"])
    R.run_due(db, now=NOW, stages=Recorder().stages())

    def add_monday(path: str) -> None:
        c = sqlite3.connect(path)
        c.execute("INSERT INTO price_bars VALUES ('default','SPY','1d','2026-11-30T00:00:00+00:00',1,1,1,1,1)")
        c.commit()

    saturday = Recorder()
    R.run_due(db, now=datetime(2026, 11, 28, 22, 30, tzinfo=timezone.utc), stages=saturday.stages())
    assert saturday.calls == ["market_data"]  # refresh ran, session unchanged, nothing else due
    monday = Recorder(on_market=add_monday)
    out = R.run_due(db, now=datetime(2026, 12, 1, 22, 30, tzinfo=timezone.utc), stages=monday.stages())
    assert monday.calls == ["market_data", "discovery", "predictions", "ranges", "evaluation"]
    assert out["market_session"] == "2026-11-30" and out["complete"]
    assert [s["market_session"] for s in R.report(db)["sessions"]] == ["2026-11-30", "2026-11-27"]


def test_interrupted_runs_are_marked_and_retried(tmp_path: Path) -> None:
    db = _db(tmp_path, ["2026-11-27"])
    conn = sqlite3.connect(db)
    R.ensure_schema(conn)
    conn.execute("INSERT INTO research_runs (id, cycle_id, stage, market_session, utc_day, attempt, state, started_at) "
                 "VALUES ('x', 'c', 'market_data', NULL, '2026-11-30', 1, 'running', ?)",
                 ((NOW - timedelta(hours=3)).isoformat(),))
    conn.commit()
    out = R.run_due(db, now=NOW, stages=Recorder().stages())
    assert out["interrupted_marked"] == 1 and out["complete"]
    assert conn.execute("SELECT state, reason FROM research_runs WHERE id='x'").fetchone() == ("failed", "interrupted")


def test_storage_floor_blocks_writing_stages(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    db = _db(tmp_path, ["2026-11-27"])
    monkeypatch.setattr(R, "_floor_mb", lambda: 10**9)
    rec = Recorder()
    out = R.run_due(db, now=NOW, stages=rec.stages())
    assert rec.calls == [] and out["stages"]["market_data"]["state"] == "blocked"
    row = sqlite3.connect(db).execute("SELECT state, reason, free_mb FROM research_runs").fetchone()
    assert row[0] == "blocked" and row[1] == "storage" and row[2] > 0


def test_stage_crash_is_recorded(tmp_path: Path) -> None:
    db = _db(tmp_path, ["2026-11-27"])

    def crash(db):
        raise RuntimeError("kaboom")

    stages = (R.Stage("market_data", crash, ("succeeded",)),) + Recorder().stages()[1:]
    out = R.run_due(db, now=NOW, stages=stages)
    assert out["stages"]["market_data"]["state"] == "failed"
    assert "kaboom" in sqlite3.connect(db).execute("SELECT summary_json FROM research_runs").fetchone()[0]


def test_market_stage_requires_fresh_bars_and_reports_stale_fred(monkeypatch: pytest.MonkeyPatch) -> None:
    from app.jobs import market_data

    def fresh(ref=True, tier=True, fred=()):
        return {"ok": ref and tier and not fred, "reference": {"ok": ref},
                "tiers": {"macro": {"ok": True}, "broad": {"ok": tier}}, "fred_stale": list(fred)}

    for state, fr, expected in [("partial", fresh(fred=["T10Y2Y"]), "succeeded"), ("succeeded", fresh(), "succeeded"),
                                ("partial", fresh(tier=False), "partial"), ("succeeded", fresh(ref=False), "partial"),
                                ("failed", fresh(), "failed"), ("skipped", fresh(), "skipped")]:
        monkeypatch.setattr(market_data, "refresh", lambda db, trigger, s=state, f=fr: {"state": s, "freshness": f})
        assert R._market_data("x")["state"] == expected, (state, fr)
    monkeypatch.setattr(market_data, "refresh", lambda db, trigger: {"state": "partial",
                                                                     "freshness": fresh(fred=["T10Y2Y"])})
    assert "FRED stale" in R._market_data("x")["note"]


def test_report_is_read_only_and_handles_fresh_db(tmp_path: Path) -> None:
    db = _db(tmp_path, ["2026-11-27"])
    rep = R.report(db)
    assert rep["complete"] is False and rep["history"] == [] and rep["market_session"] == "2026-11-27"
    assert sqlite3.connect(db).execute("SELECT name FROM sqlite_master WHERE name='research_runs'").fetchone() is None
