"""CadenceDesk users' stocks in one-minute research coverage: storage, cap, job universe and first backfill."""
from __future__ import annotations

import sqlite3
from datetime import datetime, timedelta, timezone

import pytest

from app.jobs import intraday_bars as job
from app.market_data import coverage
from app.market_data import intraday_bars as store


def test_list_keeps_request_order_dedupes_and_is_capped(tmp_path, monkeypatch):
    conn = sqlite3.connect(tmp_path / "a.db")
    assert coverage.intraday_coverage_symbols(conn) == []
    assert coverage.replace_intraday_coverage(conn, ["pltr", "COIN", "PLTR", "SOFI"]) == ["PLTR", "COIN", "SOFI"]
    assert coverage.intraday_coverage_symbols(conn) == ["PLTR", "COIN", "SOFI"]
    monkeypatch.setenv("ALPHA_INTRADAY_COVERAGE_MAX", "2")
    assert coverage.replace_intraday_coverage(conn, ["SOFI", "PLTR", "COIN"]) == ["SOFI", "PLTR"]
    with pytest.raises(ValueError):
        coverage.replace_intraday_coverage(conn, ["NOT A TICKER"])
    assert coverage.intraday_coverage_symbols(conn) == ["SOFI", "PLTR"]  # a bad request changes nothing


def test_job_universe_is_core_then_requested_and_new_stocks_get_a_year(tmp_path, monkeypatch):
    db = str(tmp_path / "alpha.db")
    conn = sqlite3.connect(db)
    coverage.replace_intraday_coverage(conn, ["PLTR", "SPY"])
    conn.close()
    assert job.universe(db) == [*store.UNIVERSE, "PLTR"]
    monkeypatch.setattr(job, "REQUEST_SPACING_S", 0.0)
    monkeypatch.setattr(job, "MIN_FREE_MB", 0)
    starts = {}

    def fetch(ticker, s, e):
        starts.setdefault(ticker, s)
        return []
    now = datetime(2026, 12, 24, 23, 0, tzinfo=timezone.utc)
    job.incremental(db, tickers=["SPY", "PLTR"], now=now, fetch=fetch)
    assert (now - starts["SPY"]).days <= 8
    assert (now - starts["PLTR"]).days >= 365


def test_coverage_endpoint_stores_the_intraday_list_and_validates_first(tmp_path, monkeypatch):
    from starlette.testclient import TestClient
    from app.internal_read_v1 import api_routes
    db = tmp_path / "alpha.db"
    sqlite3.connect(db).close()
    monkeypatch.setenv("INTERNAL_READ_KEY", "k")

    class Store:
        conn = sqlite3.connect(db, check_same_thread=False)

    class Svc:
        store = Store()
    monkeypatch.setattr(api_routes, "_svc", lambda request: Svc())
    from fastapi import FastAPI
    app = FastAPI()
    app.include_router(api_routes.router)
    c = TestClient(app)
    h = {"x-internal-key": "k"}
    r = c.put("/api/market-data/coverage", json={"symbols": ["SPY"], "intraday_symbols": ["PLTR", "COIN"]}, headers=h)
    assert r.status_code == 200 and r.json()["intraday_symbols"] == ["PLTR", "COIN"]
    bad = c.put("/api/market-data/coverage", json={"symbols": ["SPY", "QQQ"], "intraday_symbols": ["bad ticker"]}, headers=h)
    assert bad.status_code == 400
    with sqlite3.connect(db) as conn:
        assert coverage.coverage_symbols(conn) == ["SPY"]  # nothing written by the rejected request
        assert coverage.intraday_coverage_symbols(conn) == ["PLTR", "COIN"]
    assert c.put("/api/market-data/coverage", json={"symbols": ["SPY"]}).status_code == 401
    assert c.put("/api/market-data/coverage", json={"symbols": ["SPY"]}, headers=h).json() == {"symbols": ["SPY"]}
