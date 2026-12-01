"""price_range/v1: no look-ahead, calibrated coverage on synthetic data, persistence, evaluation, console API."""
from __future__ import annotations

import sqlite3
from datetime import date, timedelta
from pathlib import Path

import numpy as np
import pytest

pytest.importorskip("httpx")

from app.forecast import price_range as P


def _sessions(n: int, end: date) -> list[date]:
    out, d = [], end
    while len(out) < n:
        if d.weekday() < 5:
            out.append(d)
        d -= timedelta(days=1)
    return out[::-1]


def _db(tmp_path: Path, *, n_tickers: int = 30, n_days: int = 700, end: date = date(2026, 11, 27)) -> str:
    path = str(tmp_path / "alpha.db")
    conn = sqlite3.connect(path)
    conn.execute("CREATE TABLE price_bars (tenant_id TEXT, ticker TEXT, timeframe TEXT, timestamp TEXT, open REAL, "
                 "high REAL, low REAL, close REAL, volume REAL, PRIMARY KEY (tenant_id, ticker, timeframe, timestamp))")
    rng = np.random.default_rng(11)
    rows = []
    days = _sessions(n_days, end)
    for i in range(n_tickers):
        vol = 0.01 + 0.002 * i           # heterogeneous volatility: the range must scale per stock
        px = 100.0
        for d in days:
            px *= float(np.exp(rng.normal(0.0003, vol)))
            rows.append(("default", f"T{i:02d}", "1d", f"{d}T00:00:00+00:00", px, px, px, px, 1e6))
    conn.executemany("INSERT INTO price_bars VALUES (?,?,?,?,?,?,?,?,?)", rows)
    conn.commit()
    conn.close()
    return path


def test_ranges_scale_with_each_stocks_volatility(tmp_path: Path) -> None:
    conn = sqlite3.connect(_db(tmp_path))
    dates, closes, tickers = P.load_closes(conn, [f"T{i:02d}" for i in range(30)], "2026-11-27")
    fc = P.forecast(dates, closes, tickers)
    rows = {r["ticker"]: r for r in fc[5]["rows"]}
    w = lambda t: (rows[t]["upper80"] - rows[t]["lower80"]) / rows[t]["close"]  # noqa: E731
    assert w("T29") > 2.5 * w("T00")
    assert all(r["lower80"] < r["lower50"] < r["median"] < r["upper50"] < r["upper80"] for r in rows.values())
    assert fc[5]["calibration_end"] < "2026-11-27"  # only outcomes realized by the forecast date


def test_no_lookahead(tmp_path: Path) -> None:
    conn = sqlite3.connect(_db(tmp_path))
    dates, closes, tickers = P.load_closes(conn, [f"T{i:02d}" for i in range(30)], "2026-11-27")
    at = len(dates) - 40
    before = P.forecast(dates, closes, tickers, at=at)
    scrambled = closes.copy()
    scrambled[at + 1:] *= 3.0                      # anything after `at` must not matter
    after = P.forecast(dates, scrambled, tickers, at=at)
    assert before[5]["rows"] == after[5]["rows"] and before[5]["z_quantiles"] == after[5]["z_quantiles"]


def test_walk_forward_coverage_is_calibrated_on_well_behaved_data(tmp_path: Path) -> None:
    conn = sqlite3.connect(_db(tmp_path))
    dates, closes, tickers = P.load_closes(conn, [f"T{i:02d}" for i in range(30)], "2026-11-27")
    b = P.backtest_coverage(dates, closes, tickers, 5)
    assert b["forecasts"] > 1000
    assert 0.75 < b["coverage80"] < 0.85 and 0.45 < b["coverage50"] < 0.55
    assert b["coverage80_ci95"][0] < b["coverage80"] < b["coverage80_ci95"][1]


def test_discontinuities_are_excluded(tmp_path: Path) -> None:
    path = _db(tmp_path, n_tickers=3)
    conn = sqlite3.connect(path)
    conn.execute("UPDATE price_bars SET close = close * 10 WHERE ticker = 'T01' AND timestamp >= '2026-11-20'")
    dates, closes, tickers = P.load_closes(conn, ["T00", "T01", "T02"], "2026-11-27")
    rets, sig = P.daily_vol(closes)
    assert np.isnan(rets[dates.index("2026-11-20"), 1])  # the 10x jump is not a return
    assert sig[-1, 1] < 0.05


def test_duplicate_legacy_rows_prefer_canonical(tmp_path: Path) -> None:
    path = _db(tmp_path, n_tickers=1)
    conn = sqlite3.connect(path)
    conn.execute("INSERT INTO price_bars VALUES ('default','T00','1d','2026-11-27',1,1,1,1,1)")  # legacy, bogus
    dates, closes, _ = P.load_closes(conn, ["T00"], "2026-11-27")
    assert dates.count("2026-11-27") == 1 and closes[-1, 0] > 50


def test_run_persists_evaluates_and_serves(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from datetime import date as _d

    path = _db(tmp_path, end=date(2026, 12, 18))
    tickers = [f"T{i:02d}" for i in range(30)]
    monkeypatch.setattr("app.market_data.freshness.require_fresh",
                        lambda conn, tiers, today: {"reference": {"latest_session": "2026-11-27"}})
    monkeypatch.setattr("app.market_data.config.resolve_universe", lambda conn: {"active": tickers})
    # bars exist past the session only for evaluation; forecasting reads through the session only
    rec = P.run(path, today=_d(2026, 11, 29))
    assert rec["state"] == "succeeded", rec
    assert rec["persisted"]["forecasts_written"] == 60 and set(rec["backtest"]) == {5, 21}
    # the ranges stage scores matured forecasts itself (it needs bars only, not discovery or predictions)
    # served method + the v2 shadow, 30 tickers each; 21-session horizons have not matured yet
    assert rec["evaluated"] == {"evaluated": 60, "pending": 60}
    assert rec["v2_shadow"]["persisted"]["forecasts_written"] == 60
    again = P.run(path, today=_d(2026, 11, 29))
    assert again["persisted"]["forecasts_written"] == 0 and again["evaluated"] == {"evaluated": 0, "pending": 60}
    conn = sqlite3.connect(path)
    assert P.evaluate_matured(conn, now="n") == {"evaluated": 0, "pending": 60}  # idempotent
    real, s5 = conn.execute("SELECT realized_session, horizon_sessions FROM price_range_forecasts WHERE ticker='T00' "
                            "AND horizon_sessions=5").fetchone()
    assert real == "2026-12-04"  # 5 sessions after Friday 2026-11-27
    conn.commit()
    conn.close()

    from starlette.testclient import TestClient
    monkeypatch.setenv("ALPHA_DB_PATH", path)
    monkeypatch.setenv("INTERNAL_READ_INSECURE", "1")
    monkeypatch.delenv("INTERNAL_READ_KEY", raising=False)
    from app.internal_read_v1.app import app

    with TestClient(app) as c:
        body = c.get("/api/console/forecasts", params={"ticker": "T00"}).json()
    assert body["forecasts_contract"] == "alpha-engine-forecasts/v1" and body["latest"]["total"] == 2
    row = body["latest"]["rows"][0]
    assert row["lower80"] < row["median"] < row["upper80"] and row["width80_pct"] > 0
    assert body["method"]["not_forecast"]["price_target"].startswith("not produced")
    hist = {h["horizon_sessions"]: h for h in body["calibration"]["historical_simulation"]}
    assert set(hist) == {5, 21} and hist[5]["evidence"] == "historical_simulation"
    fwd = body["calibration"]["forward"]
    assert fwd[0]["forecasts"] == 30 and fwd[0]["status"].startswith("insufficient_forward_history")
    assert body["history"][0]["outcome"] is not None
