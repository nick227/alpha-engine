"""Served 5-session range (price_range/v2-cluster/v1): point in time, widens after big moves, v2 kept as a shadow."""
from __future__ import annotations

import json
import sqlite3
from datetime import date
from pathlib import Path

import numpy as np
import pytest

pytest.importorskip("httpx")

from app.forecast import price_range as P
from app.forecast import range_band as RB
from tests.test_price_range import _sessions

TICKERS = [f"T{i:02d}" for i in range(30)]


def _clustered_db(tmp_path: Path, end: date = date(2026, 12, 18), n_days: int = 700) -> str:
    """Bars whose volatility rises for 5 sessions after a > 2.5 sigma day (volatility clustering)."""
    path = str(tmp_path / "alpha.db")
    conn = sqlite3.connect(path)
    conn.execute("CREATE TABLE price_bars (tenant_id TEXT, ticker TEXT, timeframe TEXT, timestamp TEXT, open REAL, "
                 "high REAL, low REAL, close REAL, volume REAL, PRIMARY KEY (tenant_id, ticker, timeframe, timestamp))")
    rng = np.random.default_rng(7)
    days = _sessions(n_days, end)
    rows = []
    for i, t in enumerate(TICKERS):
        base, px, boost = 0.01 + 0.001 * i, 100.0, 0
        for k, d in enumerate(days):
            vol = base * (1.8 if boost > 0 else 1.0)
            r = rng.standard_t(4) * vol / np.sqrt(2)
            boost = 5 if abs(r) > 2.5 * base else max(0, boost - 1)
            px *= float(np.exp(r))
            if t == "T00" and d.isoformat() == "2026-11-27":
                px *= 1.08                                          # a big move on the forecast session
            rows.append(("default", t, "1d", f"{d}T00:00:00+00:00", px, px, px, px, 1e6))
    conn.executemany("INSERT INTO price_bars VALUES (?,?,?,?,?,?,?,?,?)", rows)
    conn.commit()
    conn.close()
    return path


def _patch(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("app.market_data.freshness.require_fresh",
                        lambda conn, tiers, today: {"reference": {"latest_session": "2026-11-27"}})
    monkeypatch.setattr("app.market_data.config.resolve_universe", lambda conn: {"active": TICKERS})


def test_the_scale_uses_only_data_known_at_the_session_and_widens_after_big_moves(tmp_path: Path) -> None:
    conn = sqlite3.connect(_clustered_db(tmp_path))
    dates, closes, kept = P.load_closes(conn, TICKERS, "2026-12-18")
    rets, sig = P.daily_vol(closes)
    at = dates.index("2026-11-27")
    a = RB.cluster_sigma(closes, rets, sig, at)
    later = closes.copy()
    later[at + 1:] *= 3.0                                           # anything after the session
    r2, s2 = P.daily_vol(later)
    assert np.allclose(RB.cluster_sigma(later, r2, s2, at), a, equal_nan=True)
    mult = a[at] / sig[at]
    m1 = RB.move1(rets[at], sig[at])
    ok = np.isfinite(mult) & np.isfinite(m1)
    assert np.corrcoef(m1[ok], mult[ok])[0, 1] > 0.9                 # bigger move today -> wider range
    assert mult[kept.index("T00")] > 1.0


def test_run_serves_the_band_range_and_keeps_v2_as_a_scored_shadow(tmp_path: Path, monkeypatch) -> None:
    _patch(monkeypatch)
    path = _clustered_db(tmp_path)
    rec = P.run(path, today=date(2026, 11, 29))
    assert rec["state"] == "succeeded" and rec["method"] == RB.SERVED_METHOD
    assert rec["persisted"]["forecasts_written"] == 60 and rec["v2_shadow"]["persisted"]["forecasts_written"] == 60
    conn = sqlite3.connect(path)
    row = lambda m, h, t="T00": conn.execute(                                   # noqa: E731
        "SELECT lower80, upper80, close, state_json FROM price_range_forecasts WHERE method = ? AND horizon_sessions = ? "
        "AND ticker = ?", (m, h, t)).fetchone()
    s5, v5 = row(RB.SERVED_METHOD, 5), row(P.METHOD, 5)
    assert (s5[1] - s5[0]) > (v5[1] - v5[0])                           # after an 8% day: wider than v2
    assert row(RB.SERVED_METHOD, 21)[:3] == row(P.METHOD, 21)[:3]      # the 21-session range is v2's
    assert json.loads(s5[3])["move1"] > 2.5 and json.loads(v5[3]) == json.loads(s5[3])
    cal = dict(conn.execute("SELECT method, COUNT(*) FROM price_range_calibration GROUP BY 1"))
    assert cal[RB.SERVED_METHOD] == 2 and cal[P.METHOD] == 2
    evaluated = dict(conn.execute("SELECT method, COUNT(*) FROM price_range_forecasts WHERE evaluated_at IS NOT NULL "
                                  "GROUP BY 1"))
    assert evaluated == {RB.SERVED_METHOD: 30, P.METHOD: 30}            # both scored the same way
    conn.close()


def test_readers_serve_what_was_in_force_at_each_date(tmp_path: Path, monkeypatch) -> None:
    _patch(monkeypatch)
    path = _clustered_db(tmp_path)
    conn = sqlite3.connect(path)
    P.ensure_schema(conn)                                               # a v2 forecast from before the switch
    conn.execute("INSERT INTO price_range_forecasts (ticker, feature_session, horizon_sessions, method, run_id, created_at, "
                 "close, sigma_daily, lower80, lower50, median, upper50, upper80, z_quantiles_json, calibration_n) "
                 "VALUES ('T00', '2026-11-20', 5, ?, 'old', '2026-11-20T22:12:00+00:00', 100, 0.01, 97, 98.5, 100, "
                 "101.5, 103, '{}', 5000)", (P.METHOD,))
    conn.commit()
    conn.close()
    P.run(path, today=date(2026, 11, 29))
    conn = sqlite3.connect(path)
    conn.execute("UPDATE price_range_forecasts SET created_at = feature_session || 'T22:12:00+00:00' WHERE run_id <> 'old'")
    conn.commit()
    conn.close()
    from starlette.testclient import TestClient

    monkeypatch.setenv("ALPHA_DB_PATH", path)
    monkeypatch.setenv("INTERNAL_READ_INSECURE", "1")
    monkeypatch.delenv("INTERNAL_READ_KEY", raising=False)
    from app.internal_read_v1.app import app

    with TestClient(app) as c:
        now = c.get("/api/console/forecasts", params={"ticker": "T00"}).json()
        before = c.get("/api/console/forecasts", params={"ticker": "T00", "as_of": "2026-11-21T00:00:00Z"}).json()
        after = c.get("/api/console/forecasts", params={"ticker": "T00", "as_of": "2026-11-28T00:00:00Z"}).json()
    assert {r["method"] for r in now["latest"]["rows"]} == {RB.SERVED_METHOD}
    assert now["method"]["method"] == RB.SERVED_METHOD
    assert [(r["method"], r["feature_session"]) for r in now["history"]] == \
        [(RB.SERVED_METHOD, "2026-11-27"), (RB.SERVED_METHOD, "2026-11-27"), (P.METHOD, "2026-11-20")]
    assert before["research_context"]["method"] == P.METHOD and before["latest"]["rows"][0]["upper80"] == 103
    assert after["research_context"]["method"] == RB.SERVED_METHOD
    assert all(r["method"] == RB.SERVED_METHOD for r in after["latest"]["rows"])


def test_the_live_check_waits_for_twelve_independent_weeks_then_decides(tmp_path: Path) -> None:
    import importlib.util

    spec = importlib.util.spec_from_file_location("blc", Path("research/experiments/band_live_check.py"))
    blc = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(blc)
    conn = sqlite3.connect(":memory:")
    P.ensure_schema(conn)
    days = [d.isoformat() for d in _sessions(70, date(2027, 3, 5))]
    rows = []
    for k, d in enumerate(days):
        for j, t in enumerate(TICKERS[:20]):
            big = j < 2
            m1 = 3.0 if big else 0.5
            inside_s, inside_v = int((k + j) % 5 != 0), int((k + j) % 5 != 0) if not big else int((k + j) % 10 < 7)
            for method, inside in ((RB.SERVED_METHOD, inside_s), (P.METHOD, inside_v)):
                rows.append((t, d, 5, method, "r", d, 1, 0.01, 1, 1, 1, 1, 1, "{}", 1, d, 1, inside, inside, d,
                             json.dumps({"move1": m1})))
    conn.executemany("INSERT INTO price_range_forecasts (ticker, feature_session, horizon_sessions, method, run_id, "
                     "created_at, close, sigma_daily, lower80, lower50, median, upper50, upper80, z_quantiles_json, "
                     "calibration_n, realized_session, realized_close, inside80, inside50, evaluated_at, state_json) "
                     "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)", rows)
    conn.commit()                                                          # backup waits on an open transaction
    early = sqlite3.connect(":memory:")
    conn.backup(early)
    early.execute("DELETE FROM price_range_forecasts WHERE feature_session > ?", (days[40],))
    assert blc.evaluate(early)["status"] == "waiting"                     # 41 sessions: under 12 independent weeks
    res = blc.evaluate(conn)
    assert res["status"] == "decided" and res["independent_weeks"] >= 12
    assert res["bands"]["≥2.5σ"]["served"] == pytest.approx(0.8) and res["bands"]["≥2.5σ"]["v2"] < 0.8
    assert res["decision"] == "keep"
