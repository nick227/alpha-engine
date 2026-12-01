"""Shadow ranges for index/sector ETFs: recorded next to v2, scored the same way, never served."""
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
from app.forecast import range_shadow as S
from tests.test_price_range import _db, _sessions

STOCKS = [f"T{i:02d}" for i in range(30)]


def _with_etfs(tmp_path: Path, end: date = date(2026, 12, 18)) -> str:
    tmp_path.mkdir(parents=True, exist_ok=True)
    path = _db(tmp_path, end=end)
    conn = sqlite3.connect(path)
    rng = np.random.default_rng(5)
    days = _sessions(700, end)
    market = rng.normal(0.0003, 0.011, len(days))
    vix = 18 + 6 * np.abs(np.sin(np.arange(len(days)) / 40))
    rows = []
    for k, t in enumerate(S.SHADOW_TICKERS):
        beta = 1.0 if t == "SPY" else 0.7 + 0.05 * k
        px = 100.0
        for i, d in enumerate(days):
            px *= float(np.exp(beta * market[i] + (0 if t == "SPY" else rng.normal(0, 0.006))))
            rows.append(("default", t, "1d", f"{d}T00:00:00+00:00", px, px, px, px, 1e6))
    rows += [("default", S.VIX, "1d", f"{d}T00:00:00+00:00", v, v, v, v, 0) for d, v in zip(days, vix)]
    conn.executemany("INSERT INTO price_bars VALUES (?,?,?,?,?,?,?,?,?)", rows)
    conn.commit()
    conn.close()
    return path


def _patch(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("app.market_data.freshness.require_fresh",
                        lambda conn, tiers, today: {"reference": {"latest_session": "2026-11-27"}})
    monkeypatch.setattr("app.market_data.config.resolve_universe", lambda conn: {"active": STOCKS})


def _rows(path: str, where: str) -> list[tuple]:
    conn = sqlite3.connect(path)
    out = conn.execute(f"SELECT ticker, feature_session, horizon_sessions, method, close, sigma_daily, lower80, lower50, "
                       f"median, upper50, upper80, inside80, inside50 FROM price_range_forecasts WHERE {where} "
                       "ORDER BY 1, 2, 3, 4").fetchall()
    conn.close()
    return out


def test_shadow_is_recorded_scored_and_leaves_v2_untouched(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    _patch(monkeypatch)
    with_shadow = _with_etfs(tmp_path / "a")
    rec = P.run(with_shadow, today=date(2026, 11, 29))
    assert rec["state"] == "succeeded" and rec["shadow"]["state"] == "succeeded", rec
    assert rec["shadow"]["persisted"] == {S.METHOD_V2_ETF: 26, S.METHOD_TWOPART: 26}     # 13 ETFs x 2 horizons
    assert rec["persisted"]["forecasts_written"] == 60                                     # v2: stocks only, as before
    # the same run without the shadow step writes identical v2 rows
    monkeypatch.setattr(P, "_shadow", lambda conn, session: {"state": "skipped", "reason": "test"})
    without = _with_etfs(tmp_path / "b")
    P.run(without, today=date(2026, 11, 29))
    v2 = f"method = '{P.METHOD}'"
    shadow_only = "method IN ('" + "','".join(S.SHADOW_METHODS) + "')"
    assert _rows(with_shadow, v2) == _rows(without, v2) and _rows(without, shadow_only) == []
    # scored the same way: the ranges stage evaluates matured shadow rows too
    conn = sqlite3.connect(with_shadow)
    got = dict(conn.execute("SELECT method, COUNT(*) FROM price_range_forecasts WHERE evaluated_at IS NOT NULL "
                            "GROUP BY 1").fetchall())
    assert got == {P.METHOD: 30, RB.SERVED_METHOD: 30, S.METHOD_V2_ETF: 13, S.METHOD_TWOPART: 13}  # 5-session rows
    runs = {r[0] for r in conn.execute("SELECT DISTINCT run_id FROM price_range_forecasts WHERE method IN (?, ?)",
                                       S.SHADOW_METHODS)}
    assert runs == {f"{rec['run_id']}-shadow-v2etf", f"{rec['run_id']}-shadow-twopart"}
    cal = dict(conn.execute("SELECT method, COUNT(*) FROM price_range_calibration GROUP BY 1").fetchall())
    assert cal == {P.METHOD: 2, RB.SERVED_METHOD: 2, S.METHOD_V2_ETF: 2, S.METHOD_TWOPART: 2}
    conn.close()


def test_served_responses_are_identical_with_or_without_shadow_rows(tmp_path: Path,
                                                                    monkeypatch: pytest.MonkeyPatch) -> None:
    _patch(monkeypatch)
    path = _with_etfs(tmp_path)
    P.run(path, today=date(2026, 11, 29))
    from starlette.testclient import TestClient

    monkeypatch.setenv("ALPHA_DB_PATH", path)
    monkeypatch.setenv("INTERNAL_READ_INSECURE", "1")
    monkeypatch.delenv("INTERNAL_READ_KEY", raising=False)
    from app.internal_read_v1.app import app

    queries = [{}, {"ticker": "T00"}, {"ticker": "SPY"}, {"horizon": "5"},
               {"ticker": "T00", "as_of": "2026-11-28T00:00:00Z"}, {"as_of": "2026-12-31T00:00:00Z"}]

    def snapshot() -> list[str]:
        with TestClient(app) as c:
            out = [c.get("/api/console/forecasts", params=q).json() for q in queries]
        for o in out:
            o.pop("generated_at", None)
        return [json.dumps(o, sort_keys=True, default=str) for o in out]

    before = snapshot()
    assert '"' + S.METHOD_TWOPART not in "".join(before) and '"' + S.METHOD_V2_ETF not in "".join(before)
    spy = json.loads(before[2])
    assert spy["latest"]["total"] == 0 and spy["history"] == []                           # ETFs: shadow only
    conn = sqlite3.connect(path)
    conn.execute("DELETE FROM price_range_forecasts WHERE method IN (?, ?)", S.SHADOW_METHODS)
    conn.execute("DELETE FROM price_range_calibration WHERE method IN (?, ?)", S.SHADOW_METHODS)
    conn.commit()
    conn.close()
    assert snapshot() == before


def test_a_shadow_failure_never_affects_the_served_method(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    _patch(monkeypatch)
    path = _with_etfs(tmp_path)

    def boom(conn, session):
        raise RuntimeError("shadow broke")

    monkeypatch.setattr(S, "shadow_forecasts", boom)
    rec = P.run(path, today=date(2026, 11, 29))
    assert rec["state"] == "succeeded" and rec["persisted"]["forecasts_written"] == 60
    assert rec["shadow"] == {"state": "failed", "error": "RuntimeError: shadow broke"}

    real_persist = P.persist
    monkeypatch.undo()
    _patch(monkeypatch)

    def persist(conn, fc, bt, *, method=P.METHOD, **kw):            # the shadow write fails half-way
        if method in S.SHADOW_METHODS:
            real_persist(conn, fc, bt, method=method, **kw)
            raise sqlite3.OperationalError("disk full")
        return real_persist(conn, fc, bt, method=method, **kw)

    monkeypatch.setattr(P, "persist", persist)
    path2 = _with_etfs(tmp_path / "b")
    rec = P.run(path2, today=date(2026, 11, 29))
    assert rec["state"] == "succeeded" and rec["shadow"]["state"] == "failed"
    assert len(_rows(path2, f"method = '{P.METHOD}'")) == 60
    assert _rows(path2, "method IN ('" + "','".join(S.SHADOW_METHODS) + "')") == []


def test_twopart_vol_uses_only_data_known_at_the_forecast_session() -> None:
    rng = np.random.default_rng(1)
    n, tickers = 300, ["SPY", "QQQ", "XLE"]
    m = rng.normal(0, 0.01, n)
    closes = np.column_stack([100 * np.exp(np.cumsum(b * m + rng.normal(0, s, n)))
                              for b, s in ((1.0, 0.0), (1.2, 0.004), (0.8, 0.008))])
    vix = 15 + 10 * rng.random(n)
    _, sig = S.twopart_vol(closes, tickers, vix)
    i = 250
    later = closes.copy()
    later[i + 1:] *= 3.0
    v2 = vix.copy()
    v2[i:] = 80.0                                                    # today's VIX is not used today
    assert np.allclose(S.twopart_vol(later, tickers, v2)[1][i], sig[i])
    v3 = vix.copy()
    v3[i - 1] = 80.0                                                 # yesterday's VIX is
    assert not np.allclose(S.twopart_vol(closes, tickers, v3)[1][i], sig[i])
    # SPY: beta 1 and almost no residual, so the market part dominates
    assert sig[i, 0] == pytest.approx(vix[i - 1] / 100 / np.sqrt(252), rel=0.05)
