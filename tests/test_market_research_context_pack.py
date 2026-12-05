"""alpha-engine-market-research/v1.1: the AI context pack is point-in-time, never defaulted, and its summary only
states numbers that are in the response."""
from __future__ import annotations

import json
import re
import sqlite3
from datetime import date, timedelta
from types import SimpleNamespace

import pytest

from app.forecast import price_range as PR
from app.internal_read_v1.market_research import CONTRACT, build_market_research

S0, S1, S2, S3 = "2026-11-20", "2026-11-24", "2026-11-25", "2026-11-27"


def _bars(end: str, n: int = 240) -> list[list]:
    out, d = [], date.fromisoformat(end)
    while len(out) < n:
        if d.weekday() < 5:
            i = len(out)
            out.append([d.isoformat(), 200 - i * 0.1, 202 - i * 0.1, 199 - i * 0.1, 201 - i * 0.1, 1000 + i])
        d -= timedelta(days=1)
    return out[::-1]


def _loader(end: str):
    rows = _bars(end)
    return lambda conn, symbols, count, until: {s: [r for r in rows if r[0] <= until] for s in symbols}


def _forecast(conn, ticker, fs, created, h, close, *, evaluated=None, realized=None, inside=None, method=PR.METHOD):
    conn.execute(
        "INSERT INTO price_range_forecasts (ticker, feature_session, horizon_sessions, method, run_id, created_at, close, "
        "sigma_daily, lower80, lower50, median, upper50, upper80, z_quantiles_json, calibration_n, realized_session, "
        "realized_close, inside80, inside50, evaluated_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
        (ticker, fs, h, method, "r", created, close, 0.02, close * 0.95, close * 0.98, close, close * 1.02, close * 1.05,
         "{}", 5000, realized, close if realized else None, inside, inside, evaluated))


def _db(*, market: bool = True, perf: bool = True) -> sqlite3.Connection:
    conn = sqlite3.connect(":memory:", check_same_thread=False)
    PR.ensure_schema(conn)
    conn.execute("CREATE TABLE price_bars (tenant_id TEXT, ticker TEXT, timeframe TEXT, timestamp TEXT, open REAL, "
                 "high REAL, low REAL, close REAL, volume REAL)")
    for fs, created, close in ((S0, f"{S0}T22:12:00+00:00", 100.0), (S2, f"{S2}T22:12:00+00:00", 110.0),
                               (S1, f"{S3}T09:00:00+00:00", 999.0)):   # S1 was backfilled on S3: never visible at S1
        for h in (5, 21):
            _forecast(conn, "AAPL", fs, created, h, close)
    # forward outcomes: one realized by S1, one realized later (must not count at S1)
    _forecast(conn, "MSFT", "2026-11-10", "2026-11-10T22:12:00+00:00", 5, 50.0, evaluated=f"{S1}T22:13:00+00:00",
              realized="2026-11-17", inside=1)
    _forecast(conn, "MSFT", "2026-11-18", "2026-11-18T22:12:00+00:00", 5, 50.0, evaluated=f"{S3}T22:13:00+00:00",
              realized=S2, inside=0)
    for run, at, cov in (("c1", f"{S1}T22:12:30+00:00", 0.78), ("c2", f"{S3}T22:12:30+00:00", 0.55)):
        for h in (5, 21):
            conn.execute("INSERT INTO price_range_calibration VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                         (run, PR.METHOD, h, at, at[:10], "2025-11-01", at[:10], 50, 5000, cov, 0.49, cov - 0.02,
                          cov + 0.02, 0.12, 0.06))
    if market:
        for sym, base in (("^VIX", 24.0), ("^VIX3M", 22.0), ("SPY", 600.0)):
            for k, r in enumerate(_bars(S3, 40)):
                v = base + (k % 3) if sym != "SPY" else base * (1 + 0.004 * ((-1) ** k))
                conn.execute("INSERT INTO price_bars VALUES ('default', ?, '1d', ?, ?, ?, ?, ?, 0)",
                             (sym, r[0] + "T00:00:00+00:00", v, v, v, v))
    if perf:
        conn.execute("CREATE TABLE strategy_forward_performance (tenant_id TEXT, strategy_id TEXT, horizon TEXT, "
                     "family TEXT, validated_edge INTEGER, computed_at TEXT)")
        conn.execute("INSERT INTO strategy_forward_performance VALUES ('default', 's1', '5d', 'prediction', 0, ?)",
                     (f"{S3}T22:12:00+00:00",))
    conn.commit()
    return conn


def test_v1_fields_are_unchanged_and_the_contract_is_v1_1() -> None:
    conn = _db()
    with_pack = build_market_research(conn, ticker="AAPL", session=S1, bars_loader=_loader(S1))
    without = build_market_research(None, ticker="AAPL", session=S1, bars_loader=_loader(S1))
    assert with_pack["contract"] == CONTRACT == "alpha-engine-market-research/v1.2"
    for k in ("symbol", "asOfSession", "status", "metrics", "benchmarks", "relativeReturns", "regime",
              "barFingerprints", "observedSessions", "unavailableSymbols", "method", "units"):
        assert with_pack[k] == without[k], k
    assert "Ranges describe the size of likely moves, not their direction." in with_pack["limitations"]


def test_a_past_session_never_sees_a_forecast_or_calibration_created_after_it() -> None:
    conn = _db()
    out = build_market_research(conn, ticker="AAPL", session=S1, bars_loader=_loader(S1))
    pr = out["priceRange"]
    assert pr["featureSession"] == S0 and pr["close"] == 100.0 and pr["availableAt"].startswith(S0)
    assert set(pr["horizons"]) == {"5", "21"} and "999" not in json.dumps(pr)              # no backfilled row
    rel = out["rangeReliability"]
    assert rel["scope"].endswith("not specific to this ticker")
    assert {c["coverage80"] for c in rel["historicalSimulation"]} == {0.78}                # not the later 0.55 run
    assert all(c["asOf"].startswith(S1) for c in rel["historicalSimulation"])
    fwd = {c["horizonSessions"]: c for c in rel["forward"]}
    assert fwd[5]["n"] == 1 and fwd[5]["coverage80"] == 1.0                                # the later miss is excluded
    later = build_market_research(conn, ticker="AAPL", session=S3, bars_loader=_loader(S3))
    assert later["priceRange"]["featureSession"] == S2 and later["priceRange"]["close"] == 110.0  # S1 backfill:
    # created on S3 but for an older session, so S2 (the newest feature session known) wins
    assert {c["coverage80"] for c in later["rangeReliability"]["historicalSimulation"]} == {0.55}


def test_missing_data_stays_absent_and_is_never_defaulted() -> None:
    conn = _db(market=False, perf=False)
    out = build_market_research(conn, ticker="AAPL", session=S1, bars_loader=_loader(S1))
    assert "marketState" not in out and "directionalSignal" not in out
    conn.execute("CREATE TABLE IF NOT EXISTS t (x)")
    for k, r in enumerate(_bars(S1, 3)):                                                   # VIX only, and too little SPY
        conn.execute("INSERT INTO price_bars VALUES ('default', '^VIX', '1d', ?, 30, 30, 30, 30, 0)", (r[0],))
        conn.execute("INSERT INTO price_bars VALUES ('default', 'SPY', '1d', ?, 600, 600, 600, 600, 0)", (r[0],))
    ms = build_market_research(conn, ticker="AAPL", session=S1, bars_loader=_loader(S1))["marketState"]
    assert ms["vixClose"] == 30.0 and "vixToVix3m" not in ms and "spyRealizedVol21" not in ms
    other = build_market_research(conn, ticker="NFLX", session=S1, bars_loader=_loader(S1))  # no forecasts at all
    assert "priceRange" not in other and "No range forecast is available" in other["summary"]
    assert build_market_research(conn, ticker="AAPL", session="2026-11-01",                 # before any forecast
                                 bars_loader=_loader("2026-11-01")).get("priceRange") is None
    empty = sqlite3.connect(":memory:")
    bare = build_market_research(empty, ticker="AAPL", session=S1, bars_loader=_loader(S1))
    assert not {"priceRange", "rangeReliability", "marketState", "directionalSignal"} & set(bare)


def _numbers(text: str) -> list[float]:
    text = re.sub(r"\d{4}-\d{2}-\d{2}", "", text)
    return [float(x.replace(",", "")) for x in re.findall(r"\d[\d,]*\.?\d*", text)]


@pytest.mark.parametrize("session", [S1, S3])
def test_the_summary_only_states_numbers_present_in_the_response(session: str) -> None:
    out = build_market_research(_db(), ticker="AAPL", session=session, bars_loader=_loader(session))
    s = out["summary"]
    assert 2 <= s.count(". ") + 1 <= 4 and "AAPL closed at" in s and "No directional signal is validated." in s
    h5 = out["priceRange"]["horizons"]["5"]
    allowed = {round(out["metrics"]["entry_price"], 2), round(h5["lower80"], 2), round(h5["upper80"], 2),
               round(h5["width80Pct"] * 50, 1), 5.0, 80.0, round(out["marketState"]["vixClose"], 1),
               round([c for c in out["rangeReliability"]["historicalSimulation"] if c["horizonSessions"] == 5][0]
                     ["coverage80"] * 100)}
    for n in _numbers(s):
        assert any(abs(n - a) < 1e-9 for a in allowed), (n, s)
    assert f"forecast made on {S0 if session == S1 else S2}" in s                         # older forecast is labelled


def test_route_accepts_forecast_universe_tickers_and_keeps_404_for_unknown(monkeypatch: pytest.MonkeyPatch) -> None:
    from fastapi import FastAPI
    from starlette.testclient import TestClient

    from app.internal_read_v1 import api_routes

    conn = _db()
    for sym in ("AAPL", "NFLX", "SPY"):
        for r in _bars(S1, 60):
            conn.execute("INSERT INTO price_bars VALUES ('default', ?, '1d', ?, ?, ?, ?, ?, ?)",
                         (sym, r[0] + "T00:00:00+00:00", *r[1:]))
    monkeypatch.setenv("ALPHA_LIVE_UNIVERSE", "SPY")
    monkeypatch.setattr("app.core.active_universe.get_active_universe_tickers",
                        lambda **kw: ["AAPL", "NFLX", "MSFT"])
    monkeypatch.setattr(api_routes, "_svc", lambda req: SimpleNamespace(store=SimpleNamespace(conn=conn)))
    app = FastAPI()
    app.include_router(api_routes.router)
    with TestClient(app) as c:
        ok = c.get("/api/market/research-context", params={"ticker": "AAPL", "session": S1})
        assert ok.status_code == 200 and ok.json()["contract"] == CONTRACT and "priceRange" in ok.json()
        assert c.get("/api/market/research-context", params={"ticker": "NFLX", "session": S1}).status_code == 404
        assert c.get("/api/market/research-context", params={"ticker": "ZZZZ", "session": S1}).status_code == 404
        assert c.get("/api/market/research-context", params={"ticker": "SPY", "session": S1}).status_code == 200


@pytest.mark.parametrize(
    "vix,vix3m,expected_ts",
    [
        (16.0, 19.0, "contango"),
        (20.0, 20.0, "flat"),
        (25.0, 22.0, "inverted"),
    ],
)
def test_market_state_interpretations_and_missing_omission(
    vix: float, vix3m: float, expected_ts: str
) -> None:
    conn = _db(market=False, perf=False)
    for k, r in enumerate(_bars(S1, 30)):
        conn.execute(
            "INSERT INTO price_bars VALUES ('default', '^VIX', '1d', ?, ?, ?, ?, ?, 0)",
            (r[0] + "T00:00:00+00:00", vix, vix, vix, vix),
        )
        conn.execute(
            "INSERT INTO price_bars VALUES ('default', '^VIX3M', '1d', ?, ?, ?, ?, ?, 0)",
            (r[0] + "T00:00:00+00:00", vix3m, vix3m, vix3m, vix3m),
        )
        spy_c = 500.0 * (1.0 + 0.004 * ((-1) ** k))
        conn.execute(
            "INSERT INTO price_bars VALUES ('default', 'SPY', '1d', ?, ?, ?, ?, ?, 0)",
            (r[0] + "T00:00:00+00:00", spy_c, spy_c, spy_c, spy_c),
        )
    conn.commit()
    ms = build_market_research(conn, ticker="AAPL", session=S1, bars_loader=_loader(S1))["marketState"]
    interp = ms["interpretations"]
    assert interp["termStructure"]["state"] == expected_ts
    assert interp["termStructure"]["aboveParity"] is (vix > vix3m)
    assert "volatilityLevel" in interp
    assert "impliedVsRealized" in interp
    assert len(ms["researchFacts"]) == 3

    # Verify VIX-only omits termStructure & impliedVsRealized completely
    vix_only = _db(market=False, perf=False)
    for r in _bars(S1, 3):
        vix_only.execute("INSERT INTO price_bars VALUES ('default', '^VIX', '1d', ?, 31, 31, 31, 31, 0)", (r[0],))
    vix_only.commit()
    ms2 = build_market_research(vix_only, ticker="AAPL", session=S1, bars_loader=_loader(S1))["marketState"]
    assert set(ms2["interpretations"]) == {"volatilityLevel"}
    assert ms2["interpretations"]["volatilityLevel"]["state"] == "stressed"
    assert len(ms2["researchFacts"]) == 1
