"""POST /api/portfolio/risk (alpha-engine-portfolio-risk/v1): point in time, coherent maths, honest wording."""
from __future__ import annotations

import json
import math
import re
import shutil
import sqlite3
from datetime import date
from pathlib import Path

import numpy as np
import pytest

pytest.importorskip("httpx")

from app.forecast import price_range as PR
from app.internal_read_v1 import portfolio_risk as PRK
from tests.test_range_shadow import _patch, _with_etfs

SESSION = "2026-11-27"
CONSTS = {"method": "portfolio_range/C-market-sym/v1", "q80_abs": 1.04, "z10": -1.04, "z90": 1.04, "portfolios": 187000,
          "sample_window": ["2025-05-29", "2026-05-20"], "dataset": "pit_v4", "dataset_hash": "x", "as_of": "2026-05-20",
          "selected": "C chosen after comparing A, B, C on the same test dates", "coverage80": 0.779,
          "vix_high_at_forecast": 0.784, "vix_low_at_forecast": 0.774, "big_move": 0.694, "test_dates": 187,
          "down_weeks": 0.805, "up_weeks": 0.758,
          "computed_at": "2026-12-01T08:00:00+00:00"}
BANNED = re.compile(r"\b(buy|sell|bullish|bearish|target|outperform|underperform|should)\b", re.I)


@pytest.fixture()
def db(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> str:
    _patch(monkeypatch)
    path = _with_etfs(tmp_path / "db")
    assert PR.run(path, today=date(2026, 11, 29))["state"] == "succeeded"
    conn = sqlite3.connect(path)                      # as in production: written the evening of the session
    conn.execute("UPDATE price_range_forecasts SET created_at = feature_session || 'T22:12:00+00:00'")
    conn.execute("UPDATE price_range_calibration SET computed_at = feature_session || 'T22:12:30+00:00'")
    conn.commit()
    conn.close()
    monkeypatch.setattr(PRK, "_constants", lambda: dict(CONSTS))
    return path


def _run(path: str, positions, session=SESSION) -> dict:
    conn = sqlite3.connect(path)
    try:
        return PRK.build_portfolio_risk(conn, *PRK.validate(positions, session))
    finally:
        conn.close()


POS = [{"ticker": "T00", "shares": 50}, {"ticker": "T29", "shares": 400}, {"ticker": "T10", "shares": 10},
       {"ticker": "SPY", "shares": 20}, {"ticker": "ZZZZ", "shares": 5}]


def test_page_shows_the_five_outputs_and_details_hold_the_rest(db: str) -> None:
    out = _run(db, POS)
    assert out["contract"] == "alpha-engine-portfolio-risk/v1" and out["asOfSession"] == SESSION
    page = out["page"]
    assert set(page) == {"normalWeek", "positions", "concentration", "marketBackdrop", "honestyLine"}
    assert page["honestyLine"] == ("Portfolio ranges like this held about 78% of the time in testing "
                                   "(fewer in sharp market drops).")
    d = out["details"]
    assert {u["ticker"] for u in d["uncovered"]} == {"SPY"} and d["uncovered"][0]["inPortfolioRisk"]
    assert [u["ticker"] for u in d["unavailable"]] == ["ZZZZ"]                  # no bars: no value, no maths
    rc = d["portfolio"]["riskContribution"]
    assert {r["ticker"] for r in rc} == {"T00", "T29", "T10", "SPY"}            # ETF with bars is in the risk maths
    assert sum(r["riskShare"] for r in rc) == pytest.approx(1.0)
    assert sum(r["valueShare"] for r in rc) == pytest.approx(1.0)
    covered = {p["ticker"]: p for p in d["positions"] if "expectedWeek" in p}
    assert set(covered) == {"T00", "T29", "T10"}
    for p in covered.values():
        ew = p["expectedWeek"]
        assert ew["dollarMove80"] == pytest.approx(p["value"] * ew["halfWidthPct"]) and ew["featureSession"] == SESSION
    rel = d["reliability"]
    assert rel["perStockRanges"]["scope"].endswith("not specific to this ticker")
    assert rel["portfolioRanges"]["constants"]["asOf"] == "2026-05-20" and rel["portfolioRanges"]["n"] == 187000
    assert d["directionalSignal"] if "directionalSignal" in d else True


def test_no_output_changes_when_prices_after_the_session_change(db: str, tmp_path: Path) -> None:
    before = _run(db, POS)
    other = str(tmp_path / "later.db")
    shutil.copy(db, other)
    conn = sqlite3.connect(other)
    conn.execute("UPDATE price_bars SET close = close * 3, open = open * 3, high = high * 3, low = low * 3 "
                 "WHERE substr(timestamp, 1, 10) > ?", (SESSION,))
    conn.commit()
    conn.close()
    assert json.dumps(_run(other, POS), sort_keys=True) == json.dumps(before, sort_keys=True)


def test_risk_maths_single_stock_equals_its_own_market_range(db: str) -> None:
    one = _run(db, [{"ticker": "T05", "shares": 100}])
    port = one["details"]["portfolio"]
    assert port["riskContribution"][0]["riskShare"] == pytest.approx(1.0)
    conn = sqlite3.connect(db)
    dates, closes, kept = PR.load_closes(conn, ["SPY", "T05"], SESSION)
    rets, _ = PR.daily_vol(closes)
    r, m = rets[-63:, kept.index("T05")], rets[-63:, kept.index("SPY")]
    beta = np.cov(r, m, ddof=1)[0, 1] / np.var(m, ddof=1)
    idio = np.std(r - beta * m, ddof=1)
    vix_prev = conn.execute("SELECT close FROM price_bars WHERE ticker = '^VIX' AND substr(timestamp, 1, 10) = ?",
                            (dates[-2],)).fetchone()[0]
    conn.close()
    sp = math.sqrt(beta ** 2 * (vix_prev / 100 / math.sqrt(252)) ** 2 + idio ** 2)
    assert port["sigmaDaily"] == pytest.approx(sp, rel=1e-9)
    assert port["range80"]["lowerPct"] == pytest.approx(-CONSTS["q80_abs"] * sp * math.sqrt(5), rel=1e-9)
    assert port["range80"]["upperPct"] == pytest.approx(CONSTS["q80_abs"] * sp * math.sqrt(5), rel=1e-9)
    assert port["range80"]["upperPct"] == pytest.approx(-port["range80"]["lowerPct"])        # symmetric: no drift


def test_concentration_flags_risk_far_above_value(db: str) -> None:
    out = _run(db, POS)
    for c in out["details"]["portfolio"]["riskContribution"]:
        assert c["flag"] == (c["riskShare"] > 1.5 * c["valueShare"])
    assert out["page"]["concentration"] == [c for c in out["details"]["portfolio"]["riskContribution"] if c["flag"]]


def _numbers(text: str) -> list[float]:
    return [float(x.replace(",", "")) for x in re.findall(r"\d[\d,]*\.?\d*", text)]


@pytest.mark.parametrize("positions", [POS, [{"ticker": "T00", "shares": 1}, {"ticker": "T29", "shares": 2000}]])
def test_summary_states_only_numbers_in_the_response_and_no_recommendation_words(db: str, positions) -> None:
    out = _run(db, positions)
    s, page = out["summary"], out["page"]
    assert 2 <= len(re.findall(r"[.!?](\s|$)", s)) <= 4
    allowed = {round(page["normalWeek"]["halfWidthDollars"]), 80.0, round(page["marketBackdrop"]["vixClose"], 1), 78.0}
    for c in page["concentration"]:
        allowed |= {round(c["valueShare"] * 100), round(c["riskShare"] * 100)}
    for n in _numbers(s):
        assert any(abs(n - a) < 1e-9 for a in allowed), (n, s)
    assert not BANNED.search(s) and not BANNED.search(json.dumps(page))


@pytest.mark.parametrize("body", [
    {"positions": []}, {"positions": [{"ticker": "AAPL", "shares": -5}]}, {"positions": [{"ticker": "AAPL", "shares": 0}]},
    {"positions": [{"ticker": "aa pl", "shares": 1}]}, {"positions": [{"ticker": "AAPL", "shares": "10"}]},
    {"positions": [{"ticker": "AAPL", "shares": 1}, {"ticker": "aapl", "shares": 2}]},
    {"positions": [{"ticker": "AAPL", "shares": 1}], "session": "2026-13-01"},
    {"positions": [{"ticker": "AAPL", "shares": 1}], "note": "x"}, {"positions": "AAPL"}, {},
    {"positions": [{"ticker": "AAPL", "shares": 1, "cost": 3}]}])
def test_empty_or_invalid_input_is_422(body, db: str, monkeypatch: pytest.MonkeyPatch) -> None:
    from starlette.testclient import TestClient

    monkeypatch.setenv("ALPHA_DB_PATH", db)
    monkeypatch.setenv("INTERNAL_READ_INSECURE", "1")
    monkeypatch.delenv("INTERNAL_READ_KEY", raising=False)
    from app.internal_read_v1.app import app

    with TestClient(app) as c:
        r = c.post("/api/portfolio/risk", json=body)
        assert r.status_code == 422
        assert "AAPL" not in r.text and "aapl" not in r.text                  # inputs are not echoed
        bad = c.post("/api/portfolio/risk", content=b"not json", headers={"content-type": "application/json"})
        assert bad.status_code == 422
        unknown_day = c.post("/api/portfolio/risk", json={"positions": [{"ticker": "T00", "shares": 1}],
                                                          "session": "2026-11-28"})        # a Saturday
        assert unknown_day.status_code == 422
        ok = c.post("/api/portfolio/risk", json={"positions": [{"ticker": "T00", "shares": 3}], "session": SESSION})
        assert ok.status_code == 200 and ok.json()["contract"] == PRK.CONTRACT


def test_default_session_is_the_latest_stored_market_session(db: str) -> None:
    out = _run(db, [{"ticker": "T00", "shares": 1}], session=None)
    assert out["asOfSession"] == "2026-12-18"                                    # the fixture's last bar


def test_the_shipped_findings_file_documents_the_constants() -> None:
    c = PRK.__dict__["_constants"]()
    assert c is not None and c["method"] == "portfolio_range/C-market-sym/v1"
    assert c["q80_abs"] > 0 and c["z10"] == -c["z90"] and c["as_of"] < "2026-05-28" and "comparing" in c["selected"]
