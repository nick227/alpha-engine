import sqlite3
from datetime import datetime, timedelta, timezone

import pytest

from app.daytrade import dayplan as D
from app.daytrade import evaluate as E
from app.daytrade import store as DS
from app.market_data import intraday_bars as bars_store


def seed(conn, ticker, sessions, *, drift=0.0):
    """One flat-ish synthetic regular session per date: 390 one-minute bars around 100."""
    bars_store.ensure_schema(conn)
    for k, s in enumerate(sessions):
        clock = E.clock_for(s)
        n = int((clock.close - clock.open).total_seconds() // 60)
        bars = []
        for i in range(n):
            p = 100 + drift * k + (i % 7) * 0.05
            bars.append(bars_store.Bar(ts=clock.open + timedelta(minutes=i), open=p, high=p + 0.2, low=p - 0.2, close=p + 0.05, volume=1000))
        bars_store.upsert(conn, ticker, "sip", bars, fetched_at=datetime(2026, 12, 21, tzinfo=timezone.utc))


@pytest.fixture
def conn(monkeypatch):
    monkeypatch.setattr(D, "MENU", ("SPY",))
    c = sqlite3.connect(":memory:", isolation_level=None)
    cal = [s for s in sorted(bars_store.sessions()) if "2026-11-01" <= s <= "2026-12-18"]
    seed(c, "SPY", cal)
    return c


def test_publishes_a_fixed_menu_with_separate_backtest_and_forward_evidence(conn):
    D.refresh_replays(conn, tickers=("SPY",))
    r = D.publish(conn, "2026-12-21", now=datetime(2026, 12, 18, 23, 30, tzinfo=timezone.utc))
    assert r == {"state": "published", "session": "2026-12-21", "predictions": 3}
    plan = D.dayplan_response(conn, "2026-12-21", today="2026-12-21")
    assert plan["contract"] == "alpha-engine-dayplan/v1" and plan["as_of_session"] == "2026-12-18"
    assert plan["policy"]["selected_by_past_results"] is False and plan["freshness"]["is_current"] is True
    item = plan["tickers"][0]["setups"][0]
    assert item["prediction_id"] == "dp1:2026-12-21:SPY:orb:v1" and item["window_start"] == "2026-12-21T14:35:00+00:00"
    ev = item["evidence"]
    assert ev["backtest"]["evidence_kind"] == "backtest" and ev["forward"]["evidence_kind"] == "forward"
    assert ev["forward"]["n"] == 0 and ev["verdict"] == "no_proven_edge"


def test_a_plan_is_frozen_once_published(conn):
    D.publish(conn, "2026-12-21")
    first = DS.read_dayplan(conn, "2026-12-21")
    assert D.publish(conn, "2026-12-21") == {"state": "exists", "session": "2026-12-21"}
    assert DS.read_dayplan(conn, "2026-12-21") == first


def test_refuses_to_publish_or_score_without_the_bars(conn):
    with pytest.raises(D.NotReady):
        D.publish(conn, "2026-12-23")  # 12-21 and 12-22 are not stored
    D.publish(conn, "2026-12-21")
    with pytest.raises(D.NotReady):
        D.score_session(conn, "2026-12-21")
    assert D.score_session(conn, "2026-12-17") == {"state": "no_plan", "session": "2026-12-17"}


def test_scored_sessions_become_forward_evidence_for_later_plans(conn):
    D.publish(conn, "2026-12-18")
    assert D.score_session(conn, "2026-12-18")["outcomes"] == 3
    out = D.outcomes_response(conn, "2026-12-18")
    assert out["contract"] == "alpha-engine-setup-outcomes/v1" and out["evidence_kind"] == "forward"
    assert {o["setup"] for o in out["outcomes"]} == {"orb", "pd_reclaim", "vwap_reclaim"}
    D.publish(conn, "2026-12-21")
    fwd = DS.read_dayplan(conn, "2026-12-21")["tickers"][0]["setups"][0]["evidence"]["forward"]
    assert fwd["sessions_seen"] == 1


def test_verdict_needs_the_full_forward_rule():
    base = {"baseline": 1 / 3}
    assert D.verdict({**base, "n": 29, "independent_sessions": 29, "hit_rate_lower95": 0.6}) == "no_proven_edge"
    assert D.verdict({**base, "n": 40, "independent_sessions": 14, "hit_rate_lower95": 0.6}) == "no_proven_edge"
    assert D.verdict({**base, "n": 40, "independent_sessions": 20, "hit_rate_lower95": 0.30}) == "no_proven_edge"
    assert D.verdict({**base, "n": 40, "independent_sessions": 20, "hit_rate_lower95": 0.40}) == "passed_forward_rule"
