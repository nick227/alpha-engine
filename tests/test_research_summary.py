"""alpha-engine-summary/v1: verified-only headline, forward vs historical, normalized returns, explicit gaps."""
from __future__ import annotations

import json
import sqlite3
from pathlib import Path

import pytest

pytest.importorskip("httpx")

from app.internal_read_v1.research_console import summary as S


@pytest.fixture(autouse=True)
def _fresh_cache():
    S.clear_cache()
    yield
    S.clear_cache()


def _conn(tmp_path: Path) -> sqlite3.Connection:
    conn = sqlite3.connect(str(tmp_path / "alpha.db"))
    conn.row_factory = sqlite3.Row
    conn.executescript("""
        CREATE TABLE predictions (id TEXT PRIMARY KEY, tenant_id TEXT, strategy_id TEXT, ticker TEXT, timestamp TEXT,
            prediction TEXT, horizon TEXT, mode TEXT, feature_snapshot_json TEXT DEFAULT '{}', scored_outcome_id TEXT);
        CREATE TABLE prediction_outcomes (id TEXT PRIMARY KEY, tenant_id TEXT, prediction_id TEXT, return_pct REAL,
            direction_correct INTEGER, actual_return REAL, residual_alpha REAL DEFAULT 0, is_quarantined INTEGER DEFAULT 0,
            idempotency_key TEXT);
        CREATE TABLE price_bars (tenant_id TEXT, ticker TEXT, timeframe TEXT, timestamp TEXT, open REAL, high REAL,
            low REAL, close REAL, volume REAL);
        CREATE TABLE discovery_candidate_outcomes (tenant_id TEXT, as_of_date TEXT, symbol TEXT, strategy_type TEXT,
            horizon_days INTEGER, entry_date TEXT, exit_date TEXT, entry_close REAL, exit_close REAL, return_pct REAL,
            created_at TEXT);
        CREATE TABLE strategy_forward_performance (tenant_id TEXT, strategy_id TEXT, horizon TEXT, family TEXT, n INT,
            hits INT, hit_rate REAL, hit_rate_ci_low REAL, hit_rate_ci_high REAL, baseline_hit_rate REAL,
            mean_signed_return REAL, mean_excess_return REAL, validated_edge INT, reason TEXT, first_session TEXT,
            last_exit TEXT, computed_at TEXT);
    """)
    # SPY: 100 -> 102 over the discovery window
    conn.executemany("INSERT INTO price_bars VALUES ('default','SPY','1d',?,1,1,1,?,1)",
                     [("2026-01-05T00:00:00+00:00", 100.0), ("2026-01-12T00:00:00+00:00", 102.0)])
    return conn


def _pred(conn, pid, *, mode, direction, tenant="default", ret, correct, actual=None, okey=None, quarantined=0,
          excess=0.0, target=None, horizon="7d", strategy="s1"):
    snap = json.dumps({"target": target} if target else {})
    conn.execute("INSERT INTO predictions VALUES (?,?,?,?,?,?,?,?,?,?)",
                 (pid, tenant, strategy, "AAA", "2026-01-02", direction, horizon, mode, snap, None))
    conn.execute("INSERT INTO prediction_outcomes VALUES (?,?,?,?,?,?,?,?,?)",
                 (f"o{pid}", tenant, pid, ret, correct, actual, excess, quarantined, okey))


def test_nothing_verified_is_reported_as_such(tmp_path: Path) -> None:
    conn = _conn(tmp_path)
    for i in range(40):  # a strong *historical* result still never becomes a headline
        _pred(conn, f"b{i}", mode="backtest", tenant="backfill", direction="up", ret=0.01 if i % 5 else -0.01,
              correct=int(i % 5 != 0))
    out = S.build_summary(conn)
    assert out["headline"] == {**out["headline"], "status": "no_verified_result", "items": []}
    assert out["unavailable"][0]["metric"] == "verified_headline"
    hist = out["prediction_accuracy"]["by_evidence_and_horizon"][0]
    assert hist["evidence"] == "historical_simulation" and hist["n"] == 40 and hist["verified"] is False
    assert hist["baseline_always_up"] == pytest.approx(0.8)  # always-up on the same windows
    assert hist["validation"] == "hit_rate_not_above_baseline"


def test_only_validated_forward_evidence_and_out_of_sample_wins_make_the_headline(tmp_path: Path) -> None:
    conn = _conn(tmp_path)
    rows = [("good", 1, "validated", 40), ("lucky", 0, "insufficient_sample (8 < 30)", 8)]
    for sid, ok, reason, n in rows:
        conn.execute("INSERT INTO strategy_forward_performance VALUES ('default',?, '7d','prediction',?,?,0.9,0.6,0.95,"
                     "0.5,0.01,0.004,?,?,'2026-11-01','2026-11-20','now')", (sid, n, int(n * 0.9), ok, reason))
    out = S.build_summary(conn)
    assert out["headline"]["status"] == "verified"
    assert [i["strategy"] for i in out["headline"]["items"]] == ["good"]
    assert {r["strategy"] for r in out["strategy_effectiveness"]["forward"]} == {"good", "lucky"}  # all still shown


def test_returns_are_normalized_across_legacy_and_forward_eval_rows(tmp_path: Path) -> None:
    conn = _conn(tmp_path)
    # legacy: return_pct is the raw move; a 'down' call on a -2% move is a +2% signed result
    _pred(conn, "leg", mode="discovery", direction="down", ret=-0.02, correct=1, horizon="5d")
    # forward_eval/v1: return_pct is signed, actual_return is the raw move, residual_alpha the excess
    _pred(conn, "fwd", mode="forward", direction="down", ret=0.03, actual=-0.03, correct=1, excess=0.01,
          okey="forward_eval/v1:fwd", horizon="5d")
    _pred(conn, "q", mode="forward", direction="up", ret=0.5, actual=0.5, correct=1, quarantined=1, horizon="5d")
    out = S.build_summary(conn)
    g = out["prediction_accuracy"]["by_evidence_and_horizon"][0]
    assert g["n"] == 2 and out["prediction_accuracy"]["quarantined_excluded"] == 1
    assert g["mean_signed_return"] == pytest.approx(0.025) and g["baseline_always_up"] == 0.0
    assert g["mean_excess_vs_spy"] == pytest.approx(0.01) and g["excess_n"] == 1  # legacy excess never computed
    assert g["sources"] == ["forward_eval/v1", "legacy"]


def test_excess_target_ml_predictions_are_judged_on_excess(tmp_path: Path) -> None:
    conn = _conn(tmp_path)
    _pred(conn, "ml", mode="forward", direction="up", ret=-0.01, actual=0.02, correct=0, excess=-0.01,
          okey="forward_eval/v1:ml", target="excess_vs_spy")
    g = S.build_summary(conn)["prediction_accuracy"]["by_evidence_and_horizon"][0]
    assert g["mean_signed_return"] == pytest.approx(-0.01) and g["baseline_always_up"] == 0.0


def test_discovery_excess_vs_spy_and_data_quality_flags(tmp_path: Path) -> None:
    conn = _conn(tmp_path)
    rows = [("A", 0.05), ("B", -0.15), ("C", 0.40)]  # B carries the legacy stop-loss cap; mean 10% is implausible
    for sym, ret in rows:
        conn.execute("INSERT INTO discovery_candidate_outcomes VALUES ('default','2025-01-01',?, 'silent_compounder', 5,"
                     "'2026-01-05','2026-01-12',10,11,?,'2026-04-12 00:00:00')", (sym, ret))
    d = S.build_summary(conn)["strategy_effectiveness"]["discovery"][0]
    assert d["evidence"] == "historical_simulation" and d["n"] == 3 and d["verified"] is False
    assert d["mean_excess_vs_spy"] == pytest.approx((0.05 - 0.02 - 0.15 - 0.02 + 0.40 - 0.02) / 3)
    assert d["baseline_always_up"] == 1.0  # SPY rose over that window
    assert d["capped_returns"] == 1 and d["quality"] == "suspect" and len(d["quality_flags"]) == 2


def test_unavailable_metrics_are_explicit_and_result_is_cached(tmp_path: Path) -> None:
    conn = _conn(tmp_path)
    first = S.build_summary(conn)
    names = {u["metric"] for u in first["unavailable"]}
    assert {"forward_forecast_error", "ml_out_of_sample_validation", "legacy_prediction_excess_vs_spy"} <= names
    assert first["forecast_error"]["forward"] is None and first["ml"]["dataset_status"] == "unavailable"
    assert first["cached"] is False and S.build_summary(conn)["cached"] is True


def test_route(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from starlette.testclient import TestClient

    _conn(tmp_path).close()
    monkeypatch.setenv("ALPHA_DB_PATH", str(tmp_path / "alpha.db"))
    monkeypatch.setenv("INTERNAL_READ_INSECURE", "1")
    monkeypatch.delenv("INTERNAL_READ_KEY", raising=False)
    from app.internal_read_v1.app import app

    with TestClient(app) as c:
        body = c.get("/api/console/summary").json()
    assert body["section"] == "summary" and body["summary_contract"] == "alpha-engine-summary/v1"


def test_strongest_experimental_results_are_always_visible_with_limitations(tmp_path: Path) -> None:
    conn = _conn(tmp_path)
    for i in range(40):  # strong historical edge: 90% hits vs an 80% always-up base, never validated
        _pred(conn, f"b{i}", mode="backtest", tenant="backfill", direction="up", ret=0.01 if i % 5 else -0.01,
              correct=int(i % 10 != 0))
    for i in range(10):  # too few rows to rank
        _pred(conn, f"t{i}", mode="backtest", tenant="backfill", direction="up", ret=0.01, correct=1, strategy="tiny")
    out = S.build_summary(conn)
    assert out["headline"]["status"] == "no_verified_result"  # qualification unchanged
    top = out["strongest_experimental"]
    assert top[0]["label"] == "s1 7d"
    assert "tiny 7d" not in [t["label"] for t in top]  # too few rows to rank
    assert any(t["family"] == "research_lab" for t in top)  # packaged lab results are visible, unvalidated
    assert top[0]["edge_vs_baseline"] == pytest.approx(0.9 - 0.8) and top[0]["verified"] is False
    assert any("historical simulation" in l for l in top[0]["limitations"])
    assert any("not validated" in l for l in top[0]["limitations"])
