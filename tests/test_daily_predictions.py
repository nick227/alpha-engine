"""daily_technical/v1: faithful daily inputs, no look-ahead, real regime gates, forward-only idempotent persistence."""
from __future__ import annotations

import json
import sqlite3
from datetime import date, timedelta
from pathlib import Path

import numpy as np
import pytest

from app.core.types import StrategyConfig
from app.engine import daily_predictions as D
from app.engine.regime_service import GateDecision
from app.market_data.freshness import StaleDataError

LATEST = "2026-11-27"


def _sessions(n: int, end: date) -> list[date]:
    out, d = [], end
    while len(out) < n:
        if d.weekday() < 5:
            out.append(d)
        d -= timedelta(days=1)
    return out[::-1]


DAYS = _sessions(260, date.fromisoformat(LATEST))


def _series(kind: str) -> list[float]:
    rng = np.random.default_rng(3)
    if kind == "trend_down":      # steady decline: strong trend, deeply oversold
        return [200 * (0.993 ** i) for i in range(len(DAYS))]
    if kind == "chop_then_drop":  # range-bound, then a sharp 4-day drop
        base = [100 + 2 * np.sin(i / 3) + rng.normal(0, 0.3) for i in range(len(DAYS) - 4)]
        return base + [base[-1] * f for f in (0.95, 0.91, 0.87, 0.84)]
    return [100 * float(np.exp(0.0005 * i + rng.normal(0, 0.01))) for i in range(len(DAYS))]


SCHEMA = """
CREATE TABLE price_bars (tenant_id TEXT NOT NULL, ticker TEXT NOT NULL, timeframe TEXT NOT NULL, timestamp TEXT NOT NULL,
    open REAL NOT NULL, high REAL NOT NULL, low REAL NOT NULL, close REAL NOT NULL, volume REAL NOT NULL,
    PRIMARY KEY (tenant_id, ticker, timeframe, timestamp)) WITHOUT ROWID;
CREATE TABLE strategies (id TEXT PRIMARY KEY, tenant_id TEXT NOT NULL, name TEXT NOT NULL, version TEXT NOT NULL,
    strategy_type TEXT NOT NULL, mode TEXT NOT NULL, active INTEGER NOT NULL, config_json TEXT NOT NULL);
CREATE TABLE predictions (id TEXT PRIMARY KEY, tenant_id TEXT NOT NULL, strategy_id TEXT NOT NULL,
    scored_event_id TEXT NOT NULL, ticker TEXT NOT NULL, timestamp TEXT NOT NULL, prediction TEXT NOT NULL,
    confidence REAL NOT NULL, horizon TEXT NOT NULL, entry_price REAL NOT NULL, mode TEXT NOT NULL,
    feature_snapshot_json TEXT NOT NULL, regime TEXT, trend_strength TEXT, idempotency_key TEXT,
    scored_outcome_id TEXT, scored_at TEXT, run_id TEXT, predicted_return REAL NOT NULL DEFAULT 0.0, direction TEXT,
    prediction_id TEXT);
CREATE UNIQUE INDEX idx_predictions_idempotency ON predictions(tenant_id, idempotency_key);
CREATE TABLE prediction_runs (id TEXT PRIMARY KEY, tenant_id TEXT NOT NULL, ingress_start TEXT NOT NULL,
    ingress_end TEXT NOT NULL, prediction_start TEXT NOT NULL, prediction_end TEXT NOT NULL, timeframe TEXT NOT NULL,
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP, regime TEXT);
"""

STRATEGIES = [
    ("technical-rsi-v1-7d", "default", "technical_rsi_reversion", 1, {"horizon": "7d", "oversold": 30, "overbought": 70}),
    ("technical-rsi-v1", "default", "technical_rsi_reversion", 1, {"horizon": "15m"}),
    ("technical-vwap-v1-1d", "default", "technical_vwap_reclaim", 1, {"horizon": "1d"}),
    ("technical-breakout-v1", "backfill", "technical_range_breakout_continuation", 1, {"horizon": "30d"}),
    ("technical-bollinger-v1-1d", "default", "technical_bollinger_reversion", 0, {"horizon": "1d"}),
    ("silent_compounder_v1", "default", "discovery", 1, {}),
]


def _db(tmp_path: Path, series: dict[str, str]) -> str:
    path = str(tmp_path / "alpha.db")
    conn = sqlite3.connect(path)
    conn.executescript(SCHEMA)
    rows = []
    for t, kind in {"SPY": "up", **series}.items():
        for d, c in zip(DAYS, _series(kind)):
            rows.append(("default", t, "1d", f"{d}T00:00:00+00:00", c, c * 1.01, c * 0.99, c, 1e6))
    conn.executemany("INSERT INTO price_bars VALUES (?,?,?,?,?,?,?,?,?)", rows)
    conn.executemany("INSERT INTO strategies VALUES (?,?,?,?,?,'backtest',?,?)",
                     [(i, ten, i, "v1", st, a, json.dumps(c)) for i, ten, st, a, c in STRATEGIES])
    conn.commit()
    conn.close()
    return path


@pytest.fixture
def fresh(monkeypatch: pytest.MonkeyPatch):
    def setup(tickers: list[str]) -> None:
        monkeypatch.setattr(D, "require_fresh", lambda conn, tiers, today: {"reference": {"latest_session": LATEST}})
        monkeypatch.setattr(D, "resolve_universe", lambda conn: {"active": tickers})
    return setup


def test_strategy_rows_are_classified(tmp_path: Path) -> None:
    conn = sqlite3.connect(_db(tmp_path, {}))
    runnable, skipped = D.load_strategy_rows(conn)
    assert [s.id for s in runnable] == ["technical-breakout-v1", "technical-rsi-v1-7d"]
    assert all(s.mode == "forward" for s in runnable)
    reasons = {s["id"]: s["reason"] for s in skipped}
    assert reasons == {"technical-bollinger-v1-1d": "inactive", "technical-rsi-v1": "horizon 15m is not daily",
                       "technical-vwap-v1-1d": "needs intraday VWAP reclaim"}


def test_context_has_no_lookahead_and_requires_current_bar(tmp_path: Path) -> None:
    path = _db(tmp_path, {"AAA": "up"})
    conn = sqlite3.connect(path)
    before = D._load_bars(conn, ["AAA", "SPY"], LATEST)
    ctx = D.build_context(before["AAA"], before["SPY"], LATEST)
    # bars after the feature session must change nothing
    conn.execute("INSERT INTO price_bars VALUES ('default','AAA','1d','2026-11-30T00:00:00+00:00',1,1,1,1,1)")
    after = D._load_bars(conn, ["AAA", "SPY"], LATEST)
    assert D.build_context(after["AAA"], after["SPY"], LATEST) == ctx
    assert not any(k.startswith("future_") for k in ctx)
    assert not any(k.startswith("future_") for b in ctx["benchmarks"].values() for k in b)
    assert ctx["entry_price"] == pytest.approx(_series("up")[-1]) and ctx["adx_14"] is not None
    assert D.build_context(before["AAA"].iloc[:-1], before["SPY"], LATEST) is None  # last bar is not T


def test_adx_matches_wilder_reference() -> None:
    import pandas as pd

    rng = np.random.default_rng(1)
    c = pd.Series(100 * np.exp(np.cumsum(rng.normal(0, 0.01, 120))))
    df = pd.DataFrame({"close": c, "high": c * (1 + rng.uniform(0, 0.01, 120)), "low": c * (1 - rng.uniform(0, 0.01, 120))})
    up, dn = df.high.diff(), -df.low.diff()
    pdm = pd.Series(np.where((up > dn) & (up > 0), up, 0.0))
    mdm = pd.Series(np.where((dn > up) & (dn > 0), dn, 0.0))
    tr = pd.concat([df.high - df.low, (df.high - c.shift()).abs(), (df.low - c.shift()).abs()], axis=1).max(axis=1)
    ew = lambda s: s.ewm(alpha=1 / 14, adjust=False).mean()  # noqa: E731
    pdi, mdi = 100 * ew(pdm) / ew(tr), 100 * ew(mdm) / ew(tr)
    ref = float(ew(100 * (pdi - mdi).abs() / (pdi + mdi)).iloc[-1])
    assert D.adx14(df) == pytest.approx(ref, abs=0.5)


def test_regime_gate_blocks_mean_reversion_in_strong_trend(tmp_path: Path) -> None:
    conn = sqlite3.connect(_db(tmp_path, {"FALL": "trend_down"}))
    runnable, _ = D.load_strategy_rows(conn)
    rsi = [s for s in runnable if s.id == "technical-rsi-v1-7d"]
    rows, stats = D.predict(conn, latest=LATEST, tickers=["FALL"], strategies=rsi,
                            published_at="2026-11-27T22:40:00+00:00", run_id="r")
    assert rows == [] and stats["by_strategy"]["technical-rsi-v1-7d"]["gated"] == 1


def test_emits_with_real_entry_price_and_forward_snapshot(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    conn = sqlite3.connect(_db(tmp_path, {"DROP": "chop_then_drop"}))
    monkeypatch.setattr(D, "decide_strategy_gate", lambda **kw: GateDecision(allowed=True, confidence_multiplier=0.5))
    rsi = StrategyConfig(id="technical-rsi-v1-7d", name="r", version="v1", strategy_type="technical_rsi_reversion",
                         mode="forward", config={"horizon": "7d", "oversold": 30, "overbought": 70})
    rows, _ = D.predict(conn, latest=LATEST, tickers=["DROP"], strategies=[rsi],
                        published_at="2026-11-27T22:40:00+00:00", run_id="r")
    assert len(rows) == 1
    r = rows[0]
    assert r["direction"] == "up" and r["mode"] == "forward" and r["horizon"] == "7d"
    assert r["entry_price"] == pytest.approx(_series("chop_then_drop")[-1])  # never the 100.0 default
    snap = json.loads(r["feature_snapshot_json"])
    assert snap["feature_session"] == LATEST and snap["horizon_sessions"] == 5
    assert snap["entry_rule"] == "first_session_close_after_publication" and snap["context"]["rsi_14"] < 30
    assert r["confidence"] < 0.6  # gate multiplier applied
    assert r["idempotency_key"] == f"{D.SOURCE}:technical-rsi-v1-7d:DROP:{LATEST}"


def test_run_persists_once_and_preserves_history(tmp_path: Path, fresh, monkeypatch: pytest.MonkeyPatch) -> None:
    path = _db(tmp_path, {"DROP": "chop_then_drop", "AAA": "up"})
    fresh(["DROP", "AAA", "NOPE"])
    monkeypatch.setattr(D, "decide_strategy_gate", lambda **kw: GateDecision(allowed=True))
    conn = sqlite3.connect(path)
    conn.execute("INSERT INTO predictions (id, tenant_id, strategy_id, scored_event_id, ticker, timestamp, prediction, "
                 "confidence, horizon, entry_price, mode, feature_snapshot_json, idempotency_key) VALUES "
                 "('old','default','technical-rsi-v1-7d','e','AAA','2026-01-02T00:00:00Z','up',0.6,'7d',10,"
                 "'backtest','{}','legacy')")
    conn.commit()
    rec = D.run(path, today=date(2026, 11, 29))
    assert rec["state"] == "succeeded", rec
    assert rec["no_context"] == ["NOPE"] and rec["persisted"]["inserted"] == rec["predictions"] >= 1
    rec2 = D.run(path, today=date(2026, 11, 29))
    assert rec2["persisted"] == {"inserted": 0, "duplicates_ignored": rec["predictions"]}
    from app.internal_read_v1.research_data import CATALOG_BY_NAME
    kinds = dict(conn.execute(f"SELECT id, {CATALOG_BY_NAME['predictions'].evidence_sql} FROM predictions").fetchall())
    assert kinds.pop("old") == "backtest" and set(kinds.values()) == {"forward"}
    assert conn.execute("SELECT COUNT(*) FROM prediction_runs").fetchone()[0] == 2
    assert D.read_status(path)["state"] == "succeeded"


def test_blocked_and_dry_run_write_nothing(tmp_path: Path, fresh, monkeypatch: pytest.MonkeyPatch) -> None:
    path = _db(tmp_path, {"AAA": "up"})
    fresh(["AAA"])
    assert D.run(path, today=date(2026, 11, 29), dry_run=True)["state"] == "succeeded"
    assert D.read_status(path) is None

    def stale(conn, tiers, today):
        raise StaleDataError("active: coverage 50% < 95%", {})

    monkeypatch.setattr(D, "require_fresh", stale)
    rec = D.run(path, today=date(2026, 11, 29))
    assert rec["state"] == "blocked" and rec["reason"] == "stale_inputs"
    assert sqlite3.connect(path).execute("SELECT COUNT(*) FROM predictions").fetchone()[0] == 0


def test_schema_guard_requires_idempotency_index(tmp_path: Path, fresh) -> None:
    path = _db(tmp_path, {"AAA": "up"})
    fresh(["AAA"])
    conn = sqlite3.connect(path)
    conn.execute("DROP INDEX idx_predictions_idempotency")
    conn.commit()
    rec = D.run(path, today=date(2026, 11, 29))
    assert rec["state"] == "failed" and "idempotency_key" in rec["error"]


def test_run_records_the_real_data_cutoff(tmp_path: Path, fresh, monkeypatch: pytest.MonkeyPatch) -> None:
    from app.jobs import market_data

    path = _db(tmp_path, {"AAA": "up"})
    fresh(["AAA"])
    assert D.data_cutoff(path, LATEST) == LATEST  # no refresh recorded yet
    market_data._write_status(path, {"state": "succeeded", "finished_at": "2026-11-27T22:10:00+00:00"})
    assert D.data_cutoff(path, LATEST) == "2026-11-27T22:10:00+00:00"
    market_data._write_status(path, {"state": "failed", "finished_at": "2026-11-27T22:10:00+00:00"})
    assert D.data_cutoff(path, LATEST) == LATEST
    market_data._write_status(path, {"state": "succeeded", "finished_at": "2026-11-26T22:10:00+00:00"})
    assert D.data_cutoff(path, LATEST) == LATEST  # a refresh before the session is not its cutoff
    market_data._write_status(path, {"state": "succeeded", "finished_at": "2026-11-27T22:10:00+00:00"})
    D.run(path, today=date(2026, 11, 29))
    row = sqlite3.connect(path).execute("SELECT ingress_start, ingress_end FROM prediction_runs").fetchone()
    assert row == (LATEST, "2026-11-27T22:10:00+00:00")
