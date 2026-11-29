"""ML training/inference separation: strict production features, read-only access, gates kept."""
from __future__ import annotations

import json
import sqlite3
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import numpy as np
import pytest

from app.core.types import StrategyConfig
from app.market_data import fred as fred_store
from app.ml.feature_builder import FeatureBuilder
from app.ml.predict import MLPredictor, _load_latest_model

AS_OF = date(2026, 11, 30)


def _sessions(n: int, end: date) -> list[date]:
    out, d = [], end
    while len(out) < n:
        if d.weekday() < 5:
            out.append(d)
        d -= timedelta(days=1)
    return out[::-1]


def _db(tmp_path: Path, *, last: date = date(2026, 11, 27)) -> str:
    path = str(tmp_path / "alpha.db")
    conn = sqlite3.connect(path)
    conn.executescript("""
        CREATE TABLE price_bars (tenant_id TEXT NOT NULL, ticker TEXT NOT NULL, timeframe TEXT NOT NULL,
            timestamp TEXT NOT NULL, open REAL NOT NULL, high REAL NOT NULL, low REAL NOT NULL, close REAL NOT NULL,
            volume REAL NOT NULL, PRIMARY KEY (tenant_id, ticker, timeframe, timestamp)) WITHOUT ROWID;
        CREATE TABLE ml_models (model_id TEXT PRIMARY KEY, tenant_id TEXT NOT NULL DEFAULT 'default', horizon TEXT NOT NULL,
            train_start TEXT NOT NULL, train_end TEXT NOT NULL, weights_json TEXT NOT NULL, scaler_json TEXT NOT NULL,
            clip_params_json TEXT NOT NULL, feature_importance_json TEXT NOT NULL, baseline_accuracy REAL NOT NULL,
            model_accuracy REAL NOT NULL, ic_score REAL NOT NULL, avg_return REAL NOT NULL, win_rate REAL NOT NULL,
            train_rows INTEGER NOT NULL, feature_coverage_used REAL NOT NULL, score_std REAL NOT NULL DEFAULT 0.01,
            passed_gate INTEGER NOT NULL DEFAULT 0, created_at TEXT NOT NULL, group_weights_json TEXT NOT NULL DEFAULT '{}');
    """)
    rng = np.random.default_rng(5)
    rows = []
    for t in ("AAPL", "SPY"):
        px = 100.0
        for d in _sessions(300, last):
            px *= float(np.exp(rng.normal(0.0005, 0.01)))
            rows.append(("default", t, "1d", f"{d}T00:00:00+00:00", px, px * 1.01, px * 0.99, px, 1e6))
    # training-tenant bars with absurd prices: inference must never read them
    rows += [("ml_train", "AAPL", "1d", f"{d}T00:00:00+00:00", 9999, 9999, 9999, 9999, 1) for d in _sessions(300, last)]
    conn.executemany("INSERT INTO price_bars VALUES (?,?,?,?,?,?,?,?,?)", rows)
    fred_store.ensure_table(conn)
    fred_store.upsert_series(conn, "T10Y2Y", [((last - timedelta(days=i)).isoformat(), 0.5 + i / 1000) for i in range(30)])
    conn.commit()
    conn.close()
    return path


def _model(path: str, *, created: datetime, horizon: str = "7d", tenant: str = "ml_train", features=("stock_r5",)) -> None:
    conn = sqlite3.connect(path)
    conn.execute("INSERT INTO ml_models VALUES (?, ?, ?, '2025-01-01', '2025-06-30', ?, '{}', '{}', ?, 0, 0.6, 0.1, 0, 0.5, "
                 "1000, 1.0, 0.01, 1, ?, '{}')",
                 (f"m_{created.isoformat()}", tenant, horizon,
                  json.dumps({"intercept": 0.0, "weights": {f: 1.0 for f in features}, "feature_names": list(features)}),
                  json.dumps({f: 1.0 for f in features}), created.strftime("%Y-%m-%d %H:%M:%S")))
    conn.commit()
    conn.close()


def test_strict_builder_is_read_only_and_never_creates_a_database(tmp_path: Path) -> None:
    missing = tmp_path / "nope" / "alpha.db"
    with pytest.raises(FileNotFoundError):
        FeatureBuilder(db_path=missing, strict=True)
    assert not missing.exists()
    fb = FeatureBuilder(db_path=_db(tmp_path), strict=True)
    with pytest.raises(sqlite3.OperationalError):
        fb.conn.execute("DELETE FROM price_bars")


def test_strict_bars_dedupe_sessions_and_refuse_stale_data(tmp_path: Path) -> None:
    path = _db(tmp_path)
    conn = sqlite3.connect(path)
    conn.execute("INSERT INTO price_bars VALUES ('default','AAPL','1d','2026-11-25',5,5,5,5,1)")  # legacy duplicate
    conn.commit()
    strict = FeatureBuilder(db_path=path, strict=True)
    bars = strict._get_bars("AAPL", AS_OF, 10, 0)
    assert bars["timestamp"].dt.date.is_unique and 5.0 not in set(bars["close"])
    assert strict._get_bars("AAPL", AS_OF + timedelta(days=30), 10, 0) is None  # 33 days stale
    legacy = FeatureBuilder(db_path=path)  # training behaviour unchanged
    assert legacy._get_bars("AAPL", AS_OF + timedelta(days=30), 10, 0) is not None
    assert not legacy._get_bars("AAPL", AS_OF, 10, 0)["timestamp"].dt.date.is_unique


def test_fred_from_macro_series_with_cadence_limits(tmp_path: Path) -> None:
    path = _db(tmp_path)
    fb = FeatureBuilder(db_path=path, dumps_root=tmp_path / "no_dumps", strict=True, fred_max_age_days={"T10Y2Y": 10})
    assert fb._fred_value("T10Y2Y", AS_OF, 1, 0, "level") == pytest.approx(0.5)
    assert fb._fred_value("T10Y2Y", AS_OF + timedelta(days=20), 1, 0, "level") is None  # 23 days old
    assert fb._fred_value("UNRATE", AS_OF, 1, 0, "level") is None
    parquet_only = FeatureBuilder(db_path=path, dumps_root=tmp_path / "no_dumps", fred_source="parquet")
    assert parquet_only._fred_value("T10Y2Y", AS_OF, 1, 0, "level") is None
    with pytest.raises(ValueError):
        FeatureBuilder(db_path=path, fred_source="web")


def test_model_age_gate_is_kept_and_loader_is_read_only(tmp_path: Path) -> None:
    path = _db(tmp_path)
    _model(path, created=datetime(2026, 4, 12, tzinfo=timezone.utc))
    assert _load_latest_model(Path(path), "ml_train", "7d", 30) is None
    assert _load_latest_model(Path(path), "ml_train", "7d", 10_000) is not None
    ghost = tmp_path / "ghost.db"
    assert _load_latest_model(ghost, "ml_train", "7d", 30) is None and not ghost.exists()


def test_predictor_uses_training_tenant_models_and_production_features(tmp_path: Path,
                                                                       monkeypatch: pytest.MonkeyPatch) -> None:
    path = _db(tmp_path)
    monkeypatch.setenv("ALPHA_DB_PATH", path)
    monkeypatch.chdir(tmp_path)  # a cwd-relative data/alpha.db must not be created
    _model(path, created=datetime.now(timezone.utc) - timedelta(days=1))
    cfg = StrategyConfig(id="ml-factor-v1", name="ml", version="v1", strategy_type="ml_factor", mode="forward",
                         config={"horizon": "7d", "min_feature_coverage": 0.0, "max_model_age_days": 30})
    from app.core.types import MRAOutcome, ScoredEvent

    ev = ScoredEvent(id="e", raw_event_id="e", primary_ticker="AAPL", category="daily_bar", materiality=0,
                     direction="neutral", confidence=0, company_relevance=1, concept_tags=[], explanation_terms=[])
    mra = MRAOutcome(id="e", scored_event_id="e", return_1m=0, return_5m=0, return_15m=0, return_1h=0, volume_ratio=1,
                     vwap_distance=0, range_expansion=1, continuation_slope=0, pullback_depth=0, mra_score=0)
    with MLPredictor(cfg) as ml:
        assert ml._fb.tenant_id == "default" and ml._tenant_id == "ml_train" and ml._fb.strict
        feats, _ = ml._fb.build("AAPL", AS_OF, "7d")
        bars = ml._fb._get_bars("AAPL", AS_OF, 5, 0)
        assert bars["close"].max() < 9999  # never the training tenant's prices
        p = ml.maybe_predict(ev, mra, {"entry_price": 101.0}, datetime(2026, 11, 27, 22, 40, tzinfo=timezone.utc))
    assert p is not None and p.feature_snapshot["model_id"].startswith("m_") and p.entry_price == 101.0
    assert not (tmp_path / "data").exists()


def test_daily_runner_skips_expired_models_with_a_reason(tmp_path: Path) -> None:
    from app.engine.daily_predictions import _ml_models_available

    path = _db(tmp_path)
    _model(path, created=datetime(2026, 4, 12, tzinfo=timezone.utc))
    ml = StrategyConfig(id="ml-factor-v1", name="ml", version="v1", strategy_type="ml_factor", mode="forward",
                        config={"horizon": "7d", "max_model_age_days": 30})
    other = StrategyConfig(id="rsi", name="r", version="v1", strategy_type="technical_rsi_reversion", mode="forward",
                           config={"horizon": "7d"})
    keep, skipped = _ml_models_available(path, [ml, other])
    assert [s.id for s in keep] == ["rsi"]
    assert skipped == [{"id": "ml-factor-v1", "reason": "no passed-gate 7d model within 30 days"}]
    _model(path, created=datetime.now(timezone.utc))
    keep, skipped = _ml_models_available(path, [ml, other])
    assert [s.id for s in keep] == ["ml-factor-v1", "rsi"] and skipped == []


def test_readiness_reports_expiry_and_coverage(tmp_path: Path) -> None:
    from app.ml.inference_readiness import readiness

    path = _db(tmp_path)
    _model(path, created=datetime(2026, 4, 12, tzinfo=timezone.utc), features=("stock_r5", "opt_gamma"))
    rep = readiness(path, tickers=["AAPL"])
    h = rep["horizons"]["7d"]
    assert rep["as_of"] == "2026-11-30" and rep["ready"] is False
    assert h["within_age_gate"] is False and "model_expired" in h["blocking"]
    assert h["missing_features"] == {"opt_gamma": 1} and h["median_coverage"] == pytest.approx(0.5)
