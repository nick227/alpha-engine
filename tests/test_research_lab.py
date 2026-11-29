"""ML research lab: isolation from production, purge, train/serve scoring parity, validation and bundle gates."""
from __future__ import annotations

import json
import sqlite3
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import numpy as np
import pytest

from app.ml import research_lab as L
from app.ml.timebox import TimeWindow

NOW = datetime(2026, 11, 29, 12, tzinfo=timezone.utc)


def _wh(tmp_path: Path) -> Path:
    p = tmp_path / "wh" / "ml.db"
    p.parent.mkdir()
    conn = sqlite3.connect(p)
    conn.executescript(L.DDL)
    conn.close()
    return p


def test_refuses_production_paths(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    prod = tmp_path / "alpha.db"
    monkeypatch.setenv("ALPHA_DB_PATH", str(prod))
    with pytest.raises(SystemExit, match="production"):
        L._assert_not_production(prod)
    with pytest.raises(SystemExit, match="/data"):
        L._assert_not_production(Path("/data/ml.db"))
    L._assert_not_production(tmp_path / "wh.db")


def test_prepare_replaces_history_with_one_adjustment_basis(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("app.market_data.config.factor_inputs", lambda: (("^VIX",), ()))
    monkeypatch.setattr("app.market_data.config.fred_series", lambda: ["T10Y2Y"])
    wh = tmp_path / "wh" / "ml.db"
    calls = []

    def bars(symbols, days):
        calls.append(days)
        return {s: [(f"2026-11-{d:02d}T00:00:00+00:00", 1.0, 1.0, 1.0, float(len(calls)), 1.0) for d in (25, 26, 27)]
                for s in symbols}

    cfg = {"universe": ["AAPL"], "history_start": "2016-01-01"}
    fred = lambda s, start: [("2026-11-27", 0.5)]  # noqa: E731
    out = L.prepare(wh, cfg=cfg, fetch_bars=bars, fetch_fred=fred, today=date(2026, 11, 29))
    assert out["missing"] == [] and out["last_bar"] == "2026-11-27" and out["fred"]["T10Y2Y"]["rows"] == 1
    assert calls[0] == (date(2026, 11, 29) - date(2016, 1, 1)).days + 2
    L.prepare(wh, cfg=cfg, fetch_bars=bars, fetch_fred=fred, today=date(2026, 11, 29))
    conn = sqlite3.connect(wh)
    # second download fully replaced the first (closes all from the 2nd call, no mixed bases)
    assert {r[0] for r in conn.execute("SELECT close FROM price_bars WHERE ticker='AAPL'")} == {2.0}
    assert conn.execute("SELECT COUNT(*) FROM price_bars WHERE ticker='AAPL'").fetchone()[0] == 3


def _model_dict() -> dict:
    return {"weights_json": {"intercept": 0.01, "weights": {"a": 0.5, "b": -0.25}, "feature_names": ["a", "b"]},
            "clip_params_json": {"a": {"lo": -1.0, "hi": 1.0}}, "scaler_json": {"a": {"mean": 0.1, "std": 2.0},
                                                                               "b": {"mean": 0.0, "std": 0.5}},
            "group_weights_json": {"b": 2.0}}


def test_lab_scoring_matches_production_predictor() -> None:
    from app.ml.predict import MLPredictor

    m = _model_dict()
    feats = {"a": 3.0, "b": 0.2, "ignored": 9.0}
    processed = MLPredictor._preprocess(None, feats, m)  # same code production runs
    expected = m["weights_json"]["intercept"] + sum(m["weights_json"]["weights"][k] * v for k, v in processed.items())
    assert L.score_features(m, feats) == pytest.approx(expected)
    assert L.score_features(m, {"zzz": 1.0}) is None


def _rows(wh: Path, n_days: int = 300) -> None:
    rng = np.random.default_rng(0)
    conn = sqlite3.connect(wh)
    d = date(2025, 1, 1)
    k = 0
    while k < n_days:
        if d.weekday() < 5:
            for sym in ("A", "B", "C"):
                x = float(rng.normal())
                y = 0.01 * x + float(rng.normal(0, 0.005))
                conn.execute("INSERT INTO ml_learning_rows (id, tenant_id, timestamp, symbol, horizon, features_json, "
                             "future_return, coverage_ratio, split) VALUES (?, 'ml_train', ?, ?, '7d', ?, ?, 1, 'train')",
                             (f"{sym}{d}", d.isoformat(), sym, json.dumps({"stock_r5": x}), y))
            k += 1
        d += timedelta(days=1)
    conn.commit()
    conn.close()


def test_purge_removes_training_rows_overlapping_validation(tmp_path: Path) -> None:
    from app.ml.train import train_model

    wh = _wh(tmp_path)
    _rows(wh)
    win = TimeWindow(train_start=date(2025, 1, 1), train_end=date(2025, 12, 31), predict_start=date(2026, 1, 1),
                     predict_end=date(2026, 1, 31))
    train_model(win, "7d", wh, "ml_train", factors_path=L.FACTORS_PATH)
    train_model(win, "7d", wh, "ml_train", factors_path=L.FACTORS_PATH, purge_days=7)
    conn = sqlite3.connect(wh)
    (plain, plain_meta), (purged, purged_meta) = conn.execute(
        "SELECT train_rows, weights_json FROM ml_models ORDER BY rowid").fetchall()
    # one week of sessions x 3 symbols, plus any training rows sharing the first validation row's date
    assert 3 * 5 <= plain - purged <= 3 * 5 + 2
    assert json.loads(purged_meta)["validation_metadata"]["purge_days"] == 7


def test_benchmark_counts_every_row_out_of_sample(tmp_path: Path) -> None:
    from app.ml.train import train_model

    wh = _wh(tmp_path)
    _rows(wh, 400)
    win = TimeWindow(train_start=date(2025, 1, 1), train_end=date(2025, 9, 30), predict_start=date(2025, 10, 1),
                     predict_end=date(2025, 12, 31))
    train_model(win, "7d", wh, "ml_train", factors_path=L.FACTORS_PATH, purge_days=7)
    conn = L._connect(wh)
    mid = conn.execute("SELECT model_id FROM ml_models").fetchone()[0]
    b = L.benchmark_model(conn, mid, test_start=date(2025, 10, 8), test_end=date(2025, 12, 31))
    assert b["n"] == conn.execute("SELECT COUNT(*) FROM ml_learning_rows WHERE timestamp BETWEEN '2025-10-08' "
                                  "AND '2025-12-31'").fetchone()[0]
    assert b["hit_rate"] > 0.7 and b["ic"] > 0.5  # the synthetic signal is real


def _fold(conn, i: int, *, hits: int, n: int = 100, ic: float = 0.05, up: float = 0.5) -> None:
    conn.execute("INSERT INTO ml_model_benchmarks VALUES (?, '7d', 's', ?, 't0', 't1', 1, ?, ?, ?, ?, ?, 0.001, 'now')",
                 (f"f{i}", f"2026-{i:02d}-01", n, hits, hits / n, up, ic))


def _final_model(conn, *, created: datetime, features=("stock_r5",), passed: int = 1) -> None:
    conn.execute("INSERT INTO ml_models VALUES ('final', 'ml_train', '7d', '2026-05-01', '2026-11-19', ?, '{}', '{}', "
                 "'{}', 0.5, 0.56, 0.05, 0, 0.5, 900, 1.0, 0.01, ?, ?, '{}')",
                 (json.dumps({"intercept": 0, "weights": {f: 1.0 for f in features}, "feature_names": list(features)}),
                  passed, created.strftime("%Y-%m-%d %H:%M:%S")))
    conn.commit()


CFG = {"deployment": {"recent_folds": 12, "min_oos_rows": 300, "min_positive_ic_share": 0.6, "max_model_age_days": 30}}


def test_validation_requires_every_criterion(tmp_path: Path) -> None:
    wh = _wh(tmp_path)
    conn = sqlite3.connect(wh)
    for i in range(1, 13):
        _fold(conn, i, hits=60, ic=0.05)
    _final_model(conn, created=NOW - timedelta(days=1))
    rep = L.validate(wh, cfg=CFG, horizon="7d", now=NOW)
    assert rep["deployable"] is True and rep["oos"]["n"] == 1200
    assert rep["oos"]["hit_rate_ci_low"] > 0.57
    # a coin flip with a high in-sample gate is not deployable
    conn.execute("UPDATE ml_model_benchmarks SET hits = 51, hit_rate = 0.51")
    conn.commit()
    rep = L.validate(wh, cfg=CFG, horizon="7d", now=NOW)
    assert rep["deployable"] is False and not rep["checks"]["oos_hit_rate_ci_above_50pct"]
    # beating 50% but not the always-up rate of the same windows is not edge either
    conn.execute("UPDATE ml_model_benchmarks SET hits = 60, hit_rate = 0.6, always_up_rate = 0.62")
    conn.commit()
    assert not L.validate(wh, cfg=CFG, horizon="7d", now=NOW)["checks"]["oos_hit_rate_ci_above_always_up"]


def test_validation_rejects_old_or_unservable_models(tmp_path: Path) -> None:
    wh = _wh(tmp_path)
    conn = sqlite3.connect(wh)
    for i in range(1, 13):
        _fold(conn, i, hits=60)
    _final_model(conn, created=NOW - timedelta(days=45), features=("stock_r5", "opt_gamma"))
    checks = L.validate(wh, cfg=CFG, horizon="7d", now=NOW)["checks"]
    assert not checks["within_age_gate"] and not checks["features_computable_in_production"]
    with pytest.raises(SystemExit, match="not deployable"):
        L.export_bundle(wh, cfg=CFG, horizon="7d", out=tmp_path / "b.json")


def _prod(tmp_path: Path) -> str:
    p = tmp_path / "prod.db"
    conn = sqlite3.connect(p)
    conn.executescript(L.DDL)
    conn.close()
    return str(p)


def test_bundle_round_trip_and_import_gates(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    wh = _wh(tmp_path)
    conn = sqlite3.connect(wh)
    for i in range(1, 13):
        _fold(conn, i, hits=60)
    _final_model(conn, created=datetime.now(timezone.utc) - timedelta(days=1))
    conn.close()
    out = L.export_bundle(wh, cfg=CFG, horizon="7d", out=tmp_path / "b.json")
    prod = _prod(tmp_path)
    assert L.import_bundle(tmp_path / "b.json", db_path=prod, dry_run=True)["state"] == "would_import"
    assert sqlite3.connect(prod).execute("SELECT COUNT(*) FROM ml_models").fetchone()[0] == 0
    assert L.import_bundle(tmp_path / "b.json", db_path=prod) == {"state": "imported", "model_id": "final",
                                                                   "sha256": out["sha256"]}
    assert L.import_bundle(tmp_path / "b.json", db_path=prod)["state"] == "already_present"

    # tampering, expiry and failed checks are all refused by production itself
    bundle = json.loads((tmp_path / "b.json").read_text())
    bundle["model"]["passed_gate"] = 1
    bundle["validation"]["checks"]["enough_folds"] = False
    (tmp_path / "t.json").write_text(json.dumps(bundle))
    assert "sha256 mismatch" in L.import_bundle(tmp_path / "t.json", db_path=prod)["problems"]
    later = datetime.now(timezone.utc) + timedelta(days=40)
    (tmp_path / "x").mkdir()
    rej = L.import_bundle(tmp_path / "b.json", db_path=_prod(tmp_path / "x"), now=later)
    assert rej["state"] == "rejected" and any("expiration" in p for p in rej["problems"])


def test_dataset_sessions_only_skips_weekends(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from app.ml import dataset

    wh = _wh(tmp_path)
    seen = []

    class FB:
        config = type("C", (), {"factors": []})()
        _bars_cache: dict = {}

        def __init__(self, **kw):
            pass

        def prefetch_bars(self, *a, **k):
            pass

        def build(self, symbol, current, horizon):
            seen.append(current)
            return {"x": 1.0}, 1.0

        def close(self):
            pass

    monkeypatch.setattr(dataset, "FeatureBuilder", FB)
    monkeypatch.setattr(dataset, "_compute_excess_return", lambda *a: 0.01)
    dataset.build_dataset(["A"], (date(2026, 11, 20), date(2026, 11, 30)), ["7d"], db_path=wh, tenant_id="ml_train",
                          sessions_only=True)
    assert all(d.weekday() < 5 for d in seen) and len(seen) == 7
