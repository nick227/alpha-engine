"""Local ML research lab: refresh training data, walk-forward retrain, benchmark, validate, export.

Runs against a dedicated local *warehouse* database — never the production volume and never the
acceptance stack's copy. Production only receives a signed-off bundle through ``import-bundle``,
which re-checks every gate itself.

    python -m app.ml.research_lab prepare  --warehouse ~/alpha-research/warehouse/ml.db
    python -m app.ml.research_lab train    --warehouse ...  [--horizon 7d]
    python -m app.ml.research_lab validate --warehouse ...  [--horizon 7d]
    python -m app.ml.research_lab export   --warehouse ...  --out bundle.json
    python -m app.ml.research_lab import-bundle --bundle bundle.json --db /data/alpha.db [--dry-run]

Method (all chronological, every fold counted):
* bars re-downloaded for the full history in one pass (one consistent split/dividend adjustment);
  FRED from the same keyless source production uses (``macro_series``);
* learning rows for trading sessions only, built with the strict production FeatureBuilder, so
  training features are computed exactly as inference computes them;
* each walk-forward fold trains with a purge (no training label overlaps validation) and is then
  scored on its own following window with an embargo (test rows start a full horizon after the
  training window), using the same preprocessing as ``MLPredictor``;
* the target is the forward log return in excess of SPY, so a hit is "direction of excess return".
"""
from __future__ import annotations

import argparse
import hashlib
import json
import math
import os
import sqlite3
import time
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import yaml

from app.ml.dataset import HORIZON_DAYS, build_dataset
from app.ml.timebox import generate_windows
from app.ml.train import train_model

_ROOT = Path(__file__).resolve().parents[2]
CONFIG_PATH = _ROOT / "config" / "ml_research.yaml"
FACTORS_PATH = str(_ROOT / "config" / "factors.yaml")
TENANT = "ml_train"
BUNDLE_SCHEMA = "ml-model-bundle/v1"
DERIVED_PREFIXES = ("opt_", "short_", "earn_", "int_")  # no production feed for these families
Z95 = 1.959964

DDL = """
CREATE TABLE IF NOT EXISTS price_bars (tenant_id TEXT NOT NULL, ticker TEXT NOT NULL, timeframe TEXT NOT NULL,
    timestamp TEXT NOT NULL, open REAL NOT NULL, high REAL NOT NULL, low REAL NOT NULL, close REAL NOT NULL,
    volume REAL NOT NULL, PRIMARY KEY (tenant_id, ticker, timeframe, timestamp)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS ml_learning_rows (id TEXT PRIMARY KEY, tenant_id TEXT NOT NULL DEFAULT 'default',
    timestamp TEXT NOT NULL, symbol TEXT NOT NULL, horizon TEXT NOT NULL, features_json TEXT NOT NULL,
    future_return REAL, coverage_ratio REAL NOT NULL, split TEXT NOT NULL DEFAULT 'train',
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP);
CREATE INDEX IF NOT EXISTS idx_ml_rows_symbol_ts ON ml_learning_rows(tenant_id, symbol, horizon, timestamp);
CREATE TABLE IF NOT EXISTS ml_models (model_id TEXT PRIMARY KEY, tenant_id TEXT NOT NULL DEFAULT 'default',
    horizon TEXT NOT NULL, train_start TEXT NOT NULL, train_end TEXT NOT NULL, weights_json TEXT NOT NULL,
    scaler_json TEXT NOT NULL, clip_params_json TEXT NOT NULL, feature_importance_json TEXT NOT NULL,
    baseline_accuracy REAL NOT NULL, model_accuracy REAL NOT NULL, ic_score REAL NOT NULL, avg_return REAL NOT NULL,
    win_rate REAL NOT NULL, train_rows INTEGER NOT NULL, feature_coverage_used REAL NOT NULL,
    score_std REAL NOT NULL DEFAULT 0.01, passed_gate INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP, group_weights_json TEXT NOT NULL DEFAULT '{}');
CREATE INDEX IF NOT EXISTS idx_ml_models_horizon_date ON ml_models(horizon, passed_gate, created_at DESC);
CREATE TABLE IF NOT EXISTS ml_model_benchmarks (model_id TEXT PRIMARY KEY, horizon TEXT NOT NULL,
    train_start TEXT NOT NULL, train_end TEXT NOT NULL, test_start TEXT NOT NULL, test_end TEXT NOT NULL,
    passed_gate INTEGER NOT NULL, n INTEGER NOT NULL, hits INTEGER NOT NULL, hit_rate REAL,
    always_up_rate REAL, ic REAL, mean_signed_excess REAL, computed_at TEXT NOT NULL);
"""


def load_config(path: str | None = None) -> dict[str, Any]:
    return yaml.safe_load(Path(path or CONFIG_PATH).read_text(encoding="utf-8"))


def _assert_not_production(path: Path) -> None:
    prod = os.environ.get("ALPHA_DB_PATH")
    if prod and Path(prod).resolve() == path.resolve():
        raise SystemExit("refusing to use the production database (ALPHA_DB_PATH) as the research warehouse")
    if str(path.resolve()).startswith("/data/"):
        raise SystemExit("refusing to use a /data volume path as the research warehouse")


def _connect(path: Path) -> sqlite3.Connection:
    conn = sqlite3.connect(str(path), timeout=60)
    conn.row_factory = sqlite3.Row
    return conn


# ── prepare ───────────────────────────────────────────────────────────────────

def prepare(warehouse: Path, *, cfg: dict[str, Any], fetch_bars=None, fetch_fred=None,
            today: date | None = None) -> dict[str, Any]:
    from app.jobs.live_bars import fetch_yfinance
    from app.market_data import fred as fred_store
    from app.market_data.config import factor_inputs, fred_series

    _assert_not_production(warehouse)
    warehouse.parent.mkdir(parents=True, exist_ok=True)
    fetch_bars = fetch_bars or fetch_yfinance
    fetch_fred = fetch_fred or fred_store.fetch_fred
    today = today or datetime.now(timezone.utc).date()
    symbols = sorted(set(cfg["universe"]) | set(factor_inputs()[0]) | {"SPY"})
    days = (today - date.fromisoformat(cfg["history_start"])).days + 2
    conn = _connect(warehouse)
    try:
        conn.executescript(DDL)
        fred_store.ensure_table(conn)
        out: dict[str, Any] = {"symbols": len(symbols), "bars": {}, "missing": [], "fred": {}}
        for i in range(0, len(symbols), 25):
            chunk = symbols[i:i + 25]
            fetched = fetch_bars(chunk, days)
            with conn:
                for sym in chunk:
                    rows = fetched.get(sym)
                    if not rows:
                        out["missing"].append(sym)
                        continue
                    # full re-download replaces the symbol's history: one adjustment basis
                    conn.execute("DELETE FROM price_bars WHERE tenant_id = ? AND ticker = ? AND timeframe = '1d'",
                                 (TENANT, sym))
                    conn.executemany("INSERT INTO price_bars VALUES (?, ?, '1d', ?, ?, ?, ?, ?, ?)",
                                     [(TENANT, sym, *r) for r in rows])
                    out["bars"][sym] = len(rows)
        for s in fred_series():
            rows = fetch_fred(s, cfg["history_start"])
            with conn:
                w, _ = fred_store.upsert_series(conn, s, rows)
            out["fred"][s] = {"rows": len(rows), "last": rows[-1][0] if rows else None, "written": w}
        out["last_bar"] = conn.execute("SELECT MAX(substr(timestamp,1,10)) FROM price_bars WHERE ticker='SPY'").fetchone()[0]
        return out
    finally:
        conn.close()


# ── train + benchmark ─────────────────────────────────────────────────────────

def score_features(model: dict[str, Any], features: dict[str, float]) -> float | None:
    """Exactly MLPredictor's scoring: clip → standardize → group weight, missing features skipped."""
    w = model["weights_json"]
    names = w.get("feature_names", [])
    clip, scaler, gw = model["clip_params_json"], model["scaler_json"], model["group_weights_json"]
    total, used = float(w.get("intercept", 0.0)), 0
    for name in names:
        if name not in features:
            continue
        v = float(features[name])
        if name in clip:
            v = max(clip[name]["lo"], min(v, clip[name]["hi"]))
        if name in scaler:
            std = scaler[name]["std"]
            v = (v - scaler[name]["mean"]) / std if std > 0 else 0.0
        total += w["weights"].get(name, 0.0) * v * gw.get(name, 1.0)
        used += 1
    return total if used else None


def _model_row(conn: sqlite3.Connection, model_id: str) -> dict[str, Any]:
    m = dict(conn.execute("SELECT * FROM ml_models WHERE model_id = ?", (model_id,)).fetchone())
    for k in ("weights_json", "scaler_json", "clip_params_json", "feature_importance_json", "group_weights_json"):
        m[k] = json.loads(m[k]) if isinstance(m[k], str) else m[k]
    return m


def _pearson(xs: list[float], ys: list[float]) -> float | None:
    n = len(xs)
    if n < 3:
        return None
    mx, my = sum(xs) / n, sum(ys) / n
    sx = math.sqrt(sum((x - mx) ** 2 for x in xs))
    sy = math.sqrt(sum((y - my) ** 2 for y in ys))
    if sx == 0 or sy == 0:
        return None
    return sum((x - mx) * (y - my) for x, y in zip(xs, ys)) / (sx * sy)


def benchmark_model(conn: sqlite3.Connection, model_id: str, *, test_start: date, test_end: date) -> dict[str, Any]:
    m = _model_row(conn, model_id)
    scores, rets = [], []
    for r in conn.execute("SELECT features_json, future_return FROM ml_learning_rows WHERE tenant_id = ? AND horizon = ? "
                          "AND future_return IS NOT NULL AND DATE(timestamp) BETWEEN ? AND ? ORDER BY timestamp",
                          (TENANT, m["horizon"], test_start.isoformat(), test_end.isoformat())):
        s = score_features(m, json.loads(r["features_json"]))
        if s is None or r["future_return"] == 0:
            continue
        scores.append(s)
        rets.append(float(r["future_return"]))
    n = len(rets)
    hits = sum((s > 0) == (y > 0) for s, y in zip(scores, rets))
    row = {"model_id": model_id, "horizon": m["horizon"], "train_start": m["train_start"], "train_end": m["train_end"],
           "test_start": test_start.isoformat(), "test_end": test_end.isoformat(), "passed_gate": int(m["passed_gate"]),
           "n": n, "hits": hits, "hit_rate": hits / n if n else None,
           "always_up_rate": sum(y > 0 for y in rets) / n if n else None, "ic": _pearson(scores, rets),
           "mean_signed_excess": (sum(y if s > 0 else -y for s, y in zip(scores, rets)) / n) if n else None,
           "computed_at": datetime.now(timezone.utc).isoformat()}
    conn.execute(f"INSERT OR REPLACE INTO ml_model_benchmarks VALUES ({','.join('?' * 14)})", tuple(row.values()))
    conn.commit()
    return row


def train(warehouse: Path, *, cfg: dict[str, Any], horizon: str, today: date | None = None,
          log=print) -> dict[str, Any]:
    _assert_not_production(warehouse)
    today = today or datetime.now(timezone.utc).date()
    h_days = math.ceil(HORIZON_DAYS[horizon])
    rows_start = date.fromisoformat(cfg["rows_start"])
    last_label = today - timedelta(days=h_days + 3)  # newest date whose forward return can exist
    t0 = time.monotonic()
    added = build_dataset(symbols=list(cfg["universe"]), date_range=(rows_start, last_label), horizons=[horizon],
                          db_path=warehouse, dumps_root=warehouse.parent / "no_dumps",
                          min_feature_coverage=float(cfg["min_feature_coverage"]), tenant_id=TENANT, split="train",
                          factors_path=FACTORS_PATH, sessions_only=True, strict_features=True, fred_source="db")
    log(f"learning rows added: {added} ({time.monotonic() - t0:.0f}s)")
    wf = cfg["walk_forward"]
    conn = _connect(warehouse)
    folds = []
    try:
        for win in generate_windows(rows_start, last_label, wf["train_days"], wf["predict_days"], wf["step_days"]):
            before = {r[0] for r in conn.execute("SELECT model_id FROM ml_models")}
            train_model(win, horizon, warehouse, TENANT, factors_path=FACTORS_PATH, purge_days=h_days)
            new = [r[0] for r in conn.execute("SELECT model_id FROM ml_models WHERE tenant_id = ? AND horizon = ? "
                                              "AND train_start = ? AND train_end = ?",
                                              (TENANT, horizon, win.train_start.isoformat(), win.train_end.isoformat()))
                   if r[0] not in before]
            if not new:
                log(f"  {win.train_start}..{win.train_end}: insufficient rows")
                continue
            # embargo: test rows start a full horizon after the training window
            test_start = max(win.predict_start, win.train_end + timedelta(days=h_days + 1))
            if test_start > win.predict_end:
                continue
            b = benchmark_model(conn, new[0], test_start=test_start, test_end=win.predict_end)
            folds.append(b)
            log(f"  {win.train_start}..{win.train_end} gate={b['passed_gate']} test n={b['n']} "
                f"hit={b['hit_rate'] if b['hit_rate'] is None else round(b['hit_rate'], 3)} "
                f"ic={b['ic'] if b['ic'] is None else round(b['ic'], 3)}")
        # the deployable model: trained on the most recent window ending at the newest labelled date
        latest_start = last_label - timedelta(days=wf["train_days"] - 1)
        from app.ml.timebox import TimeWindow

        final = TimeWindow(train_start=latest_start, train_end=last_label, predict_start=last_label + timedelta(days=1),
                           predict_end=last_label + timedelta(days=wf["predict_days"]))
        final_id = train_model(final, horizon, warehouse, TENANT, factors_path=FACTORS_PATH, purge_days=h_days)
        return {"rows_added": added, "folds": len(folds), "final_model_id": final_id,
                "final_window": [final.train_start.isoformat(), final.train_end.isoformat()]}
    finally:
        conn.close()


# ── validate / export / import ────────────────────────────────────────────────

def wilson_low(hits: int, n: int) -> float | None:
    if n <= 0:
        return None
    p = hits / n
    denom = 1 + Z95 ** 2 / n
    return (p + Z95 ** 2 / (2 * n) - Z95 * math.sqrt(p * (1 - p) / n + Z95 ** 2 / (4 * n * n))) / denom


def validate(warehouse: Path, *, cfg: dict[str, Any], horizon: str, now: datetime | None = None) -> dict[str, Any]:
    now = now or datetime.now(timezone.utc)
    dep = cfg["deployment"]
    conn = _connect(warehouse)
    try:
        latest = conn.execute("SELECT model_id FROM ml_models WHERE tenant_id = ? AND horizon = ? "
                              "ORDER BY train_end DESC, created_at DESC LIMIT 1", (TENANT, horizon)).fetchone()
        folds = [dict(r) for r in conn.execute(
            "SELECT * FROM ml_model_benchmarks WHERE horizon = ? ORDER BY train_end DESC LIMIT ?",
            (horizon, int(dep["recent_folds"])))]
        if latest is None:
            return {"horizon": horizon, "deployable": False, "checks": {"model_exists": False}}
        m = _model_row(conn, latest["model_id"])
    finally:
        conn.close()
    n = sum(f["n"] for f in folds)
    hits = sum(f["hits"] for f in folds)
    up = sum(round((f["always_up_rate"] or 0) * f["n"]) for f in folds)
    ics = [f["ic"] for f in folds if f["ic"] is not None]
    lo = wilson_low(hits, n)
    created = datetime.fromisoformat(str(m["created_at"]).replace(" ", "T")).replace(tzinfo=timezone.utc)
    feats = m["weights_json"].get("feature_names", [])
    checks = {
        "latest_model_passed_training_gate": bool(m["passed_gate"]),
        "enough_folds": len(folds) >= int(dep["recent_folds"]),
        "enough_oos_rows": n >= int(dep["min_oos_rows"]),
        "oos_hit_rate_ci_above_50pct": lo is not None and lo > 0.5,
        "oos_hit_rate_ci_above_always_up": lo is not None and n > 0 and lo > up / n,
        "mean_fold_ic_positive": bool(ics) and sum(ics) / len(ics) > 0,
        "positive_ic_share": bool(ics) and sum(i > 0 for i in ics) / len(ics) >= float(dep["min_positive_ic_share"]),
        "features_computable_in_production": not any(f.startswith(DERIVED_PREFIXES) for f in feats),
        "within_age_gate": (now - created).days <= int(dep["max_model_age_days"]),
    }
    return {
        "horizon": horizon, "model_id": m["model_id"], "train_window": [m["train_start"], m["train_end"]],
        "created_at": m["created_at"], "features": feats,
        "oos": {"folds": len(folds), "n": n, "hit_rate": hits / n if n else None, "hit_rate_ci_low": lo,
                "always_up_rate": up / n if n else None, "mean_ic": sum(ics) / len(ics) if ics else None,
                "positive_ic_share": sum(i > 0 for i in ics) / len(ics) if ics else None,
                "fold_window": [folds[-1]["test_start"], folds[0]["test_end"]] if folds else None},
        "checks": checks, "deployable": all(checks.values()),
    }


def _digest(payload: dict[str, Any]) -> str:
    return hashlib.sha256(json.dumps(payload, sort_keys=True, separators=(",", ":"), default=str).encode()).hexdigest()


def export_bundle(warehouse: Path, *, cfg: dict[str, Any], horizon: str, out: Path) -> dict[str, Any]:
    report = validate(warehouse, cfg=cfg, horizon=horizon)
    if not report["deployable"]:
        failed = [k for k, v in report["checks"].items() if not v]
        raise SystemExit(f"not deployable: {failed}")
    conn = _connect(warehouse)
    try:
        model = dict(conn.execute("SELECT * FROM ml_models WHERE model_id = ?", (report["model_id"],)).fetchone())
    finally:
        conn.close()
    payload = {"schema": BUNDLE_SCHEMA, "model": model, "validation": report,
               "exported_at": datetime.now(timezone.utc).isoformat()}
    bundle = {**payload, "sha256": _digest(payload)}
    out.write_text(json.dumps(bundle, indent=2, default=str), encoding="utf-8")
    return {"out": str(out), "model_id": model["model_id"], "sha256": bundle["sha256"]}


def import_bundle(bundle_path: Path, *, db_path: str, dry_run: bool = False,
                  now: datetime | None = None) -> dict[str, Any]:
    """Production side. Re-verifies everything; inserts one new model row; never modifies existing rows."""
    now = now or datetime.now(timezone.utc)
    bundle = json.loads(Path(bundle_path).read_text(encoding="utf-8"))
    payload = {k: v for k, v in bundle.items() if k != "sha256"}
    problems = []
    if bundle.get("schema") != BUNDLE_SCHEMA:
        problems.append("unknown bundle schema")
    if _digest(payload) != bundle.get("sha256"):
        problems.append("sha256 mismatch")
    model, report = bundle.get("model") or {}, bundle.get("validation") or {}
    checks = report.get("checks") or {}
    expected = {"latest_model_passed_training_gate", "enough_folds", "enough_oos_rows", "oos_hit_rate_ci_above_50pct",
                "oos_hit_rate_ci_above_always_up", "mean_fold_ic_positive", "positive_ic_share",
                "features_computable_in_production", "within_age_gate"}
    if set(checks) != expected or not all(checks.values()) or not report.get("deployable"):
        problems.append("validation checks incomplete or failed")
    if int(model.get("passed_gate") or 0) != 1:
        problems.append("model did not pass its training gate")
    if model.get("tenant_id") != TENANT:
        problems.append(f"model tenant must be {TENANT}")
    created = datetime.fromisoformat(str(model.get("created_at", "1970-01-01")).replace(" ", "T")).replace(
        tzinfo=timezone.utc)
    max_age = 30
    if (now - created).days > max_age:
        problems.append(f"model is older than the {max_age}-day expiration gate")
    feats = json.loads(model.get("weights_json") or "{}").get("feature_names", [])
    if not feats or any(f.startswith(DERIVED_PREFIXES) for f in feats):
        problems.append("model needs features production cannot compute")
    if problems:
        return {"state": "rejected", "problems": problems}
    conn = sqlite3.connect(db_path, timeout=60)
    try:
        cols = [r[1] for r in conn.execute("PRAGMA table_info(ml_models)")]
        if conn.execute("SELECT 1 FROM ml_models WHERE model_id = ?", (model["model_id"],)).fetchone():
            return {"state": "already_present", "model_id": model["model_id"]}
        if dry_run:
            return {"state": "would_import", "model_id": model["model_id"], "sha256": bundle["sha256"]}
        row = {c: model.get(c) for c in cols}
        with conn:
            conn.execute(f"INSERT INTO ml_models ({', '.join(cols)}) VALUES ({', '.join('?' * len(cols))})",
                         [row[c] for c in cols])
        return {"state": "imported", "model_id": model["model_id"], "sha256": bundle["sha256"]}
    finally:
        conn.close()


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    for name in ("prepare", "train", "validate", "export"):
        p = sub.add_parser(name)
        p.add_argument("--warehouse", required=True)
        p.add_argument("--horizon", default="7d")
        p.add_argument("--config", default=None)
        if name == "export":
            p.add_argument("--out", required=True)
    imp = sub.add_parser("import-bundle")
    imp.add_argument("--bundle", required=True)
    imp.add_argument("--db", default=os.environ.get("ALPHA_DB_PATH", "data/alpha.db"))
    imp.add_argument("--dry-run", action="store_true")
    a = ap.parse_args(argv)
    if a.cmd == "import-bundle":
        out = import_bundle(Path(a.bundle), db_path=a.db, dry_run=a.dry_run)
        print(json.dumps(out, indent=2))
        return 0 if out["state"] in ("imported", "would_import", "already_present") else 1
    cfg = load_config(a.config)
    wh = Path(os.path.expanduser(a.warehouse))
    if a.cmd == "prepare":
        out = prepare(wh, cfg=cfg)
    elif a.cmd == "train":
        out = train(wh, cfg=cfg, horizon=a.horizon)
    elif a.cmd == "validate":
        out = validate(wh, cfg=cfg, horizon=a.horizon)
    else:
        out = export_bundle(wh, cfg=cfg, horizon=a.horizon, out=Path(a.out))
    print(json.dumps(out, indent=2, default=str))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
