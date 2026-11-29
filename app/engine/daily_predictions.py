"""Autonomous daily technical predictions on Railway (daily_technical/v1).

Runs the registered technical strategy rows whose inputs have a faithful daily-bar equivalent,
over the active universe, after the market-data refresh. Each prediction is forward evidence:

* fails closed unless the macro and active tiers are fresh;
* inputs come from stored daily bars through the latest session T only, via the shared
  ``build_price_context_for_event_with_resolution`` (1d) plus ADX(14) so regime gates are real;
  every look-ahead ``future_*`` key is removed before a strategy sees the context;
* strategy rows keep their ids and configs; predictions are stored with ``mode='forward'``,
  the run id, feature session T and reference close T;
* entry rule (used by evaluation): the first session close *after* publication, so the
  outcome window starts after the prediction exists; horizons 1d/7d/30d = 1/5/21 sessions;
* strategies whose inputs only exist intraday are skipped and reported as unsupported;
* ML rows run only when a passed-gate model inside the row's age limit exists; the model is
  stored under the training tenant, its features come from production bars (strict FeatureBuilder);
* no forecast series: none of these strategies emits a magnitude, so writing one would invent it.

    python -m app.engine.daily_predictions --once [--dry-run]
"""
from __future__ import annotations

import argparse
import json
import os
import sqlite3
import uuid
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

from app.core.price_context import build_price_context_for_event_with_resolution
from app.core.types import MRAOutcome, ScoredEvent, StrategyConfig
from app.engine.regime_service import build_regime_context, decide_strategy_gate
from app.engine.strategy_factory import build_strategy_instance
from app.market_data.config import resolve_universe
from app.market_data.freshness import StaleDataError, require_fresh

SOURCE = "daily_technical/v1"
TENANT = "default"
MODE = "forward"
HORIZON_SESSIONS = {"1d": 1, "7d": 5, "30d": 21}
LOOKBACK_SESSIONS = 260
BENCHMARK = "SPY"
# strategy_type -> why it cannot run on daily bars (inputs exist only intraday)
UNSUPPORTED_DAILY = {
    "technical_vwap_reclaim": "needs intraday VWAP reclaim",
    "baseline_momentum": "needs the intraday short_trend input",
    "technical_vol_expansion_continuation": "needs the intraday continuation slope",
    "text_mra": "needs news events and intraday reaction metrics",
    "earnings_drift": "needs an earnings event feed",
}
SUPPORTED_DAILY = {
    "technical_rsi_reversion", "technical_bollinger_reversion", "technical_range_breakout_continuation",
    "technical_vol_crush_reversion", "cross_asset_relative_strength", "ml_factor",
}


def load_strategy_rows(conn: sqlite3.Connection) -> tuple[list[StrategyConfig], list[dict[str, str]]]:
    """Strategy rows registered under the default or backfill tenant (ids are globally unique)."""
    runnable, skipped = [], []
    for sid, name, version, stype, cfg_json, active, tenant in conn.execute(
            "SELECT id, name, version, strategy_type, config_json, active, tenant_id FROM strategies "
            "WHERE tenant_id IN ('default', 'backfill') ORDER BY id"):
        try:
            cfg = json.loads(cfg_json or "{}")
        except json.JSONDecodeError:
            skipped.append({"id": sid, "reason": "invalid config_json"})
            continue
        horizon = str(cfg.get("horizon", "")).lower()
        if stype in UNSUPPORTED_DAILY:
            skipped.append({"id": sid, "reason": UNSUPPORTED_DAILY[stype]})
        elif stype not in SUPPORTED_DAILY:
            continue  # not a prediction strategy of this runner (discovery, legacy tracks)
        elif not active:
            skipped.append({"id": sid, "reason": "inactive"})
        elif horizon not in HORIZON_SESSIONS:
            skipped.append({"id": sid, "reason": f"horizon {horizon or 'unset'} is not daily"})
        else:
            runnable.append(StrategyConfig(id=sid, name=name, version=version, strategy_type=stype, mode=MODE,
                                           config={**cfg, "_registered_tenant": tenant}, active=True))
    return runnable, skipped


def _ml_models_available(db_path: str, strategies: list[StrategyConfig]) -> tuple[list[StrategyConfig], list[dict]]:
    """ML rows run only with a passed-gate model inside their age limit (the gate is never relaxed)."""
    from app.ml.predict import _load_latest_model

    keep, skipped = [], []
    for s in strategies:
        if s.strategy_type != "ml_factor":
            keep.append(s)
            continue
        tenant = str(s.config.get("tenant_id") or os.getenv("ML_MODEL_TENANT") or "ml_train")
        max_age = int(s.config.get("max_model_age_days", 30))
        if _load_latest_model(Path(db_path), tenant, s.config["horizon"], max_age) is None:
            skipped.append({"id": s.id, "reason": f"no passed-gate {s.config['horizon']} model within {max_age} days"})
        else:
            keep.append(s)
    return keep, skipped


def _load_bars(conn: sqlite3.Connection, tickers: list[str], latest: str) -> dict[str, pd.DataFrame]:
    out = {}
    for t in tickers:
        rows = conn.execute(
            "SELECT timestamp, open, high, low, close, volume FROM price_bars WHERE tenant_id = ? AND ticker = ? "
            "AND timeframe = '1d' AND substr(timestamp, 1, 10) <= ? AND close > 0 ORDER BY timestamp DESC LIMIT ?",
            (TENANT, t, latest, LOOKBACK_SESSIONS + 5)).fetchall()
        if not rows:
            continue
        df = pd.DataFrame(rows[::-1], columns=["timestamp", "open", "high", "low", "close", "volume"])
        df["d"] = df["timestamp"].str[:10]
        df = df[pd.to_datetime(df["d"]).dt.weekday < 5].drop_duplicates("d", keep="last")
        df["timestamp"] = pd.to_datetime(df["d"], utc=True)
        df["ticker"] = t
        out[t] = df.drop(columns=["d"]).reset_index(drop=True)
    return out


def adx14(df: pd.DataFrame) -> float | None:
    """Wilder ADX(14) from daily high/low/close."""
    if len(df) < 30:
        return None
    h, lo, c = (df[k].astype(float).to_numpy() for k in ("high", "low", "close"))
    up, dn = h[1:] - h[:-1], lo[:-1] - lo[1:]
    plus_dm = np.where((up > dn) & (up > 0), up, 0.0)
    minus_dm = np.where((dn > up) & (dn > 0), dn, 0.0)
    tr = np.maximum(h[1:] - lo[1:], np.maximum(np.abs(h[1:] - c[:-1]), np.abs(lo[1:] - c[:-1])))

    def wilder(x: np.ndarray) -> np.ndarray:
        out = np.empty_like(x)
        out[13] = x[:14].sum()
        for i in range(14, len(x)):
            out[i] = out[i - 1] - out[i - 1] / 14 + x[i]
        return out[13:]

    atr, pdm, mdm = wilder(tr), wilder(plus_dm), wilder(minus_dm)
    with np.errstate(divide="ignore", invalid="ignore"):
        pdi, mdi = 100 * pdm / atr, 100 * mdm / atr
        dx = 100 * np.abs(pdi - mdi) / (pdi + mdi)
    dx = np.nan_to_num(dx)
    if len(dx) < 14:
        return None
    adx = dx[:14].mean()
    for v in dx[14:]:
        adx = (adx * 13 + v) / 14
    return float(adx)


def build_context(bars: pd.DataFrame, bench: pd.DataFrame, latest: str) -> dict[str, Any] | None:
    event_ts = datetime.fromisoformat(f"{latest}T23:59:00+00:00")
    if bars.empty or bars["timestamp"].iloc[-1].date().isoformat() != latest:
        return None
    ctx = build_price_context_for_event_with_resolution(
        ticker_bars=bars, event_ts=event_ts, timeframe="1d", horizons_minutes=(1440, 10080, 43200),
        benchmark_bars_by_ticker={BENCHMARK: bench}, benchmark_tickers=[BENCHMARK])
    if not ctx:
        return None
    ctx = {k: v for k, v in ctx.items() if not str(k).startswith("future_")}
    if isinstance(ctx.get("benchmarks"), dict):
        ctx["benchmarks"] = {b: {k: v for k, v in d.items() if not str(k).startswith("future_")}
                             for b, d in ctx["benchmarks"].items()}
    ctx["adx_14"] = adx14(bars)
    return ctx


def _event(ticker: str, latest: str) -> tuple[ScoredEvent, MRAOutcome]:
    eid = f"daily_bar:{ticker}:{latest}"
    ev = ScoredEvent(id=eid, raw_event_id=eid, primary_ticker=ticker, category="daily_bar", materiality=0.0,
                     direction="neutral", confidence=0.0, company_relevance=1.0, concept_tags=[],
                     explanation_terms=[], scorer_version="daily_bar/v1")
    mra = MRAOutcome(id=eid, scored_event_id=eid, return_1m=0.0, return_5m=0.0, return_15m=0.0, return_1h=0.0,
                     volume_ratio=1.0, vwap_distance=0.0, range_expansion=1.0, continuation_slope=0.0,
                     pullback_depth=0.0, mra_score=0.0)
    return ev, mra


_CONTEXT_KEYS = ("entry_price", "rsi_14", "zscore_20", "rolling_high_20", "rolling_low_20", "range_expansion",
                 "volume_ratio", "realized_volatility", "return_1d", "return_7d", "return_30d", "adx_14")


def predict(conn: sqlite3.Connection, *, latest: str, tickers: list[str], strategies: list[StrategyConfig],
            published_at: str, run_id: str) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    bars = _load_bars(conn, sorted(set(tickers) | {BENCHMARK}), latest)
    bench = bars.get(BENCHMARK)
    if bench is None or bench["timestamp"].iloc[-1].date().isoformat() != latest:
        raise StaleDataError(f"{BENCHMARK} has no bar for {latest}", {})
    instances = [(s, build_strategy_instance(s)) for s in strategies]
    rows: list[dict[str, Any]] = []
    stats: dict[str, Any] = {"no_context": [], "by_strategy": {s.id: {"emitted": 0, "gated": 0} for s in strategies}}
    for t in tickers:
        ctx = build_context(bars.get(t, pd.DataFrame()), bench, latest)
        if ctx is None:
            stats["no_context"].append(t)
            continue
        regime = build_regime_context(price_context=ctx)
        ev, mra = _event(t, latest)
        for cfg, inst in instances:
            gate = decide_strategy_gate(strategy_type=cfg.strategy_type, strategy_config=cfg.config, regime=regime)
            if not gate.allowed:
                stats["by_strategy"][cfg.id]["gated"] += 1
                continue
            p = inst.maybe_predict(ev, mra, ctx, datetime.fromisoformat(published_at))
            if p is None:
                continue
            conf = max(0.0, min(1.0, float(p.confidence) * float(gate.confidence_multiplier)))
            horizon = cfg.config["horizon"]
            snapshot = {**dict(p.feature_snapshot or {}), "source": SOURCE, "feature_session": latest,
                        "strategy_registered_tenant": cfg.config.get("_registered_tenant"),
                        "reference_close": ctx["entry_price"], "entry_rule": "first_session_close_after_publication",
                        "horizon_sessions": HORIZON_SESSIONS[horizon],
                        # what a hit means: ML models are trained on forward return in excess of SPY
                        "target": "excess_vs_spy" if cfg.strategy_type == "ml_factor" else "absolute",
                        "context": {k: ctx.get(k) for k in _CONTEXT_KEYS},
                        "regime_gate": {"reason": gate.reason, "confidence_multiplier": gate.confidence_multiplier}}
            rows.append({
                "id": p.id, "tenant_id": TENANT, "strategy_id": cfg.id, "scored_event_id": ev.id, "ticker": t,
                "timestamp": published_at, "prediction": p.prediction, "direction": p.prediction,
                "confidence": round(conf, 6), "horizon": horizon, "entry_price": float(ctx["entry_price"]),
                "mode": MODE, "feature_snapshot_json": json.dumps(snapshot, default=float),
                "regime": regime.volatility_regime, "trend_strength": regime.trend_strength,
                "idempotency_key": f"{SOURCE}:{cfg.id}:{t}:{latest}", "run_id": run_id, "prediction_id": p.id,
                "predicted_return": 0.0,
            })
            stats["by_strategy"][cfg.id]["emitted"] += 1
    return rows, stats


_COLUMNS = ("id", "tenant_id", "strategy_id", "scored_event_id", "ticker", "timestamp", "prediction", "direction",
            "confidence", "horizon", "entry_price", "mode", "feature_snapshot_json", "regime", "trend_strength",
            "idempotency_key", "run_id", "prediction_id", "predicted_return")


def data_cutoff(db_path: str, latest: str) -> str:
    """When the feature session's bars entered the warehouse: the market-data refresh that ran after
    that session. Falls back to the session date. (prediction_runs.ingress_end is read as the data
    cutoff by run health: run creation minus ingress_end is the ingest latency.)"""
    from app.jobs.market_data import read_status

    rec = read_status(db_path) or {}
    finished = str(rec.get("finished_at") or "")
    if rec.get("state") in ("succeeded", "partial") and finished[:10] >= latest:
        return finished
    return latest


def persist(conn: sqlite3.Connection, rows: list[dict[str, Any]], *, run_id: str, latest: str,
            published_at: str, ingress_end: str | None = None) -> dict[str, int]:
    """INSERT OR IGNORE on the (tenant, idempotency_key) unique index: one prediction per strategy,
    ticker and feature session, whatever the number of runs. Existing rows are never modified."""
    before = conn.total_changes
    conn.executemany(
        f"INSERT OR IGNORE INTO predictions ({', '.join(_COLUMNS)}) VALUES ({', '.join('?' * len(_COLUMNS))})",
        [tuple(r[c] for c in _COLUMNS) for r in rows])
    inserted = conn.total_changes - before
    conn.execute(
        "INSERT OR IGNORE INTO prediction_runs (id, tenant_id, ingress_start, ingress_end, prediction_start, "
        "prediction_end, timeframe, created_at, regime) VALUES (?, ?, ?, ?, ?, ?, '1d', ?, NULL)",
        (run_id, TENANT, latest, ingress_end or latest, published_at, published_at, published_at))
    return {"inserted": inserted, "duplicates_ignored": len(rows) - inserted}


def _require_schema(conn: sqlite3.Connection) -> None:
    cols = {r[1] for r in conn.execute("PRAGMA table_info(predictions)")}
    missing = set(_COLUMNS) - cols
    if missing:
        raise RuntimeError(f"predictions table is missing columns: {sorted(missing)}")
    idx = [r for r in conn.execute("PRAGMA index_list(predictions)") if r[2]]
    keyed = any([c[2] for c in conn.execute(f"PRAGMA index_info('{r[1]}')")] == ["tenant_id", "idempotency_key"]
                for r in idx)
    if not keyed:
        raise RuntimeError("predictions needs a unique (tenant_id, idempotency_key) index")


def status_path(db_path: str) -> Path:
    return Path(db_path).resolve().parent / "predictions-status.json"


def read_status(db_path: str) -> dict[str, Any] | None:
    try:
        return json.loads(status_path(db_path).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None


def _write_status(db_path: str, rec: dict[str, Any]) -> None:
    p = status_path(db_path)
    tmp = p.with_suffix(".json.tmp")
    tmp.write_text(json.dumps(rec, indent=2, sort_keys=True, default=str), encoding="utf-8")
    os.replace(tmp, p)


def run(db_path: str, *, today: date | None = None, dry_run: bool = False, trigger: str = "manual") -> dict[str, Any]:
    from app.jobs import pipeline_control

    today = today or datetime.now(timezone.utc).date()
    run_id = f"pred_{uuid.uuid4().hex[:12]}"
    published_at = datetime.now(timezone.utc).isoformat()
    rec: dict[str, Any] = {"run_id": run_id, "source": SOURCE, "trigger": trigger, "dry_run": dry_run,
                           "started_at": published_at}
    lock = None if dry_run else pipeline_control.try_lock(db_path)
    if not dry_run and lock is None:
        rec.update(state="skipped", reason="writer_lock_held")
        _write_status(db_path, rec)
        return rec
    try:
        conn = sqlite3.connect(db_path, timeout=60, isolation_level=None)
        try:
            report = require_fresh(conn, tiers=["macro", "active"], today=today)
            latest = report["reference"]["latest_session"]
            strategies, skipped = load_strategy_rows(conn)
            strategies, ml_skipped = _ml_models_available(db_path, strategies)
            skipped += ml_skipped
            tickers = [t for t in resolve_universe(conn).get("active", []) if not t.startswith("^")]
            rows, stats = predict(conn, latest=latest, tickers=tickers, strategies=strategies,
                                  published_at=published_at, run_id=run_id)
            rec.update(feature_session=latest, tickers=len(tickers), strategies=[s.id for s in strategies],
                       skipped_strategies=skipped, no_context=stats["no_context"], by_strategy=stats["by_strategy"],
                       predictions=len(rows))
            if not dry_run:
                _require_schema(conn)
                conn.execute("BEGIN IMMEDIATE")
                try:
                    rec["persisted"] = persist(conn, rows, run_id=run_id, latest=latest, published_at=published_at,
                                               ingress_end=data_cutoff(db_path, latest))
                    conn.execute("COMMIT")
                except Exception:
                    conn.execute("ROLLBACK")
                    raise
            rec["state"] = "succeeded"
        finally:
            conn.close()
    except StaleDataError as exc:
        rec.update(state="blocked", reason="stale_inputs", detail=str(exc))
    except Exception as exc:  # recorded, never silent
        rec.update(state="failed", error=f"{type(exc).__name__}: {exc}"[:500])
    finally:
        if lock is not None:
            pipeline_control._release(lock)
    rec["finished_at"] = datetime.now(timezone.utc).isoformat()
    if not dry_run:
        _write_status(db_path, rec)
    return rec


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--once", action="store_true", required=True)
    ap.add_argument("--db", default=os.environ.get("ALPHA_DB_PATH", "data/alpha.db"))
    ap.add_argument("--dry-run", action="store_true")
    a = ap.parse_args()
    rec = run(a.db, dry_run=a.dry_run)
    print(json.dumps(rec, indent=2, default=str))
    return 0 if rec.get("state") == "succeeded" else 1


if __name__ == "__main__":
    raise SystemExit(main())
