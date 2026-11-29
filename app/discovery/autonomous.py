"""Autonomous daily discovery on Railway (autonomous_discovery/v1).

Runs the seven registered discovery strategies after the market-data refresh, using only
point-in-time features built from stored bars, and records forward evidence:

* fails closed unless the macro and broad tiers are fresh (``require_fresh``);
* the decision date is the weekday after the latest stored market session T; features use
  bars through T only; a candidate's entry is the first session close on/after the decision
  date, so every candidate is published before its entry price exists;
* symbols whose last bar is not T, or with duplicate bars for one session, are excluded;
* fixed strategy configurations (no adaptive or mutated configs, no global state);
* outcomes are raw close-to-close returns from stored bars (no stop-loss overlay, no
  stale-snapshot price fallback);
* never writes ``candidate_queue`` (admission changes the active universe) or predictions.

    python -m app.discovery.autonomous --once [--dry-run]
"""
from __future__ import annotations

import argparse
import json
import os
import sqlite3
import uuid
from dataclasses import asdict, dataclass
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import numpy as np

from app.discovery.feature_snapshot import build_feature_snapshot
from app.discovery.strategies.registry import STRATEGIES, score_candidates
from app.discovery.types import FeatureRow
from app.market_data.config import resolve_universe
from app.market_data.freshness import StaleDataError, require_fresh

SOURCE = "autonomous_discovery/v1"
TENANT = "default"
TOP_N = 50
TOP_N_ABSOLUTE = {"sniper_coil": 3}
ABSOLUTE_SCORED = {"sniper_coil"}  # gates + fixed threshold, no cross-sectional rank
HORIZONS = (1, 5, 20)
OUTCOME_LOOKBACK_DAYS = 60
FEATURE_KEYS = ("close", "dollar_volume", "avg_dollar_volume_20d", "return_1d", "return_5d", "return_20d",
                "return_63d", "return_252d", "volatility_20d", "max_drawdown_252d", "price_percentile_252d",
                "volume_zscore_20d", "dollar_volume_zscore_20d", "ma50", "ma200", "atr")


@dataclass(frozen=True)
class ExtendedFeatureRow(FeatureRow):
    """FeatureRow plus the trend/ATR inputs volatility_breakout requires."""
    ma50: float | None = None
    ma200: float | None = None
    atr: float | None = None


def decision_date(latest_session: str) -> str:
    d = date.fromisoformat(latest_session) + timedelta(days=1)
    while d.weekday() >= 5:
        d += timedelta(days=1)
    return d.isoformat()


def _bars(conn: sqlite3.Connection, symbols: list[str], start: str, end: str) -> dict[str, list[tuple]]:
    out: dict[str, list[tuple]] = {}
    for i in range(0, len(symbols), 900):
        chunk = symbols[i:i + 900]
        marks = ",".join("?" * len(chunk))
        for t, ts, h, lo, c in conn.execute(
            f"SELECT ticker, timestamp, high, low, close FROM price_bars WHERE tenant_id = ? AND timeframe = '1d' "
            f"AND ticker IN ({marks}) AND timestamp >= ? AND timestamp < ? ORDER BY ticker, timestamp",
            (TENANT, *chunk, start, end),
        ):
            out.setdefault(str(t), []).append((str(ts)[:10], float(h), float(lo), float(c)))
    return out


def _trend_features(rows: list[tuple]) -> tuple[float | None, float | None, float | None]:
    closes = np.array([r[3] for r in rows], dtype=float)
    ma50 = float(closes[-50:].mean()) if closes.size >= 50 else None
    ma200 = float(closes[-200:].mean()) if closes.size >= 200 else None
    atr = None
    if closes.size >= 15:
        h = np.array([r[1] for r in rows], dtype=float)
        lo = np.array([r[2] for r in rows], dtype=float)
        prev = closes[:-1]
        tr = np.maximum(h[1:] - lo[1:], np.maximum(np.abs(h[1:] - prev), np.abs(lo[1:] - prev)))
        atr = float(tr[-14:].mean())
    return ma50, ma200, atr


def build_features(db_path: str, conn: sqlite3.Connection, *, symbols: list[str], latest_session: str,
                   as_of: str) -> tuple[dict[str, ExtendedFeatureRow], dict[str, list[str]]]:
    """Point-in-time features through `latest_session`; returns (features, excluded reasons)."""
    start = (date.fromisoformat(as_of) - timedelta(days=420)).isoformat()
    bars = _bars(conn, symbols, start, as_of)
    excluded: dict[str, list[str]] = {"no_bars": [], "not_current": [], "duplicate_sessions": []}
    eligible = []
    for s in symbols:
        rows = bars.get(s)
        if not rows:
            excluded["no_bars"].append(s)
        elif rows[-1][0] != latest_session:
            excluded["not_current"].append(s)
        elif len({r[0] for r in rows}) != len(rows):
            excluded["duplicate_sessions"].append(s)
        else:
            eligible.append(s)
    base = build_feature_snapshot(db_path=db_path, as_of=as_of, tenant_id=TENANT, symbols=eligible) if eligible else {}
    out: dict[str, ExtendedFeatureRow] = {}
    for s, fr in base.items():
        ma50, ma200, atr = _trend_features(bars[s])
        out[s] = ExtendedFeatureRow(**asdict(fr), ma50=ma50, ma200=ma200, atr=atr)
    return out, excluded


def fear_regime(conn: sqlite3.Connection, session: str) -> dict[str, Any]:
    vals = {}
    for t in ("^VIX", "^VIX3M"):
        r = conn.execute("SELECT close FROM price_bars WHERE tenant_id = ? AND ticker = ? AND timeframe = '1d' "
                         "AND substr(timestamp, 1, 10) = ? ORDER BY timestamp DESC LIMIT 1",
                         (TENANT, t, session)).fetchone()
        if r is None:
            raise StaleDataError(f"{t} has no bar for {session}", {})
        vals[t] = float(r[0])
    return {"fear_regime": vals["^VIX"] > vals["^VIX3M"], "vix": vals["^VIX"], "vix3m": vals["^VIX3M"]}


def score_all(features: dict[str, ExtendedFeatureRow], regime: dict[str, Any]) -> dict[str, list]:
    out = {}
    for strat in STRATEGIES:
        absolute = strat in ABSOLUTE_SCORED
        cands = score_candidates(features, strategy_type=strat, config=None,
                                 regime_context={"fear_regime": regime["fear_regime"]} if absolute else None,
                                 use_rank_normalization=not absolute)
        out[strat] = cands[: TOP_N_ABSOLUTE.get(strat, TOP_N)]
    return out


def _ensure_jobs_table(conn: sqlite3.Connection) -> None:
    conn.execute("CREATE TABLE IF NOT EXISTS discovery_jobs (tenant_id TEXT NOT NULL DEFAULT 'default', "
                 "id TEXT PRIMARY KEY, job_type TEXT NOT NULL, status TEXT NOT NULL, started_at TEXT NOT NULL, "
                 "completed_at TEXT, message TEXT)")


def _ensure_output_tables(conn: sqlite3.Connection) -> None:
    conn.execute("CREATE TABLE IF NOT EXISTS discovery_candidates (tenant_id TEXT NOT NULL DEFAULT 'default', "
                 "as_of_date TEXT NOT NULL, symbol TEXT NOT NULL, strategy_type TEXT NOT NULL, score REAL NOT NULL, "
                 "reason TEXT NOT NULL, metadata_json TEXT NOT NULL DEFAULT '{}', "
                 "created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP, "
                 "PRIMARY KEY (tenant_id, as_of_date, symbol, strategy_type))")
    conn.execute("CREATE TABLE IF NOT EXISTS discovery_candidate_outcomes (tenant_id TEXT NOT NULL DEFAULT 'default', "
                 "as_of_date TEXT NOT NULL, symbol TEXT NOT NULL, strategy_type TEXT NOT NULL, "
                 "horizon_days INTEGER NOT NULL, entry_date TEXT NOT NULL, exit_date TEXT, entry_close REAL NOT NULL, "
                 "exit_close REAL, return_pct REAL, created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP, "
                 "PRIMARY KEY (tenant_id, as_of_date, symbol, strategy_type, horizon_days))")
    conn.execute("CREATE TABLE IF NOT EXISTS feature_snapshot (id INTEGER PRIMARY KEY AUTOINCREMENT, symbol TEXT, "
                 "as_of_date TEXT, close REAL, return_63d REAL, volatility_20d REAL, price_percentile_252d REAL, "
                 "dollar_volume REAL, volume_zscore_20d REAL)")


def _persist(conn: sqlite3.Connection, *, as_of: str, latest_session: str, run_id: str,
             picks: dict[str, list], features: dict[str, ExtendedFeatureRow], regime: dict[str, Any]) -> dict[str, int]:
    now = datetime.now(timezone.utc).isoformat()
    # replace this run's day of autonomous candidates; never touch legacy/backfilled rows
    conn.execute(f"DELETE FROM discovery_candidates WHERE tenant_id = ? AND as_of_date = ? "
                 f"AND json_extract(metadata_json, '$.source') = ?", (TENANT, as_of, SOURCE))
    written = 0
    for strat, cands in picks.items():
        for c in cands:
            fr = features[c.symbol]
            meta = {**dict(c.metadata), "source": SOURCE, "run_id": run_id, "feature_session": latest_session,
                    "features": {k: getattr(fr, k) for k in FEATURE_KEYS},
                    "regime": regime if strat in ABSOLUTE_SCORED else None}
            conn.execute(
                "INSERT OR REPLACE INTO discovery_candidates (tenant_id, as_of_date, symbol, strategy_type, score, "
                "reason, metadata_json, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                (TENANT, as_of, c.symbol, strat, float(c.score), str(c.reason), json.dumps(meta, default=float), now))
            written += 1
    # feature rows for the feature session (the date the features describe); skip existing
    have = {r[0] for r in conn.execute("SELECT symbol FROM feature_snapshot WHERE as_of_date = ?", (latest_session,))}
    snap = [(s, latest_session, fr.close, fr.return_63d, fr.volatility_20d, fr.price_percentile_252d,
             fr.dollar_volume, fr.volume_zscore_20d) for s, fr in features.items() if s not in have]
    conn.executemany("INSERT INTO feature_snapshot (symbol, as_of_date, close, return_63d, volatility_20d, "
                     "price_percentile_252d, dollar_volume, volume_zscore_20d) VALUES (?, ?, ?, ?, ?, ?, ?, ?)", snap)
    return {"candidates": written, "feature_rows": len(snap)}


def _session_closes(conn: sqlite3.Connection, symbol: str, start: str) -> list[tuple[str, float]]:
    rows = conn.execute("SELECT substr(timestamp, 1, 10) AS d, close FROM price_bars WHERE tenant_id = ? AND ticker = ? "
                        "AND timeframe = '1d' AND timestamp >= ? AND close > 0 ORDER BY timestamp", (TENANT, symbol, start))
    out: list[tuple[str, float]] = []
    for d, c in rows:
        if date.fromisoformat(d).weekday() < 5 and (not out or out[-1][0] != d):
            out.append((d, float(c)))
    return out


def update_outcomes(conn: sqlite3.Connection, *, today: date, horizons: tuple[int, ...] = HORIZONS) -> dict[str, int]:
    """Fill/complete outcomes for autonomous candidates of the last OUTCOME_LOOKBACK_DAYS."""
    since = (today - timedelta(days=OUTCOME_LOOKBACK_DAYS)).isoformat()
    cands = conn.execute(
        "SELECT c.as_of_date, c.symbol, c.strategy_type FROM discovery_candidates c WHERE c.tenant_id = ? "
        "AND c.as_of_date >= ? AND json_extract(c.metadata_json, '$.source') = ? AND EXISTS ("
        "  SELECT 1 FROM (SELECT ? AS h" + " UNION ALL SELECT ?" * (len(horizons) - 1) + ") hs WHERE NOT EXISTS ("
        "    SELECT 1 FROM discovery_candidate_outcomes o WHERE o.tenant_id = c.tenant_id AND o.as_of_date = c.as_of_date "
        "    AND o.symbol = c.symbol AND o.strategy_type = c.strategy_type AND o.horizon_days = hs.h "
        "    AND o.exit_close IS NOT NULL))",
        (TENANT, since, SOURCE, *horizons)).fetchall()
    cache: dict[tuple[str, str], list[tuple[str, float]]] = {}
    written = completed = 0
    for as_of, sym, strat in cands:
        key = (sym, as_of)
        if key not in cache:
            cache[key] = _session_closes(conn, sym, as_of)
        closes = cache[key]
        if not closes:
            continue  # no entry session yet
        entry_d, entry_c = closes[0]
        for h in horizons:
            exit_d, exit_c = closes[h] if len(closes) > h else (None, None)
            ret = (exit_c / entry_c - 1.0) if exit_c is not None else None
            conn.execute(
                "INSERT OR REPLACE INTO discovery_candidate_outcomes (tenant_id, as_of_date, symbol, strategy_type, "
                "horizon_days, entry_date, exit_date, entry_close, exit_close, return_pct) VALUES (?,?,?,?,?,?,?,?,?,?)",
                (TENANT, as_of, sym, strat, h, entry_d, exit_d, entry_c, exit_c, ret))
            written += 1
            completed += exit_c is not None
    return {"outcome_rows": written, "completed": completed}


def status_path(db_path: str) -> Path:
    return Path(db_path).resolve().parent / "discovery-status.json"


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
    run_id = f"disc_{uuid.uuid4().hex[:12]}"
    rec: dict[str, Any] = {"run_id": run_id, "source": SOURCE, "trigger": trigger, "dry_run": dry_run,
                           "started_at": datetime.now(timezone.utc).isoformat()}
    lock = None if dry_run else pipeline_control.try_lock(db_path)
    if not dry_run and lock is None:
        rec.update(state="skipped", reason="writer_lock_held")
        _write_status(db_path, rec)
        return rec
    try:
        conn = sqlite3.connect(db_path, timeout=60, isolation_level=None)
        try:
            report = require_fresh(conn, tiers=["macro", "broad"], today=today)
            latest = report["reference"]["latest_session"]
            as_of = decision_date(latest)
            universe = resolve_universe(conn)
            symbols = sorted(set(universe.get("broad", [])) | set(universe.get("active", [])))
            features, excluded = build_features(db_path, conn, symbols=symbols, latest_session=latest, as_of=as_of)
            regime = fear_regime(conn, latest)
            picks = score_all(features, regime)
            rec.update(as_of_date=as_of, feature_session=latest, universe=len(symbols), scored=len(features),
                       excluded={k: len(v) for k, v in excluded.items()}, regime=regime,
                       strategies={s: len(c) for s, c in picks.items()})
            if not dry_run:
                _ensure_jobs_table(conn)
                _ensure_output_tables(conn)
                conn.execute("BEGIN IMMEDIATE")
                try:
                    conn.execute("INSERT INTO discovery_jobs (tenant_id, id, job_type, status, started_at) "
                                 "VALUES (?, ?, 'autonomous_discovery', 'running', ?)", (TENANT, run_id, rec["started_at"]))
                    rec["persisted"] = _persist(conn, as_of=as_of, latest_session=latest, run_id=run_id, picks=picks,
                                                features=features, regime=regime)
                    rec["outcomes"] = update_outcomes(conn, today=today)
                    conn.execute("UPDATE discovery_jobs SET status = 'success', completed_at = ?, message = ? "
                                 "WHERE id = ?", (datetime.now(timezone.utc).isoformat(),
                                                  json.dumps(rec["strategies"]), run_id))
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
    ap.add_argument("--dry-run", action="store_true", help="score and report; write nothing")
    a = ap.parse_args()
    rec = run(a.db, dry_run=a.dry_run)
    print(json.dumps(rec, indent=2, default=str))
    return 0 if rec.get("state") == "succeeded" else 1


if __name__ == "__main__":
    raise SystemExit(main())
