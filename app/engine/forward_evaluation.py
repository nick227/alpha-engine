"""Forward evaluation, evidence-gated consensus and rankings (forward_eval/v1).

1. Outcomes for ``daily_technical/v1`` forward predictions: entry is the first stored session
   strictly after the publication date, exit the h-th session after entry; direction-signed
   return, excess over SPY across the same window, directional run-up/drawdown. Windows with a
   one-day move beyond ±40% are quarantined as suspected split/data errors, never scored.
2. ``strategy_forward_performance``: per strategy and horizon, n, hit rate with a Wilson 95%
   interval, the naive "always up" hit rate over the same windows, mean signed and excess return.
   Discovery strategies (``autonomous_discovery/v1`` candidates, long-only) are scored the same
   way against SPY. A strategy has *validated edge* only with n ≥ MIN_SAMPLE, Wilson lower bound
   above its baseline, and positive mean excess return.
3. Consensus and rankings for the latest feature session use validated strategies only, weighted
   by their evidence margin. With no validated strategy nothing is written — downstream
   recommendations keep failing closed instead of being driven by untested strategies.

House recommendations are rebuilt by the read API from rankings and consensus and remain behind
``recommendation_quality``; this module does not touch that gate.

    python -m app.engine.forward_evaluation --once
"""
from __future__ import annotations

import argparse
import json
import math
import os
import sqlite3
import uuid
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any

from app.engine.daily_predictions import SOURCE as PREDICTION_SOURCE
from app.market_data.bars_store import session_bars
from app.discovery.autonomous import SOURCE as DISCOVERY_SOURCE

SOURCE = "forward_eval/v1"
CONSENSUS_SOURCE = "daily_consensus/v1"
TENANT = "default"
BENCHMARK = "SPY"
MIN_SAMPLE = 30
MAX_DAILY_MOVE = 0.40
Z95 = 1.959964

PERF_DDL = """
CREATE TABLE IF NOT EXISTS strategy_forward_performance (
    tenant_id TEXT NOT NULL,
    strategy_id TEXT NOT NULL,
    horizon TEXT NOT NULL,
    family TEXT NOT NULL,                 -- prediction | discovery
    n INTEGER NOT NULL,
    hits INTEGER NOT NULL,
    hit_rate REAL,
    hit_rate_ci_low REAL,
    hit_rate_ci_high REAL,
    baseline_hit_rate REAL,               -- naive 'always up' over the same windows
    mean_signed_return REAL,
    mean_excess_return REAL,              -- direction-signed; predictions vs SPY, discovery vs its universe mean
    validated_edge INTEGER NOT NULL,
    reason TEXT NOT NULL,
    first_session TEXT,                   -- earliest feature session (predictions) / entry date (discovery)
    last_exit TEXT,
    computed_at TEXT NOT NULL,
    PRIMARY KEY (tenant_id, strategy_id, horizon)
)
"""


def wilson(hits: int, n: int) -> tuple[float | None, float | None]:
    if n <= 0:
        return None, None
    p = hits / n
    denom = 1 + Z95 ** 2 / n
    centre = (p + Z95 ** 2 / (2 * n)) / denom
    half = Z95 * math.sqrt(p * (1 - p) / n + Z95 ** 2 / (4 * n * n)) / denom
    return centre - half, centre + half


class _Closes:
    """Per-ticker canonical session closes (one per weekday date), cached."""

    def __init__(self, conn: sqlite3.Connection) -> None:
        self.conn = conn
        self._c: dict[str, list[tuple[str, float]]] = {}
        self._by_date: dict[str, dict[str, float]] = {}

    def get(self, ticker: str) -> list[tuple[str, float]]:
        if ticker not in self._c:
            self._c[ticker] = [(d, float(c)) for d, c in session_bars(self.conn, ticker, tenant=TENANT)]
        return self._c[ticker]

    def window(self, ticker: str, after: str, sessions: int, *, inclusive: bool = False) -> list[tuple[str, float]] | None:
        """[entry, ..., exit] where entry is the first session after (or on, if inclusive) `after`."""
        closes = self.get(ticker)
        idx = next((i for i, (d, _) in enumerate(closes) if (d >= after if inclusive else d > after)), None)
        if idx is None or idx + sessions >= len(closes):
            return None
        return closes[idx: idx + sessions + 1]

    def between(self, ticker: str, start: str, end: str) -> tuple[float, float] | None:
        if ticker not in self._by_date:
            self._by_date[ticker] = dict(self.get(ticker))
        closes = self._by_date[ticker]
        if start in closes and end in closes:
            return closes[start], closes[end]
        return None


def _window_stats(win: list[tuple[str, float]], sign: int) -> dict[str, Any]:
    entry, exit_ = win[0][1], win[-1][1]
    path = [sign * (c / entry - 1.0) for _, c in win]
    daily = [abs(win[i][1] / win[i - 1][1] - 1.0) for i in range(1, len(win))]
    return {"entry_date": win[0][0], "exit_date": win[-1][0], "entry": entry, "exit": exit_,
            "ret": exit_ / entry - 1.0, "runup": max(path), "drawdown": min(path),
            "max_daily_move": max(daily) if daily else 0.0}


def evaluate_predictions(conn: sqlite3.Connection, closes: _Closes, *, now: str) -> dict[str, int]:
    rows = conn.execute(
        "SELECT p.id, p.ticker, p.timestamp, p.prediction, p.horizon, p.feature_snapshot_json, p.run_id "
        "FROM predictions p WHERE p.tenant_id = ? AND p.mode = 'forward' "
        "AND json_extract(p.feature_snapshot_json, '$.source') = ? AND p.scored_outcome_id IS NULL",
        (TENANT, PREDICTION_SOURCE)).fetchall()
    scored = pending = quarantined = 0
    for pid, ticker, ts, direction, horizon, snap_json, run_id in rows:
        snap = json.loads(snap_json)
        sessions = int(snap["horizon_sessions"])
        win = closes.window(ticker, str(ts)[:10], sessions)
        if win is None:
            pending += 1
            continue
        sign = 1 if direction == "up" else -1
        st = _window_stats(win, sign)
        bench = closes.between(BENCHMARK, st["entry_date"], st["exit_date"])
        if bench is None:  # the benchmark window must exist too; score on a later run
            pending += 1
            continue
        bench_ret = bench[1] / bench[0] - 1.0
        excess = sign * (st["ret"] - bench_ret)
        # a hit is judged on the strategy's own target: absolute direction, or excess over SPY (ML)
        signed = excess if snap.get("target") == "excess_vs_spy" else sign * st["ret"]
        suspect = st["max_daily_move"] > MAX_DAILY_MOVE
        oid = f"fwd_{pid}"
        conn.execute(
            "INSERT OR REPLACE INTO prediction_outcomes (id, tenant_id, prediction_id, exit_price, return_pct, "
            "direction_correct, max_runup, max_drawdown, evaluated_at, exit_reason, residual_alpha, run_id, "
            "idempotency_key, horizon, target_time, actual_return, is_quarantined, quarantine_reason, quarantined_at) "
            "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (oid, TENANT, pid, st["exit"], signed, int(signed > 0), st["runup"], st["drawdown"], now, "horizon",
             excess, run_id, f"{SOURCE}:{pid}", horizon, st["exit_date"], st["ret"], int(suspect),
             "suspect_price_discontinuity" if suspect else None, now if suspect else None))
        conn.execute("UPDATE predictions SET scored_outcome_id = ?, scored_at = ? WHERE id = ?", (oid, now, pid))
        scored += 1
        quarantined += suspect
    return {"scored": scored, "pending": pending, "quarantined": quarantined}


CLUSTER_REPS = 1000
EXTRA_COLUMNS = (("edge_cluster_ci_low", "REAL"), ("clusters", "INTEGER"))


def cluster_edge_low(samples: list[dict[str, Any]], *, reps: int = CLUSTER_REPS, seed: int = 0) -> tuple[float | None, int]:
    """2.5th percentile of (hit rate - always-up rate) from a bootstrap over forecast dates (clusters):
    outcomes from one date move together, so rows are not independent evidence."""
    import numpy as np

    by: dict[str, list[tuple[int, float]]] = {}
    for s in samples:
        by.setdefault(str(s["entry"]), []).append((int(s["signed"] > 0), _base(s)))
    keys = list(by)
    if len(keys) < 2:
        return None, len(keys)
    hits = np.array([sum(h for h, _ in by[k]) for k in keys], dtype=float)
    ups = np.array([sum(u for _, u in by[k]) for k in keys], dtype=float)
    ns = np.array([len(by[k]) for k in keys], dtype=float)
    rng = np.random.default_rng(seed)
    edges = []
    for _ in range(reps):
        i = rng.integers(0, len(keys), len(keys))
        edges.append((hits[i].sum() - ups[i].sum()) / ns[i].sum())
    return float(np.percentile(edges, 2.5)), len(keys)


def _base(s: dict[str, Any]) -> float:
    """A sample's baseline hit probability: an explicit `base` (discovery: the share of that day's eligible
    universe that beat the universe mean over the same window), else the naive 'always up' (ret > 0)."""
    return float(s["base"]) if s.get("base") is not None else float(s["ret"] > 0)


def _perf_row(strategy_id: str, horizon: str, family: str, samples: list[dict[str, Any]], now: str) -> tuple:
    n = len(samples)
    hits = sum(s["signed"] > 0 for s in samples)
    lo, hi = wilson(hits, n)
    base = (sum(_base(s) for s in samples) / n) if n else None
    mean_signed = (sum(s["signed"] for s in samples) / n) if n else None
    ex = [s["excess"] for s in samples if s["excess"] is not None]
    mean_excess = (sum(ex) / len(ex)) if ex else None
    edge_low, clusters = cluster_edge_low(samples)
    if n < MIN_SAMPLE:
        ok, reason = False, f"insufficient_sample ({n} < {MIN_SAMPLE})"
    elif lo is None or base is None or lo <= base:
        ok, reason = False, "hit_rate_not_above_baseline"
    elif edge_low is None or edge_low <= 0:
        # stricter than the row-level Wilson test: the edge must survive resampling whole forecast dates
        ok, reason = False, "edge_not_robust_to_date_clustering"
    elif mean_excess is None or mean_excess <= 0:
        ok, reason = False, "no_excess_return"
    else:
        ok, reason = True, "validated"
    return (TENANT, strategy_id, horizon, family, n, hits, (hits / n) if n else None, lo, hi, base, mean_signed,
            mean_excess, int(ok), reason, min((s["entry"] for s in samples), default=None),
            max((s["exit"] for s in samples), default=None), now, edge_low, clusters)


def compute_performance(conn: sqlite3.Connection, closes: _Closes, *, now: str) -> list[dict[str, Any]]:
    conn.execute(PERF_DDL)
    have = {r[1] for r in conn.execute("PRAGMA table_info(strategy_forward_performance)")}
    for col, kind in EXTRA_COLUMNS:
        if col not in have:
            conn.execute(f"ALTER TABLE strategy_forward_performance ADD COLUMN {col} {kind}")
    groups: dict[tuple[str, str, str], list[dict[str, Any]]] = {}
    for sid, horizon, signed, ret, excess, entry_date, exit_date, target, direction in conn.execute(
            "SELECT p.strategy_id, p.horizon, o.return_pct, o.actual_return, o.residual_alpha, "
            "json_extract(p.feature_snapshot_json, '$.feature_session'), o.target_time, "
            "json_extract(p.feature_snapshot_json, '$.target'), p.prediction "
            "FROM prediction_outcomes o JOIN predictions p ON p.id = o.prediction_id "
            "WHERE o.tenant_id = ? AND o.idempotency_key LIKE ? AND COALESCE(o.is_quarantined, 0) = 0",
            (TENANT, f"{SOURCE}:%")):
        if target == "excess_vs_spy":  # baseline 'always up' on the target: raw excess return
            ret = excess if direction == "up" else -excess
        groups.setdefault((sid, horizon, "prediction"), []).append(
            {"signed": signed, "ret": ret, "excess": excess, "entry": entry_date, "exit": exit_date})
    # Discovery candidates (forward_eval/v1.1). A candidate's hit is beating the mean of the universe it was
    # picked from (the feature_snapshot rows autonomous discovery writes for its feature session) over the same
    # entry/exit sessions, signed by its direction (volatility_breakout 'bear' = short). The baseline is the
    # share of that universe beating its own mean over the window. v1 compared ret > 0 with "always up"
    # (ret > 0): identical for long-only candidates, so no discovery strategy could ever validate.
    universe_cache: dict[tuple[str, str, str], tuple[float, float] | None] = {}

    def universe(fs: str | None, entry: str, exit_: str) -> tuple[float, float] | None:
        key = (str(fs), entry, exit_)
        if key not in universe_cache:
            rets = []
            for (sym,) in conn.execute("SELECT DISTINCT symbol FROM feature_snapshot WHERE as_of_date = ?", (fs,)):
                w = closes.between(str(sym), entry, exit_)
                if w and w[0] > 0:
                    r = w[1] / w[0] - 1.0
                    if abs(r) <= MAX_DAILY_MOVE * 3:  # crude guard against split/data breaks in the comparison set
                        rets.append(r)
            if len(rets) >= 30:
                mean = sum(rets) / len(rets)
                universe_cache[key] = (mean, sum(r > mean for r in rets) / len(rets))
            else:
                universe_cache[key] = None
        return universe_cache[key]

    for stype, h, entry_date, exit_date, ret, fs, trend in conn.execute(
            "SELECT o.strategy_type, o.horizon_days, o.entry_date, o.exit_date, o.return_pct, "
            "json_extract(c.metadata_json, '$.feature_session'), json_extract(c.metadata_json, '$.trend_direction') "
            "FROM discovery_candidate_outcomes o JOIN discovery_candidates c ON c.tenant_id = o.tenant_id "
            "AND c.as_of_date = o.as_of_date AND c.symbol = o.symbol AND c.strategy_type = o.strategy_type "
            "WHERE o.tenant_id = ? AND o.exit_close IS NOT NULL AND json_extract(c.metadata_json, '$.source') = ?",
            (TENANT, DISCOVERY_SOURCE)):
        uni = universe(fs, entry_date, exit_date)
        if uni is None:  # no comparison universe for this window yet: not scored rather than mis-scored
            continue
        sign = -1 if trend == "bear" else 1
        rel = sign * (ret - uni[0])
        groups.setdefault((f"discovery:{stype}", f"{h}s", "discovery"), []).append(
            {"signed": rel, "ret": rel, "excess": rel, "base": uni[1] if sign > 0 else 1.0 - uni[1],
             "entry": entry_date, "exit": exit_date})
    rows = [_perf_row(sid, h, fam, samples, now) for (sid, h, fam), samples in sorted(groups.items())]
    cols = [r[1] for r in conn.execute("PRAGMA table_info(strategy_forward_performance)")]
    names = cols[:17] + [c for c, _ in EXTRA_COLUMNS]
    conn.executemany(f"INSERT OR REPLACE INTO strategy_forward_performance ({', '.join(names)}) "
                     f"VALUES ({','.join('?' * len(names))})", rows)
    return [dict(zip(names, r)) for r in rows]


def build_consensus(conn: sqlite3.Connection, perf: list[dict[str, Any]], *, now: str,
                    run_id: str) -> dict[str, Any]:
    weights = {(p["strategy_id"], p["horizon"]): p["hit_rate_ci_low"] - p["baseline_hit_rate"]
               for p in perf if p["family"] == "prediction" and p["validated_edge"]}
    session = conn.execute(
        "SELECT MAX(json_extract(feature_snapshot_json, '$.feature_session')) FROM predictions WHERE tenant_id = ? "
        "AND mode = 'forward' AND json_extract(feature_snapshot_json, '$.source') = ?",
        (TENANT, PREDICTION_SOURCE)).fetchone()[0]
    if not session or not weights:
        return {"session": session, "validated_strategies": len(weights), "consensus_rows": 0, "ranking_rows": 0}
    votes: dict[tuple[str, str], dict[str, Any]] = {}
    for sid, ticker, horizon, direction, regime in conn.execute(
            "SELECT strategy_id, ticker, horizon, prediction, regime FROM predictions WHERE tenant_id = ? "
            "AND mode = 'forward' AND json_extract(feature_snapshot_json, '$.source') = ? "
            "AND json_extract(feature_snapshot_json, '$.feature_session') = ?", (TENANT, PREDICTION_SOURCE, session)):
        w = weights.get((sid, horizon))
        if not w:
            continue
        v = votes.setdefault((ticker, horizon), {"up": 0.0, "down": 0.0, "strategies": [], "regime": regime})
        v[direction] += w
        v["strategies"].append({"strategy_id": sid, "direction": direction, "weight": round(w, 6)})
    cons_rows, rank_rows = [], []
    for (ticker, horizon), v in sorted(votes.items()):
        total = v["up"] + v["down"]
        direction = "up" if v["up"] >= v["down"] else "down"
        p_final = max(v["up"], v["down"]) / total
        key = f"{CONSENSUS_SOURCE}:{ticker}:{horizon}:{session}"
        cons_rows.append((key, TENANT, ticker, v["regime"], direction, p_final, total, len(v["strategies"]), p_final,
                          now, horizon, run_id, key, session, p_final if direction == "up" else -p_final,
                          json.dumps(v["strategies"]), json.dumps({s["strategy_id"]: s["weight"] for s in v["strategies"]})))
        if horizon == "7d":
            rank_rows.append((key, TENANT, ticker, p_final if direction == "up" else 1.0 - p_final, p_final,
                              json.dumps({"source": CONSENSUS_SOURCE, "session": session, "strategies": v["strategies"]}),
                              v["regime"] or "UNKNOWN", now, now))
    conn.executemany(
        "INSERT OR REPLACE INTO consensus_signals (id, tenant_id, ticker, regime, direction, confidence, total_weight, "
        "participating_strategies, p_final, created_at, horizon, run_id, idempotency_key, timestamp, score, "
        "strategies_json, weights_json) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)", cons_rows)
    conn.executemany(
        "INSERT OR REPLACE INTO ranking_snapshots (id, tenant_id, ticker, score, conviction, attribution_json, regime, "
        "timestamp, created_at) VALUES (?,?,?,?,?,?,?,?,?)", rank_rows)
    return {"session": session, "validated_strategies": len(weights), "consensus_rows": len(cons_rows),
            "ranking_rows": len(rank_rows)}


def status_path(db_path: str) -> Path:
    return Path(db_path).resolve().parent / "evaluation-status.json"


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


def run(db_path: str, *, trigger: str = "manual") -> dict[str, Any]:
    from app.jobs import pipeline_control

    now = datetime.now(timezone.utc).isoformat()
    run_id = f"eval_{uuid.uuid4().hex[:12]}"
    rec: dict[str, Any] = {"run_id": run_id, "source": SOURCE, "trigger": trigger, "started_at": now}
    lock = pipeline_control.try_lock(db_path)
    if lock is None:
        rec.update(state="skipped", reason="writer_lock_held")
        _write_status(db_path, rec)
        return rec
    try:
        conn = sqlite3.connect(db_path, timeout=60, isolation_level=None)
        try:
            closes = _Closes(conn)
            conn.execute("BEGIN IMMEDIATE")
            try:
                rec["outcomes"] = evaluate_predictions(conn, closes, now=now)
                perf = compute_performance(conn, closes, now=now)
                rec["performance"] = {f"{p['strategy_id']}|{p['horizon']}": {"n": p["n"], "reason": p["reason"]}
                                      for p in perf}
                rec["consensus"] = build_consensus(conn, perf, now=now, run_id=run_id)
                from app.forecast.price_range import evaluate_matured

                rec["price_ranges"] = evaluate_matured(conn, now=now)
                conn.execute("COMMIT")
            except Exception:
                conn.execute("ROLLBACK")
                raise
            rec["state"] = "succeeded"
        finally:
            conn.close()
    except Exception as exc:  # recorded, never silent
        rec.update(state="failed", error=f"{type(exc).__name__}: {exc}"[:500])
    finally:
        pipeline_control._release(lock)
    rec["finished_at"] = datetime.now(timezone.utc).isoformat()
    _write_status(db_path, rec)
    return rec


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--once", action="store_true", required=True)
    ap.add_argument("--db", default=os.environ.get("ALPHA_DB_PATH", "data/alpha.db"))
    rec = run(ap.parse_args().db)
    print(json.dumps(rec, indent=2, default=str))
    return 0 if rec.get("state") == "succeeded" else 1


if __name__ == "__main__":
    raise SystemExit(main())
