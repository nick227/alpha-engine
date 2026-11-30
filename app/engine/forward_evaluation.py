"""Forward evaluation, evidence-gated consensus and rankings (forward_eval/v1).

1. Outcomes for ``daily_technical/v1`` forward predictions: entry is the first stored session
   strictly after the publication date, exit the h-th session after entry; direction-signed
   return, excess over SPY across the same window, directional run-up/drawdown. Windows with a
   one-day move beyond ±40% are quarantined as suspected split/data errors, never scored.
2. ``strategy_forward_performance``: per strategy and horizon, n, hit rate with a Wilson 95%
   interval, the naive "always up" hit rate over the same windows, mean signed and excess return.
   Discovery strategies (``autonomous_discovery/v1`` candidates; volatility_breakout bear picks are
   shorts) are scored against the eligible universe they were picked from (see _discovery_samples);
   every row records its ``benchmark`` and scoring ``method``, and rows no longer recomputed are removed.
   A strategy has *validated edge* only with n ≥ MIN_SAMPLE rows from at least MIN_PERIODS independent
   periods (entry dates one horizon apart: overlapping windows are one episode) spanning at least
   MIN_SPAN_SESSIONS sessions (so 1-session strategies cannot pass on three weeks), a Wilson lower bound
   above its baseline, an edge whose bootstrap over non-overlapping horizon blocks stays positive, and
   positive mean excess return.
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
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from app.engine.daily_predictions import HORIZON_SESSIONS, SOURCE as PREDICTION_SOURCE
from app.market_data.bars_store import session_bars
from app.discovery.autonomous import SOURCE as DISCOVERY_SOURCE

SOURCE = "forward_eval/v1"
METHOD = "forward_eval/v1.2"          # scoring semantics recorded on every performance row
MIN_UNIVERSE = 30
MIN_UNIVERSE_COVERAGE = 0.5
CONSENSUS_SOURCE = "daily_consensus/v1"
TENANT = "default"
BENCHMARK = "SPY"
MIN_SAMPLE = 30
MIN_PERIODS = 15          # independent (non-overlapping) entry periods required, as in the research audit
MIN_SPAN_SESSIONS = 60    # first to last entry: short horizons (1d needs only 15 sessions for 15 periods)
                          # must still span more than a few weeks of one market regime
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
    baseline_hit_rate REAL,               -- predictions: 'always up'; discovery: universe share (see benchmark)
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
        self._idx: dict[str, dict[str, int]] = {}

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

    def path(self, ticker: str, start: str, end: str) -> list[float] | None:
        """Closes for every stored session from `start` through `end` (both must be sessions), else None."""
        closes = self.get(ticker)
        if ticker not in self._idx:
            self._idx[ticker] = {d: i for i, (d, _) in enumerate(closes)}
        i, j = self._idx[ticker].get(start), self._idx[ticker].get(end)
        if i is None or j is None or j < i:
            return None
        return [c for _, c in closes[i:j + 1]]

    def between(self, ticker: str, start: str, end: str) -> tuple[float, float] | None:
        if ticker not in self._by_date:
            self._by_date[ticker] = dict(self.get(ticker))
        closes = self._by_date[ticker]
        if start in closes and end in closes:
            return closes[start], closes[end]
        return None


class _WindowCloses:
    """Session closes for many tickers over one bounded date range, held as compact arrays.

    Discovery scoring compares each candidate with its whole eligible universe (~2,000 stocks per session).
    Loading those stocks' full histories as Python tuples (as _Closes does for the ~150 prediction tickers)
    would cost hundreds of MB on Railway; here each ticker keeps only [since, through] as two numpy arrays
    (8 bytes per session for dates, 8 for closes)."""

    def __init__(self, conn: sqlite3.Connection, tickers: set[str], *, since: str, through: str) -> None:
        import numpy as np

        self._np = np
        self._d: dict[str, Any] = {}
        self._c: dict[str, Any] = {}
        for t in sorted(tickers):
            rows = session_bars(conn, t, since=since, through=through, tenant=TENANT)
            if rows:
                self._d[t] = np.array([r[0] for r in rows], dtype="datetime64[D]")
                self._c[t] = np.array([float(r[1]) for r in rows], dtype=float)

    def path(self, ticker: str, start: str, end: str) -> list[float] | None:
        """Closes for every stored session from `start` through `end` (both must be sessions), else None."""
        d = self._d.get(ticker)
        if d is None:
            return None
        np = self._np
        i, j = np.searchsorted(d, np.datetime64(start)), np.searchsorted(d, np.datetime64(end))
        if i >= len(d) or j >= len(d) or d[i] != np.datetime64(start) or d[j] != np.datetime64(end) or j < i:
            return None
        return self._c[ticker][i:j + 1].tolist()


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
EXTRA_COLUMNS = (("edge_cluster_ci_low", "REAL"), ("clusters", "INTEGER"), ("benchmark", "TEXT"), ("method", "TEXT"),
                 ("independent_periods", "INTEGER"))
BENCHMARKS = {"prediction": "SPY (excess); baseline always-up on the target",
              "discovery": "equal-weight mean of the eligible universe excluding the candidate; baseline share of that universe strictly beating (bear: strictly trailing) its mean"}


def horizon_sessions(family: str, horizon: str) -> int:
    """Sessions an outcome window spans: prediction labels map through daily_predictions.HORIZON_SESSIONS
    ('7d' = 5 sessions); discovery labels are '<n>s'."""
    if family == "prediction" and horizon in HORIZON_SESSIONS:
        return HORIZON_SESSIONS[horizon]
    digits = "".join(ch for ch in str(horizon) if ch.isdigit())
    return max(int(digits or 1), 1)


def _session_index(day: str, calendar: list[str] | None) -> int:
    """Position of `day` on the session calendar (benchmark sessions); without one, business days."""
    import bisect

    import numpy as np

    if calendar:
        return bisect.bisect_left(calendar, str(day)[:10])
    return int(np.busday_count("2000-01-03", str(day)[:10]))


def entry_span(samples: list[dict[str, Any]], calendar: list[str] | None = None) -> int:
    """Sessions from the earliest to the latest entry date."""
    idx = [_session_index(s["entry"], calendar) for s in samples]
    return (max(idx) - min(idx)) if idx else 0


def independent_periods(samples: list[dict[str, Any]], h: int, calendar: list[str] | None = None) -> int:
    """Entry dates at least one horizon apart (greedy, earliest first): windows that start fewer than `h`
    sessions apart overlap, so they are one market period, however many rows and dates they hold."""
    count, last = 0, None
    for i in sorted({_session_index(s["entry"], calendar) for s in samples}):
        if last is None or i - last >= h:
            count, last = count + 1, i
    return count


def cluster_edge_low(samples: list[dict[str, Any]], *, h: int = 1, calendar: list[str] | None = None,
                     reps: int = CLUSTER_REPS, seed: int = 0) -> tuple[float | None, int]:
    """2.5th percentile of (hit rate - baseline rate) from a bootstrap over non-overlapping blocks of `h`
    sessions: outcomes from one date move together, and windows starting within one horizon of each other
    share most of their returns, so neither rows nor single dates are independent evidence."""
    import numpy as np

    by: dict[int, list[tuple[int, float]]] = {}
    for s in samples:
        by.setdefault(_session_index(s["entry"], calendar) // max(h, 1), []).append((int(_hit(s)), _base(s)))
    keys = list(by)
    if len(keys) < 2:
        return None, len(keys)
    hits = np.array([sum(x for x, _ in by[k]) for k in keys], dtype=float)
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


def _hit(s: dict[str, Any]) -> bool:
    """A sample is a hit when its `edge` (discovery: direction-signed return relative to the universe mean)
    or, without one, its direction-signed return is strictly positive; ties are misses."""
    return (s["edge"] if s.get("edge") is not None else s["signed"]) > 0


def _perf_row(strategy_id: str, horizon: str, family: str, samples: list[dict[str, Any]], now: str,
              calendar: list[str] | None = None) -> tuple:
    n = len(samples)
    hits = sum(_hit(s) for s in samples)
    lo, hi = wilson(hits, n)
    base = (sum(_base(s) for s in samples) / n) if n else None
    mean_signed = (sum(s["signed"] for s in samples) / n) if n else None
    ex = [s["excess"] for s in samples if s["excess"] is not None]
    mean_excess = (sum(ex) / len(ex)) if ex else None
    h = horizon_sessions(family, horizon)
    periods = independent_periods(samples, h, calendar)
    edge_low, clusters = cluster_edge_low(samples, h=h, calendar=calendar)
    if n < MIN_SAMPLE:
        ok, reason = False, f"insufficient_sample ({n} < {MIN_SAMPLE})"
    elif periods < MIN_PERIODS:
        # rows from overlapping windows are one episode: a month of daily 20-session entries is ~1-2 periods
        ok, reason = False, f"insufficient_independent_periods ({periods} < {MIN_PERIODS})"
    elif (span := entry_span(samples, calendar)) < MIN_SPAN_SESSIONS:
        ok, reason = False, f"insufficient_span ({span} < {MIN_SPAN_SESSIONS} sessions)"
    elif lo is None or base is None or lo <= base:
        ok, reason = False, "hit_rate_not_above_baseline"
    elif edge_low is None or edge_low <= 0:
        # stricter than the row-level Wilson test: the edge must survive resampling whole horizon blocks
        ok, reason = False, "edge_not_robust_to_date_clustering"
    elif mean_excess is None or mean_excess <= 0:
        ok, reason = False, "no_excess_return"
    else:
        ok, reason = True, "validated"
    return (TENANT, strategy_id, horizon, family, n, hits, (hits / n) if n else None, lo, hi, base, mean_signed,
            mean_excess, int(ok), reason, min((s["entry"] for s in samples), default=None),
            max((s["exit"] for s in samples), default=None), now, edge_low, clusters, BENCHMARKS[family], METHOD,
            periods)


def _clean_return(path: list[float] | None) -> float | None:
    """Window return, or None when the window is missing or has a one-day move beyond MAX_DAILY_MOVE
    (suspected split/data break: the same quarantine prediction outcomes use)."""
    if not path or len(path) < 2 or path[0] <= 0:
        return None
    if any(abs(b / a - 1.0) > MAX_DAILY_MOVE for a, b in zip(path, path[1:])):
        return None
    return path[-1] / path[0] - 1.0


def _discovery_samples(conn: sqlite3.Connection, closes: _Closes, groups: dict, stats: dict[str, int]) -> None:
    """Discovery candidates (forward_eval/v1.1). A candidate's edge is its direction-signed return minus the
    equal-weight mean of the universe it was picked from (the feature_snapshot rows autonomous discovery
    writes for its feature session), the candidate itself excluded, over the same entry/exit sessions
    (volatility_breakout 'bear' = short). The baseline is the share of that universe strictly beating
    (bear: strictly trailing) the mean, so ties are misses on both sides. Comparison names and the candidate
    must have both sessions and no one-day move beyond MAX_DAILY_MOVE; a window is scored only with at least
    MIN_UNIVERSE clean names covering MIN_UNIVERSE_COVERAGE of the snapshot universe. v1 compared ret > 0
    with "always up" (ret > 0): identical for long-only candidates, so no discovery strategy could validate."""
    rows = conn.execute(
        "SELECT o.strategy_type, o.horizon_days, o.symbol, o.entry_date, o.exit_date, "
        "json_extract(c.metadata_json, '$.feature_session'), json_extract(c.metadata_json, '$.trend_direction') "
        "FROM discovery_candidate_outcomes o JOIN discovery_candidates c ON c.tenant_id = o.tenant_id "
        "AND c.as_of_date = o.as_of_date AND c.symbol = o.symbol AND c.strategy_type = o.strategy_type "
        "WHERE o.tenant_id = ? AND o.exit_close IS NOT NULL AND json_extract(c.metadata_json, '$.source') = ? "
        "ORDER BY o.as_of_date, o.symbol, o.strategy_type, o.horizon_days",
        (TENANT, DISCOVERY_SOURCE)).fetchall()
    if not rows:
        return
    sessions = sorted({str(r[5]) for r in rows if r[5]})
    members: dict[str, list[str]] = {}
    for i in range(0, len(sessions), 500):
        chunk = sessions[i:i + 500]
        for fs, sym in conn.execute("SELECT DISTINCT as_of_date, symbol FROM feature_snapshot WHERE as_of_date IN "
                                    f"({','.join('?' * len(chunk))})", chunk):
            members.setdefault(str(fs), []).append(str(sym))
    store = _WindowCloses(conn, {str(r[2]) for r in rows} | {s_ for v in members.values() for s_ in v},
                          since=min(str(r[3]) for r in rows), through=max(str(r[4]) for r in rows))
    cache: dict[tuple[str, str, str], tuple[dict[str, float], int]] = {}

    def universe(fs: str, entry: str, exit_: str) -> tuple[dict[str, float], int]:
        key = (fs, entry, exit_)
        if key not in cache:
            syms = members.get(fs, [])
            rets = {}
            for sym in syms:
                r = _clean_return(store.path(sym, entry, exit_))
                if r is not None:
                    rets[sym] = r
            cache[key] = (rets, len(syms))
        return cache[key]

    def skip(reason: str) -> None:
        stats[reason] = stats.get(reason, 0) + 1

    for stype, h, sym, entry_date, exit_date, fs, trend in rows:
        ret = _clean_return(store.path(str(sym), str(entry_date), str(exit_date)))
        if ret is None:
            skip("candidate_window_missing_or_quarantined")
            continue
        if not fs:
            skip("no_feature_session")
            continue
        rets, listed = universe(str(fs), str(entry_date), str(exit_date))
        others = [r for s_, r in rets.items() if s_ != sym]
        if len(others) < MIN_UNIVERSE or len(others) < MIN_UNIVERSE_COVERAGE * max(listed - 1, 1):
            skip("comparison_universe_insufficient")
            continue
        mean = sum(others) / len(others)
        sign = -1 if trend == "bear" else 1
        base = (sum(r > mean for r in others) if sign > 0 else sum(r < mean for r in others)) / len(others)
        rel = sign * (ret - mean)
        groups.setdefault((f"discovery:{stype}", f"{h}s", "discovery"), []).append(
            {"signed": sign * ret, "edge": rel, "ret": rel, "excess": rel, "base": base,
             "entry": entry_date, "exit": exit_date})
        stats["scored"] = stats.get("scored", 0) + 1


def compute_performance(conn: sqlite3.Connection, closes: _Closes, *, now: str,
                        stats: dict[str, int] | None = None) -> list[dict[str, Any]]:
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
    _discovery_samples(conn, closes, groups, stats if stats is not None else {})
    calendar = [d for d, _ in closes.get(BENCHMARK)]
    rows = [_perf_row(sid, h, fam, samples, now, calendar) for (sid, h, fam), samples in sorted(groups.items())]
    cols = [r[1] for r in conn.execute("PRAGMA table_info(strategy_forward_performance)")]
    names = cols[:17] + [c for c, _ in EXTRA_COLUMNS]
    conn.executemany(f"INSERT OR REPLACE INTO strategy_forward_performance ({', '.join(names)}) "
                     f"VALUES ({','.join('?' * len(names))})", rows)
    # rows for strategy/horizon groups that no longer have scorable samples (or were computed under older
    # semantics and are not recomputed) would otherwise keep serving stale numbers
    current = {(r[1], r[2]) for r in rows}
    for sid, hz in conn.execute("SELECT strategy_id, horizon FROM strategy_forward_performance WHERE tenant_id = ?",
                                (TENANT,)).fetchall():
        if (sid, hz) not in current:
            conn.execute("DELETE FROM strategy_forward_performance WHERE tenant_id = ? AND strategy_id = ? "
                         "AND horizon = ?", (TENANT, sid, hz))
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
                disc_stats: dict[str, int] = {}
                perf = compute_performance(conn, closes, now=now, stats=disc_stats)
                rec["discovery_scoring"] = disc_stats
                rec["performance"] = {f"{p['strategy_id']}|{p['horizon']}": {"n": p["n"], "reason": p["reason"]}
                                      for p in perf}
                rec["consensus"] = build_consensus(conn, perf, now=now, run_id=run_id)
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
