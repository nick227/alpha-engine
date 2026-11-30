"""forward_eval/v1: after-publication entry, signed/excess returns, quarantine, Wilson evidence, gated consensus."""
from __future__ import annotations

import json
import sqlite3
from datetime import date, timedelta
from pathlib import Path

import pytest

from app.discovery import autonomous as disc
from app.engine import forward_evaluation as E
from app.engine.daily_predictions import SOURCE as PRED_SOURCE

SCHEMA = """
CREATE TABLE price_bars (tenant_id TEXT NOT NULL, ticker TEXT NOT NULL, timeframe TEXT NOT NULL, timestamp TEXT NOT NULL,
    open REAL NOT NULL, high REAL NOT NULL, low REAL NOT NULL, close REAL NOT NULL, volume REAL NOT NULL,
    PRIMARY KEY (tenant_id, ticker, timeframe, timestamp)) WITHOUT ROWID;
CREATE TABLE predictions (id TEXT PRIMARY KEY, tenant_id TEXT NOT NULL, strategy_id TEXT NOT NULL,
    scored_event_id TEXT NOT NULL, ticker TEXT NOT NULL, timestamp TEXT NOT NULL, prediction TEXT NOT NULL,
    confidence REAL NOT NULL, horizon TEXT NOT NULL, entry_price REAL NOT NULL, mode TEXT NOT NULL,
    feature_snapshot_json TEXT NOT NULL, regime TEXT, trend_strength TEXT, idempotency_key TEXT,
    scored_outcome_id TEXT, scored_at TEXT, run_id TEXT, predicted_return REAL NOT NULL DEFAULT 0.0, direction TEXT,
    prediction_id TEXT);
CREATE TABLE prediction_outcomes (id TEXT PRIMARY KEY, tenant_id TEXT NOT NULL, prediction_id TEXT NOT NULL,
    exit_price REAL NOT NULL, return_pct REAL NOT NULL, direction_correct INTEGER NOT NULL, max_runup REAL NOT NULL,
    max_drawdown REAL NOT NULL, evaluated_at TEXT NOT NULL, exit_reason TEXT NOT NULL,
    residual_alpha REAL NOT NULL DEFAULT 0.0, run_id TEXT, idempotency_key TEXT, horizon TEXT, target_time TEXT,
    actual_return REAL, is_quarantined INTEGER DEFAULT 0, quarantine_reason TEXT, quarantined_at TEXT);
CREATE TABLE consensus_signals (id TEXT PRIMARY KEY, tenant_id TEXT NOT NULL DEFAULT 'default', ticker TEXT NOT NULL,
    regime TEXT, direction TEXT, confidence REAL, total_weight REAL, participating_strategies INTEGER,
    sentiment_strategy_id TEXT, quant_strategy_id TEXT, sentiment_score REAL, quant_score REAL, ws REAL, wq REAL,
    agreement_bonus REAL, p_final REAL, stability_score REAL, created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    horizon TEXT, run_id TEXT, idempotency_key TEXT, timestamp TEXT, score REAL,
    strategies_json TEXT NOT NULL DEFAULT '[]', weights_json TEXT NOT NULL DEFAULT '{}', trust_score REAL,
    trust_conservative REAL, trust_exploratory REAL, trust_json TEXT, trust_updated_at TEXT);
CREATE TABLE ranking_snapshots (id TEXT PRIMARY KEY, tenant_id TEXT NOT NULL DEFAULT 'default', ticker TEXT NOT NULL,
    score REAL NOT NULL, conviction REAL NOT NULL, attribution_json TEXT NOT NULL, regime TEXT NOT NULL,
    timestamp TEXT NOT NULL, created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP);
"""


def _weekdays(start: date, n: int) -> list[date]:
    out, d = [], start
    while len(out) < n:
        if d.weekday() < 5:
            out.append(d)
        d += timedelta(days=1)
    return out


DAYS = _weekdays(date(2026, 10, 1), 60)


def _db(tmp_path: Path, prices: dict[str, list[float]]) -> sqlite3.Connection:
    conn = sqlite3.connect(str(tmp_path / "alpha.db"), isolation_level=None)
    conn.executescript(SCHEMA)
    disc._ensure_output_tables(conn)
    for t, closes in prices.items():
        conn.executemany("INSERT INTO price_bars VALUES ('default', ?, '1d', ?, ?, ?, ?, ?, 1)",
                         [(t, f"{d}T00:00:00+00:00", c, c, c, c) for d, c in zip(DAYS, closes)])
    return conn


def _pred(conn, pid: str, *, ticker: str, published: str, direction: str, sessions: int = 1,
          strategy: str = "technical-rsi-v1-1d", horizon: str = "1d", session: str | None = None) -> None:
    snap = {"source": PRED_SOURCE, "horizon_sessions": sessions, "feature_session": session or published[:10]}
    conn.execute("INSERT INTO predictions (id, tenant_id, strategy_id, scored_event_id, ticker, timestamp, prediction, "
                 "confidence, horizon, entry_price, mode, feature_snapshot_json, run_id) VALUES "
                 "(?, 'default', ?, 'e', ?, ?, ?, 0.6, ?, 1, 'forward', ?, 'r')",
                 (pid, strategy, ticker, published, direction, horizon, json.dumps(snap)))


def test_wilson_interval() -> None:
    lo, hi = E.wilson(50, 100)
    assert lo == pytest.approx(0.4038, abs=1e-3) and hi == pytest.approx(0.5962, abs=1e-3)
    assert E.wilson(0, 0) == (None, None)


def test_entry_is_after_publication_and_returns_are_signed(tmp_path: Path) -> None:
    flat = [100.0] * 60
    aaa = [100.0] * 60
    i = DAYS.index(date(2026, 10, 2))  # Friday publication
    aaa[i + 1], aaa[i + 2] = 100.0, 90.0  # entry Monday 10-05 close 100, exit Tuesday close 90
    spy = list(flat)
    spy[i + 2] = 95.0
    conn = _db(tmp_path, {"AAA": aaa, "SPY": spy})
    _pred(conn, "p_down", ticker="AAA", published="2026-10-02T22:40:00+00:00", direction="down")
    _pred(conn, "p_late", ticker="AAA", published=f"{DAYS[-1]}T22:40:00+00:00", direction="up")
    out = E.evaluate_predictions(conn, E._Closes(conn), now="2026-12-30T00:00:00+00:00")
    assert out == {"scored": 1, "pending": 1, "quarantined": 0}
    o = conn.execute("SELECT return_pct, actual_return, direction_correct, residual_alpha, target_time, "
                     "max_drawdown FROM prediction_outcomes WHERE prediction_id='p_down'").fetchone()
    assert o[0] == pytest.approx(0.10) and o[1] == pytest.approx(-0.10) and o[2] == 1
    assert o[3] == pytest.approx(0.05)  # short AAA -10% vs SPY -5%
    assert o[4] == "2026-10-06" and o[5] == pytest.approx(0.0)
    assert conn.execute("SELECT scored_outcome_id FROM predictions WHERE id='p_down'").fetchone()[0] == "fwd_p_down"
    # idempotent: scored predictions are not selected again
    assert E.evaluate_predictions(conn, E._Closes(conn), now="x")["scored"] == 0


def test_price_discontinuity_is_quarantined_and_excluded(tmp_path: Path) -> None:
    jump = [100.0] * 60
    i = DAYS.index(date(2026, 10, 6))
    jump[i:] = [50.0] * (60 - i)  # 2:1 split stored unadjusted
    conn = _db(tmp_path, {"BBB": jump, "SPY": [100.0] * 60})
    _pred(conn, "p", ticker="BBB", published="2026-10-02T22:40:00+00:00", direction="down", sessions=2)
    assert E.evaluate_predictions(conn, E._Closes(conn), now="n")["quarantined"] == 1
    assert conn.execute("SELECT is_quarantined, quarantine_reason FROM prediction_outcomes").fetchone() == \
        (1, "suspect_price_discontinuity")
    perf = E.compute_performance(conn, E._Closes(conn), now="n")
    assert perf == []


def _history(conn, *, strategy: str, n: int, hit_every: int, direction: str = "up", horizon: str = "1d") -> None:
    """n one-session predictions on consecutive days for ticker T_<strategy>; every `hit_every`-th one misses."""
    for k in range(n):
        _pred(conn, f"{strategy}_{k}", ticker=f"T_{strategy}", published=f"{DAYS[k]}T22:40:00+00:00",
              direction=direction, strategy=strategy, horizon=horizon, session=str(DAYS[k]))


def _alternating(n: int, miss_every: int) -> list[float]:
    """Price path: up 1% each day, except every `miss_every`-th day down 1%."""
    px, out = 100.0, []
    for k in range(n):
        out.append(px)
        px *= 0.99 if (k + 1) % miss_every == 0 else 1.01
    return out


def test_validated_edge_requires_sample_baseline_and_excess(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(E, "MIN_SPAN_SESSIONS", 0)   # 50 sessions of history: this test is about the baseline rule
    conn = _db(tmp_path, {"T_good": _alternating(60, 10), "T_small": _alternating(60, 10),
                          "T_short": _alternating(60, 10), "SPY": [100.0] * 60})
    _history(conn, strategy="good", n=50, hit_every=10)                 # 'up' on a mostly-rising name
    _history(conn, strategy="small", n=10, hit_every=10)
    _history(conn, strategy="short", n=50, hit_every=10, direction="down")
    E.evaluate_predictions(conn, E._Closes(conn), now="n")
    perf = {p["strategy_id"]: p for p in E.compute_performance(conn, E._Closes(conn), now="n")}
    # 'up' on a rising name matches the always-up baseline exactly: no edge, however high the hit rate
    assert perf["good"]["hit_rate"] > 0.85 and perf["good"]["reason"] == "hit_rate_not_above_baseline"
    assert perf["small"]["reason"].startswith("insufficient_sample")
    assert perf["short"]["hit_rate"] < 0.2 and not perf["short"]["validated_edge"]
    assert E.build_consensus(conn, list(perf.values()), now="n", run_id="r")["consensus_rows"] == 0
    assert conn.execute("SELECT COUNT(*) FROM consensus_signals").fetchone()[0] == 0


def test_consensus_uses_validated_strategies_only(tmp_path: Path) -> None:
    conn = _db(tmp_path, {"SPY": [100.0] * 60, "X": [100.0] * 60, "Y": [100.0] * 60})
    session = str(DAYS[-1])
    for sid, tick, d in (("good", "X", "up"), ("other", "X", "down"), ("good", "Y", "down"), ("weak", "Y", "up")):
        _pred(conn, f"{sid}{tick}", ticker=tick, published=f"{session}T22:40:00+00:00", direction=d, strategy=sid,
              horizon="7d", session=session)
    perf = [
        {"strategy_id": "good", "horizon": "7d", "family": "prediction", "validated_edge": 1,
         "hit_rate_ci_low": 0.60, "baseline_hit_rate": 0.50},
        {"strategy_id": "other", "horizon": "7d", "family": "prediction", "validated_edge": 1,
         "hit_rate_ci_low": 0.55, "baseline_hit_rate": 0.50},
        {"strategy_id": "weak", "horizon": "7d", "family": "prediction", "validated_edge": 0,
         "hit_rate_ci_low": 0.90, "baseline_hit_rate": 0.10},
    ]
    out = E.build_consensus(conn, perf, now="2026-12-30T00:00:00+00:00", run_id="r")
    assert out == {"session": session, "validated_strategies": 2, "consensus_rows": 2, "ranking_rows": 2}
    rows = {t: (d, p, n) for t, d, p, n in conn.execute(
        "SELECT ticker, direction, p_final, participating_strategies FROM consensus_signals")}
    assert rows["X"] == ("up", pytest.approx(0.10 / 0.15), 2)
    assert rows["Y"] == ("down", pytest.approx(1.0), 1)  # the unvalidated 'up' vote is ignored
    ranks = dict(conn.execute("SELECT ticker, score FROM ranking_snapshots"))
    assert ranks["X"] > 0.5 > ranks["Y"]


def _discovery_case(tmp_path: Path, *, cand_ret: float, trend: str | None = None, universe: int = 40):
    """Universe names U0..: half +2%, half -2% over the window (mean 0, share above mean 0.5);
    candidates S0..S2 return `cand_ret`; SPY flat."""
    prices = {"SPY": [100.0] * 60}
    for k in range(3):
        prices[f"S{k}"] = [100.0] * 60
    for u in range(universe):
        prices[f"U{u}"] = [100.0] * 60
    conn = _db(tmp_path, prices)
    for k in range(3):
        entry, exit_ = DAYS[k + 1], DAYS[k + 6]
        conn.execute("UPDATE price_bars SET close = ? WHERE ticker = ? AND substr(timestamp,1,10) = ?",
                     (100.0 * (1 + cand_ret), f"S{k}", str(exit_)))
        for u in range(universe):
            conn.execute("UPDATE price_bars SET close = ? WHERE ticker = ? AND substr(timestamp,1,10) = ?",
                         (102.0 if u % 2 else 98.0, f"U{u}", str(exit_)))
        meta = json.dumps({"source": disc.SOURCE, "feature_session": str(DAYS[k]), "trend_direction": trend})
        conn.execute("INSERT INTO discovery_candidates VALUES ('default', ?, ?, 'volatility_breakout', 0.9, 'r', ?, 'n')",
                     (str(DAYS[k]), f"S{k}", meta))
        conn.execute("INSERT INTO discovery_candidate_outcomes (tenant_id, as_of_date, symbol, strategy_type, "
                     "horizon_days, entry_date, exit_date, entry_close, exit_close, return_pct) VALUES "
                     "('default', ?, ?, 'volatility_breakout', 5, ?, ?, 100, ?, ?)",
                     (str(DAYS[k]), f"S{k}", str(entry), str(exit_), 100.0 * (1 + cand_ret), cand_ret))
        conn.executemany("INSERT INTO feature_snapshot (symbol, as_of_date) VALUES (?, ?)",
                         [(f"U{u}", str(DAYS[k])) for u in range(universe)])
    return conn


def test_discovery_scored_against_its_universe_not_always_up(tmp_path: Path) -> None:
    conn = _discovery_case(tmp_path, cand_ret=0.05)
    (p,) = E.compute_performance(conn, E._Closes(conn), now="n")
    assert (p["strategy_id"], p["horizon"], p["family"], p["n"]) == ("discovery:volatility_breakout", "5s", "discovery", 3)
    assert p["hit_rate"] == 1.0 and p["baseline_hit_rate"] == pytest.approx(0.5)  # v1: identical by construction
    assert p["mean_excess_return"] == pytest.approx(0.05) and p["reason"].startswith("insufficient_sample")


def test_bear_discovery_candidates_are_scored_short(tmp_path: Path) -> None:
    conn = _discovery_case(tmp_path, cand_ret=-0.05, trend="bear")
    (p,) = E.compute_performance(conn, E._Closes(conn), now="n")
    assert p["hit_rate"] == 1.0 and p["mean_excess_return"] == pytest.approx(0.05)  # fell 5%: a correct short


def test_discovery_without_a_comparison_universe_is_not_scored(tmp_path: Path) -> None:
    conn = _discovery_case(tmp_path, cand_ret=0.05, universe=0)
    assert E.compute_performance(conn, E._Closes(conn), now="n") == []


def test_run_records_status(tmp_path: Path) -> None:
    conn = _db(tmp_path, {"SPY": [100.0] * 60})
    conn.close()
    rec = E.run(str(tmp_path / "alpha.db"))
    assert rec["state"] == "succeeded" and rec["consensus"]["consensus_rows"] == 0
    assert E.read_status(str(tmp_path / "alpha.db"))["run_id"] == rec["run_id"]


def test_ml_predictions_are_scored_on_excess_over_spy(tmp_path: Path) -> None:
    aaa, spy = [100.0] * 60, [100.0] * 60
    i = DAYS.index(date(2026, 10, 2))
    aaa[i + 2], spy[i + 2] = 102.0, 105.0  # AAA rises 2% but lags SPY's 5%
    conn = _db(tmp_path, {"AAA": aaa, "SPY": spy})
    _pred(conn, "abs", ticker="AAA", published="2026-10-02T22:40:00+00:00", direction="up")
    snap = {"source": PRED_SOURCE, "horizon_sessions": 1, "feature_session": "2026-10-02", "target": "excess_vs_spy"}
    conn.execute("INSERT INTO predictions (id, tenant_id, strategy_id, scored_event_id, ticker, timestamp, prediction, "
                 "confidence, horizon, entry_price, mode, feature_snapshot_json, run_id) VALUES ('ml', 'default', "
                 "'ml-factor-v1', 'e', 'AAA', '2026-10-02T22:40:00+00:00', 'up', 0.6, '1d', 1, 'forward', ?, 'r')",
                 (json.dumps(snap),))
    E.evaluate_predictions(conn, E._Closes(conn), now="n")
    got = dict((r[0], (r[1], r[2])) for r in conn.execute(
        "SELECT prediction_id, direction_correct, return_pct FROM prediction_outcomes"))
    assert got["abs"] == (1, pytest.approx(0.02))
    assert got["ml"] == (0, pytest.approx(-0.03))
    perf = {p["strategy_id"]: p for p in E.compute_performance(conn, E._Closes(conn), now="n")}
    assert perf["ml-factor-v1"]["baseline_hit_rate"] == 0.0  # always-up on excess: AAA lagged


def test_validation_requires_edge_robust_to_date_clustering() -> None:
    # 16 independent 5-session periods, but one period holds 200 hits and the other 15 only misses:
    # the row-level Wilson bound passes, resampling whole periods does not
    import pandas as pd

    days = [d.date().isoformat() for d in pd.bdate_range("2026-01-05", periods=80)]
    samples = ([{"signed": 0.01, "ret": -0.01, "excess": 0.01, "entry": days[0], "exit": "x"}] * 200 +
               [{"signed": -0.01, "ret": 0.01, "excess": 0.01, "entry": days[5 * k], "exit": "x"}
                for k in range(1, 16) for _ in range(4)])
    row = E._perf_row("s", "7d", "prediction", samples, "now")
    assert row[21] == 16 and row[7] > row[9]
    assert row[13] == "edge_not_robust_to_date_clustering" and row[12] == 0
    days = [d.date().isoformat() for d in __import__("pandas").bdate_range("2026-01-05", periods=125)]
    spread = [{"signed": 0.01 if i % 10 else -0.01, "ret": -0.01 if i % 2 else 0.01, "excess": 0.005,
               "entry": days[(i * 5) % 125], "exit": "x"} for i in range(200)]   # 25 entries 5 sessions apart
    ok = E._perf_row("s", "7d", "prediction", spread, "now")
    assert ok[13] == "validated" and ok[17] > 0 and ok[18] == 25 and ok[21] == 25


def _set_exit(conn, tickers, price: float) -> None:
    for k in range(3):
        for t in tickers:
            conn.execute("UPDATE price_bars SET close = ? WHERE ticker = ? AND substr(timestamp,1,10) = ?",
                         (price, t, str(DAYS[k + 6])))


def test_bear_baseline_counts_ties_as_misses(tmp_path: Path) -> None:
    # every comparison name is flat, exactly at the universe mean: nobody strictly trails it
    conn = _discovery_case(tmp_path, cand_ret=-0.05, trend="bear")
    _set_exit(conn, [f"U{u}" for u in range(40)], 100.0)
    (p,) = E.compute_performance(conn, E._Closes(conn), now="n")
    assert p["hit_rate"] == 1.0 and p["baseline_hit_rate"] == 0.0   # v1.1 patch gave 1 - share_above = 1.0
    (tmp_path / "b").mkdir()
    conn2 = _discovery_case(tmp_path / "b", cand_ret=0.0, trend="bear")
    _set_exit(conn2, [f"U{u}" for u in range(40)], 100.0)
    (p2,) = E.compute_performance(conn2, E._Closes(conn2), now="n")
    assert p2["hit_rate"] == 0.0                                     # flat short at the mean is not a hit


def test_rows_record_benchmark_and_method_and_stale_rows_are_removed(tmp_path: Path) -> None:
    conn = _discovery_case(tmp_path, cand_ret=0.05)
    (p,) = E.compute_performance(conn, E._Closes(conn), now="n")
    assert p["method"] == E.METHOD and p["benchmark"].startswith("equal-weight mean of the eligible universe")
    conn.execute("INSERT INTO strategy_forward_performance (tenant_id, strategy_id, horizon, family, n, hits, "
                 "validated_edge, reason, computed_at) VALUES ('default', 'discovery:old', '5s', 'discovery', 40, "
                 "40, 1, 'validated', 'old')")
    E.compute_performance(conn, E._Closes(conn), now="n2")
    left = [r[0] for r in conn.execute("SELECT strategy_id FROM strategy_forward_performance")]
    assert left == ["discovery:volatility_breakout"]


def test_comparison_names_with_data_breaks_are_dropped_and_coverage_is_required(tmp_path: Path) -> None:
    conn = _discovery_case(tmp_path, cand_ret=0.05)
    # 10 of 40 names jump 3x on the exit day: quarantined, the remaining 30 still meet the floor
    _set_exit(conn, [f"U{u}" for u in range(10)], 300.0)
    stats: dict = {}
    (p,) = E.compute_performance(conn, E._Closes(conn), now="n", stats=stats)
    assert p["n"] == 3 and stats == {"scored": 3}
    # 21 broken names: 19 clean ones are below MIN_UNIVERSE, so nothing is scored rather than mis-scored
    _set_exit(conn, [f"U{u}" for u in range(21)], 300.0)
    stats = {}
    assert E.compute_performance(conn, E._Closes(conn), now="n", stats=stats) == []
    assert stats == {"comparison_universe_insufficient": 3}


def test_candidate_is_excluded_from_its_own_universe(tmp_path: Path) -> None:
    conn = _discovery_case(tmp_path, cand_ret=0.30)
    # list the candidates in their own snapshot universe: a +30% name must not lift the benchmark it beats
    for k in range(3):
        conn.execute("INSERT INTO feature_snapshot (symbol, as_of_date) VALUES (?, ?)", (f"S{k}", str(DAYS[k])))
    (p,) = E.compute_performance(conn, E._Closes(conn), now="n")
    assert p["mean_excess_return"] == pytest.approx(0.30)


def test_candidate_window_with_a_data_break_is_not_scored(tmp_path: Path) -> None:
    conn = _discovery_case(tmp_path, cand_ret=2.0)   # +200% on one day: suspected split/data error
    stats: dict = {}
    assert E.compute_performance(conn, E._Closes(conn), now="n", stats=stats) == []
    assert stats == {"candidate_window_missing_or_quarantined": 3}


def test_window_closes_hold_only_the_requested_range(tmp_path: Path) -> None:
    """Discovery universes are loaded as bounded compact arrays, not whole histories."""
    conn = _db(tmp_path, {"AAA": [100.0 + i for i in range(60)]})
    conn.execute("INSERT INTO price_bars VALUES ('default', 'AAA', '1d', ?, 1, 1, 1, 999, 1)", (str(DAYS[10]),))  # bare-date legacy dup
    store = E._WindowCloses(conn, {"AAA", "NONE"}, since=str(DAYS[10]), through=str(DAYS[14]))
    assert len(store._c["AAA"]) == 5 and "NONE" not in store._c
    assert store.path("AAA", str(DAYS[10]), str(DAYS[12])) == [110.0, 111.0, 112.0]  # canonical row wins
    assert store.path("AAA", str(DAYS[9]), str(DAYS[12])) is None  # outside the loaded range
    assert store.path("AAA", str(DAYS[12]), str(DAYS[10])) is None


def _daily_entries(days: list[str], per_day: int, *, hit: float = 0.9) -> list[dict]:
    out = []
    for d in days:
        for k in range(per_day):
            good = k < hit * per_day
            out.append({"signed": 0.02 if good else -0.02, "ret": -0.01, "excess": 0.02 if good else -0.02,
                        "entry": d, "exit": "x"})
    return out


def test_one_month_of_daily_entries_cannot_validate_at_20_sessions() -> None:
    import pandas as pd

    month = [d.date().isoformat() for d in pd.bdate_range("2026-03-02", "2026-03-31")]
    samples = _daily_entries(month, 50)              # 1,100 rows, 22 dates, 90% hits vs a 0% baseline
    row = E._perf_row("discovery:x", "20s", "discovery", samples, "now")
    assert row[4] == 1100 and row[7] > 0.85          # the row-level Wilson bound alone would pass easily
    assert row[13] == "insufficient_independent_periods (2 < 15)" and row[12] == 0 and row[21] == 2
    # the same month is 5 periods at 5 sessions: still not enough
    assert E._perf_row("discovery:x", "5s", "discovery", samples, "now")[13].startswith("insufficient_independent_periods")


def test_fifteen_non_overlapping_periods_are_required_and_counted_on_the_session_calendar() -> None:
    import pandas as pd

    cal = [d.date().isoformat() for d in pd.bdate_range("2025-01-06", periods=400)]
    fourteen = _daily_entries(cal[0:14 * 21:21], 5)
    assert E._perf_row("p", "30d", "prediction", fourteen, "now", cal)[13] == "insufficient_independent_periods (14 < 15)"
    fifteen = _daily_entries(cal[0:15 * 21:21], 5)
    row = E._perf_row("p", "30d", "prediction", fifteen, "now", cal)
    assert row[21] == 15 and row[13] == "validated"
    # entries 20 sessions apart overlap a 21-session window: they do not count as new periods
    assert E.independent_periods(_daily_entries(cal[0:15 * 20:20], 1), 21, cal) == 8
    # a holiday-free business-day count must not turn a session gap of 20 into 21
    holiday_cal = [d for d in cal if d != cal[10]]
    a, b = holiday_cal[0], holiday_cal[20]
    assert E.independent_periods([{"entry": a}, {"entry": b}], 21, holiday_cal) == 1


def test_gate_reads_the_benchmark_calendar_and_records_periods(tmp_path: Path) -> None:
    conn = _discovery_case(tmp_path, cand_ret=0.05)
    (p,) = E.compute_performance(conn, E._Closes(conn), now="n")
    assert p["independent_periods"] == 1 and p["method"] == "forward_eval/v1.2"


def test_one_day_strategies_need_a_sixty_session_span() -> None:
    import pandas as pd

    cal = [d.date().isoformat() for d in pd.bdate_range("2026-12-01", periods=120)]
    three_weeks = _daily_entries(cal[:20], 10)        # 20 independent 1-session periods in 19 sessions
    row = E._perf_row("technical-rsi-v1-1d", "1d", "prediction", three_weeks, "now", cal)
    assert row[21] == 20 and row[13] == "insufficient_span (19 < 60 sessions)" and row[12] == 0
    spread = _daily_entries(cal[:61:3], 10)            # 21 periods over 60 sessions
    assert E._perf_row("technical-rsi-v1-1d", "1d", "prediction", spread, "now", cal)[13] == "validated"
