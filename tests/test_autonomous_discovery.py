"""autonomous_discovery/v1: point-in-time features, fail-closed freshness, forward-only persistence, raw outcomes."""
from __future__ import annotations

import json
import sqlite3
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import numpy as np
import pytest

from app.discovery import autonomous as A
from app.market_data.freshness import StaleDataError

LATEST = "2026-11-27"  # Friday


def _sessions(n: int, end: date) -> list[date]:
    out, d = [], end
    while len(out) < n:
        if d.weekday() < 5:
            out.append(d)
        d -= timedelta(days=1)
    return out[::-1]


def _make_db(tmp_path: Path, *, n_symbols: int = 40) -> str:
    path = str(tmp_path / "alpha.db")
    conn = sqlite3.connect(path)
    conn.executescript("""
        CREATE TABLE price_bars (tenant_id TEXT NOT NULL, ticker TEXT NOT NULL, timeframe TEXT NOT NULL,
            timestamp TEXT NOT NULL, open REAL NOT NULL, high REAL NOT NULL, low REAL NOT NULL, close REAL NOT NULL,
            volume REAL NOT NULL, PRIMARY KEY (tenant_id, ticker, timeframe, timestamp)) WITHOUT ROWID;
        CREATE TABLE fundamentals_snapshot (tenant_id TEXT NOT NULL, ticker TEXT NOT NULL, as_of_date TEXT NOT NULL,
            revenue_ttm REAL, revenue_growth REAL, shares_outstanding REAL, shares_growth REAL, sector TEXT,
            industry TEXT, PRIMARY KEY (tenant_id, ticker, as_of_date));
    """)
    rng = np.random.default_rng(7)
    days = _sessions(300, date.fromisoformat(LATEST))
    rows = []
    for i in range(n_symbols):
        px, drift = 50.0 + i, rng.normal(0, 0.002)
        for d in days:
            px *= float(np.exp(drift + rng.normal(0, 0.02)))
            vol = float(rng.uniform(2e5, 2e6))
            rows.append(("default", f"S{i:02d}", "1d", f"{d}T00:00:00+00:00", px, px * 1.01, px * 0.99, px, vol))
    for t, level in (("^VIX", 30.0), ("^VIX3M", 25.0)):  # fear regime
        rows += [("default", t, "1d", f"{d}T00:00:00+00:00", level, level, level, level, 0) for d in days]
    # a symbol that stopped trading, and one with a legacy duplicate session
    rows += [("default", "STALE", "1d", f"{d}T00:00:00+00:00", 40, 40, 40, 40, 1e6) for d in days[:-5]]
    rows += [("default", "DUPE", "1d", f"{d}T00:00:00+00:00", 40, 40, 40, 40, 1e6) for d in days]
    rows.append(("default", "DUPE", "1d", days[-3].isoformat(), 41, 41, 41, 41, 1e6))
    conn.executemany("INSERT INTO price_bars VALUES (?,?,?,?,?,?,?,?,?)", rows)
    conn.commit()
    conn.close()
    return path


@pytest.fixture
def db(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> str:
    path = _make_db(tmp_path)
    syms = [f"S{i:02d}" for i in range(40)] + ["STALE", "DUPE", "MISSING"]
    monkeypatch.setattr(A, "require_fresh", lambda conn, tiers, today: {"reference": {"latest_session": LATEST}})
    monkeypatch.setattr(A, "resolve_universe", lambda conn: {"macro": ["^VIX"], "broad": syms, "active": ["S00"]})
    monkeypatch.setattr(A, "score_candidates", _loose_scorer())
    return path


def _loose_scorer():
    """The real scorer, with the liquidity gates relaxed for the small synthetic universe."""
    from app.discovery.strategies.registry import score_candidates

    return lambda features, **kw: score_candidates(features, min_close=0.0, min_dollar_volume=0.0, **kw)


def test_decision_date_is_next_weekday() -> None:
    assert A.decision_date("2026-11-27") == "2026-11-30"
    assert A.decision_date("2026-11-25") == "2026-11-26"


def test_features_are_point_in_time_and_exclusions_reported(db: str) -> None:
    conn = sqlite3.connect(db)
    syms = ["S00", "S01", "STALE", "DUPE", "MISSING"]
    feats, excluded = A.build_features(db, conn, symbols=syms, latest_session=LATEST, as_of="2026-11-30")
    assert set(feats) == {"S00", "S01"}
    assert excluded == {"no_bars": ["MISSING"], "not_current": ["STALE"], "duplicate_sessions": ["DUPE"]}
    last_close = conn.execute("SELECT close FROM price_bars WHERE ticker='S00' ORDER BY timestamp DESC").fetchone()[0]
    assert feats["S00"].close == pytest.approx(last_close)  # through the feature session, nothing later
    assert feats["S00"].ma50 is not None and feats["S00"].ma200 is not None and feats["S00"].atr > 0


def test_stale_inputs_block_and_write_nothing(db: str, monkeypatch: pytest.MonkeyPatch) -> None:
    def stale(conn, tiers, today):
        raise StaleDataError("broad: coverage 10% < 90%", {})

    monkeypatch.setattr(A, "require_fresh", stale)
    rec = A.run(db, today=date(2026, 11, 29))
    assert rec["state"] == "blocked" and rec["reason"] == "stale_inputs"
    conn = sqlite3.connect(db)
    assert conn.execute("SELECT name FROM sqlite_master WHERE name='discovery_candidates'").fetchone() is None
    assert A.read_status(db)["state"] == "blocked"


def test_run_persists_forward_candidates_and_preserves_legacy_rows(db: str, monkeypatch: pytest.MonkeyPatch) -> None:
    class _FixedDatetime(datetime):
        @classmethod
        def now(cls, tz=None):
            base = datetime(2026, 11, 29, 18, 0, 0, tzinfo=timezone.utc)
            return base if tz is None else base.astimezone(tz)

    monkeypatch.setattr(A, "datetime", _FixedDatetime)
    conn = sqlite3.connect(db)
    A._ensure_output_tables(conn)
    conn.execute("INSERT INTO discovery_candidates VALUES ('default','2026-11-30','LEGACY','silent_compounder',0.9,"
                 "'old','{}','2026-04-01 00:00:00')")
    conn.commit()
    rec = A.run(db, today=date(2026, 11, 29))
    assert rec["state"] == "succeeded", rec
    assert rec["as_of_date"] == "2026-11-30" and rec["feature_session"] == LATEST
    assert rec["regime"]["fear_regime"] is True
    assert set(rec["strategies"]) == {"realness_repricer", "narrative_lag", "silent_compounder", "ownership_vacuum",
                                      "balance_sheet_survivor", "sniper_coil", "volatility_breakout"}
    n = rec["persisted"]["candidates"]
    assert n == sum(rec["strategies"].values()) > 0
    row = conn.execute("SELECT metadata_json, created_at FROM discovery_candidates WHERE symbol != 'LEGACY' LIMIT 1"
                       ).fetchone()
    meta = json.loads(row[0])
    assert meta["source"] == A.SOURCE and meta["feature_session"] == LATEST and "return_63d" in meta["features"]
    # forward evidence under the research-data rule: written before the decision date
    from app.internal_read_v1.research_data import CATALOG_BY_NAME
    ev = conn.execute(f"SELECT {CATALOG_BY_NAME['discovery_candidates'].evidence_sql} FROM discovery_candidates "
                      f"WHERE symbol != 'LEGACY'").fetchall()
    assert {e[0] for e in ev} == {"forward"}
    assert conn.execute("SELECT COUNT(*) FROM feature_snapshot WHERE as_of_date = ?", (LATEST,)).fetchone()[0] == 40
    job = conn.execute("SELECT status, job_type FROM discovery_jobs WHERE id = ?", (rec["run_id"],)).fetchone()
    assert job == ("success", "autonomous_discovery")

    # a re-run replaces its own day only; legacy row and feature rows are not duplicated
    rec2 = A.run(db, today=date(2026, 11, 29))
    assert rec2["persisted"]["feature_rows"] == 0
    assert conn.execute("SELECT COUNT(*) FROM discovery_candidates WHERE symbol != 'LEGACY'").fetchone()[0] == n
    assert conn.execute("SELECT COUNT(*) FROM discovery_candidates WHERE symbol = 'LEGACY'").fetchone()[0] == 1


def test_dry_run_writes_nothing(db: str) -> None:
    rec = A.run(db, today=date(2026, 11, 29), dry_run=True)
    assert rec["state"] == "succeeded" and "persisted" not in rec
    conn = sqlite3.connect(db)
    assert conn.execute("SELECT name FROM sqlite_master WHERE name='discovery_candidates'").fetchone() is None
    assert A.read_status(db) is None


def test_outcomes_use_raw_returns_from_entry_session(db: str) -> None:
    conn = sqlite3.connect(db, isolation_level=None)
    A._ensure_output_tables(conn)
    meta = json.dumps({"source": A.SOURCE})
    conn.execute("INSERT INTO discovery_candidates VALUES ('default','2026-11-30','CRASH','narrative_lag',0.8,'r',?,"
                 "'2026-11-27 23:00:00')", (meta,))
    bars = [("2026-11-27", 100.0), ("2026-11-30", 100.0), ("2026-12-01", 70.0)]
    conn.executemany("INSERT INTO price_bars VALUES ('default','CRASH','1d',?,?,?,?,?,1)",
                     [(f"{d}T00:00:00+00:00", c, c, c, c) for d, c in bars])
    out = A.update_outcomes(conn, today=date(2026, 12, 1), horizons=(1, 5))
    assert out == {"outcome_rows": 2, "completed": 1}
    rows = dict(((h, (e, x, r)) for h, e, x, r in conn.execute(
        "SELECT horizon_days, entry_date, exit_date, return_pct FROM discovery_candidate_outcomes")))
    assert rows[1] == ("2026-11-30", "2026-12-01", pytest.approx(-0.30))  # no stop-loss cap
    assert rows[5] == ("2026-11-30", None, None)
    # completes later; finished horizons are not re-selected
    more = [("2026-12-02", 71.0), ("2026-12-03", 72.0), ("2026-12-04", 73.0), ("2026-12-07", 80.0)]
    conn.executemany("INSERT INTO price_bars VALUES ('default','CRASH','1d',?,?,?,?,?,1)",
                     [(f"{d}T00:00:00+00:00", c, c, c, c) for d, c in more])
    assert A.update_outcomes(conn, today=date(2026, 12, 8), horizons=(1, 5)) == {"outcome_rows": 2, "completed": 2}
    assert conn.execute("SELECT return_pct FROM discovery_candidate_outcomes WHERE horizon_days=5").fetchone()[0] == \
        pytest.approx(-0.20)
    assert A.update_outcomes(conn, today=date(2026, 12, 8), horizons=(1, 5)) == {"outcome_rows": 0, "completed": 0}
