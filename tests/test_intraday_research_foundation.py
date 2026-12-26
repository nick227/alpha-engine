"""Phase 0 intraday research foundation: quality, snapshots, evaluator, registry."""
import dataclasses
import json
import math
import sqlite3
from datetime import datetime, timedelta, timezone

import numpy as np
import pytest
import yaml

from app.daytrade import setups as S
from app.market_data import intraday_bars as store
from app.research.intraday import evaluator as EV
from app.research.intraday import paths, quality, registry, snapshot

SESSIONS = ["2026-12-14", "2026-12-15", "2026-12-16", "2026-12-17", "2026-12-18"]


@pytest.fixture(autouse=True)
def _isolated(tmp_path, monkeypatch):
    monkeypatch.setenv("ALPHA_INTRADAY_RESEARCH_DIR", str(tmp_path / "wh"))
    monkeypatch.setattr(paths, "SPECS", tmp_path / "specs")
    monkeypatch.setattr(paths, "RESULTS", tmp_path / "results")
    monkeypatch.setattr(paths, "REPO", tmp_path)
    (tmp_path / "specs").mkdir()


def _session_bars(session: str, base: float, drift: float = 0.0, skip: set[int] | None = None) -> list[store.Bar]:
    o, c = (datetime.fromisoformat(x.replace("Z", "+00:00")) for x in store.sessions()[session])
    n = int((c - o).total_seconds() // 60)
    out, p = [], base
    for i in range(n):
        if skip and i in skip:
            continue
        nxt = p + drift + (0.05 if i % 7 < 4 else -0.05)
        out.append(store.Bar(ts=o + timedelta(minutes=i), open=p, high=max(p, nxt) + 0.03, low=min(p, nxt) - 0.03,
                             close=nxt, volume=1000.0, vwap=(p + nxt) / 2, trade_count=10))
        p = nxt
    return out


def _db(tmp_path, tickers=("SPY", "QQQ"), skip_last=None) -> str:
    path = str(tmp_path / "bars.db")
    conn = sqlite3.connect(path)
    store.ensure_schema(conn)
    for t in tickers:
        for k, s in enumerate(SESSIONS):
            skip = set(range(0, 30)) if (skip_last and t == skip_last and k == len(SESSIONS) - 1) else None
            store.upsert(conn, t, "sip", _session_bars(s, 100 + k, drift=0.002, skip=skip), fetched_at=datetime.now(timezone.utc))
    conn.commit()
    conn.close()
    return path


# ── quality ──────────────────────────────────────────────────────────────────

def test_quality_flags_gaps_invalid_bars_and_missing_sessions(tmp_path):
    db = _db(tmp_path, skip_last="QQQ")
    conn = sqlite3.connect(db)
    conn.execute("UPDATE intraday_bars SET low = high + 1 WHERE ticker = 'SPY' AND session = '2026-12-15' AND ts LIKE '%T15:00:00%'")
    conn.commit()
    rep = quality.report(conn, ["SPY", "QQQ", "IWM"], SESSIONS[0], SESSIONS[-1])
    assert rep["per_ticker"]["SPY"]["invalid"] == 1
    assert rep["per_ticker"]["QQQ"]["gap"] == 1 and rep["per_ticker"]["QQQ"]["ok"] == 4
    assert rep["per_ticker"]["IWM"]["missing"] == 5
    assert rep["worst"][0]["status"] == "invalid"


def test_quality_checks_containment_in_the_daily_bar():
    bars = [{"ts": "2026-12-18T15:00:00+00:00", "open": 100, "high": 101, "low": 99, "close": 100.5, "volume": 1}]
    assert quality.session_quality(bars, "2026-12-18", daily=(100.0, 98))["contained_in_daily"] is False
    assert quality.session_quality(bars, "2026-12-18", daily=(100.0, 98))["status"] == "reference_mismatch"
    assert quality.session_quality(bars, "2026-12-18", daily=(100.5, 98))["contained_in_daily"] is True  # within 0.5%
    assert quality.session_quality([], "2026-12-18")["status"] == "missing"
    assert quality.session_quality([], "2026-12-19")["status"] == "not_a_session"


# ── snapshots ────────────────────────────────────────────────────────────────

def test_snapshot_is_content_addressed_immutable_and_verified(tmp_path):
    db = _db(tmp_path)
    m1 = snapshot.freeze(db, ["SPY", "QQQ"], SESSIONS[0], SESSIONS[-1])
    assert m1["snapshot_id"].startswith(f"ib_sip_{SESSIONS[0]}_{SESSIONS[-1]}_")
    assert m1["rows"] == sum(v["rows"] for v in m1["tickers"].values()) > 0
    assert m1["source"]["provider"] == "alpaca" and m1["quality"]["totals"]["ok"] == 10
    # Re-fetching identical history (new fetched_at) gives the same version.
    conn = sqlite3.connect(db)
    conn.execute("UPDATE intraday_bars SET fetched_at = '2027-01-01T00:00:00+00:00'")
    conn.commit()
    assert snapshot.freeze(db, ["SPY", "QQQ"], SESSIONS[0], SESSIONS[-1])["snapshot_id"] == m1["snapshot_id"]
    # Changed data is a different version.
    conn.execute("UPDATE intraday_bars SET close = close + 0.01 WHERE ticker = 'SPY' AND ts LIKE '%T16:00:00%'")
    conn.commit()
    assert snapshot.freeze(db, ["SPY", "QQQ"], SESSIONS[0], SESSIONS[-1])["snapshot_id"] != m1["snapshot_id"]
    frames = snapshot.load(m1["snapshot_id"])
    assert set(frames) == {"SPY", "QQQ"}
    # Tampering is detected.
    f = paths.snapshots() / m1["snapshot_id"] / "SPY.parquet"
    f.write_bytes(f.read_bytes()[:-10] + b"0123456789")
    with pytest.raises(snapshot.SnapshotError):
        snapshot.load(m1["snapshot_id"])


def test_snapshot_refuses_missing_sessions(tmp_path):
    db = _db(tmp_path, tickers=("SPY",))
    with pytest.raises(snapshot.SnapshotError, match="no bars"):
        snapshot.freeze(db, ["SPY", "IWM"], SESSIONS[0], SESSIONS[-1])


# ── evaluator ────────────────────────────────────────────────────────────────

def test_random_entry_uses_the_setup_exit_engine_and_is_seeded():
    o = datetime(2026, 12, 18, 14, 30, tzinfo=timezone.utc)
    clock = S.SessionClock("2026-12-18", o, o + timedelta(hours=6, minutes=30))
    rth = [{"ts": (o + timedelta(minutes=i)).isoformat(), "open": 100.0, "high": 100.02, "low": 99.98, "close": 100.0, "volume": 1}
           for i in range(390)]
    # A flat tape never reaches stop or goal: every random entry is closed out at the open price, so R = −friction/risk.
    r = EV.random_entry_r(rth, clock, "orb", 0.5, draws=10, seed=1)
    assert r == pytest.approx(-S.FRICTION_PER_SHARE / 0.5)
    assert EV.random_entry_r(rth, clock, "orb", 0.5, draws=10, seed=1) == r
    assert EV.random_entry_r(rth, clock, "orb", 0.0, draws=10, seed=1) is None


def test_cluster_bootstrap_resamples_sessions_not_trades():
    vals = [1.0] * 50 + [-1.0] * 50
    sess = ["a"] * 50 + ["b"] * 50  # two sessions: the interval must be wide, not the pooled ±0.2
    dist = EV.cluster_bootstrap(vals, sess, reps=2000, seed=3)
    assert dist.min() == -1.0 and dist.max() == 1.0


def test_bootstrap_p_value_is_never_exactly_zero():
    p = EV._p_two_sided(np.full(5000, 0.3))
    assert p == pytest.approx(2 / 5001)


def _summary(n, sessions, avg_ci, diff, p):
    return {"n": n, "independent_sessions": sessions, "avg_r_ci95": avg_ci,
            "benchmark": {"avg_difference": diff, "p_two_sided": p, "difference_ci95": [diff - 0.1, diff + 0.1]}}


def test_verdict_rule_needs_sample_benchmark_edge_holm_and_positive_r():
    s = EV.verdicts({
        "small": _summary(20, 20, [0.1, 0.3], 0.2, 0.001),
        "good": _summary(500, 200, [0.02, 0.1], 0.08, 0.001),
        "beats_bench_but_loses": _summary(500, 200, [-0.05, 0.01], 0.08, 0.001),
        "weak": _summary(500, 200, [0.01, 0.1], 0.05, 0.03),
    })
    assert s["small"]["verdict"] == "insufficient_sample"
    assert s["good"]["verdict"] == "supported"
    assert s["beats_bench_but_loses"]["verdict"] == "not_supported"
    assert s["weak"]["p_holm"] == pytest.approx(0.03) and s["weak"]["verdict"] == "supported"
    s2 = EV.verdicts({"a": _summary(500, 200, [0.01, 0.1], 0.05, 0.03), "b": _summary(500, 200, [0.01, 0.1], 0.05, 0.03),
                      "c": _summary(500, 200, [0.01, 0.1], 0.05, 0.04)})
    assert all(v["verdict"] == "not_supported" for v in s2.values())  # Holm: 0.04 × 1, 0.03 × 2 > 0.05


# ── registry ─────────────────────────────────────────────────────────────────

def _spec(**over):
    spec = {"id": "t_study", "kind": "experiment", "title": "t", "question": "q", "pre_registered_at": "2026-12-26",
            "dataset": {"tickers": ["SPY", "QQQ"], "start": "2025-01-02", "end": "2025-06-30", "feed": "sip"},
            "method": {"procedure": "setup_replay", "setups": ["orb"], "benchmark": {"kind": "matched_random_entry", "draws": 3},
                       "bootstrap_reps": 200},
            "decision_rule": "evaluator"}
    spec.update(over)
    return spec


def _write(spec):
    (paths.SPECS / f"{spec['id']}.yaml").write_text(yaml.safe_dump(spec))


def test_experiments_may_not_read_the_holdout_and_reproductions_must_declare_it():
    with pytest.raises(registry.SpecError, match="holdout"):
        registry.validate(_spec(dataset={"tickers": ["SPY"], "start": "2026-01-02", "end": "2026-06-30"}), "t_study")
    rep = _spec(kind="reproduction", dataset={"tickers": ["SPY"], "start": "2026-01-02", "end": "2026-06-30"},
                reproduces={"study_date": "x", "source": "x", "expected": {}, "tolerance": {}})
    with pytest.raises(registry.SpecError, match="holdout_access"):
        registry.validate(rep, "t_study")
    rep["holdout_access"] = {"reason": "the original read it"}
    registry.validate(rep, "t_study")


def test_every_run_is_recorded_even_a_refused_or_failed_one(tmp_path, monkeypatch):
    _write(_spec(dataset={"tickers": ["SPY"], "start": "2026-01-02", "end": "2026-06-30"}))
    rec = registry.run("t_study", db_path=_db(tmp_path))
    assert rec["status"] == "refused" and "holdout" in rec["error"]
    monkeypatch.setattr(paths, "HOLDOUT_FROM", "2027-06-01")
    _write(_spec(dataset={"tickers": ["SPY", "IWM"], "start": SESSIONS[0], "end": SESSIONS[-1]}))
    rec2 = registry.run("t_study", db_path=_db(tmp_path))
    assert rec2["status"] == "failed" and "no bars" in rec2["error"]
    index = json.loads((paths.RESULTS / "index.json").read_text())
    assert [r["status"] for r in index] == ["refused", "failed"]
    with sqlite3.connect(paths.ledger_db()) as c:
        assert c.execute("SELECT COUNT(*) FROM intraday_runs").fetchone()[0] == 2


def test_specs_with_unquoted_yaml_dates_load_as_iso_strings():
    (paths.SPECS / "d.yaml").write_text("id: d\npre_registered_at: 2026-12-26\ndataset: {start: 2025-11-17, end: 2026-12-18}\n")
    spec, _ = registry.load_spec("d")
    assert spec["pre_registered_at"] == "2026-12-26" and spec["dataset"] == {"start": "2025-11-17", "end": "2026-12-18"}


def test_completed_run_records_snapshot_code_rows_and_verdicts(tmp_path, monkeypatch):
    monkeypatch.setattr(paths, "HOLDOUT_FROM", "2027-06-01")
    _write(_spec(dataset={"tickers": ["SPY", "QQQ"], "start": SESSIONS[0], "end": SESSIONS[-1]}))
    rec = registry.run("t_study", db_path=_db(tmp_path))
    assert rec["status"] == "completed", rec["error"]
    assert rec["snapshot"]["snapshot_id"] and rec["snapshot"]["data_hash"]
    assert rec["spec_sha256"] and "sha" in rec["code"]
    s = rec["summaries"]["orb"]
    assert s["evidence_kind"] == "backtest" and s["validated"] is False
    assert s["verdict"] == "insufficient_sample"  # five sessions are never enough
    assert rec["trade_rows"]["rows"] == 10 and len(rec["trade_rows"]["sha256"]) == 64
    assert rec["measurements"]["duration_s"] >= 0
    # Same spec, same data: the same snapshot.
    again = registry.run("t_study", db_path=str(tmp_path / "bars.db"))
    assert again["snapshot"]["snapshot_id"] == rec["snapshot"]["snapshot_id"]
    assert again["spec_changed_since_first_run"] is False


def test_reproduction_compares_each_reported_figure_within_tolerance():
    from app.research.intraday.studies import compare_reproduction
    spec = {"reproduces": {"expected": {"orb": {"n": 1000, "avg_r": -0.01}, "pd_reclaim": {"n": 500, "avg_r": -0.04}},
                           "tolerance": {"n_relative": 0.02, "avg_r_absolute": 0.01},
                           "not_reproducible": [{"part": "gap_filter", "reason": "threshold lost"}]}}
    out = compare_reproduction(spec, {"orb": {"n": 1015, "avg_r": -0.005}, "pd_reclaim": {"n": 470, "avg_r": -0.04}})
    assert out["parts"]["orb"]["status"] == "reproduced"
    assert out["parts"]["pd_reclaim"]["status"] == "not_reproduced"
    assert out["parts"]["gap_filter"]["status"] == "not_reproducible"
    assert out["overall"] == "partially_reproduced"


def test_committed_specs_are_valid():
    from pathlib import Path
    specs = sorted((Path(__file__).resolve().parents[1] / "research" / "studies" / "intraday").glob("*.yaml"))
    assert specs
    for p in specs:
        registry.validate(yaml.safe_load(p.read_text()), p.stem)


def test_every_committed_intraday_result_has_a_registered_spec_and_index_entry():
    """CI gate: a findings file must come from the registry (a spec, a run id, an index row), never be hand-placed."""
    import json as _json
    from pathlib import Path as _Path
    root = _Path(__file__).resolve().parents[1]
    results = root / "app/research/findings_data/intraday"
    specs = root / "research/studies/intraday"
    index = _json.loads((results / "index.json").read_text())
    indexed = {(r["study_id"], r["run_id"]) for r in index}
    files = [p for p in results.glob("*/*.json")]
    for p in files:
        doc = _json.loads(p.read_text())
        assert (specs / f"{p.parent.name}.yaml").exists(), f"{p} has no spec"
        assert doc["run_id"] == p.stem and doc["study_id"] == p.parent.name, p
        assert (p.parent.name, p.stem) in indexed, f"{p} is not in index.json"
        assert doc.get("spec_sha256") and doc.get("code", {}).get("sha"), f"{p} lacks provenance"
    assert len(files) == len(index), "index.json lists runs with no results file"


def test_research_calendar_extends_before_the_contract_and_restores_it():
    from app.market_data import intraday_bars as store
    from app.research.intraday import calendar as rc
    base = dict(store.sessions())
    assert "2018-12-24" not in base
    with rc.research_calendar() as info:
        assert store.sessions()["2018-12-24"][1].endswith("18:00:00.000Z")  # early close
        assert "2018-12-05" not in store.sessions()  # national day of mourning
        assert info["first_session"] == "2016-01-04"
        assert rc.covered("2016-01-04", "2025-11-14", store.sessions())
    assert store.sessions() == base


def test_research_calendar_file_declares_its_verification():
    import json as _json
    from app.research.intraday import calendar as rc
    doc = _json.loads(rc.PATH.read_text())
    assert doc["verified_against"]["exact_match"] is True and len(doc["sessions"]) == 1006


def test_a_window_outside_the_calendar_is_refused_not_truncated(tmp_path, monkeypatch):
    spec = _spec(id="early")
    spec["dataset"]["start"], spec["dataset"]["end"] = "2012-01-03", "2012-02-01"
    _write(spec)
    rec = registry.run("early", db_path=tmp_path / "bars.db")
    assert rec["status"] == "refused" and "outside the session calendar" in rec["error"]


# ── as-traded price basis ─────────────────────────────────────────────────────
def _scaled_db(tmp_path, name, scale):
    """The fixture sessions with every price multiplied by `scale` (what adjusted bars of a split stock look like)."""
    path = str(tmp_path / f"{name}.db")
    conn = sqlite3.connect(path)
    store.ensure_schema(conn)
    for k, s in enumerate(SESSIONS):
        bars = [dataclasses.replace(b, open=b.open * scale, high=b.high * scale, low=b.low * scale, close=b.close * scale,
                                    vwap=b.vwap * scale) for b in _session_bars(s, 100 + k, drift=0.002)]
        store.upsert(conn, "NVDA", "sip", bars, fetched_at=datetime.now(timezone.utc))
    conn.commit()
    return conn


def test_as_traded_replay_of_adjusted_bars_equals_a_replay_of_the_traded_prices(tmp_path):
    from app.daytrade import evaluate as daytrade_eval
    from app.research.intraday import as_traded as AT
    traded = daytrade_eval.replay_ticker(_scaled_db(tmp_path, "traded", 1.0), "NVDA", setups=("orb", "pd_reclaim"))
    adjusted_conn = _scaled_db(tmp_path, "adjusted", 1 / 40)  # 40:1 of later splits, as Alpaca adjusts history
    rows, info = AT.replay_ticker(adjusted_conn, "NVDA", {s: 40.0 for s in SESSIONS}, setups=("orb", "pd_reclaim"))
    assert info["sessions_without_factor"] == 0
    key = lambda r: (r["session"], r["setup"])
    assert [(key(r), r["result"], r["r"]) for r in traded] == [(key(r), r["result"], r["r"]) for r in rows]
    # Replayed on the adjusted prices directly, cent rounding and 2c costs distort R (or zero the risk).
    naive = daytrade_eval.replay_ticker(adjusted_conn, "NVDA", setups=("orb",))
    resolved = [r for r in traded if r["setup"] == "orb" and r["r"] is not None]
    naive_resolved = [r for r in naive if r["r"] is not None]
    assert resolved and [r["r"] for r in resolved] != [r["r"] for r in naive_resolved]


def test_as_traded_skips_a_session_without_a_factor_and_scales_the_prior():
    from app.daytrade import setups as S
    from app.research.intraday import as_traded as AT
    p = S.Prior(high=2.0, low=1.0, close=1.5, typical_range=0.5, typical_sessions=10)
    assert AT.scale_prior(p, 10) == S.Prior(high=20.0, low=10.0, close=15.0, typical_range=5.0, typical_sessions=10)
    assert AT.scale_prior(None, 10) is None


def test_adjustment_factors_are_content_addressed_and_checked_against_the_snapshot(tmp_path):
    from app.research.intraday import as_traded as AT
    conn = _scaled_db(tmp_path, "adj", 1 / 40)
    from app.daytrade import evaluate as daytrade_eval
    closes = {s: S_close for s, S_close in ((s, S.regular(store.read_session(conn, "NVDA", s, "sip"),
                                                                 daytrade_eval.clock_for(s))[-1]["close"]) for s in SESSIONS)}
    fetch = lambda t, a, b, adj: {s: (c * 40 if adj == "raw" else c) for s, c in closes.items()}
    m1, m2 = AT.freeze(["NVDA"], SESSIONS[0], SESSIONS[-1], fetch=fetch), AT.freeze(["NVDA"], SESSIONS[0], SESSIONS[-1], fetch=fetch)
    assert m1["adjustments_id"] == m2["adjustments_id"] and m1["requests"] == 2
    loaded = AT.load(m1["adjustments_id"])["NVDA"]
    assert all(abs(f - 40) < 1e-9 for f, _ in loaded.values())
    assert AT.epoch_check(conn, "NVDA", {s: v[1] for s, v in loaded.items()})["ok"]
    assert not AT.epoch_check(conn, "NVDA", {s: v[1] * 1.02 for s, v in loaded.items()})["ok"]  # a different epoch
