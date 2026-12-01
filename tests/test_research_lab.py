"""Research lab: point-in-time features, leakage-free walk-forward, reproducibility, holdout lock, ledger trials."""
from __future__ import annotations

import math
from pathlib import Path

import numpy as np
import pandas as pd
import pytest
import yaml

from app.research import lab as L
from app.research import lab_features as LF

DATES = [d.date().isoformat() for d in pd.bdate_range("2024-01-02", periods=420)]
TICKERS = [f"T{i:02d}" for i in range(60)]


def _closes(seed: int = 0, *, shock_after: str | None = None) -> pd.DataFrame:
    rng = np.random.default_rng(seed)
    vol = 0.01 + 0.02 * rng.random(len(TICKERS))
    r = rng.normal(0, 1, (len(DATES), len(TICKERS))) * vol
    c = pd.DataFrame(100 * np.exp(np.cumsum(r, axis=0)), index=DATES, columns=TICKERS)
    if shock_after:
        late = c.index > shock_after
        c.loc[late] = c.loc[late] * np.exp(rng.normal(0, 0.2, (late.sum(), len(TICKERS))).cumsum(axis=0))
    return c


def _frame(c: pd.DataFrame) -> pd.DataFrame:
    r1 = c.pct_change()
    cols = {"close": c, "r1": r1, "r5": c / c.shift(5) - 1, "vol21": r1.rolling(21, min_periods=15).std(),
            "sigma_v2": r1.rolling(63, min_periods=40).std()}
    for h in (5, 21):
        cols[f"y{h}"] = c.shift(-h) / c - 1
    long = pd.concat({k: v.stack(future_stack=True) for k, v in cols.items()}, axis=1)
    long.index.names = ["d", "ticker"]
    long = long.reset_index()
    for h in (5, 21):
        long[f"y{h}_dm"] = long[f"y{h}"] - long.groupby("d")[f"y{h}"].transform("mean")
        long[f"z{h}"] = long[f"y{h}"] / (long.sigma_v2 * math.sqrt(h))
    return long[long.d >= DATES[70]].reset_index(drop=True)


def _data(c: pd.DataFrame, h: str = "hash-a") -> L.Data:
    return L.Data.from_frame(_frame(c), h)


def _sc(**kw) -> L.Scenario:
    base = {"id": "s", "hypothesis": "h", "family": "f", "inputs": ["rank_within_day(zscore(r5, 20))", "vol21"],
            "target": "rank_5s", "method": "ridge", "baseline": "zero", "horizon": 5}
    return L.Scenario.from_dict({**base, **kw})


# ── features ─────────────────────────────────────────────────────────────────────────────────────────

def test_feature_functions_look_backwards_only() -> None:
    p = _frame(_closes())
    ev = LF.Evaluator(p)
    cut = DATES[250]
    p2 = _frame(_closes(shock_after=cut))
    ev2 = LF.Evaluator(p2)
    for expr in ("lag(r1, 3)", "change(close, 5)", "zscore(r1, 20)", "rank_within_day(zscore(r5, 60))",
                 "vol21 - lag(vol21, 1)", "days_to('opex')", "sqrt(coalesce(vol21, 0.01) * log(abs(r1) + 1))"):
        a, b = ev(expr)[p.d <= cut], ev2(expr)[p2.d <= cut]
        pd.testing.assert_series_equal(a.reset_index(drop=True), b.reset_index(drop=True), check_names=False)


def test_feature_values_and_safety() -> None:
    p = pd.DataFrame({"d": ["2026-01-05", "2026-01-05", "2026-01-06", "2026-01-06"], "ticker": ["A", "B", "A", "B"],
                      "x": [1.0, 2.0, 4.0, 3.0]})
    ev = LF.Evaluator(p)
    assert ev("lag(x, 1)").tolist()[2:] == [1.0, 2.0] and np.isnan(ev("lag(x, 1)")[0])
    assert ev("change(x, 1)").tolist()[2:] == [3.0, 1.0]
    assert ev("rank_within_day(x)").tolist() == [-0.25, 0.25, 0.25, -0.25]
    assert ev("days_to('opex')").tolist() == [9.0, 9.0, 8.0, 8.0]      # weekdays to the third Friday, 2026-01-16
    with pytest.raises(LF.ExpressionError):
        ev("lag(x, -1)")                                                     # would look ahead
    with pytest.raises(LF.ExpressionError):
        LF.normalize("__import__('os').system('x')")
    with pytest.raises(LF.ExpressionError, match="industry"):
        ev("sector_relative(x)")
    assert LF.columns_used("rank_within_day(zscore(r5, 60)) - vol21") == {"r5", "vol21"}
    q = pd.DataFrame({"d": ["2026-01-05"] * 3, "ticker": ["A", "B", "C"], "x": [4.0, -1.0, np.nan]})
    ev = LF.Evaluator(q)
    assert ev("sqrt(x)").tolist()[0] == 2.0 and np.isnan(ev("sqrt(x)")[1])          # no complex / negative roots
    assert np.isnan(ev("log(x)")[1]) and ev("abs(x)").tolist()[:2] == [4.0, 1.0]
    assert ev("coalesce(x, 7)").tolist() == [4.0, -1.0, 7.0]


def test_expression_cache_is_keyed_by_dataset_and_expression(tmp_path: Path) -> None:
    p = _frame(_closes())
    a = LF.Evaluator(p, dataset_hash="h1", cache_dir=tmp_path)("zscore(r1, 20)")
    assert len(list(tmp_path.glob("*.parquet"))) == 1
    b = LF.Evaluator(p, dataset_hash="h1", cache_dir=tmp_path)("zscore( r1 ,20 )")   # same normalized expression
    pd.testing.assert_series_equal(a, b)
    LF.Evaluator(p, dataset_hash="h2", cache_dir=tmp_path)("zscore(r1, 20)")
    assert len(list(tmp_path.glob("*.parquet"))) == 2


# ── walk-forward ─────────────────────────────────────────────────────────────────────────────────────

def test_folds_are_fixed_purged_and_stop_before_the_holdout() -> None:
    d = _data(_closes())
    for h in (5, 21):
        fl = L.folds(d.dates, d.holdout_start, h)
        assert [f[1][0] for f in fl] == [f[1][0] for f in L.folds(d.dates, d.holdout_start, 1)]   # same boundaries
        for train, test in fl:
            pos = {x: i for i, x in enumerate(d.dates)}
            assert pos[test[0]] - pos[train[-1]] == h + 1          # purge: labels end before the block
            assert test[-1] < d.holdout_start
    assert pd.Timestamp(d.holdout_start) > pd.Timestamp(d.dates[-1]) - pd.DateOffset(months=6)


@pytest.mark.parametrize("target,method,baseline,inputs", [
    ("rank_5s", "ridge", "zero", ["rank_within_day(zscore(r5, 20))", "vol21"]),
    ("range_5s", "ridge", "price_range_v2", ["vol21", "zscore(r1, 20)"]),
    ("range_21s", "scale", "price_range_v2", ["vol21"]),
    ("range_5s", "knn", "price_range_v2", ["abs(r1 / sigma_v2)", "vol21 / sigma_v2"]),
    ("bigmove_5s", "ridge", "base_rate", ["vol21 / sigma_v2"]),
])
def test_changing_inputs_after_a_cut_leaves_earlier_predictions_unchanged(target, method, baseline, inputs) -> None:
    sc = _sc(target=target, method=method, baseline=baseline, inputs=inputs, horizon=L.TARGETS[target]["h"])
    cut = DATES[300]
    a, _ = L.run_oof(sc, _data(_closes()), stage="full")
    b, _ = L.run_oof(sc, _data(_closes(shock_after=cut)), stage="full")
    cols = ["lo", "hi"] if L.TARGETS[target]["kind"] == "range" else ["pred"]
    a, b = a[a.d <= cut].reset_index(drop=True), b[b.d <= cut].reset_index(drop=True)
    assert len(a) > 1000
    pd.testing.assert_frame_equal(a[["d", "ticker", *cols]], b[["d", "ticker", *cols]])


def test_same_hashes_give_identical_results(tmp_path: Path) -> None:
    sc = _sc(target="range_5s", method="ridge", baseline="price_range_v2", inputs=["vol21"], horizon=5)
    d1, d2 = _data(_closes()), _data(_closes())
    conn = L._ledger(tmp_path / "lab.db")
    r1 = L.run_scenario(sc, d1, conn=conn, oof_dir=tmp_path)
    r2 = L.run_scenario(sc, d2, conn=conn, oof_dir=tmp_path)
    assert r1["metrics"] == r2["metrics"] and r1["vs_baseline"] == r2["vs_baseline"]
    pd.testing.assert_frame_equal(pd.read_parquet(tmp_path / f"{r1['run_id']}.parquet"),
                                  pd.read_parquet(tmp_path / f"{r2['run_id']}.parquet"))
    assert L.already_run(conn, sc, d1.dataset_hash, "full")
    assert not L.already_run(conn, _sc(target="range_5s", method="ridge", baseline="price_range_v2",
                                       inputs=["vol21", "r5"], horizon=5), d1.dataset_hash, "full")


def test_holdout_is_refused_unless_requested_and_every_access_is_a_trial(tmp_path: Path) -> None:
    sc = _sc()
    d = _data(_closes())
    conn = L._ledger(tmp_path / "lab.db")
    with pytest.raises(L.HoldoutLocked):
        L.run_scenario(sc, d, stage="holdout", conn=conn, oof_dir=tmp_path)
    with pytest.raises(L.HoldoutLocked):
        L.run_scenario(sc, d, stage="holdout", allow_holdout=True, oof_dir=tmp_path)      # unrecorded: refused
    full = L.run_oof(sc, d, stage="full")[0]
    assert full.d.max() < d.holdout_start
    rec = L.run_scenario(sc, d, stage="holdout", conn=conn, oof_dir=tmp_path, allow_holdout=True)
    assert pd.read_parquet(tmp_path / f"{rec['run_id']}.parquet").d.min() >= d.holdout_start
    assert conn.execute("SELECT trials, holdout_trials FROM family_trials WHERE family = 'f'").fetchone() == (1, 1)


def test_ledger_counts_trials_per_family_and_board_shows_them(tmp_path: Path) -> None:
    d = _data(_closes())
    conn = L._ledger(tmp_path / "lab.db")
    for i, fam in enumerate(["vol", "vol", "attention"]):
        L.run_scenario(_sc(id=f"s{i}", family=fam, inputs=[f"zscore(r1, {10 + i})"]), d, stage="screen",
                       conn=conn, oof_dir=tmp_path)
    L.run_scenario(_sc(id="s0", family="vol", inputs=["zscore(r1, 10)"]), d, stage="noise", conn=conn,
                   oof_dir=tmp_path, shuffle_labels=True)
    assert dict(conn.execute("SELECT family, trials FROM family_trials")) == {"vol": 3, "attention": 1}
    b = L.board(conn, "rank_5s")
    assert set(b.scenario) == {"s0", "s1", "s2"} and b.set_index(["scenario", "stage"]).loc[("s0", "screen"), "family_trials"] == 3


def test_noise_run_shows_no_skill_and_combine_averages_stored_predictions(tmp_path: Path) -> None:
    d = _data(_closes())
    conn = L._ledger(tmp_path / "lab.db")
    noise = L.run_scenario(_sc(id="n"), d, stage="noise", conn=conn, oof_dir=tmp_path, shuffle_labels=True)
    assert abs(noise["metrics"]["rank_ic"]) < 0.05
    for sid, inp in (("a", "vol21"), ("b", "zscore(r1, 20)")):
        L.run_scenario(_sc(id=sid, target="range_5s", method="ridge", baseline="price_range_v2", inputs=[inp],
                           horizon=5), d, conn=conn, oof_dir=tmp_path)
    out = L.combine(conn, "range_5s", ["a", "b"], oof_dir=tmp_path)
    fa = pd.read_parquet(conn.execute("SELECT oof_path FROM runs WHERE scenario_id='a'").fetchone()[0])
    fb = pd.read_parquet(conn.execute("SELECT oof_path FROM runs WHERE scenario_id='b'").fetchone()[0])
    fc = pd.read_parquet(tmp_path / f"{out['run_id']}.parquet")
    assert np.allclose(fc.lo.to_numpy(), (fa.lo.to_numpy() + fb.lo.to_numpy()) / 2)
    assert conn.execute("SELECT stage, family FROM runs WHERE run_id = ?", (out["run_id"],)).fetchone() == ("combine", "combine")


def test_scenarios_are_validated_and_scaffolded(tmp_path: Path) -> None:
    p = L.new_scenario("idea", target="range_21s", family="vol", root=tmp_path)
    sc = L.load_scenario("idea", root=tmp_path)
    assert (sc.target, sc.horizon, sc.baseline) == ("range_21s", 21, "price_range_v2")
    raw = yaml.safe_load(p.read_text())
    with pytest.raises(L.LabError, match="horizon"):
        L.Scenario.from_dict({**raw, "horizon": 5})
    with pytest.raises(L.LabError, match="missing"):
        L.Scenario.from_dict({k: v for k, v in raw.items() if k != "hypothesis"})
    assert _sc().hash() != _sc(inputs=["vol21"]).hash() and _sc().hash() == _sc().hash()


def test_sector_relative_uses_the_industry_column_on_the_same_date() -> None:
    p = pd.DataFrame({"d": ["2026-01-05"] * 4 + ["2026-01-06"] * 2, "ticker": ["A", "B", "C", "D", "A", "B"],
                      "industry": ["x", "x", "y", None, "x", "x"], "v": [1.0, 3.0, 5.0, 7.0, 10.0, 30.0]})
    out = LF.Evaluator(p)("sector_relative(v)").tolist()
    assert out == [-1.0, 1.0, 0.0, 0.0, -10.0, 10.0]    # unknown industry is its own group


def test_a_dataset_can_set_its_own_holdout_length() -> None:
    dates = [d.date().isoformat() for d in pd.bdate_range("2019-01-01", "2026-11-30")]
    panel = pd.DataFrame({"d": dates, "ticker": "A", "x": 1.0})
    six = L.Data.from_frame(panel, "h1")
    three_years = L.Data.from_frame(panel, "h2", holdout_months=36)
    assert six.holdout_start > "2026-05-29" and "2023-11-30" < three_years.holdout_start <= "2023-12-04"
    test_dates = [d for _, t in L.folds(three_years.dates, three_years.holdout_start, 5) for d in t]
    assert max(test_dates) < three_years.holdout_start                  # no fold reaches the 3-year vault
