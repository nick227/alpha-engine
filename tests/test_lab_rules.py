"""Lab rules: rolling holdout (one confirmatory test per locked period) and the stock / macro lanes."""
from __future__ import annotations

import math
import sqlite3
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from app.research import lab as L
from app.research import lab_rules as R

DATES = [d.date().isoformat() for d in pd.bdate_range("2025-09-01", "2027-02-26")]
TICKERS = [f"T{i:02d}" for i in range(40)]


def _frame() -> pd.DataFrame:
    rng = np.random.default_rng(3)
    vol = 0.01 + 0.02 * rng.random(len(TICKERS))
    c = pd.DataFrame(100 * np.exp(np.cumsum(rng.normal(0, 1, (len(DATES), len(TICKERS))) * vol, axis=0)),
                     index=DATES, columns=TICKERS)
    r1 = c.pct_change()
    cols = {"close": c, "r1": r1, "sigma_v2": r1.rolling(63, min_periods=40).std(),
            "mac_VIXCLS": pd.DataFrame(20.0, index=DATES, columns=TICKERS)}
    for h in (5, 21):
        cols[f"y{h}"] = c.shift(-h) / c - 1
    long = pd.concat({k: v.stack(future_stack=True) for k, v in cols.items()}, axis=1)
    long.index.names = ["d", "ticker"]
    long = long.reset_index()
    for h in (5, 21):
        long[f"z{h}"] = long[f"y{h}"] / (long.sigma_v2 * math.sqrt(h))
    return long[long.d >= DATES[70]].reset_index(drop=True)


def _sc(**kw) -> L.Scenario:
    base = {"id": "s", "hypothesis": "h", "family": "f", "inputs": ["abs(r1 / sigma_v2)"], "target": "range_5s",
            "method": "ridge", "baseline": "price_range_v2", "horizon": 5}
    return L.Scenario.from_dict({**base, **kw})


def _ledger(tmp: Path) -> sqlite3.Connection:
    return L._ledger(tmp / "lab.db")


def test_locked_periods_are_the_initial_block_then_calendar_months() -> None:
    ps = R.periods(DATES)
    assert ps[0] == R.INITIAL
    assert [p[0] for p in ps[1:]] == ["2026-12", "2027-01", "2027-02"]
    assert ps[1][1:] == ("2026-12-01", "2026-12-31")
    assert R.boundary(DATES, set()) == "2026-05-28"                      # walk-forward stops at the first lock
    assert R.boundary(DATES, {R.INITIAL[0]}) == "2026-12-01"             # spent periods join the screening pool
    assert R.boundary(DATES, {R.INITIAL[0], "2026-12", "2027-01", "2027-02"}) == R.NEVER


def test_each_locked_period_allows_exactly_one_confirmatory_test(tmp_path: Path) -> None:
    conn = _ledger(tmp_path)
    spent = {R.INITIAL[0]}
    data = L.Data.from_frame(_frame(), "h", rolling=True, spent=spent)
    assert data.holdout_start == "2026-12-01"
    assert max(d for _, t in L.folds(data.dates, data.holdout_start, 5) for d in t) < "2026-12-01"
    with pytest.raises(L.HoldoutLocked, match="name one locked period"):
        L.run_scenario(_sc(), data, stage="holdout", conn=conn, allow_holdout=True)
    with pytest.raises(L.HoldoutLocked, match="earliest unspent"):
        L.run_scenario(_sc(), data, stage="holdout", conn=conn, allow_holdout=True, period="2027-01")
    partial = L.Data.from_frame(_frame()[lambda x: x.d <= "2026-12-31"], "h", rolling=True, spent=spent)
    with pytest.raises(L.HoldoutLocked, match="not complete"):           # no session after the month yet
        L.run_scenario(_sc(), partial, stage="holdout", conn=conn, allow_holdout=True, period="2026-12")
    rec = L.run_scenario(_sc(), data, stage="holdout", conn=conn, allow_holdout=True, period="2026-12")
    assert rec["period"] == "2026-12" and rec["metrics"]["dates"] > 15
    assert R.spent(conn) == {"2026-12"}
    again = L.Data.from_frame(_frame(), "h", rolling=True, spent=spent | R.spent(conn))
    with pytest.raises(L.HoldoutLocked, match="already used"):
        L.run_scenario(_sc(id="other"), again, stage="holdout", conn=conn, allow_holdout=True, period="2026-12")
    assert again.holdout_start == "2027-01-01"                           # the spent month joined screening


def test_lanes_keep_cross_asset_inputs_off_the_stock_panel() -> None:
    stock = L.Data.from_frame(_frame(), "h", lane="stock")
    macro = L.Data.from_frame(_frame(), "h", lane="macro")
    with pytest.raises(L.LabError, match="macro lane"):
        L.run_scenario(_sc(inputs=["log(mac_VIXCLS)"]), stock, stage="screen")
    with pytest.raises(L.LabError, match="macro-lane scenario"):
        L.run_scenario(_sc(lane="macro", inputs=["log(mac_VIXCLS)"]), stock, stage="screen")
    with pytest.raises(L.LabError, match="stock-lane scenario"):
        L.run_scenario(_sc(), macro, stage="screen")
    assert L.run_scenario(_sc(lane="macro", inputs=["log(mac_VIXCLS)"]), macro, stage="screen")["metrics"]["rows"] > 0
    assert L.run_scenario(_sc(lane="any"), stock, stage="screen")["metrics"]["rows"] > 0
    with pytest.raises(L.LabError, match="lane must be"):
        _sc(lane="crypto")
    assert _sc(lane="macro").hash() == _sc().hash()                       # the lane is not part of the hash
