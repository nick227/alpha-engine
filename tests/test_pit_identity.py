"""Ticker reuse splits two companies; beta and residual volatility use only trailing data; free-plan pace default."""
from __future__ import annotations

import sqlite3
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from app.research import pit_data as P
from app.research import pit_features as F
from app.research import pit_identity as I
from tests.test_research_dataset import CS, SESSIONS, _pit

REUSED = CS[1]
OLD_END, NEW_START = SESSIONS[99], SESSIONS[130]


def _reused_pit(path: Path) -> Path:
    """S01: one company through session 99, nothing for 30 sessions, then a different company at 8x the price."""
    _pit(path)
    conn = sqlite3.connect(path)
    conn.execute("DELETE FROM pit_bars WHERE ticker = ? AND d > ? AND d < ?", (REUSED, OLD_END, NEW_START))
    conn.execute("UPDATE pit_bars SET o = o * 8, h = h * 8, l = l * 8, c = c * 8, vw = vw * 8 "
                 "WHERE ticker = ? AND d >= ?", (REUSED, NEW_START))
    conn.commit()
    conn.close()
    return path


def _fake_reference(key: str, ticker: str, day: str) -> dict:
    if ticker == REUSED:
        return {"ticker": ticker, "cik": "111" if day <= OLD_END else "222", "name": "Old Co" if day <= OLD_END else "New Co"}
    return {"ticker": ticker, "cik": "999", "name": f"{ticker} Inc"}


def test_reused_symbol_is_detected_confirmed_and_split(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    pit = _reused_pit(tmp_path / "pit.db")
    conn = sqlite3.connect(pit)
    cands = I.detect(conn)
    row = cands[cands.ticker == REUSED]
    assert len(row) == 1 and row.iloc[0].last_old == OLD_END and "gap" in row.iloc[0].reasons
    monkeypatch.setattr(I, "_reference", _fake_reference)
    I.confirm(conn, "k", pace=0, log=lambda m: None)
    assert I.splits(conn) == {REUSED: [OLD_END]}
    bars = I.read_bars(conn, ["c"], [REUSED, f"{REUSED}@{OLD_END}"])
    assert set(bars[bars.d <= OLD_END].ticker) == {f"{REUSED}@{OLD_END}"}
    assert set(bars[bars.d >= NEW_START].ticker) == {REUSED}
    conn.close()

    panel = F.build(top=len(CS), warehouse=pit, out=None)
    new = panel[(panel.ticker == REUSED)].sort_values("d")
    assert new.d.min() >= NEW_START                                  # the new company starts its own history
    old = panel[panel.ticker == f"{REUSED}@{OLD_END}"]
    assert old.empty or old.d.max() <= OLD_END
    # no feature or label of either company spans the junction
    assert not (panel[panel.ticker == f"{REUSED}@{OLD_END}"].y5.abs() > 3).any()


def test_same_company_jump_is_not_split(monkeypatch: pytest.MonkeyPatch) -> None:
    assert I.decide("jump", {"cik": "1"}, {"cik": "1"}) == "same"
    assert I.decide("jump", {"cik": "1"}, {"cik": "2"}) == "split"
    assert I.decide("gap", None, {"cik": "2"}) == "split"            # unknown earlier company: never join
    assert I.decide("jump", None, {"cik": "2"}) == "same"


def test_beta_and_residual_vol_use_only_the_trailing_window_ending_at_the_session(tmp_path: Path) -> None:
    pit = _pit(tmp_path / "pit.db")
    panel = F.build(top=len(CS), warehouse=pit, out=None).set_index(["d", "ticker"])
    conn = sqlite3.connect(pit)
    c = pd.read_sql("SELECT d, ticker, c FROM pit_bars", conn).pivot(index="d", columns="ticker", values="c")
    conn.close()
    r = c.pct_change(fill_method=None)
    t, k = CS[3], 200
    rs, sp = r[t].to_numpy(), r["SPY"].to_numpy()

    def beta_at(j: int) -> float:
        a, b = rs[j - 62:j + 1], sp[j - 62:j + 1]
        return float(np.cov(a, b, ddof=1)[0, 1] / np.var(b, ddof=1))

    beta = beta_at(k)
    resid = np.array([rs[j] - beta_at(j) * sp[j] for j in range(k - 62, k + 1)])
    row = panel.loc[(SESSIONS[k], t)]
    assert row.beta63 == pytest.approx(beta, rel=1e-9)               # 63 returns ending AT the session, no later
    assert row.idio63 == pytest.approx(float(np.std(resid, ddof=1)), rel=1e-9)

    # a change on the next session leaves them alone; a change on the session itself moves them
    for day, moves in ((SESSIONS[k + 1], False), (SESSIONS[k], True)):
        conn = sqlite3.connect(pit)
        conn.execute("UPDATE pit_bars SET c = c * 1.3 WHERE ticker = ? AND d = ?", (t, day))
        conn.commit()
        conn.close()
        p2 = F.build(top=len(CS), warehouse=pit, out=None).set_index(["d", "ticker"])
        changed = p2.loc[(SESSIONS[k], t), "beta63"] != pytest.approx(row.beta63, rel=1e-12)
        assert changed == moves, day


def test_download_pace_defaults_to_the_free_plan() -> None:
    assert P.PACE_SECONDS >= 12.0                                    # 5 requests/min
    import inspect
    assert inspect.signature(P.download_days).parameters["pace"].default == P.PACE_SECONDS


def _jump_pit(path: Path, ticker: str, at: int, factor: float) -> Path:
    _pit(path)
    conn = sqlite3.connect(path)
    conn.execute("UPDATE pit_bars SET o = o * ?, h = h * ?, l = l * ?, c = c * ?, vw = vw * ? WHERE ticker = ? AND d >= ?",
                 (factor, factor, factor, factor, factor, ticker, SESSIONS[at]))
    conn.commit()
    conn.close()
    return path


@pytest.mark.parametrize("explained", [False, True])
def test_no_universe_price_ratio_feature_spans_an_unexplained_3x_jump(tmp_path: Path, explained: bool) -> None:
    t, at = CS[4], 150
    pit = _jump_pit(tmp_path / "pit.db", t, at, 10.0)                 # a missed reverse split, or a real event
    conn = sqlite3.connect(pit)
    panel = F.build(top=len(CS), warehouse=pit, out=None)[["d", "ticker"]]
    jumps = I.universe_jumps(conn, panel)
    assert list(jumps.ticker) == [t] and jumps.iloc[0].first_new == SESSIONS[at]
    fake = (lambda *a: [{"execution_date": SESSIONS[at], "split_from": 10, "split_to": 1}]) if explained else (lambda *a: [])
    res = I.resolve_jumps(conn, "k", jumps, pace=0, splits_fn=fake, log=lambda m: None)
    assert [r["action"] for r in res] == (["adjusted"] if explained else ["mask"])
    assert I.actions(conn)[0]["action"] == res[0]["action"]
    assert I.splits(conn) == {}                                       # no break either way
    conn.close()

    after = F.build(top=len(CS), warehouse=pit, out=None)
    stock = after[after.ticker == t].set_index("d")
    assert not any(x.startswith(f"{t}@") for x in after.ticker.unique())
    assert stock.index.min() < SESSIONS[at] < stock.index.max()       # one continuous series, still in the universe
    assert len(stock) == len(panel[panel.ticker == t])                # every universe day is kept
    pos = {d: k for k, d in enumerate(SESSIONS)}
    for name, (a, b) in F.MASK_SPANS.items():
        if stock[name].isna().all():                                  # mom_12_1 needs 252 sessions; fixture has 230
            continue
        spans = stock.index.map(pos).to_series(index=stock.index).between(at + a, at + b)
        if explained:                                                 # adjusted: continuous prices, nothing masked
            assert stock.loc[spans, name].notna().any() or not spans.any(), name
        else:
            assert stock.loc[spans, name].isna().all(), name
            assert stock.loc[~spans, name].notna().sum() > 0, name
    ratio = (stock.close / stock.close.shift(1)).dropna()
    if explained:
        assert ((ratio < 3) & (ratio > 1 / 3)).all()
    else:
        assert stock.loc[SESSIONS[at - 5]:SESSIONS[at - 1], "y5"].isna().all()  # labels over the jump: masked
        assert stock.vol21.max() < 0.1                                # volatility ignores the jump
