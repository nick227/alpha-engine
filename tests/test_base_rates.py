"""Historical base rates: fixed state menu, honest episode counts, holdout excluded, point-in-time serving."""
from __future__ import annotations

import json
import re
import sqlite3
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from app.internal_read_v1 import market_research as MR
from app.research import base_rates as B
from tests.test_market_research_context_pack import S1, S3, _bars, _db, _loader


def test_buckets_follow_the_fixed_menu() -> None:
    assert [B.bucket("move1", v) for v in (-3, -2.5, -1.2, 0, 1.0, 2.49, 2.5, 9)] == \
        ["<=-2.5", "<=-2.5", "-2.5..-1", "-1..1", "1..2.5", "1..2.5", ">=2.5", ">=2.5"]
    assert [B.bucket("volst", v) for v in (5, 20, 79.9, 80, 80.1)] == ["low", "normal", "normal", "normal", "high"]
    assert [B.bucket("dhigh", v) for v in (0.5, 0.80, 0.949, 0.95, 1.0)] == ["<0.80", "0.80-0.95", "0.80-0.95",
                                                                           ">=0.95", ">=0.95"]
    assert [B.bucket("mkt", v) for v in (12, 15, 25, 30)] == ["<15", "15-25", "15-25", ">25"]
    assert B.bucket("move1", float("nan")) is None and B.bucket("mkt", None) is None


def test_episodes_are_distinct_dates_at_least_h_sessions_apart() -> None:
    idx = np.array([0, 0, 1, 2, 5, 6, 9, 10, 10, 30])
    assert B.episodes(idx, 1).tolist() == [0, 1, 2, 5, 6, 9, 10, 30]
    assert B.episodes(idx, 5).tolist() == [0, 5, 10, 30]
    assert B.episodes(idx, 21).tolist() == [0, 30]


def test_cells_under_the_minimum_show_counts_only() -> None:
    few = {"n": 900, "episodes": B.MIN_EPISODES - 1, "label": B.LABEL_FEW, "pct_up": 0.9, "median": 0.1,
           "p10": 0, "p90": 0.2, "mean": 0.1, "diff_from_normal": 0.05, "diff_ci_low": 0.01, "diff_ci_high": 0.09}
    assert MR._cell_out(few) == {"n": 900, "episodes": B.MIN_EPISODES - 1, "label": B.LABEL_FEW}
    ok = MR._cell_out({**few, "episodes": B.MIN_EPISODES, "label": B.LABEL_NONE})
    assert ok["pct_up"] == 0.9 and ok["diff_ci95"] == [0.01, 0.09]


def test_build_excludes_every_outcome_reaching_the_holdout(tmp_path: Path) -> None:
    from app.research import lab as L
    from tests.test_research_dataset import _build

    df, man = _build(tmp_path, "syn")
    store = tmp_path / "store"
    store.mkdir()
    out = B.build("syn", record_ledger=False, datasets_dir=tmp_path / "ds", store=store)
    holdout = L.Data.from_frame(df, man["content_sha256"]).holdout_start
    assert out["holdout_start"] == holdout and out["tableAsOf"] < holdout
    table = pd.read_parquet(store / out["table"])
    sessions = sorted(df.d.unique())
    cut = sessions.index(holdout)
    st, _ = B._states(df)
    st["si"] = [sessions.index(d) for d in st.d]
    for h, col in ((1, "y1"), (5, "y5"), (21, "y21")):
        ok = st[(st.si < cut) & (st.si + h < cut) & st[col].notna() & st.move1.notna()]
        got = table[(table.view == "move1") & (table.horizon == h)].n.sum()
        assert got == len(ok), h                                       # nothing whose outcome reaches the vault
    assert json.loads((store / "base_rates.json").read_text())["trials"] == len(table)


def _with_table(monkeypatch: pytest.MonkeyPatch, as_of: str = "2026-05-27", spread: float | None = None) -> None:
    rows = []
    for view, dims in B.VIEWS.items():
        for h in B.HORIZONS:
            for m in B.EDGES["move1"][1]:
                cell = f"move1={m}" if view == "move1" else None
                if view == "full":
                    for v in B.EDGES["volst"][1]:
                        for dh in B.EDGES["dhigh"][1]:
                            for k in B.EDGES["mkt"][1]:
                                rows.append({"view": view, "cell": f"move1={m}|volst={v}|dhigh={dh}|mkt={k}",
                                             "horizon": h, "n": 500, "episodes": 12, "label": B.LABEL_FEW})
                    continue
                rows.append({"view": view, "cell": cell, "horizon": h, "n": 4000, "episodes": 61 if h < 21 else 14,
                             "label": B.LABEL_NONE if h < 21 else B.LABEL_FEW, "pct_up": 0.55, "median": 0.004,
                             "p10": -0.06, "p90": 0.07, "mean": 0.003, "diff_from_normal": 0.001,
                             "diff_ci_low": -0.004, "diff_ci_high": 0.006,
                             **({"spread_ratio": spread, "spread_ci_low": spread - 0.2, "spread_ci_high": spread + 0.2,
                                 "spread_label": "wider than normal" if spread - 0.2 > 1 else "narrower than normal"
                                 if spread + 0.2 < 1 else "no reliable spread difference",
                                 "std_spread_ratio": spread, "std_spread_ci_low": spread - 0.2,
                                 "std_spread_ci_high": spread + 0.2,
                                 "std_spread_label": "more than its usual range" if spread - 0.2 > 1 else
                                 "less than its usual range" if spread + 0.2 < 1 else
                                 "no reliable difference from its usual range"} if spread else {})})
    man = {"table": "x", "tableAsOf": as_of, "dataset": "pit_v4", "built_at": "2026-12-01T09:00:00+00:00",
           "min_episodes": B.MIN_EPISODES}
    monkeypatch.setattr(B, "load", lambda: (man, pd.DataFrame(rows)))


def _stock_db() -> sqlite3.Connection:
    conn = _db()
    for r in _bars(S3, 400):
        conn.execute("INSERT INTO price_bars VALUES ('default', 'AAPL', '1d', ?, ?, ?, ?, ?, ?)",
                     (r[0] + "T00:00:00+00:00", *r[1:]))
    return conn


def test_served_base_rates_use_only_data_up_to_the_session(monkeypatch: pytest.MonkeyPatch) -> None:
    _with_table(monkeypatch)
    conn = _stock_db()
    before = MR.build_market_research(conn, ticker="AAPL", session=S1, bars_loader=_loader(S1))["baseRates"]
    assert before["status"] == "available" and before["state"]["mkt"]["bucket"] == "15-25"
    conn.execute("UPDATE price_bars SET close = close * 5 WHERE substr(timestamp, 1, 10) > ?", (S1,))
    after = MR.build_market_research(conn, ticker="AAPL", session=S1, bars_loader=_loader(S1))["baseRates"]
    assert json.dumps(after, sort_keys=True) == json.dumps(before, sort_keys=True)
    move1 = next(v for v in before["views"] if v["view"] == "move1")
    assert set(move1["horizons"]["21"]) == {"n", "episodes", "label"}              # counts only under the minimum


def test_sessions_before_the_table_are_not_served(monkeypatch: pytest.MonkeyPatch) -> None:
    _with_table(monkeypatch, as_of="2026-11-25")
    out = MR.build_market_research(_stock_db(), ticker="AAPL", session=S1, bars_loader=_loader(S1))["baseRates"]
    assert out["status"] == "unavailable" and out["reason"] == "table built after session" and "views" not in out


def test_v1_1_fields_are_unchanged_by_base_rates(monkeypatch: pytest.MonkeyPatch) -> None:
    conn = _stock_db()
    monkeypatch.setattr(B, "load", lambda: None)
    without = MR.build_market_research(conn, ticker="AAPL", session=S3, bars_loader=_loader(S3))
    _with_table(monkeypatch)
    with_br = MR.build_market_research(conn, ticker="AAPL", session=S3, bars_loader=_loader(S3))
    assert "baseRates" not in without and "baseRates" in with_br
    assert {k: v for k, v in with_br.items() if k != "baseRates"} == without


def test_the_sentence_uses_only_numbers_and_labels_in_the_response(monkeypatch: pytest.MonkeyPatch) -> None:
    _with_table(monkeypatch)
    br = MR.build_market_research(_stock_db(), ticker="AAPL", session=S3, bars_loader=_loader(S3))["baseRates"]
    s = br["summary"]
    h5 = next(v for v in br["views"] if v["view"] == "move1")["horizons"]["5"]
    assert s.startswith("Historically,") and " will " not in f" {s} "
    nums = {float(x) for x in re.findall(r"\d+\.?\d*", s)}
    assert nums <= {float(h5["episodes"]), round(h5["pct_up"] * 100), 5.0}
    assert ("no reliable difference" in s) == (h5["label"] == B.LABEL_NONE)


def test_the_shipped_table_and_manifest_are_consistent() -> None:
    B.load.cache_clear()
    loaded = B.load()
    assert loaded is not None
    man, table = loaded
    assert man["tableAsOf"] < man["holdout_start"] and man["trials"] == len(table) == man["cells"]
    assert (table[table.episodes < B.MIN_EPISODES].label == B.LABEL_FEW).all()
    assert set(table.horizon) == set(B.HORIZONS)


@pytest.mark.parametrize("spread,lead", [(1.3, "moved 1.3× more than their usual 5-session range"),
                                         (0.5, "moved 0.5× as much as their usual 5-session range"), (1.1, None)])
def test_the_sentence_leads_with_the_standardized_spread_only_when_its_ci_excludes_one(monkeypatch, spread, lead) -> None:
    _with_table(monkeypatch, spread=spread)
    br = MR.build_market_research(_stock_db(), ticker="AAPL", session=S3, bars_loader=_loader(S3))["baseRates"]
    s = br["summary"]
    h5 = next(v for v in br["views"] if v["view"] == "move1")["horizons"]["5"]
    assert h5["std_spread_ratio"] == spread and len(h5["std_spread_ci95"]) == 2
    if lead:
        assert lead in s and "the average outcome was not different from normal" in s
        nums = {float(x) for x in re.findall(r"\d+\.?\d*", s)}
        assert nums <= {float(h5["episodes"]), round(spread, 1), 5.0}
    else:
        assert "rose" in s or "rise" in s
