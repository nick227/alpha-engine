"""Phase 1 dataset: as-of alignment, no leakage from the future, reproducible builds, one registry entry per definition."""
from __future__ import annotations

import sqlite3
from pathlib import Path

import numpy as np
import pandas as pd
import pytest
import yaml

from app.research import observations as O
from app.research import pit_features as F

CS = [f"S{i:02d}" for i in range(45)]
XA = ["SPY", "QQQ", "TLT", "HYG"]
SESSIONS = [d.date().isoformat() for d in pd.bdate_range("2024-01-02", periods=230)]


# ── synthetic stores ───────────────────────────────────────────────────────────────────────────────────

def _pit(path: Path, *, shock_after: str | None = None, seed: int = 0) -> Path:
    rng = np.random.default_rng(seed)
    conn = sqlite3.connect(path)
    conn.execute("CREATE TABLE pit_bars (d TEXT, ticker TEXT, o REAL, h REAL, l REAL, c REAL, v REAL, vw REAL, n INTEGER)")
    conn.execute("CREATE TABLE pit_tickers (ticker TEXT, type TEXT, active INTEGER, delisted_utc TEXT, name TEXT, "
                 "primary_exchange TEXT, cik TEXT)")
    rows = []
    for t in CS + XA:
        c = 20 + 5 * rng.random()
        for d in SESSIONS:
            c *= 1 + rng.normal(0, 0.02)
            px, vol = c, 1e6 * (1 + rng.random())
            if shock_after and d > shock_after:     # rewrite everything after the cut
                px, vol = c * 3.0, vol * 7
            rows.append((d, t, px, px * 1.01, px * 0.99, px, vol, px, 100))
    conn.executemany("INSERT INTO pit_bars VALUES (?,?,?,?,?,?,?,?,?)", rows)
    conn.executemany("INSERT INTO pit_tickers VALUES (?, 'CS', ?, NULL, '', '', '')",
                     [(t, int(i % 9 != 0)) for i, t in enumerate(CS)])
    conn.commit()
    conn.close()
    return path


def _obs(path: Path, *, future_marker_after: str | None = None) -> Path:
    conn = O.connect(path)
    rows = []
    for k, d in enumerate(SESSIONS):            # a daily series, first published the same day, never revised
        rows.append(("VIXCLS", "", d, d, 15.0 + k * 0.01, d, "{}"))
    # a monthly series: period 2024-03-01 first released 2024-04-05 (2.0), revised 2024-05-03 (2.5)
    rows += [("FEDFUNDS", "", "2024-02-01", "2024-03-04", 1.0, "2024-03-04", "{}"),
             ("FEDFUNDS", "", "2024-03-01", "2024-04-05", 2.0, "2024-04-05", "{}"),
             ("FEDFUNDS", "", "2024-03-01", "2024-05-03", 2.5, "2024-05-03", "{}")]
    if future_marker_after:
        nxt = pd.Timestamp(future_marker_after) + pd.Timedelta(days=1)
        later = [d for d in SESSIONS if d > future_marker_after]
        # revisions of OLD periods published after the cut, and new periods: none may reach earlier sessions
        rows += [("VIXCLS", "", d, later[0], 9e9, later[0] + "x", "{}") for d in SESSIONS[:50]]
        rows += [("FEDFUNDS", "", "2024-02-01", nxt.date().isoformat(), 9e9, "late", "{}")]
    O.upsert(conn, rows)
    conn.commit()
    conn.close()
    return path


def _snapshot(path: Path, *, marker_after: str | None = None) -> Path:
    conn = sqlite3.connect(path)
    conn.execute("CREATE TABLE feature_snapshot (id INTEGER PRIMARY KEY AUTOINCREMENT, symbol TEXT, as_of_date TEXT, "
                 "close REAL, return_63d REAL, volatility_20d REAL, price_percentile_252d REAL, dollar_volume REAL, "
                 "volume_zscore_20d REAL)")
    for k, d in enumerate(SESSIONS[100:]):
        for t in CS[:30]:
            v = 9e9 if marker_after and d > marker_after else float(k)
            conn.execute("INSERT INTO feature_snapshot (symbol, as_of_date, close, return_63d, volatility_20d, "
                         "price_percentile_252d, dollar_volume, volume_zscore_20d) VALUES (?, ?, 1, ?, ?, ?, ?, ?)",
                         (t, d, v, v, v, v, v))
    conn.commit()
    conn.close()
    return path


def _build(tmp: Path, name: str, **kw) -> tuple[pd.DataFrame, dict]:
    tmp.mkdir(parents=True, exist_ok=True)
    cut = kw.pop("cut", None)
    m = F.build_dataset(top=30, warehouse=_pit(tmp / "pit.db", shock_after=cut),
                        observations=_obs(tmp / "obs.db", future_marker_after=cut),
                        snapshot=_snapshot(tmp / "snap.db", marker_after=cut), out_dir=tmp / "ds", name=name)
    return F.load_dataset(name, tmp / "ds")[0], m


# ── as-of alignment ──────────────────────────────────────────────────────────────────────────────────

def test_vintages_are_used_from_the_next_session_in_their_latest_revision() -> None:
    rows = pd.DataFrame({"applies_at": ["2024-03-01", "2024-03-01", "2024-04-01"],
                         "available_at": ["2024-04-05", "2024-05-03", "2024-05-03"], "value": [2.0, 2.5, 3.0]})
    s = O.asof(rows, ["2024-04-05", "2024-04-08", "2024-05-03", "2024-05-06"])
    assert np.isnan(s.iloc[0])                       # published that day: not yet usable at its close
    assert s.iloc[1] == 2.0                          # first release
    assert s.iloc[2] == 2.0                          # revision and next period published on 05-03: not yet
    assert s.iloc[3] == 3.0                          # the latest period wins over the revised older one
    assert O.asof(rows, ["2024-04-05"], strict=False).iloc[0] == 2.0


def test_monthly_series_are_not_available_at_their_observation_date(tmp_path: Path) -> None:
    df, _ = _build(tmp_path, "t")
    by = df.drop_duplicates("d").set_index("d")["mac_FEDFUNDS"]
    assert by["2024-04-05"] == 1.0                   # March value released 04-05: usable only on 04-08
    assert by["2024-04-08"] == 2.0 and by["2024-05-06"] == 2.5
    assert by.loc[:"2024-03-04"].isna().all()        # February value not yet released


def test_production_features_join_on_their_own_session_only(tmp_path: Path) -> None:
    df, m = _build(tmp_path, "t")
    rows = df[df.fs_in_universe]
    k = rows.d.map({d: i - 100 for i, d in enumerate(SESSIONS)})
    assert (rows.fs_return_63d == k).all()           # the value written for session d appears on d, not d+1
    assert not df[df.d < SESSIONS[100]].fs_in_universe.any()
    assert "fs_return_63d" in m["features"] and "fs_return_63d" in m["production_snapshot_columns"]


# ── leakage ──────────────────────────────────────────────────────────────────────────────────────────

def test_nothing_after_the_cut_changes_any_feature_on_or_before_it(tmp_path: Path) -> None:
    cut = SESSIONS[170]
    base, m = _build(tmp_path / "a", "t")
    shocked, _ = _build(tmp_path / "b", "t", cut=cut)
    a = base[base.d <= cut].set_index(F.KEYS).sort_index()
    b = shocked[shocked.d <= cut].set_index(F.KEYS).sort_index()
    assert a.index.equals(b.index)                   # same point-in-time universe
    assert {"mkt_rv21", "mkt_rv63", "mkt_rv252"} <= set(m["features"])        # index realized vol: covered too
    pd.testing.assert_frame_equal(a[m["features"]], b[m["features"]])
    # labels look forward by design; they are unchanged only where the whole window ends by the cut
    pos = {d: i for i, d in enumerate(SESSIONS)}
    for lab, h in (("y5", 5), ("y21", 21), ("z5", 5), ("z21", 21), ("y21_dm", 21)):
        early = a.index.get_level_values("d").map(pos) + h <= pos[cut]
        pd.testing.assert_series_equal(a.loc[early, lab], b.loc[early, lab])
    assert (a[~(a.index.get_level_values("d").map(pos) + 5 <= pos[cut])]["y5"]
            != b[~(b.index.get_level_values("d").map(pos) + 5 <= pos[cut])]["y5"]).any()


# ── reproducibility ──────────────────────────────────────────────────────────────────────────────────

def test_rebuild_is_identical_and_tampering_is_detected(tmp_path: Path) -> None:
    _, m1 = _build(tmp_path / "a", "t")
    _, m2 = _build(tmp_path / "b", "t")               # same inputs rebuilt from scratch elsewhere
    drop = ("created_at", "code", "inputs")
    assert {k: v for k, v in m1.items() if k not in drop} == {k: v for k, v in m2.items() if k not in drop}
    assert [i["sha256"] for i in m1["inputs"]] == [i["sha256"] for i in m2["inputs"]]
    assert {i["role"] for i in m1["inputs"]} == {"bars", "observations", "production_snapshot"}
    assert sum(m1["rows_by_year"].values()) == m1["rows"]
    part = next((tmp_path / "a" / "ds" / "t").glob("year=*/part-0.parquet"))
    g = pd.read_parquet(part)
    g.loc[0, "r5"] = 123.0
    g.to_parquet(part, index=False)
    with pytest.raises(ValueError, match="content hash"):
        F.load_dataset("t", tmp_path / "a" / "ds")


# ── registry ─────────────────────────────────────────────────────────────────────────────────────────

def _set_members() -> dict[str, set[str]]:
    from app.discovery.autonomous import FEATURE_KEYS
    from app.engine.daily_predictions import _CONTEXT_KEYS

    import re

    # factors.yaml defines factors both as mappings and as inline {name: ...} expansion entries
    ml = set(re.findall(r"name:\s*([A-Za-z0-9_]+)", (O.ROOT / "config" / "factors.yaml").read_text()))
    return {"pit": set(F.FEATURES), "discovery": set(FEATURE_KEYS), "price_context": set(_CONTEXT_KEYS),
            "ml_factors": ml, "price_range": {"sigma_v2"}}


def test_registry_lists_each_series_once_and_every_definition_exists() -> None:
    reg = O.registry()
    ids = [e["id"] for grp in ("fred", "cross_asset") for e in reg["series"][grp]["entries"]]
    assert len(ids) == len(set(ids)) and set(O.fred_ids(reg)) >= {"FEDFUNDS", "M2SL", "ICSA", "VIXCLS"}
    members = _set_members()
    names = [m["name"] for q in reg["quantities"].values() for m in q]
    assert len(names) == len(set(names))            # one entry per distinct definition
    for n in names:
        fam, feat = n.split(".", 1)
        assert feat in members[fam], n
    for q, defs in reg["quantities"].items():         # a quantity group exists only where definitions differ
        assert len({d["definition"] for d in defs}) == len(defs), q


def test_ohlc_volatility_estimators_match_closed_forms(tmp_path: Path) -> None:
    import math as m

    conn = sqlite3.connect(tmp_path / "p.db")
    conn.execute("CREATE TABLE pit_bars (d TEXT, ticker TEXT, o REAL, h REAL, l REAL, c REAL, v REAL, vw REAL, n INTEGER)")
    sessions = SESSIONS[:200]
    rows = []
    for i, d in enumerate(sessions):               # flat open/close, high/low +-1%: no close-to-close movement
        rows.append((d, "A", 100.0, 101.0, 99.0, 100.0, 1, 1, 1))
        rows.append((d, "B", 100.0, 100.0, 100.0, 100.0 * (1.01 if i % 2 else 1.0), 1, 1, 1))  # gaps only
    conn.executemany("INSERT INTO pit_bars VALUES (?,?,?,?,?,?,?,?,?)", rows)
    v = F.ohlc_vols(conn, ["A", "B"], sessions)
    last = sessions[-1]
    pk = m.sqrt(m.log(101 / 99) ** 2 / (4 * m.log(2)))
    assert v["vol_pk"].loc[last, "A"] == pytest.approx(pk) and v["vol_cc"].loc[last, "A"] == pytest.approx(0.0)
    assert v["vol_gk"].loc[last, "A"] == pytest.approx(m.sqrt(0.5 * m.log(101 / 99) ** 2))
    # B only moves between sessions: range estimators see nothing, close-to-close and Yang-Zhang see the gaps
    assert v["vol_pk"].loc[last, "B"] == pytest.approx(0.0) and v["vol_cc"].loc[last, "B"] > 0.005
    assert v["vol_yz"].loc[last, "B"] > 0.005
    assert v["vol_cc"].loc[sessions[30], "A"] != v["vol_cc"].loc[sessions[30], "A"]   # NaN before 40 observations


def test_per_stock_and_per_industry_series_join_on_their_own_keys_without_look_ahead(tmp_path: Path) -> None:
    reg = O.registry()
    reg["series"]["entity_series"] = [
        {"id": "views", "column": "views", "entity": "ticker", "strict": False},
        {"id": "ind_heat", "column": "ind_heat", "entity": "industry", "strict": True},
        {"id": "ape", "column": "ape", "entity": "ticker", "strict": True, "join": False}]
    reg_path = tmp_path / "reg.yaml"
    reg_path.write_text(yaml.safe_dump(reg))
    obs = _obs(tmp_path / "obs.db")
    conn = sqlite3.connect(obs)
    conn.execute("CREATE TABLE ticker_attributes (ticker TEXT PRIMARY KEY, sic_code TEXT, sic_description TEXT, "
                 "industry TEXT, as_of TEXT, fetched_at TEXT, status TEXT NOT NULL)")
    conn.executemany("INSERT INTO ticker_attributes VALUES (?, '', '', ?, '', '', 'ok')",
                     [(t, "tech" if i % 2 else "banks") for i, t in enumerate(CS)])
    cut = SESSIONS[150]
    rows = []
    for k, d in enumerate(SESSIONS):
        nxt = SESSIONS[k + 1] if k + 1 < len(SESSIONS) else d
        rows.append(("views", CS[1], d, nxt, float(k), "v", "{}"))           # day d, published at the next session
        rows.append(("ind_heat", "tech", d, d, 1000.0 + k, "v", "{}"))
        rows.append(("ape", CS[1], d, d, 1.0, "v", "{}"))
        if d > cut:                                                            # late revisions of early values
            rows.append(("views", CS[1], SESSIONS[10], d, 9e9, f"late{k}", "{}"))
    O.upsert(conn, rows)
    conn.commit()
    conn.close()
    m = F.build_dataset(top=30, warehouse=_pit(tmp_path / "pit.db"), observations=obs, out_dir=tmp_path / "ds",
                        name="t", registry_path=reg_path)
    df, _ = F.load_dataset("t", tmp_path / "ds")
    assert {"industry", "views", "ind_heat"} <= set(m["entity_columns"])
    assert "ape" not in m["entity_columns"]                                  # join: false = collected, not joined
    pos = {d: i for i, d in enumerate(SESSIONS)}
    s1 = df[df.ticker == CS[1]].set_index("d")
    early = [d for d in s1.index if d <= cut]
    assert all(s1.loc[d, "views"] == pos[d] - 1 for d in early)               # yesterday's count, never today's
    assert s1.loc[early, "views"].max() < 9e9                                 # late revisions stay in the future
    tech = df[df.industry == "tech"]
    assert (tech.ind_heat == tech.d.map(pos) + 1000 - 1).all()                # strict: published d, used from d+1
    assert df[df.industry == "banks"].ind_heat.isna().all()
    assert set(df.industry.dropna()) == {"tech", "banks"} and "views" in m["features"]
