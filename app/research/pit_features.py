"""Point-in-time universe, stock-specific features and forward labels from survivorship-free bars.

Universe on date d: common stocks (Polygon type CS, active or later delisted) with close >= $5, at least
60 sessions of history and the top N by median 20-session dollar volume — all measured with data <= d.
Features at d use data <= d only; labels are close(d+h)/close(d) - 1 (raw) and the same demeaned
across the date's universe. Windows containing a one-day move beyond +/-50% are excluded from labels
(corporate-action or data discontinuities).

    python -m app.research.pit_features build [--top 1000]
"""
from __future__ import annotations

import argparse
import json
import sqlite3
from pathlib import Path

import numpy as np
import pandas as pd

from app.research.pit_data import WAREHOUSE

OUT = WAREHOUSE.parent / "pit_panel.pkl"
HORIZONS = (5, 21)
MAX_MOVE = 0.50
FEATURES = ["r1", "r5", "r21", "r63", "r126", "mom_12_1", "vol21", "vol63", "beta63", "idio63", "max21",
            "log_dv", "dv_trend", "gap21", "range21", "dist_high126", "rsi14", "z20"]


def load_panels(conn: sqlite3.Connection) -> dict[str, pd.DataFrame]:
    cs = {r[0] for r in conn.execute("SELECT DISTINCT ticker FROM pit_tickers WHERE type = 'CS'")}
    bars = pd.read_sql("SELECT d, ticker, o, h, l, c, v FROM pit_bars", conn)
    keep = bars[bars.ticker.isin(cs | {"SPY"})]
    panels = {k: keep.pivot(index="d", columns="ticker", values=k).sort_index() for k in ("o", "h", "l", "c", "v")}
    return panels


def build(top: int = 1000) -> pd.DataFrame:
    conn = sqlite3.connect(f"file:{WAREHOUSE}?mode=ro", uri=True)
    P = load_panels(conn)
    c, o, h, l, v = P["c"], P["o"], P["h"], P["l"], P["v"]
    r = c.pct_change(fill_method=None)
    r = r.mask(r.abs() > MAX_MOVE)
    spy = r["SPY"] if "SPY" in r else r.mean(axis=1)
    dv = c * v
    med_dv20 = dv.rolling(20, min_periods=15).median()
    hist = c.notna().cumsum()
    elig = (c >= 5) & (hist >= 60) & med_dv20.notna()
    if "SPY" in elig:
        elig["SPY"] = False
    rank = med_dv20.where(elig).rank(axis=1, ascending=False)
    in_univ = rank <= top

    feats: dict[str, pd.DataFrame] = {}
    for k in (1, 5, 21, 63, 126):
        feats[f"r{k}"] = c / c.shift(k) - 1
    feats["mom_12_1"] = c.shift(21) / c.shift(252) - 1
    feats["vol21"] = r.rolling(21, min_periods=15).std()
    feats["vol63"] = r.rolling(63, min_periods=40).std()
    cov = r.rolling(63, min_periods=40).cov(spy)
    var = spy.rolling(63, min_periods=40).var()
    beta = cov.div(var, axis=0)
    feats["beta63"] = beta
    resid = r - beta.mul(spy, axis=0)
    feats["idio63"] = resid.rolling(63, min_periods=40).std()
    feats["max21"] = r.rolling(21, min_periods=15).max()
    feats["log_dv"] = np.log(med_dv20)
    feats["dv_trend"] = np.log(dv.rolling(5, min_periods=3).mean() / dv.rolling(63, min_periods=40).mean())
    feats["gap21"] = (o / c.shift(1) - 1).rolling(21, min_periods=15).mean()
    feats["range21"] = ((h - l) / c).rolling(21, min_periods=15).mean()
    feats["dist_high126"] = c / c.rolling(126, min_periods=60).max() - 1
    delta = c.diff()
    up = delta.clip(lower=0).ewm(alpha=1 / 14, adjust=False).mean()
    dn = (-delta.clip(upper=0)).ewm(alpha=1 / 14, adjust=False).mean()
    feats["rsi14"] = 100 - 100 / (1 + up / dn)
    feats["z20"] = (c - c.rolling(20).mean()) / c.rolling(20).std()

    labels = {}
    for hz in HORIZONS:
        fwd = c.shift(-hz) / c - 1
        bad = r.abs().rolling(hz).max().shift(-hz) > MAX_MOVE  # never true after masking, kept for clarity
        gap = r.isna().astype(int).rolling(hz).sum().shift(-hz) > 0
        labels[f"y{hz}"] = fwd.mask(bad | gap)

    stacked = {"in_univ": in_univ.stack()}
    long = pd.DataFrame(stacked)
    long = long[long.in_univ].drop(columns="in_univ")
    for name, df in {**feats, **labels}.items():
        long[name] = df.stack().reindex(long.index)
    long["close"] = c.stack().reindex(long.index)
    long.index.names = ["d", "ticker"]
    long = long.reset_index()
    for hz in HORIZONS:
        long[f"y{hz}_dm"] = long[f"y{hz}"] - long.groupby("d")[f"y{hz}"].transform("mean")
    delisted = {r[0] for r in conn.execute("SELECT ticker FROM pit_tickers WHERE active = 0")}
    long["later_delisted"] = long.ticker.isin(delisted)
    long.to_pickle(OUT)
    return long


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    b = sub.add_parser("build")
    b.add_argument("--top", type=int, default=1000)
    a = ap.parse_args()
    df = build(a.top)
    print(json.dumps({"rows": len(df), "dates": int(df.d.nunique()), "tickers": int(df.ticker.nunique()),
                      "later_delisted_rows": int(df.later_delisted.sum()), "first": df.d.min(), "last": df.d.max(),
                      "out": str(OUT)}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
