"""Long-history sandbox dataset for screening new range methods before they touch the stock panel.

Entities (rows keyed d x ticker, the pit_v4 layout, so every lab method, scenario and gate works unchanged):
  equity ETFs   SPY QQQ IWM DIA XLE XLF XLK XLV XLY XLP XLI XLU XLB (yfinance, split+dividend adjusted; cached
                ~/alpha-research/warehouse/etf/etf_bars.parquet, sha256 in the manifest). These funds don't
                delist, so the history has no survivorship bias.
  commodities   CMD_WTI (DCOILWTICO), CMD_BRENT (DCOILBRENTEU), CMD_NATGAS (DHHNGSP)       FRED, daily
  FX            FX_EURUSD (DEXUSEU), FX_USDJPY (DEXJPUS), FX_GBPUSD (DEXUSUK), FX_DOLLAR (DTWEXBGS)
Market features (same for every entity, as known at the session): VIX, VIX3M (previous session), SPY realized
volatility 21/63/252, rates DGS3MO DGS2 DGS10 T10Y2Y BAA10Y (previous session) and their 21-session changes.
Per-entity features: r1 r5 r21 r63, vol21 vol63, sigma_v2 (price_range/v2's daily vol), beta63 / idio63 vs SPY,
dist_high126, z20. Labels y5 / y21 (masked across >40% daily discontinuities, e.g. WTI's negative print in 2020-04)
and z5 / z21. `industry` holds the asset class (equity_etf / commodity / fx) for sector_relative.

Point in time: FRED values are each date's first-published value. Market-wide FRED inputs are used from the next
session; an entity's own FRED price on date d is that entity's "close" for d. Series that began publication later
(e.g. DTWEXBGS, 2019) carry back-filled early values: a documented sandbox limitation.
Holdout: the last 36 months (manifest `holdout_months`), locked by the lab exactly like the stock panel's 6 months.

    python -m app.research.sandbox build [--name sandbox_v1]
"""
from __future__ import annotations

import argparse
import hashlib
import json
import math
import os
import sqlite3
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import pandas as pd

from app.research.warehouse import logical_sha256

WH = Path(os.path.expanduser("~/alpha-research/warehouse"))
ETF_CACHE = WH / "etf" / "etf_bars.parquet"
OBS = WH / "observations.db"
HOLDOUT_MONTHS = 36
ETFS = ["SPY", "QQQ", "IWM", "DIA", "XLE", "XLF", "XLK", "XLV", "XLY", "XLP", "XLI", "XLU", "XLB"]
FRED_ENTITIES = {"CMD_WTI": ("DCOILWTICO", "commodity"), "CMD_BRENT": ("DCOILBRENTEU", "commodity"),
                 "CMD_NATGAS": ("DHHNGSP", "commodity"), "FX_EURUSD": ("DEXUSEU", "fx"),
                 "FX_USDJPY": ("DEXJPUS", "fx"), "FX_GBPUSD": ("DEXUSUK", "fx"), "FX_DOLLAR": ("DTWEXBGS", "fx")}
MARKET_SERIES = ["VIXCLS", "VXVCLS", "DGS3MO", "DGS2", "DGS10", "T10Y2Y", "BAA10Y"]
START = "2005-01-03"


def _first_published(conn: sqlite3.Connection, series: str) -> pd.Series:
    rows = pd.read_sql("SELECT applies_at d, value, available_at FROM observations WHERE series = ? "
                       "ORDER BY applies_at, available_at", conn, params=(series,))
    return rows.groupby("d").value.first()


def _sha(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def build(name: str = "sandbox_v1") -> dict:
    from app.forecast import price_range as PR
    from app.research import pit_features as F

    etf = pd.read_parquet(ETF_CACHE).set_index("d").sort_index()
    sessions = [d for d in etf.index if d >= START and np.isfinite(etf.loc[d, "SPY"])]
    closes = etf.loc[sessions, ETFS].copy()
    conn = sqlite3.connect(f"file:{OBS}?mode=ro", uri=True)
    asset = {t: "equity_etf" for t in ETFS}
    for ent, (sid, cls) in FRED_ENTITIES.items():
        s = _first_published(conn, sid).reindex(sessions)                  # no fill: a missing day is missing
        closes[ent] = s.where(s > 0)                                        # WTI's -37 print is not a price
        asset[ent] = cls
    market = {sid: _first_published(conn, sid).reindex(sessions).ffill(limit=5).shift(1) for sid in MARKET_SERIES}
    conn.close()

    c = closes.astype(float)
    rets, sig = PR.daily_vol(c.to_numpy())
    r = pd.DataFrame(rets, index=c.index, columns=c.columns)              # discontinuities (> 40%) removed
    sig = pd.DataFrame(sig, index=c.index, columns=c.columns)
    spy = r["SPY"]
    feats = {f"r{k}": c / c.shift(k) - 1 for k in (1, 5, 21, 63)}
    feats["vol21"] = r.rolling(21, min_periods=15).std()
    feats["vol63"] = r.rolling(63, min_periods=40).std()
    beta = r.rolling(63, min_periods=40).cov(spy).div(spy.rolling(63, min_periods=40).var(), axis=0)
    feats["beta63"] = beta
    feats["idio63"] = (r - beta.mul(spy, axis=0)).rolling(63, min_periods=40).std()
    feats["dist_high126"] = c / c.rolling(126, min_periods=60).max() - 1
    feats["z20"] = (c - c.rolling(20).mean()) / c.rolling(20).std()
    feats["sigma_v2"] = sig
    feats["close"] = c
    labels = {}
    for hz in (5, 21):
        fwd = c.shift(-hz) / c - 1
        broken = r.isna().astype(int).rolling(hz).sum().shift(-hz) > 0
        labels[f"y{hz}"] = fwd.mask(broken)
        labels[f"z{hz}"] = (fwd / (sig * math.sqrt(hz))).mask(broken)
    long = pd.DataFrame({k: v.stack(future_stack=True) for k, v in {**feats, **labels}.items()})
    long.index.names = ["d", "ticker"]
    long = long.reset_index()
    long = long[long.close.notna() & long.sigma_v2.notna()].reset_index(drop=True)
    long["industry"] = long.ticker.map(asset)
    date_cols = {f"mac_{k}": v for k, v in market.items()}
    lr = np.log(c["SPY"] / c["SPY"].shift(1))
    for w, m in ((21, 15), (63, 40), (252, 120)):
        date_cols[f"mkt_rv{w}"] = lr.rolling(w, min_periods=m).std()
    for k in ("DGS3MO", "DGS2", "DGS10", "T10Y2Y", "BAA10Y"):
        date_cols[f"mac_{k}_chg21"] = market[k] - market[k].shift(21)
    dates = pd.DataFrame(date_cols, index=pd.Index(sessions, name="d")).reset_index()
    long = long.merge(dates, on="d", how="left")
    for hz in (5, 21):                                                     # cross-sectional demeaned labels
        long[f"y{hz}_dm"] = long[f"y{hz}"] - long.groupby("d")[f"y{hz}"].transform("mean")

    out_dir = F.DATASETS / name
    out_dir.mkdir(parents=True, exist_ok=True)
    for old in out_dir.glob("year=*/part-0.parquet"):
        old.unlink()
    for y, g in long.groupby(long.d.str[:4]):
        p = out_dir / f"year={y}"
        p.mkdir(parents=True, exist_ok=True)
        g.to_parquet(p / "part-0.parquet", index=False)
    features = [k for k in feats if k != "close"] + list(date_cols)
    manifest = {
        "name": name, "schema": "alpha-engine-research-dataset/v1", "kind": "long_history_sandbox",
        "created_at": datetime.now(timezone.utc).isoformat(timespec="seconds"), "code": F._commit(),
        "holdout_months": HOLDOUT_MONTHS, "lane": "macro",
        "inputs": [{"role": "etf_bars", "path": str(ETF_CACHE), "sha256": _sha(ETF_CACHE)},
                   {"role": "observations", "path": str(OBS), "sha256": logical_sha256(OBS)}],
        "entities": {**{t: {"class": "equity_etf", "source": "yfinance (auto_adjust)"} for t in ETFS},
                     **{e: {"class": c_, "source": f"FRED {s}"} for e, (s, c_) in FRED_ENTITIES.items()}},
        "knowable_rules": {"entity_close": "the session's close (FRED: the date's first-published value)",
                           "market_series": "first-published value, used from the next session"},
        "limitations": ["Small cross-section (20 entities): range targets only; rank targets are not meaningful.",
                        "ETF and FX/commodity history are survivorship-free by nature; conclusions about stocks "
                        "still need the stock panel.",
                        "Series first published after their start (DTWEXBGS) carry back-filled early values."],
        "keys": ["d", "ticker"], "features": features, "labels": [k for k in labels] + ["y5_dm", "y21_dm"],
        "rows": int(len(long)), "sessions": int(long.d.nunique()), "tickers": int(long.ticker.nunique()),
        "first": long.d.min(), "last": long.d.max(),
        "coverage": {k: round(float(long[k].notna().mean()), 4) for k in features + list(labels)},
        "content_sha256": F.content_hash(long)}
    (out_dir / "manifest.json").write_text(json.dumps(manifest, indent=1, default=str))
    return {k: manifest[k] for k in ("name", "rows", "sessions", "tickers", "first", "last", "content_sha256")}


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("cmd", choices=["build"])
    ap.add_argument("--name", default="sandbox_v1")
    a = ap.parse_args()
    print(json.dumps(build(a.name), indent=1))
