"""Experiment #2, ETF-only long-history check (free data): does conditioning price ranges on the market's
volatility state improve 80% interval scores for index and sector ETFs over 2008-2026?

ETF-ONLY. Index and sector ETFs almost never delist, so yfinance history is not survivorship-biased for them;
stock-level conclusions still come from the 2-year survivorship-free panel (pit_v4).

Data
  ETFs     SPY QQQ IWM DIA XLE XLF XLK XLV XLY XLP XLI XLU XLB, yfinance daily, split+dividend adjusted
           (auto_adjust), 2005-01 onward; cached to ~/alpha-research/warehouse/etf/etf_bars.parquet (sha256 in the
           output) so reruns use the same bars.
  VIX      FRED VIXCLS / VXVCLS (VIX3M, from 2007-12) from observations.db. ALFRED's first vintages are 2010 / 2014,
           so a strict vintage read would hide 2008. Both are exchange closing levels that are never revised; each
           day's level is used from the NEXT session (the stock panel's rule).
Methods (same pre-declared inputs as research/scenarios/mkt_*.yaml)
  v2          scale = price_range/v2 sigma x sqrt(h); interval = training z quantiles (baseline)
  mstate      ridge on log(|ret| / v2 scale) from log(VIX/VIX3M), log(VIXd / SPY rv252), log(SPY rv21 / rv252)
  twopart     daily vol = sqrt(beta63^2 x VIXd^2 + idio63^2) (VIXd = VIX / 100 / sqrt(252)), x sqrt(h)
  twopart+    ridge on the mstate inputs + log(twopart / v2)
Folds
  walk-forward  test year Y (2010..2026), train on every row ending h sessions before Y; the primary result
  leave-1-year  test year Y (2008..2026), train on all other years with h-session purges; covers 2008-2009 but
                lets later years inform the fit (structural, not feature, look-ahead): secondary
  Rows from 2026-05-28 (the stock panel's locked holdout) are not scored.

    PYTHONPATH=. python research/experiments/exp2_etf_longrun.py
"""
from __future__ import annotations

import hashlib
import json
import math
import os
import sqlite3
from pathlib import Path

import numpy as np
import pandas as pd

from app.forecast import price_range as PR
from app.research import evaluation as EV

ETFS = ["SPY", "QQQ", "IWM", "DIA", "XLE", "XLF", "XLK", "XLV", "XLY", "XLP", "XLI", "XLU", "XLB"]
START, HOLDOUT = "2005-01-01", "2026-05-28"
WAREHOUSE = Path(os.path.expanduser("~/alpha-research/warehouse"))
CACHE = WAREHOUSE / "etf" / "etf_bars.parquet"
ALPHA = 0.2


def bars() -> tuple[pd.DataFrame, str]:
    if not CACHE.exists():
        import yfinance as yf

        CACHE.parent.mkdir(parents=True, exist_ok=True)
        raw = yf.download(ETFS, start=START, end="2026-12-01", auto_adjust=True, progress=False, threads=False)
        close = raw["Close"][ETFS].copy()
        close.index = close.index.strftime("%Y-%m-%d")
        close.index.name = "d"
        close.reset_index().to_parquet(CACHE, index=False)
    sha = hashlib.sha256(CACHE.read_bytes()).hexdigest()
    return pd.read_parquet(CACHE).set_index("d").sort_index(), sha


def vix(sessions: pd.Index) -> pd.DataFrame:
    conn = sqlite3.connect(f"file:{WAREHOUSE / 'observations.db'}?mode=ro", uri=True)
    out = {}
    for s in ("VIXCLS", "VXVCLS"):
        rows = pd.read_sql("SELECT applies_at d, value, available_at FROM observations WHERE series = ? "
                           "ORDER BY applies_at, available_at", conn, params=(s,))
        first = rows.groupby("d").value.first()                 # never revised: first vintage = the close level
        out[s] = first.reindex(sessions).ffill(limit=3).shift(1)  # used from the next session
    conn.close()
    return pd.DataFrame(out, index=sessions)


def panel() -> tuple[pd.DataFrame, dict]:
    c, sha = bars()
    c = c.dropna(how="all")
    sessions = c.index
    lr = np.log(c / c.shift(1))
    _, sig = PR.daily_vol(c.to_numpy())
    sig = pd.DataFrame(sig, index=sessions, columns=c.columns)
    spy = lr["SPY"]
    rv = {w: spy.rolling(w, min_periods=m).std() for w, m in ((21, 15), (252, 120))}
    v = vix(sessions)
    vixd = v.VIXCLS / 100 / math.sqrt(252)
    cov = lr.rolling(63, min_periods=40).cov(spy)
    beta = cov.div(spy.rolling(63, min_periods=40).var(), axis=0)
    idio = (lr - beta.mul(spy, axis=0)).rolling(63, min_periods=40).std()
    rows = []
    for t in c.columns:
        b = beta[t].fillna(1.0)
        i = idio[t].fillna(sig[t])
        two = np.sqrt(b ** 2 * vixd ** 2 + i ** 2)
        f = pd.DataFrame({"d": sessions, "ticker": t, "sigma_v2": sig[t].to_numpy(), "two": two.to_numpy(),
                          "x_ts": np.log(v.VIXCLS / v.VXVCLS).to_numpy(), "x_vr": np.log(vixd / rv[252]).to_numpy(),
                          "x_rr": np.log(rv[21] / rv[252]).to_numpy()})
        for h in (5, 21):
            f[f"y{h}"] = (c[t].shift(-h) / c[t] - 1).to_numpy()
        rows.append(f)
    p = pd.concat(rows, ignore_index=True)
    p["x_tw"] = np.log(p.two / p.sigma_v2)
    p = p[(p.d >= "2008-01-02")].reset_index(drop=True)
    meta = {"etf_bars_sha256": sha, "etfs": ETFS, "first": p.d.min(), "last": p.d.max(),
            "missing_vix3m_rows": int(p.x_ts.isna().sum())}
    return p, meta


def _interval(ret, scale, tr, te):
    z = ret[tr] / scale[tr]
    z = z[np.isfinite(z)]
    q_lo, q_hi = np.quantile(z, [ALPHA / 2, 1 - ALPHA / 2])
    return q_lo * scale[te], q_hi * scale[te]


def _ridge_scale(p, cols, scale0, ret, tr):
    from sklearn.linear_model import Ridge
    from sklearn.preprocessing import StandardScaler

    X = p[cols].to_numpy()
    med = np.nanmedian(X[tr], axis=0)
    X = np.where(np.isfinite(X), X, med)
    y = np.log(np.abs(ret) / scale0 + 1e-4)
    ok = np.zeros(len(y), bool)
    ok[tr] = np.isfinite(y[tr])
    ss = StandardScaler().fit(X[ok])
    pred = Ridge(alpha=10.0).fit(ss.transform(X[ok]), y[ok]).predict(ss.transform(X))
    return scale0 * np.exp(pred - np.nanmean(pred[tr]))


def evaluate(p: pd.DataFrame, h: int, scheme: str) -> pd.DataFrame:
    ret = p[f"y{h}"].to_numpy()
    scale0 = p.sigma_v2.to_numpy() * math.sqrt(h)
    dates = pd.Index(sorted(p.d.unique()))
    di = dates.get_indexer(p.d)
    years = sorted(p.d.str[:4].unique())
    first_test = "2010" if scheme == "walk_forward" else "2008"
    parts = []
    for y in years:
        if y < first_test:
            continue
        ys = dates[(dates >= f"{y}-01-01") & (dates <= f"{y}-12-31") & (dates < HOLDOUT)]
        if not len(ys):
            continue
        a, b = dates.get_loc(ys[0]), dates.get_loc(ys[-1])
        te = np.flatnonzero((di >= a) & (di <= b) & np.isfinite(ret) & np.isfinite(scale0))
        if scheme == "walk_forward":
            trm = di <= a - h - 1
        else:
            trm = (di <= a - h - 1) | (di >= b + h + 1)
        trm &= np.isfinite(ret) & np.isfinite(scale0) & (p.d.to_numpy() < HOLDOUT)
        tr = np.flatnonzero(trm)
        scales = {"v2": scale0,
                  "mstate": _ridge_scale(p, ["x_ts", "x_vr", "x_rr"], scale0, ret, tr),
                  "twopart": p.two.to_numpy() * math.sqrt(h),
                  "twopart+": _ridge_scale(p, ["x_ts", "x_vr", "x_rr", "x_tw"], scale0, ret, tr)}
        part = p.iloc[te][["d", "ticker"]].copy()
        part["ret"] = ret[te]
        for m, s in scales.items():
            lo, hi = _interval(ret, s, tr, te)
            part[f"{m}_lo"], part[f"{m}_hi"] = lo, hi
        parts.append(part)
    return pd.concat(parts, ignore_index=True)


def score(o: pd.DataFrame, m: str) -> pd.Series:
    lo, hi = o[f"{m}_lo"], o[f"{m}_hi"]
    return (hi - lo) + (2 / ALPHA) * ((lo - o.ret).clip(lower=0) + (o.ret - hi).clip(lower=0))


def summarize(o: pd.DataFrame, h: int) -> dict:
    out = {}
    base = score(o, "v2").groupby(o.d).mean()
    for key, sel in [("all", o.d.notna())] + [(y, o.d.str[:4] == y) for y in sorted(o.d.str[:4].unique())]:
        sub = o[sel]
        rec = {}
        for m in ("v2", "mstate", "twopart", "twopart+"):
            s = score(sub, m).groupby(sub.d).mean()
            cov = float(((sub.ret >= sub[f"{m}_lo"]) & (sub.ret <= sub[f"{m}_hi"])).mean())
            r = {"score": float(s.mean()), "cov": cov, "width": float((sub[f"{m}_hi"] - sub[f"{m}_lo"]).median())}
            if m != "v2":
                diff = (s - base.reindex(s.index)).dropna()
                _, t, n = EV.newey_west_t(EV.thin(diff, h))
                r.update(diff=float(diff.mean()), t=float(t), n=int(n))
            rec[m] = r
        out[key] = rec
    return out


def main() -> int:
    p, meta = panel()
    res = {"meta": meta}
    for scheme in ("walk_forward", "leave_one_year"):
        for h in (5, 21):
            res[f"{scheme}_{h}"] = summarize(evaluate(p, h, scheme), h)
    out = WAREHOUSE / "etf" / "exp2_etf_results.json"
    out.write_text(json.dumps(res, indent=1, default=str))
    for k in [k for k in res if k != "meta"]:
        print(f"\n== {k} ==")
        rows = []
        for per, rec in res[k].items():
            row = {"period": per, "v2": rec["v2"]["score"], "v2_cov": rec["v2"]["cov"]}
            for m in ("mstate", "twopart", "twopart+"):
                row[f"{m}_diff"], row[f"{m}_t"], row[f"{m}_cov"] = rec[m]["diff"], rec[m]["t"], rec[m]["cov"]
            rows.append(row)
        print(pd.DataFrame(rows).set_index("period").round(4).to_string())
    print(json.dumps(meta))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
