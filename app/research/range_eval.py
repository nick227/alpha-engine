"""Out-of-universe test of price_range/v1 on the survivorship-free panel.

Uses the production functions (app.forecast.price_range) unchanged: calibration pooled over the
point-in-time universe from outcomes realized before each forecast date, forecasts on non-overlapping
dates for every name in that date's universe (later-delisted names included), scored against the close
h sessions later. Coverage and width are broken down by horizon, volatility quintile, price, liquidity,
market regime (SPY trailing 21-session volatility tercile and trend) and per stock (dispersion of
per-stock coverage against the binomial spread a perfectly calibrated method would show).

    python -m app.research.range_eval run
"""
from __future__ import annotations

import json
import math
import sqlite3

import numpy as np
import pandas as pd

from app.forecast import price_range as P
from app.research.pit_data import WAREHOUSE
from app.research.pit_features import OUT as PANEL
from app.research.pit_identity import read_bars

RESULTS = PANEL.parent / "pit_range_results.json"


def run() -> dict:
    conn = sqlite3.connect(f"file:{WAREHOUSE}?mode=ro", uri=True)
    panel = pd.read_pickle(PANEL)[["d", "ticker", "vol63", "close", "log_dv"]]
    univ = set(panel.ticker) | {"SPY"}
    bars = read_bars(conn, ["c"])  # reused symbols split by company
    closes = bars[bars.ticker.isin(univ)].pivot(index="d", columns="ticker", values="c").sort_index()
    dates, tickers = list(closes.index), list(closes.columns)
    m = closes.values
    vol = P.daily_vol(m)
    spy = closes["SPY"].pct_change()
    spy_vol = spy.rolling(21).std()
    spy_trend = closes["SPY"] / closes["SPY"].shift(21) - 1
    members = panel.groupby("d").ticker.apply(set).to_dict()
    feats = panel.set_index(["d", "ticker"])
    recs = []
    for h in P.HORIZONS:
        start = P.VOL_WINDOW + 60 + h
        for at in range(start, len(dates) - h, h):
            d = dates[at]
            if d not in members:
                continue
            fc = P.forecast(dates, m, tickers, at=at, vol=vol).get(h, {})
            for row in fc.get("rows", []):
                t = row["ticker"]
                if t not in members[d]:
                    continue
                real = m[at + h, tickers.index(t)]
                if not np.isfinite(real):
                    continue  # the name stopped trading (e.g. delisted) before the horizon: no outcome
                f = feats.loc[(d, t)]
                recs.append({"h": h, "d": d, "ticker": t, "inside80": row["lower80"] <= real <= row["upper80"],
                             "inside50": row["lower50"] <= real <= row["upper50"],
                             "width80": (row["upper80"] - row["lower80"]) / row["close"],
                             "below": real < row["lower80"], "above": real > row["upper80"],
                             "vol63": f["vol63"], "price": row["close"], "log_dv": f["log_dv"],
                             "spy_vol": spy_vol.get(d), "spy_trend": spy_trend.get(d)})
    R = pd.DataFrame(recs)
    out: dict = {"forecasts": int(len(R)), "by": {}}

    def summarize(g: pd.DataFrame) -> dict:
        per_date = g.groupby("d").inside80.mean()
        rng = np.random.default_rng(0)
        boots = [per_date.values[rng.integers(0, len(per_date), len(per_date))].mean() for _ in range(1000)] \
            if len(per_date) > 1 else [per_date.mean()]
        return {"n": int(len(g)), "dates": int(per_date.size), "coverage80": float(g.inside80.mean()),
                "coverage80_ci95": [float(np.percentile(boots, 2.5)), float(np.percentile(boots, 97.5))],
                "coverage50": float(g.inside50.mean()), "below80": float(g.below.mean()), "above80": float(g.above.mean()),
                "median_width80": float(g.width80.median())}

    for h, g in R.groupby("h"):
        key = f"{h} sessions"
        out["by"][key] = {"all": summarize(g)}
        q = pd.qcut(g.vol63, 5, labels=["Q1 lowest vol", "Q2", "Q3", "Q4", "Q5 highest vol"])
        out["by"][key]["volatility_quintile"] = {str(k): summarize(x) for k, x in g.groupby(q, observed=True)}
        pb = pd.cut(g.price, [0, 10, 25, 100, 1e9], labels=["$5-10", "$10-25", "$25-100", ">$100"])
        out["by"][key]["price"] = {str(k): summarize(x) for k, x in g.groupby(pb, observed=True)}
        lq = pd.qcut(g.log_dv, 3, labels=["least liquid third", "middle", "most liquid third"])
        out["by"][key]["liquidity"] = {str(k): summarize(x) for k, x in g.groupby(lq, observed=True)}
        dd = g.drop_duplicates("d")[["d", "spy_vol", "spy_trend"]].dropna()
        vt = pd.qcut(dd.spy_vol, 3, labels=["calm market", "normal", "volatile market"])
        regime = dict(zip(dd.d, vt))
        trend = dict(zip(dd.d, np.where(dd.spy_trend >= 0, "SPY up 21d", "SPY down 21d")))
        out["by"][key]["market_volatility"] = {str(k): summarize(x) for k, x in g.groupby(g.d.map(regime), observed=True)}
        out["by"][key]["market_trend"] = {str(k): summarize(x) for k, x in g.groupby(g.d.map(trend))}
        months = pd.to_datetime(g.d).dt.to_period("Q").astype(str)
        out["by"][key]["quarter"] = {k: summarize(x) for k, x in g.groupby(months)}
        # per-stock calibration: spread of per-stock coverage vs a calibrated binomial
        per = g.groupby("ticker").inside80.agg(["mean", "size"])
        per = per[per["size"] >= 15]
        if len(per):
            n_ = per["size"].values
            band_lo = 0.8 - 1.96 * np.sqrt(0.8 * 0.2 / n_)
            band_hi = 0.8 + 1.96 * np.sqrt(0.8 * 0.2 / n_)
            within = ((per["mean"].values >= band_lo) & (per["mean"].values <= band_hi)).mean()
            out["by"][key]["per_stock"] = {
                "stocks": int(len(per)), "min_forecasts_per_stock": 15,
                "share_within_binomial_95_band": float(within), "expected_if_calibrated": 0.95,
                "coverage_p10": float(per["mean"].quantile(0.1)), "coverage_p90": float(per["mean"].quantile(0.9))}
    RESULTS.write_text(json.dumps(out, indent=1, default=str))
    return out


def main() -> int:
    out = run()
    for h, b in out["by"].items():
        a = b["all"]
        print(f"{h}: n {a['n']} cov80 {a['coverage80']:.3f} {[round(x,3) for x in a['coverage80_ci95']]} "
              f"cov50 {a['coverage50']:.3f} below/above {a['below80']:.3f}/{a['above80']:.3f} width {a['median_width80']:.3f}")
        for dim in ("volatility_quintile", "price", "liquidity", "market_volatility", "market_trend"):
            print("  ", dim, {k: (round(v["coverage80"], 3), round(v["median_width80"], 3)) for k, v in b[dim].items()})
        print("   quarter", {k: round(v["coverage80"], 3) for k, v in b["quarter"].items()})
        print("   per_stock", b.get("per_stock"))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
