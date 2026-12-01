"""Compare price-range variants out of sample on the survivorship-free panel (research only).

v1  production price_range/v1: sigma = 63-session vol; z-quantiles pooled over all names
v2  z-quantiles calibrated separately per sigma quintile (quintiles of the calibration pool)
v3  sigma shrunk toward the stock's own 252-session vol: sqrt(0.5 s63^2 + 0.5 s252^2)
v4  v2 + v3
Scored with the interval (Winkler) score at 80% — a proper scoring rule: width + (2/alpha) x miss distance —
plus coverage overall and per volatility quintile. Every forecast uses only outcomes realized before its date.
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

ALPHA = 0.2


def run() -> dict:
    conn = sqlite3.connect(f"file:{WAREHOUSE}?mode=ro", uri=True)
    panel = pd.read_pickle(PANEL)[["d", "ticker"]]
    members = panel.groupby("d").ticker.apply(set).to_dict()
    bars = read_bars(conn, ["c"])  # reused symbols split by company
    closes = bars[bars.ticker.isin(set(panel.ticker))].pivot(index="d", columns="ticker", values="c").sort_index()
    dates, m = list(closes.index), closes.values
    rets, s63 = P.daily_vol(m)
    s252 = pd.DataFrame(rets).rolling(252, min_periods=120).std().values
    s_blend = np.sqrt(0.5 * s63 ** 2 + 0.5 * np.where(np.isfinite(s252), s252, s63) ** 2)
    out = {}
    for h in P.HORIZONS:
        sq = math.sqrt(h)
        recs = []
        for at in range(P.VOL_WINDOW + 60 + h, len(dates) - h, h):
            d = dates[at]
            if d not in members:
                continue
            last = at - h                                   # outcomes realized by `at`
            c0, c1 = m[:last + 1], m[h:at + 1]
            with np.errstate(invalid="ignore", divide="ignore"):
                raw = c1 / c0 - 1.0
            for name, sig in (("v1", s63), ("v3", s_blend)):
                z = raw / (sig[:last + 1] * sq)
                ok = np.isfinite(z)
                zs, ss = z[ok], sig[:last + 1][ok]
                pooled = np.quantile(zs, [0.1, 0.9])
                edges = np.quantile(ss, [0.2, 0.4, 0.6, 0.8])
                bucket_q = [np.quantile(zs[np.digitize(ss, edges) == b], [0.1, 0.9]) for b in range(5)]
                for j, t in enumerate(closes.columns):
                    if t not in members[d]:
                        continue
                    c, s, real = m[at, j], sig[at, j], m[at + h, j]
                    if not (np.isfinite(c) and np.isfinite(s) and np.isfinite(real)):
                        continue
                    b = int(np.digitize([s], edges)[0])
                    for variant, (lo_z, hi_z) in ((name, pooled), ({"v1": "v2", "v3": "v4"}[name], bucket_q[b])):
                        lo, hi = c * (1 + lo_z * s * sq), c * (1 + hi_z * s * sq)
                        miss = (2 / ALPHA) * (max(0.0, lo - real) + max(0.0, real - hi))
                        recs.append((variant, d, t, s63[at, j], lo <= real <= hi, (hi - lo) / c, ((hi - lo) + miss) / c))
        R = pd.DataFrame(recs, columns=["variant", "d", "ticker", "s63", "inside", "width", "score"])
        R["volq"] = R.groupby(["variant", "d"]).s63.transform(lambda x: pd.qcut(x, 5, labels=False, duplicates="drop"))
        res = {}
        for v, g in R.groupby("variant"):
            byq = g.groupby("volq").inside.mean()
            per_date = g.groupby("d").score.mean()
            res[v] = {"forecasts": int(len(g)), "coverage80": float(g.inside.mean()),
                      "coverage_by_vol_quintile": [round(float(x), 3) for x in byq.values],
                      "quintile_spread": float(byq.max() - byq.min()), "median_width": float(g.width.median()),
                      "interval_score": float(g.score.mean()), "per_date_scores": per_date}
        base = res["v1"]["per_date_scores"]
        for v in res:
            diff = (res[v]["per_date_scores"] - base).dropna()
            res[v]["interval_score_vs_v1"] = float(diff.mean())
            res[v]["vs_v1_t"] = float(diff.mean() / (diff.std(ddof=1) / math.sqrt(len(diff)))) if len(diff) > 2 and diff.std() > 0 else None
            del res[v]["per_date_scores"]
        out[f"{h} sessions"] = res
    (PANEL.parent / "pit_range_variants.json").write_text(json.dumps(out, indent=1))
    return out


if __name__ == "__main__":
    for h, res in run().items():
        print(h)
        for v, r in res.items():
            print(f"  {v}: cov {r['coverage80']:.3f} by-vol {r['coverage_by_vol_quintile']} spread {r['quintile_spread']:.3f} "
                  f"width {r['median_width']:.3f} score {r['interval_score']:.4f} vs v1 {r['interval_score_vs_v1']:+.4f} t {r['vs_v1_t']}")
