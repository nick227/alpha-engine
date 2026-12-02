"""Experiment #2 breakdown: interval score and coverage by year, by market state known at the forecast date
(VIX above/below its median) and by realized market-move size over the horizon (descriptive only), from the
ledger's latest full runs of family market_vol_scale on one dataset.

    PYTHONPATH=. python research/experiments/exp2_breakdown.py --dataset pit_v4
"""
from __future__ import annotations

import argparse
import json
import sqlite3

import numpy as np
import pandas as pd

from app.research import lab as L
from app.research import pit_features as F


def _score(o: pd.DataFrame) -> pd.Series:
    miss = (2 / L.ALPHA) * ((o.lo - o.ret).clip(lower=0) + (o.ret - o.hi).clip(lower=0))
    return (o.hi - o.lo) + miss


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--dataset", required=True)
    a = ap.parse_args()
    df, manifest = F.load_dataset(a.dataset)
    dhash = manifest["content_sha256"]
    vix = df.groupby("d").mac_VIXCLS.first()
    conn = sqlite3.connect(L.LEDGER)
    runs = conn.execute("SELECT scenario_id, oof_path FROM runs WHERE family = 'market_vol_scale' AND stage = 'full' "
                        "AND dataset_hash = ? ORDER BY created_at", (dhash,)).fetchall()
    latest = dict(runs)
    for h in (5, 21):
        rows = []
        for sid, path in sorted(latest.items()):
            if not sid.endswith(f"range{h}"):
                continue
            o = pd.read_parquet(path)
            o = o[np.isfinite(o.ret) & np.isfinite(o.lo)].copy()
            o["s"], o["in"] = _score(o), (o.ret >= o.lo) & (o.ret <= o.hi)
            o["year"] = o.d.str[:4]
            hi_vix = o.d.map(vix) > vix.loc[sorted(o.d.unique())].median()
            move = o.groupby("d").ret.transform("mean").abs()
            big = move > move.groupby(o.d).first().median()
            r = {"scenario": sid, "score": o.s.mean(), "cov": o["in"].mean(), "width": (o.hi - o.lo).median()}
            for y, g in o.groupby("year"):
                r[f"{y} score"], r[f"{y} cov"] = g.s.mean(), g["in"].mean()
            for lab, m in (("VIX high", hi_vix), ("VIX low", ~hi_vix), ("big move", big), ("calm move", ~big)):
                r[f"{lab} score"], r[f"{lab} cov"] = o.s[m].mean(), o["in"][m].mean()
            rows.append(r)
        t = pd.DataFrame(rows).set_index("scenario")
        print(f"\n== {h} sessions ==")
        print(t.T.round(4).to_string())
    print(json.dumps({"dataset": a.dataset, "dataset_hash": dhash[:12]}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
