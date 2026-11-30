"""Experiment #0 breakdown: interval score, coverage and width of each volatility-estimator scenario against
price_range/v2 (vol_v2check_*, which reproduces the baseline exactly), by sigma_v2 quintile within date and by
year, from the out-of-fold predictions stored in the lab ledger. Read-only.

    PYTHONPATH=. python research/experiments/exp0_breakdown.py
"""
from __future__ import annotations

import json
import sqlite3

import numpy as np
import pandas as pd

from app.research.lab import ALPHA, LEDGER
from app.research.pit_features import load_dataset

NAMES = {"v2check": "v2 (baseline)", "cc": "close-to-close", "pk": "Parkinson", "gk": "Garman-Klass",
         "yz": "Yang-Zhang", "avg": "average of 4"}


def main() -> None:
    df, _ = load_dataset("pit_v2")
    sig = df[["d", "ticker", "sigma_v2"]]
    conn = sqlite3.connect(LEDGER)
    out = {}
    for h in (5, 21):
        frames = []
        for k in NAMES:
            row = conn.execute("SELECT oof_path FROM runs WHERE scenario_id = ? AND stage = 'full' "
                               "ORDER BY created_at DESC LIMIT 1", (f"vol_{k}_range{h}",)).fetchone()
            o = pd.read_parquet(row[0]).dropna(subset=["ret", "lo", "hi"])
            o["method"] = NAMES[k]
            frames.append(o)
        o = pd.concat(frames).merge(sig, on=["d", "ticker"], how="left")
        o["score"] = (o.hi - o.lo) + (2 / ALPHA) * ((o.lo - o.ret).clip(lower=0) + (o.ret - o.hi).clip(lower=0))
        o["inside"] = (o.ret >= o.lo) & (o.ret <= o.hi)
        o["width"] = o.hi - o.lo
        o["volq"] = o.groupby(["method", "d"]).sigma_v2.transform(lambda x: pd.qcut(x, 5, labels=False, duplicates="drop") + 1)
        o["year"] = o.d.str[:4]
        res = {}
        for dim in ("volq", "year"):
            g = o.groupby(["method", dim]).agg(score=("score", "mean"), coverage=("inside", "mean"),
                                               width=("width", "median"), n=("score", "size")).reset_index()
            res[dim] = g
            print(f"\n== {h} sessions by {dim}")
            print(g.pivot(index="method", columns=dim, values=["score", "coverage", "width"]).round(4).to_string())
        out[h] = {dim: g.to_dict(orient="records") for dim, g in res.items()}
    print(json.dumps({"rows": {h: len(v["year"]) for h, v in out.items()}}))


if __name__ == "__main__":
    main()
