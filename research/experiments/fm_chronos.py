"""Zero-shot foundation-model ranges (Chronos-Bolt) as a lab input, without torch in the main environment.

Model: amazon/chronos-bolt-small (48M parameters, Apache-2.0, released 2024-11-26, so its weights predate the lab's
test window 2025-08..2026-05 and the locked holdout; Chronos-2, released 2025-10, is excluded for that reason).

Three steps:
  export    (main venv)  identity-split closes of every pit_v4 universe ticker -> closes.parquet
  forecast  (fm venv)    for every session d, each ticker's 10/50/90% forecast of the close h sessions ahead from
                         its own closes up to d only (context <= 512); h = 5 and 21 from one call
  join      (main venv)  derived dataset pit_v4_fm = pit_v4 + fm_lo{h}, fm_hi{h} (returns), with a manifest that
                         records the parent hash, model, revision and the forecasts file's sha256

    .venv/bin/python research/experiments/fm_chronos.py export
    ~/alpha-research/fm-venv/bin/python research/experiments/fm_chronos.py forecast
    .venv/bin/python research/experiments/fm_chronos.py join
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import sys
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import pandas as pd

WH = Path(os.path.expanduser("~/alpha-research/warehouse"))
WORK = WH / "fm"
CLOSES = WORK / "closes.parquet"
FORECASTS = WORK / "chronos_bolt_small.parquet"
MODEL = "amazon/chronos-bolt-small"
CONTEXT = 512
HORIZONS = (5, 21)
MIN_CONTEXT = 60


def export() -> None:
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
    import sqlite3

    from app.research import pit_features as F
    from app.research.pit_data import WAREHOUSE
    from app.research.pit_identity import read_bars

    df, _ = F.load_dataset("pit_v4")
    tickers = sorted(df.ticker.unique())
    conn = sqlite3.connect(f"file:{WAREHOUSE}?mode=ro", uri=True)
    bars = read_bars(conn, ["c"], tickers)          # same identity splits and split adjustments as the dataset
    WORK.mkdir(parents=True, exist_ok=True)
    bars.rename(columns={"c": "close"}).to_parquet(CLOSES, index=False)
    print(json.dumps({"rows": len(bars), "tickers": bars.ticker.nunique(), "first": bars.d.min(), "last": bars.d.max()}))


def forecast(batch: int = 512) -> None:
    import torch
    from chronos import BaseChronosPipeline

    torch.set_num_threads(max(1, (os.cpu_count() or 2) - 1))
    pipe = BaseChronosPipeline.from_pretrained(MODEL, device_map="cpu", torch_dtype=torch.float32)
    bars = pd.read_parquet(CLOSES)
    wide = bars.pivot(index="d", columns="ticker", values="close").sort_index()
    sessions = list(wide.index)
    done = set()
    parts = []
    if FORECASTS.exists():
        prev = pd.read_parquet(FORECASTS)
        parts.append(prev)
        done = set(prev.d.unique())
    hmax = max(HORIZONS)
    for i, d in enumerate(sessions):
        if d in done or i + 1 < MIN_CONTEXT:
            continue
        hist = wide.iloc[max(0, i + 1 - CONTEXT): i + 1]
        cols = [t for t in hist.columns if np.isfinite(hist[t].iloc[-1]) and hist[t].notna().sum() >= MIN_CONTEXT]
        rows = []
        for k in range(0, len(cols), batch):
            chunk = cols[k:k + batch]
            ctx = [torch.tensor(hist[t].dropna().to_numpy()[-CONTEXT:], dtype=torch.float32) for t in chunk]
            q, _ = pipe.predict_quantiles(ctx, prediction_length=hmax, quantile_levels=[0.1, 0.5, 0.9])
            q = q.numpy()                                            # [series, hmax, 3]
            last = np.array([hist[t].dropna().iloc[-1] for t in chunk])
            for h in HORIZONS:
                lo, mid, hi = (q[:, h - 1, j] / last - 1.0 for j in range(3))
                rows.append(pd.DataFrame({"d": d, "ticker": chunk, "h": h, "fm_lo": lo, "fm_mid": mid, "fm_hi": hi}))
        if rows:
            parts.append(pd.concat(rows, ignore_index=True))
        if i % 20 == 0:
            pd.concat(parts, ignore_index=True).to_parquet(FORECASTS, index=False)
            print(json.dumps({"session": d, "done": f"{i + 1}/{len(sessions)}"}), flush=True)
    pd.concat(parts, ignore_index=True).to_parquet(FORECASTS, index=False)
    print(json.dumps({"forecasts": str(FORECASTS)}))


def join() -> None:
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
    from app.research import pit_features as F

    df, manifest = F.load_dataset("pit_v4")
    fc = pd.read_parquet(FORECASTS)
    wide = fc.pivot_table(index=["d", "ticker"], columns="h", values=["fm_lo", "fm_hi"])
    wide.columns = [f"{a}{h}" for a, h in wide.columns]
    out = df.merge(wide.reset_index(), on=["d", "ticker"], how="left")
    name = "pit_v4_fm"
    target = F.DATASETS / name
    target.mkdir(parents=True, exist_ok=True)
    for y, g in out.groupby(out.d.str[:4]):
        part = target / f"year={y}"
        part.mkdir(parents=True, exist_ok=True)
        g.to_parquet(part / "part-0.parquet", index=False)
    sha = hashlib.sha256(FORECASTS.read_bytes()).hexdigest()
    new_cols = [c for c in wide.columns]
    m = dict(manifest)
    m.update(name=name, created_at=datetime.now(timezone.utc).isoformat(timespec="seconds"),
             parent={"name": "pit_v4", "content_sha256": manifest["content_sha256"]},
             foundation_model={"model": MODEL, "released": "2024-11-26", "licence": "Apache-2.0", "context": CONTEXT,
                               "forecasts_sha256": sha, "inputs": "each ticker's own identity-split closes up to the "
                               "session (no other data)"},
             features=manifest["features"] + new_cols,
             coverage={**manifest["coverage"], **{c: float(out[c].notna().mean()) for c in new_cols}})
    m["content_sha256"] = F.content_hash(out)
    (target / "manifest.json").write_text(json.dumps(m, indent=1, default=str))
    print(json.dumps({"dataset": name, "rows": len(out), "coverage": {c: m["coverage"][c] for c in new_cols},
                      "content_sha256": m["content_sha256"][:12]}))


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("cmd", choices=["export", "forecast", "join"])
    a = ap.parse_args()
    {"export": export, "forecast": forecast, "join": join}[a.cmd]()
