"""Multi-Horizon Scientific Analysis across daily (1s), weekly (5s), monthly (21s), and quarterly (63s) horizons (MR 4).

Evaluates strictly pre-holdout return scaling laws (Lo-MacKinlay variance ratios),
walk-forward expanding 80% volatility-scaled range calibration (Winkler interval score),
distributional tails, and honest sample-sufficiency disclosures across asset classes.
"""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
from functools import lru_cache
import json
import math
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

from app.forecast.price_range import MAX_DAILY_MOVE
from app.research import evaluation as EV
from app.research import lab as LAB
from app.research import lab_rules as LR
from app.research.pit_features import DATASETS, load_dataset
from app.research_publication.contract import canonical, sha256_hex

CONTRACT = "alpha-engine-multi-horizon-science/v1"
STORE = Path(__file__).resolve().parent / "findings_data"
SCIENCE_FILE = STORE / "multi_horizon_science.json"
HORIZONS = (1, 5, 21, 63, 126, 252)
HORIZON_LABELS = {
    1: "daily",
    5: "weekly",
    21: "monthly",
    63: "quarterly",
    126: "semi_annual",
    252: "annual",
}
MIN_SUFFICIENT_EPISODES = 10
ALPHA = 0.20  # 80% intervals matching lab.ALPHA

SANDBOX_CLASSES = {
    "SPY": "equity_index", "QQQ": "equity_index", "IWM": "equity_index", "DIA": "equity_index",
    "XLE": "sector_etf", "XLF": "sector_etf", "XLK": "sector_etf", "XLV": "sector_etf",
    "XLY": "sector_etf", "XLP": "sector_etf", "XLI": "sector_etf", "XLU": "sector_etf", "XLB": "sector_etf",
    "CMD_WTI": "commodity", "CMD_BRENT": "commodity",
    "FX_EURUSD": "fx", "FX_USDJPY": "fx", "FX_DOLLAR": "fx",
}


def _reconstruct_clean_closes(sub: pd.DataFrame) -> pd.DataFrame:
    """Reconstruct split/jump-safe pseudo-close series strictly inside sub (sorted by date d)."""
    s = sub.sort_values("d").reset_index(drop=True)
    r1 = s["r1"].to_numpy(dtype=float)
    sig = s["sigma_v2"].to_numpy(dtype=float) if "sigma_v2" in s.columns else np.full(len(s), np.nan)
    closes = np.empty(len(s), dtype=float)
    closes[0] = 100.0
    valid_step = np.ones(len(s), dtype=bool)
    for i in range(1, len(s)):
        val = r1[i]
        if not math.isfinite(val) or abs(val) > MAX_DAILY_MOVE:
            closes[i] = closes[i - 1]
            valid_step[i] = False
        else:
            closes[i] = closes[i - 1] * (1.0 + val)
    return pd.DataFrame({"d": s["d"], "r1": r1, "sigma_v2": sig, "close": closes, "valid": valid_step})


def _walkforward_range_metrics(rets: np.ndarray, scales: np.ndarray) -> dict[str, float | None]:
    """Expanding-window walk-forward 80% calibrated interval on standardized z = r / scale."""
    ok = np.isfinite(rets) & np.isfinite(scales) & (scales > 0)
    r = rets[ok]
    s = scales[ok]
    n = len(r)
    warmup = max(8, n // 3) if n < 36 else max(12, n // 4)
    min_eval = 5 if n < 36 else 10
    if n < warmup + min_eval:
        return {"coverage80": None, "median_width": None, "interval_score": None, "wf_episodes": 0}
    z = r / s
    lo_preds, hi_preds, realized = [], [], []
    for i in range(warmup, n):
        q_lo, q_hi = np.quantile(z[:i], [ALPHA / 2.0, 1.0 - ALPHA / 2.0])
        lo_preds.append(q_lo * s[i])
        hi_preds.append(q_hi * s[i])
        realized.append(r[i])
    lo_a = np.asarray(lo_preds)
    hi_a = np.asarray(hi_preds)
    y_a = np.asarray(realized)
    inside = (y_a >= lo_a) & (y_a <= hi_a)
    miss = (2.0 / ALPHA) * (np.maximum(lo_a - y_a, 0.0) + np.maximum(y_a - hi_a, 0.0))
    iscore = (hi_a - lo_a) + miss
    return {
        "coverage80": round(float(inside.mean()), 4),
        "median_width": round(float(np.median(hi_a - lo_a)), 6),
        "interval_score": round(float(iscore.mean()), 6),
        "wf_episodes": int(len(y_a)),
    }


def _entity_horizon_stats(entity: str, asset_class: str, clean: pd.DataFrame, h: int) -> dict[str, Any]:
    closes = clean["close"].to_numpy(dtype=float)
    sigmas = clean["sigma_v2"].to_numpy(dtype=float)
    r1_all = clean["r1"].to_numpy(dtype=float)
    valid = clean["valid"].to_numpy(dtype=bool)
    n_days = len(clean)

    # Non-overlapping step indices i = 0, h, 2h, ...
    ep_rets, ep_scales = [], []
    for i in range(0, n_days - h, h):
        if closes[i] <= 0 or not np.all(valid[i + 1 : i + h + 1]):
            continue
        ret = closes[i + h] / closes[i] - 1.0
        sc = sigmas[i] * math.sqrt(h) if math.isfinite(sigmas[i]) and sigmas[i] > 0 else float("nan")
        ep_rets.append(ret)
        ep_scales.append(sc)

    rets_arr = np.asarray(ep_rets, dtype=float)
    scales_arr = np.asarray(ep_scales, dtype=float)
    indep = int(len(rets_arr))
    sufficiency = "sufficient" if indep >= MIN_SUFFICIENT_EPISODES else "insufficient_independent_episodes"

    base: dict[str, Any] = {
        "entity": entity,
        "asset_class": asset_class,
        "dataset": "sandbox_v1",
        "horizon_sessions": int(h),
        "horizon_label": HORIZON_LABELS[h],
        "independent_episodes": indep,
        "sample_sufficiency": sufficiency,
    }
    if indep < MIN_SUFFICIENT_EPISODES:
        return {**base, "variance_ratio": None, "vr_p_value": None, "vr_interpretation": "insufficient_sample"}

    r1_clean = r1_all[np.isfinite(r1_all) & (np.abs(r1_all) <= MAX_DAILY_MOVE)]
    var_1 = float(np.var(r1_clean, ddof=1)) if len(r1_clean) > 5 else float("nan")
    var_h = float(np.var(rets_arr, ddof=1))
    vr = None
    vr_z = None
    vr_p = None
    vr_interp = "not_applicable"
    if h == 1:
        vr = 1.0
        vr_interp = "reference_daily_horizon"
    elif math.isfinite(var_1) and var_1 > 1e-18 and len(r1_clean) > 20:
        vr = var_h / (h * var_1)
        # Asymptotic Lo-MacKinlay variance of VR(h) under homoscedastic null
        se_vr = math.sqrt(2.0 * (2 * h - 1) * (h - 1) / (3.0 * h * len(r1_clean)))
        if se_vr > 1e-12:
            vr_z = (vr - 1.0) / se_vr
            vr_p = EV.normal_p(vr_z)
            vr_interp = (
                "consistent_with_sqrt_h"
                if vr_p >= 0.05
                else ("super_diffusive_momentum" if vr > 1.0 else "mean_reverting")
            )

    ac1 = float(np.corrcoef(rets_arr[:-1], rets_arr[1:])[0, 1]) if indep >= 12 and np.std(rets_arr) > 1e-12 else None
    q10, q25, q50, q75, q90 = [float(x) for x in np.quantile(rets_arr, [0.10, 0.25, 0.50, 0.75, 0.90])]
    ann_vol = float(np.std(rets_arr, ddof=1) * math.sqrt(252.0 / h))
    wf = _walkforward_range_metrics(rets_arr, scales_arr)

    return {
        **base,
        "pct_positive": round(float((rets_arr > 0).mean()), 4),
        "mean_return": round(float(rets_arr.mean()), 6),
        "median_return": round(q50, 6),
        "p10": round(q10, 6),
        "p25": round(q25, 6),
        "p75": round(q75, 6),
        "p90": round(q90, 6),
        "annualized_vol": round(ann_vol, 4),
        "autocorr_lag1": round(ac1, 4) if ac1 is not None and math.isfinite(ac1) else None,
        "variance_ratio": round(vr, 4) if vr is not None else None,
        "vr_z_stat": round(vr_z, 3) if vr_z is not None else None,
        "vr_p_value": round(float(vr_p), 8) if vr_p is not None else None,
        "vr_interpretation": vr_interp,
        "walkforward_range80": wf,
    }


def _pit_horizon_summary(pit_df: pd.DataFrame, pit_lock_from: str) -> list[dict[str, Any]]:
    """Summarize survivorship-free pit_v4 stock panel across 1s/5s/21s/63s with honest episode counts."""
    pit = pit_df[pit_df["d"] < pit_lock_from].copy()
    if pit.empty:
        return []
    dates = sorted(pit["d"].unique())
    n_dates = len(dates)
    out: list[dict[str, Any]] = []
    for h in HORIZONS:
        max_start_idx = n_dates - 1 - h
        non_overlap_starts = [dates[i] for i in range(0, max(0, max_start_idx + 1), h)]
        n_indep = len(non_overlap_starts)
        col = f"y{h}" if f"y{h}" in pit.columns else ("r1" if h == 1 and "r1" in pit.columns else None)
        if col is None or n_indep < MIN_SUFFICIENT_EPISODES:
            out.append({
                "horizon_sessions": h,
                "horizon_label": HORIZON_LABELS[h],
                "dataset": "pit_v4",
                "independent_episodes": n_indep,
                "sample_sufficiency": "insufficient_independent_episodes",
                "note": f"pit_v4 pre-holdout has only {n_indep} non-overlapping {h}-session windows (< {MIN_SUFFICIENT_EPISODES} minimum); omitted from inferential claims.",
            })
            continue
        sub = pit[pit["d"].isin(non_overlap_starts)]
        vals = sub[col].dropna().to_numpy(dtype=float)
        if col == "r1":
            # Forward 1-session return uses next session's r1
            ordered = pit.sort_values(["ticker", "d"])
            ordered["y1_fwd"] = ordered.groupby("ticker")["r1"].shift(-1)
            sub_y1 = ordered[ordered["d"].isin(non_overlap_starts)]
            vals = sub_y1["y1_fwd"].dropna().to_numpy(dtype=float)
        vals = vals[np.isfinite(vals)]
        if len(vals) < 100:
            continue
        q10, q50, q90 = [float(x) for x in np.quantile(vals, [0.10, 0.50, 0.90])]
        out.append({
            "horizon_sessions": h,
            "horizon_label": HORIZON_LABELS[h],
            "dataset": "pit_v4",
            "independent_episodes": n_indep,
            "sample_sufficiency": "sufficient",
            "stock_rows": int(len(vals)),
            "pct_positive": round(float((vals > 0).mean()), 4),
            "median_return": round(q50, 6),
            "p10": round(q10, 6),
            "p90": round(q90, 6),
            "p90_p10_spread": round(q90 - q10, 6),
        })
    return out


def multi_horizon_from_frames(
    sandbox_df: pd.DataFrame,
    pit_df: pd.DataFrame | None = None,
    *,
    sandbox_holdout_start: str,
    pit_lock_from: str = LR.LOCK_FROM,
    sandbox_hash: str = "unknown",
    pit_hash: str = "unknown",
) -> dict[str, Any]:
    sb = sandbox_df[sandbox_df["d"] < sandbox_holdout_start].copy()
    records: list[dict[str, Any]] = []
    for sym, asset_class in SANDBOX_CLASSES.items():
        sub = sb[sb["ticker"] == sym]
        if len(sub) < 140:
            continue
        clean = _reconstruct_clean_closes(sub)
        for h in HORIZONS:
            records.append(_entity_horizon_stats(sym, asset_class, clean, h))

    # Apply Holm-Bonferroni adjustment across all valid VR(h) hypothesis tests (h > 1)
    pvals = {
        f"{r['entity']}:{r['horizon_sessions']}": float(r["vr_p_value"])
        for r in records
        if r.get("vr_p_value") is not None
    }
    holm_adj = EV.holm(pvals) if pvals else {}
    for r in records:
        key = f"{r['entity']}:{r['horizon_sessions']}"
        if key in holm_adj:
            ph = float(holm_adj[key])
            r["vr_p_holm"] = round(ph, 8)
            r["vr_holm_significant"] = bool(ph < 0.05)

    # Aggregate by horizon & asset_class
    horizon_summary: list[dict[str, Any]] = []
    for h in HORIZONS:
        sub = [r for r in records if r["horizon_sessions"] == h and r["sample_sufficiency"] == "sufficient"]
        vrs = [r["variance_ratio"] for r in sub if r.get("variance_ratio") is not None]
        covs = [
            r["walkforward_range80"]["coverage80"]
            for r in sub
            if isinstance(r.get("walkforward_range80"), dict) and r["walkforward_range80"].get("coverage80") is not None
        ]
        isc = [
            r["walkforward_range80"]["interval_score"]
            for r in sub
            if isinstance(r.get("walkforward_range80"), dict) and r["walkforward_range80"].get("interval_score") is not None
        ]
        pos_rates = [r["pct_positive"] for r in sub if r.get("pct_positive") is not None]
        ann_vols = [r["annualized_vol"] for r in sub if r.get("annualized_vol") is not None]
        horizon_summary.append({
            "horizon_sessions": h,
            "horizon_label": HORIZON_LABELS[h],
            "entities_evaluated": len(sub),
            "median_variance_ratio": round(float(np.median(vrs)), 4) if vrs else None,
            "median_pct_positive": round(float(np.median(pos_rates)), 4) if pos_rates else None,
            "median_annualized_vol": round(float(np.median(ann_vols)), 4) if ann_vols else None,
            "mean_wf_coverage80": round(float(np.mean(covs)), 4) if covs else None,
            "mean_wf_interval_score": round(float(np.mean(isc)), 6) if isc else None,
            "holm_significant_non_random_walk": sum(1 for r in sub if r.get("vr_holm_significant")),
        })

    pit_summary = _pit_horizon_summary(pit_df, pit_lock_from) if pit_df is not None else []

    longitudinal_findings: list[dict[str, Any]] = []
    for ac_key, ac_title in (
        ("equity_index", "Broad U.S. stock indexes"),
        ("sector_etf", "U.S. sector ETFs"),
        ("commodity", "Commodities (WTI & Brent crude)"),
        ("fx", "Major currencies"),
    ):
        ac_rows = [
            r for r in records
            if r["asset_class"] == ac_key and r["sample_sufficiency"] == "sufficient"
        ]
        by_h = {int(r["horizon_sessions"]): r for r in ac_rows}
        h_21 = [r["variance_ratio"] for r in ac_rows if r["horizon_sessions"] == 21 and r.get("variance_ratio") is not None]
        h_252 = [r["variance_ratio"] for r in ac_rows if r["horizon_sessions"] == 252 and r.get("variance_ratio") is not None]
        pos_1 = [r["pct_positive"] for r in ac_rows if r["horizon_sessions"] == 1 and r.get("pct_positive") is not None]
        pos_252 = [r["pct_positive"] for r in ac_rows if r["horizon_sessions"] == 252 and r.get("pct_positive") is not None]
        longitudinal_findings.append({
            "asset_class": ac_key,
            "label": ac_title,
            "median_vr_21s": round(float(np.median(h_21)), 4) if h_21 else None,
            "median_vr_252s": round(float(np.median(h_252)), 4) if h_252 else None,
            "median_pct_positive_1s": round(float(np.median(pos_1)), 4) if pos_1 else None,
            "median_pct_positive_252s": round(float(np.median(pos_252)), 4) if pos_252 else None,
            "entities_measured": len({r["entity"] for r in ac_rows}),
        })

    return {
        "contract": CONTRACT,
        "generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "governance": {
            "holdout_used": False,
            "agent_holdout_access": "forbidden",
            "sandbox_holdout_start": sandbox_holdout_start,
            "pit_lock_from": pit_lock_from,
            "sandbox_dataset_hash": sandbox_hash,
            "pit_dataset_hash": pit_hash,
        },
        "horizons": list(HORIZONS),
        "horizon_summary": horizon_summary,
        "longitudinal_findings": longitudinal_findings,
        "pit_stock_panel_summary": pit_summary,
        "entity_horizon_records": records,
        "limitations": [
            "Variance ratio z-stats assume homoscedastic increments; volatility clustering widens true finite-sample variance.",
            "pit_v4 spans ~1.25 years pre-holdout (<10 non-overlapping 63s/126s/252s windows), so quarterly and longer single-stock inference is marked insufficient.",
            "Semi-annual (126s) and annual (252s) statistics come from 18 years of pre-holdout sandbox_v1 history (~35 and ~17 non-overlapping windows) and carry wider uncertainty than daily samples.",
            "Descriptive multi-horizon empirical properties; not directional investment advice.",
        ],
    }


def run_multi_horizon(
    *,
    datasets_root: Path | None = None,
    out_path: Path = SCIENCE_FILE,
) -> dict[str, Any]:
    root = datasets_root or DATASETS
    sb_df, sb_man = load_dataset("sandbox_v1", out_dir=root)
    sb_data = LAB.Data.from_frame(
        sb_df,
        sb_man["content_sha256"],
        holdout_months=int(sb_man.get("holdout_months", 36)),
        lane=sb_man.get("lane", "macro"),
    )
    pit_df = None
    pit_hash = "unavailable"
    pit_dir = Path(root) / "pit_v4"
    if (pit_dir / "manifest.json").exists():
        pit_df, pit_man = load_dataset("pit_v4", out_dir=root)
        pit_hash = pit_man["content_sha256"]

    payload = multi_horizon_from_frames(
        sb_df,
        pit_df,
        sandbox_holdout_start=sb_data.holdout_start,
        pit_lock_from=LR.LOCK_FROM,
        sandbox_hash=sb_man["content_sha256"],
        pit_hash=pit_hash,
    )
    payload["artifact_sha256"] = sha256_hex(canonical(payload["entity_horizon_records"]))
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(payload, indent=1), encoding="utf-8")
    _cached_science.cache_clear()
    return payload


@lru_cache(maxsize=1)
def _cached_science(path_str: str) -> dict[str, Any] | None:
    p = Path(path_str)
    if not p.exists():
        return None
    return json.loads(p.read_text(encoding="utf-8"))


def load_multi_horizon(
    *,
    horizon: int | None = None,
    asset_class: str | None = None,
    entity: str | None = None,
    science_path: Path = SCIENCE_FILE,
) -> dict[str, Any]:
    if horizon is not None and horizon not in HORIZONS:
        raise ValueError(f"horizon must be one of {HORIZONS}")
    valid_classes = set(SANDBOX_CLASSES.values())
    if asset_class is not None and asset_class not in valid_classes:
        raise ValueError(f"asset_class must be one of {sorted(valid_classes)}")

    data = _cached_science(str(science_path))
    if data is None:
        return {
            "contract": CONTRACT,
            "status": "unavailable",
            "entity_horizon_records": [],
            "governance": {"holdout_used": False, "agent_holdout_access": "forbidden", "pit_lock_from": LR.LOCK_FROM},
        }

    records = list(data.get("entity_horizon_records") or [])
    if horizon is not None:
        records = [r for r in records if int(r["horizon_sessions"]) == int(horizon)]
    if asset_class is not None:
        records = [r for r in records if r.get("asset_class") == asset_class]
    if entity is not None:
        sym = entity.strip().upper()
        records = [r for r in records if r.get("entity") == sym]

    return {
        **data,
        "status": "available",
        "filters": {"horizon": horizon, "asset_class": asset_class, "entity": entity},
        "filtered_count": len(records),
        "entity_horizon_records": records,
    }


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    sub = ap.add_subparsers(dest="cmd", required=True)
    r = sub.add_parser("run", help="Run multi-horizon empirical science locally")
    r.add_argument("--out", type=Path, default=SCIENCE_FILE)
    args = ap.parse_args(argv)
    if args.cmd == "run":
        out = run_multi_horizon(out_path=args.out)
        print(json.dumps({
            "contract": out["contract"],
            "horizon_summary": out["horizon_summary"],
            "pit_stock_panel_summary": out["pit_stock_panel_summary"],
            "out": str(args.out),
        }, indent=2))
        return 0
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
