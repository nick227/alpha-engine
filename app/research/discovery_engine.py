"""Automated pre-holdout Research Discovery Engine (MR 2, contract alpha-engine-research-discoveries/v1).

Explores empirical market behavior across 5 categories on local survivorship-free and macro-sandbox
datasets strictly before locked holdout boundaries:
  1. volatility_structure       VIX levels, VIX/VIX3M term structure, realized vol expansion
  2. sector_behavior            Sector ETF & style dispersion / relative return under macro regimes
  3. economic_relationships     Credit spreads (BAA10Y), curve slope (T10Y2Y), 10Y rate shocks vs assets
  4. cross_asset_dependencies   Cross-asset return correlations in calm (<15 VIX) vs stressed (>25 VIX)
  5. stock_panel_behavior       Survivorship-free stock-level dispersion and directional tests (pit_v4)

Inference reuses `app.research.evaluation` (date-level series, non-overlapping episode thinning,
Newey-West t-stats, Holm-Bonferroni correction across all registered tests, and split-half stability).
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

from app.research import evaluation as EV
from app.research import lab as LAB
from app.research import lab_rules as LR
from app.research.pit_features import DATASETS, load_dataset
from app.research_publication.contract import canonical, sha256_hex

CONTRACT = "alpha-engine-research-discoveries/v1"
STORE = Path(__file__).resolve().parent / "findings_data"
FINDINGS_FILE = STORE / "discovery_findings.json"
VALID_CATEGORIES = frozenset(
    {
        "volatility_structure",
        "sector_behavior",
        "economic_relationships",
        "cross_asset_dependencies",
        "stock_panel_behavior",
    }
)
VALID_VERDICTS = frozenset({"supported", "tentative", "not_supported"})
VALID_LANES = frozenset({"macro", "stock", "cross_asset"})

CORR_ASSETS = ("SPY", "QQQ", "IWM", "XLE", "XLF", "XLK", "XLU", "CMD_WTI", "FX_EURUSD", "FX_USDJPY", "FX_DOLLAR")
SECTOR_ETFS = ("QQQ", "IWM", "DIA", "XLE", "XLF", "XLK", "XLV", "XLY", "XLP", "XLI", "XLU", "XLB")


def _thin_dates(dates: pd.Index | list[str], every: int) -> list[str]:
    ordered = sorted(str(d) for d in dates)
    return ordered[:: max(1, int(every))]


def _evaluate_difference_series(
    *,
    test_id: str,
    category: str,
    lane: str,
    dataset: str,
    horizon: int,
    hypothesis: str,
    condition_high: str,
    condition_low: str,
    series_high: pd.Series,
    series_low: pd.Series,
    metric_label: str,
    min_episodes: int = 20,
) -> dict[str, Any] | None:
    """Evaluate two mutually exclusive date-indexed condition series (paired on thinned dates or Welch NW)."""
    sh = series_high.dropna().sort_index()
    sl = series_low.dropna().sort_index()
    thinned_h = sh.loc[_thin_dates(sh.index, horizon)]
    thinned_l = sl.loc[_thin_dates(sl.index, horizon)]
    nh, nl = len(thinned_h), len(thinned_l)
    if nh < min_episodes or nl < min_episodes:
        return None

    mh, th, nh_nw = EV.newey_west_t(thinned_h.to_numpy(dtype=float))
    ml, tl, nl_nw = EV.newey_west_t(thinned_l.to_numpy(dtype=float))
    if not (math.isfinite(mh) and math.isfinite(ml) and math.isfinite(th) and math.isfinite(tl)):
        return None
    se_h = abs(mh / th) if abs(th) > 1e-12 else float(np.std(thinned_h, ddof=1) / math.sqrt(max(1, nh_nw)))
    se_l = abs(ml / tl) if abs(tl) > 1e-12 else float(np.std(thinned_l, ddof=1) / math.sqrt(max(1, nl_nw)))
    se_diff = math.sqrt(max(1e-18, se_h * se_h + se_l * se_l))
    effect = float(mh - ml)
    t_stat = float(effect / se_diff)
    p_val = EV.normal_p(t_stat)

    # Split-half stability over chronological midpoint of each sample
    mid_h, mid_l = max(5, nh // 2), max(5, nl // 2)
    h1, h2 = thinned_h.iloc[:mid_h], thinned_h.iloc[mid_h:]
    l1, l2 = thinned_l.iloc[:mid_l], thinned_l.iloc[mid_l:]
    split_consistent = False
    half_details = {}
    if len(h1) >= 5 and len(h2) >= 5 and len(l1) >= 5 and len(l2) >= 5:
        d1 = float(h1.mean() - l1.mean())
        d2 = float(h2.mean() - l2.mean())
        se1 = math.sqrt(max(1e-18, float(np.var(h1, ddof=1)) / len(h1) + float(np.var(l1, ddof=1)) / len(l1)))
        se2 = math.sqrt(max(1e-18, float(np.var(h2, ddof=1)) / len(h2) + float(np.var(l2, ddof=1)) / len(l2)))
        t1, t2 = d1 / se1, d2 / se2
        split_consistent = bool((d1 * d2 > 0) and abs(t1) >= 1.5 and abs(t2) >= 1.5)
        half_details = {"half1_diff": round(d1, 6), "half1_t": round(t1, 3), "half2_diff": round(d2, 6), "half2_t": round(t2, 3)}

    return {
        "id": test_id,
        "category": category,
        "lane": lane,
        "dataset": dataset,
        "horizon_sessions": int(horizon),
        "hypothesis": hypothesis,
        "metric": metric_label,
        "condition_high": condition_high,
        "condition_low": condition_low,
        "high_mean": round(float(mh), 6),
        "low_mean": round(float(ml), 6),
        "effect": round(effect, 6),
        "t_nw": round(t_stat, 4),
        "p_value": float(p_val),
        "episodes_high": int(nh),
        "episodes_low": int(nl),
        "independent_episodes": int(min(nh, nl)),
        "split_half_consistent": split_consistent,
        "split_half": half_details,
    }


def _evaluate_paired_series(
    *,
    test_id: str,
    category: str,
    lane: str,
    dataset: str,
    horizon: int,
    hypothesis: str,
    series: pd.Series,
    metric_label: str,
    null_mean: float = 0.0,
    min_episodes: int = 20,
) -> dict[str, Any] | None:
    """Evaluate a single thinned date-indexed spread/correlation series against null_mean."""
    s = (series - null_mean).dropna().sort_index()
    thinned = s.loc[_thin_dates(s.index, horizon)]
    n = len(thinned)
    if n < min_episodes:
        return None
    mean_eff, t_stat, _ = EV.newey_west_t(thinned.to_numpy(dtype=float))
    if not (math.isfinite(mean_eff) and math.isfinite(t_stat)):
        return None
    p_val = EV.normal_p(t_stat)

    mid = max(5, n // 2)
    s1, s2 = thinned.iloc[:mid], thinned.iloc[mid:]
    split_consistent = False
    half_details = {}
    if len(s1) >= 5 and len(s2) >= 5:
        m1, t1, _ = EV.newey_west_t(s1.to_numpy(dtype=float))
        m2, t2, _ = EV.newey_west_t(s2.to_numpy(dtype=float))
        if math.isfinite(t1) and math.isfinite(t2):
            split_consistent = bool((m1 * m2 > 0) and abs(t1) >= 1.5 and abs(t2) >= 1.5)
            half_details = {"half1_diff": round(m1, 6), "half1_t": round(t1, 3), "half2_diff": round(m2, 6), "half2_t": round(t2, 3)}

    return {
        "id": test_id,
        "category": category,
        "lane": lane,
        "dataset": dataset,
        "horizon_sessions": int(horizon),
        "hypothesis": hypothesis,
        "metric": metric_label,
        "condition_high": "top_decile_or_active",
        "condition_low": "bottom_decile_or_baseline",
        "high_mean": round(float(mean_eff + null_mean), 6),
        "low_mean": round(float(null_mean), 6),
        "effect": round(float(mean_eff), 6),
        "t_nw": round(float(t_stat), 4),
        "p_value": float(p_val),
        "episodes_high": int(n),
        "episodes_low": int(n),
        "independent_episodes": int(n),
        "split_half_consistent": split_consistent,
        "split_half": half_details,
    }


def _volatility_discoveries(sb: pd.DataFrame) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    spy = sb[sb["ticker"] == "SPY"].set_index("d").sort_index()
    if spy.empty:
        return out

    for h in (5, 21):
        ret_col, z_col = f"y{h}", f"z{h}"
        if ret_col not in spy.columns or z_col not in spy.columns:
            continue
        abs_y = spy[ret_col].abs()
        abs_z = spy[z_col].abs()

        if "mac_VIXCLS" in spy.columns:
            vix = spy["mac_VIXCLS"]
            rec = _evaluate_difference_series(
                test_id=f"vol_spy_vix_gt25_vs_lt15_abs_y{h}",
                category="volatility_structure",
                lane="macro",
                dataset="sandbox_v1",
                horizon=h,
                hypothesis=f"SPY {h}-session absolute return is larger when VIX > 25 than when VIX < 15.",
                condition_high="mac_VIXCLS > 25",
                condition_low="mac_VIXCLS < 15",
                series_high=abs_y[vix > 25],
                series_low=abs_y[vix < 15],
                metric_label=f"mean_abs_return_{h}s",
            )
            if rec:
                out.append(rec)

            rec_z = _evaluate_difference_series(
                test_id=f"vol_spy_vix_gt25_vs_lt15_std_z{h}",
                category="volatility_structure",
                lane="macro",
                dataset="sandbox_v1",
                horizon=h,
                hypothesis=f"Even after scaling by sigma_v2, SPY {h}-session standardized move |z{h}| shifts when VIX > 25 vs < 15.",
                condition_high="mac_VIXCLS > 25",
                condition_low="mac_VIXCLS < 15",
                series_high=abs_z[vix > 25],
                series_low=abs_z[vix < 15],
                metric_label=f"mean_abs_z_{h}s",
            )
            if rec_z:
                out.append(rec_z)

        if "mac_VIXCLS" in spy.columns and "mac_VXVCLS" in spy.columns:
            ratio = spy["mac_VIXCLS"] / spy["mac_VXVCLS"].where(spy["mac_VXVCLS"] > 0)
            rec_ts = _evaluate_difference_series(
                test_id=f"vol_term_inverted_vs_contango_abs_y{h}",
                category="volatility_structure",
                lane="macro",
                dataset="sandbox_v1",
                horizon=h,
                hypothesis=f"Inverted VIX/VIX3M term structure (> 1.02) precedes larger SPY {h}s moves than contango (< 0.98).",
                condition_high="VIX/VIX3M > 1.02",
                condition_low="VIX/VIX3M < 0.98",
                series_high=abs_y[ratio > 1.02],
                series_low=abs_y[ratio < 0.98],
                metric_label=f"mean_abs_return_{h}s",
            )
            if rec_ts:
                out.append(rec_ts)

            rec_ts_dir = _evaluate_difference_series(
                test_id=f"vol_term_inverted_vs_contango_mean_y{h}",
                category="volatility_structure",
                lane="macro",
                dataset="sandbox_v1",
                horizon=h,
                hypothesis=f"SPY mean {h}-session directional return differs under inverted VIX/VIX3M (> 1.02) vs contango (< 0.98).",
                condition_high="VIX/VIX3M > 1.02",
                condition_low="VIX/VIX3M < 0.98",
                series_high=spy[ret_col][ratio > 1.02],
                series_low=spy[ret_col][ratio < 0.98],
                metric_label=f"mean_return_{h}s",
            )
            if rec_ts_dir:
                out.append(rec_ts_dir)
    return out


def _sector_discoveries(sb: pd.DataFrame) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    spy = sb[sb["ticker"] == "SPY"].set_index("d")
    if spy.empty or "y21" not in spy.columns:
        return out
    for sym in ("QQQ", "IWM", "XLE", "XLF", "XLK", "XLU"):
        sub = sb[sb["ticker"] == sym].set_index("d").sort_index()
        if sub.empty or "y21" not in sub.columns or "mac_T10Y2Y" not in sub.columns or "mac_VIXCLS" not in sub.columns:
            continue
        rel = sub["y21"] - spy["y21"].reindex(sub.index)
        vix = sub["mac_VIXCLS"]
        rec_vol = _evaluate_difference_series(
            test_id=f"sector_{sym.lower()}_vix_stress_abs_y21",
            category="sector_behavior",
            lane="macro",
            dataset="sandbox_v1",
            horizon=21,
            hypothesis=f"{sym} 21-session return magnitude expands sharply during elevated VIX (> 25 vs < 15).",
            condition_high="mac_VIXCLS > 25",
            condition_low="mac_VIXCLS < 15",
            series_high=sub["y21"].abs()[vix > 25],
            series_low=sub["y21"].abs()[vix < 15],
            metric_label="mean_abs_return_21s",
        )
        if rec_vol:
            out.append(rec_vol)

        curve = sub["mac_T10Y2Y"]
        rec_curve = _evaluate_difference_series(
            test_id=f"sector_{sym.lower()}_rel_spy_inverted_curve_y21",
            category="sector_behavior",
            lane="macro",
            dataset="sandbox_v1",
            horizon=21,
            hypothesis=f"{sym} relative 21-session performance vs SPY shifts under an inverted yield curve (T10Y2Y < 0 vs >= 0.5).",
            condition_high="mac_T10Y2Y < 0",
            condition_low="mac_T10Y2Y >= 0.5",
            series_high=rel[curve < 0],
            series_low=rel[curve >= 0.5],
            metric_label="mean_rel_return_vs_spy_21s",
        )
        if rec_curve:
            out.append(rec_curve)
    return out


def _economic_discoveries(sb: pd.DataFrame) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    for sym, label in (("SPY", "US large-cap equity (SPY)"), ("IWM", "US small-cap equity (IWM)"), ("XLF", "Financials (XLF)"), ("CMD_WTI", "WTI crude oil"), ("FX_DOLLAR", "Trade-weighted US dollar")):
        sub = sb[sb["ticker"] == sym].set_index("d").sort_index()
        if sub.empty or "y21" not in sub.columns:
            continue
        if "mac_BAA10Y" in sub.columns:
            q_hi = float(sub["mac_BAA10Y"].quantile(0.75))
            q_lo = float(sub["mac_BAA10Y"].quantile(0.25))
            rec_mag = _evaluate_difference_series(
                test_id=f"econ_credit_{sym.lower()}_wide_vs_tight_abs_y21",
                category="economic_relationships",
                lane="cross_asset",
                dataset="sandbox_v1",
                horizon=21,
                hypothesis=f"{label} 21-session return magnitude increases when Moody's BAA-10Y credit spreads are in top vs bottom quartile.",
                condition_high=f"mac_BAA10Y >= {q_hi:.2f}",
                condition_low=f"mac_BAA10Y <= {q_lo:.2f}",
                series_high=sub["y21"].abs()[sub["mac_BAA10Y"] >= q_hi],
                series_low=sub["y21"].abs()[sub["mac_BAA10Y"] <= q_lo],
                metric_label="mean_abs_return_21s",
            )
            if rec_mag:
                out.append(rec_mag)

        if "mac_DGS10_chg21" in sub.columns:
            chg = sub["mac_DGS10_chg21"]
            rec_rate = _evaluate_difference_series(
                test_id=f"econ_dgs10_shock_{sym.lower()}_y21",
                category="economic_relationships",
                lane="cross_asset",
                dataset="sandbox_v1",
                horizon=21,
                hypothesis=f"{label} 21-session forward return shifts following sharp 10Y yield surges (>= +0.25pp vs <= -0.25pp).",
                condition_high="mac_DGS10_chg21 >= 0.25",
                condition_low="mac_DGS10_chg21 <= -0.25",
                series_high=sub["y21"][chg >= 0.25],
                series_low=sub["y21"][chg <= -0.25],
                metric_label="mean_return_21s",
            )
            if rec_rate:
                out.append(rec_rate)
    return out


def _cross_asset_discoveries(sb: pd.DataFrame) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    out: list[dict[str, Any]] = []
    piv_r1 = sb.pivot(index="d", columns="ticker", values="r1").sort_index()
    vix_by_date = sb.groupby("d")["mac_VIXCLS"].first() if "mac_VIXCLS" in sb.columns else pd.Series(dtype=float)
    cols = [c for c in CORR_ASSETS if c in piv_r1.columns]

    matrices: dict[str, dict[str, dict[str, float | None]]] = {}
    if not vix_by_date.empty and cols:
        for reg_name, mask in (("calm_vix_lt15", vix_by_date < 15), ("stressed_vix_gt25", vix_by_date > 25), ("all_pre_holdout", vix_by_date.notna())):
            dates = mask[mask].index
            corr = piv_r1.loc[piv_r1.index.intersection(dates), cols].corr()
            matrices[reg_name] = {
                a: {b: (round(float(corr.loc[a, b]), 4) if pd.notna(corr.loc[a, b]) else None) for b in cols}
                for a in cols
            }

    # Test regime shift in rolling 21-day realized correlation vs SPY
    if "SPY" in piv_r1.columns and not vix_by_date.empty:
        for other in ("XLF", "XLK", "IWM", "XLU", "CMD_WTI", "FX_USDJPY", "FX_DOLLAR"):
            if other not in piv_r1.columns:
                continue
            rc = piv_r1["SPY"].rolling(21, min_periods=15).corr(piv_r1[other])
            vix_aligned = vix_by_date.reindex(rc.index)
            rec = _evaluate_difference_series(
                test_id=f"xa_corr_shift_spy_{other.lower()}_vix25_vs_15",
                category="cross_asset_dependencies",
                lane="cross_asset",
                dataset="sandbox_v1",
                horizon=21,
                hypothesis=f"21-session realized correlation between SPY and {other} shifts during stressed VIX (> 25) vs calm (< 15).",
                condition_high="mac_VIXCLS > 25",
                condition_low="mac_VIXCLS < 15",
                series_high=rc[vix_aligned > 25],
                series_low=rc[vix_aligned < 15],
                metric_label="rolling_corr_21s",
            )
            if rec:
                out.append(rec)

    return out, matrices


def _stock_panel_discoveries(pit: pd.DataFrame) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    if pit.empty:
        return out
    df = pit.copy()
    if "vol21" in df.columns and "vol63" in df.columns:
        df["vol_ratio"] = df["vol21"] / df["vol63"].where(df["vol63"] > 0)

    specs: list[tuple[str, str, str, str, int]] = [
        ("pit_vol21_vs_abs_z5", "vol21", "z5_abs", "Higher trailing 21d stock volatility expands standardized 5s surprise tails |z5|.", 5),
        ("pit_vol_ratio_vs_abs_z5", "vol_ratio", "z5_abs", "Volatility expansion ratio (vol21/vol63) changes 5s standardized surprise magnitude |z5|.", 5),
        ("pit_dv_trend_vs_abs_z5", "dv_trend", "z5_abs", "Abnormal dollar-volume trend increases 5s standardized move dispersion |z5|.", 5),
        ("pit_vol21_vs_y5_dm_dir", "vol21", "y5_dm", "Trailing 21d volatility predicts cross-sectional 5s excess direction (y5_dm).", 5),
        ("pit_dv_trend_vs_y5_dm_dir", "dv_trend", "y5_dm", "Dollar-volume trend predicts cross-sectional 5s excess direction (y5_dm).", 5),
        ("pit_wiki_pv_vs_abs_z5", "wiki_pv", "z5_abs", "Wikipedia pageview level relates to standardized 5s stock move dispersion |z5|.", 5),
        ("pit_wiki_pv_vs_y5_dm_dir", "wiki_pv", "y5_dm", "Wikipedia pageview level predicts 5s cross-sectional excess return direction (y5_dm).", 5),
    ]
    if "z5" in df.columns:
        df["z5_abs"] = df["z5"].abs()

    for test_id, feat, target_col, hyp, h in specs:
        if feat not in df.columns or target_col not in df.columns:
            continue
        sub = df[["d", "ticker", feat, target_col]].dropna().rename(columns={feat: "score", target_col: "ret"})
        if sub.empty:
            continue
        spread_s = EV.per_date(sub, EV.spread, min_names=20)
        rec = _evaluate_paired_series(
            test_id=test_id,
            category="stock_panel_behavior",
            lane="stock",
            dataset="pit_v4",
            horizon=h,
            hypothesis=hyp,
            series=spread_s,
            metric_label=f"top_minus_bottom_decile_{target_col}",
            null_mean=0.0,
            min_episodes=15,
        )
        if rec:
            out.append(rec)
    return out


def _apply_multiple_testing_verdicts(discoveries: list[dict[str, Any]]) -> list[dict[str, Any]]:
    if not discoveries:
        return []
    pvals = {d["id"]: float(d["p_value"]) for d in discoveries}
    holm_adj = EV.holm(pvals)
    bh_adj = EV.benjamini_hochberg(pvals)
    final: list[dict[str, Any]] = []
    for d in discoveries:
        ph = float(holm_adj.get(d["id"], 1.0))
        pbh = float(bh_adj.get(d["id"], 1.0))
        indep = int(d["independent_episodes"])
        split_ok = bool(d["split_half_consistent"])
        if ph < 0.05 and indep >= 30 and split_ok:
            verdict = "supported"
        elif d["p_value"] < 0.05:
            verdict = "tentative"
        else:
            verdict = "not_supported"
        final.append({
            **d,
            "p_value": round(float(d["p_value"]), 8),
            "p_holm": round(ph, 8),
            "p_bh": round(pbh, 8),
            "verdict": verdict,
        })
    final.sort(key=lambda x: ({"supported": 0, "tentative": 1, "not_supported": 2}[x["verdict"]], x["p_holm"], -abs(x["t_nw"])))
    return final


def discover_from_frames(
    sandbox_df: pd.DataFrame,
    pit_df: pd.DataFrame | None = None,
    *,
    sandbox_holdout_start: str,
    pit_lock_from: str = LR.LOCK_FROM,
    sandbox_hash: str = "unknown",
    pit_hash: str = "unknown",
) -> dict[str, Any]:
    """Run all discovery scans strictly over pre-holdout slices of provided panels."""
    sb = sandbox_df[sandbox_df["d"] < sandbox_holdout_start].copy()
    pit = pit_df[pit_df["d"] < pit_lock_from].copy() if pit_df is not None else pd.DataFrame()

    raw_items: list[dict[str, Any]] = []
    raw_items.extend(_volatility_discoveries(sb))
    raw_items.extend(_sector_discoveries(sb))
    raw_items.extend(_economic_discoveries(sb))
    xa_items, corr_matrices = _cross_asset_discoveries(sb)
    raw_items.extend(xa_items)
    if not pit.empty:
        raw_items.extend(_stock_panel_discoveries(pit))

    discoveries = _apply_multiple_testing_verdicts(raw_items)
    by_verdict = {v: sum(1 for d in discoveries if d["verdict"] == v) for v in ("supported", "tentative", "not_supported")}
    by_category = {c: sum(1 for d in discoveries if d["category"] == c) for c in sorted(VALID_CATEGORIES)}

    return {
        "contract": CONTRACT,
        "generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "governance": {
            "holdout_used": False,
            "agent_holdout_access": "forbidden",
            "sandbox_holdout_start": sandbox_holdout_start,
            "pit_lock_from": pit_lock_from,
            "multiple_testing_adjustment": "Holm-Bonferroni & Benjamini-Hochberg across all tested discovery hypotheses",
            "verdict_rule": "supported requires p_holm < 0.05 AND independent_episodes >= 30 AND split_half_consistent; tentative requires unadjusted p < 0.05; else not_supported",
        },
        "datasets": {
            "sandbox_v1": {
                "dataset_hash": sandbox_hash,
                "pre_holdout_rows": int(len(sb)),
                "pre_holdout_first": str(sb["d"].min()) if not sb.empty else None,
                "pre_holdout_last": str(sb["d"].max()) if not sb.empty else None,
            },
            "pit_v4": {
                "dataset_hash": pit_hash,
                "pre_holdout_rows": int(len(pit)),
                "pre_holdout_first": str(pit["d"].min()) if not pit.empty else None,
                "pre_holdout_last": str(pit["d"].max()) if not pit.empty else None,
            },
        },
        "summary": {
            "total_hypotheses_tested": len(discoveries),
            "by_verdict": by_verdict,
            "by_category": by_category,
        },
        "cross_asset_correlations": corr_matrices,
        "discoveries": discoveries,
        "limitations": [
            "All statistics come exclusively from pre-holdout data (sandbox_v1 < 2023-12-01; pit_v4 < 2026-05-28).",
            "High correlation or conditional dispersion differences establish empirical co-movement, not causality.",
            "Unadjusted historical macro series (e.g. DTWEXBGS early backfill) inherit sandbox_v1 manifest caveats.",
        ],
    }


def run_discovery(
    *,
    datasets_root: Path | None = None,
    out_path: Path = FINDINGS_FILE,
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

    payload = discover_from_frames(
        sb_df,
        pit_df,
        sandbox_holdout_start=sb_data.holdout_start,
        pit_lock_from=LR.LOCK_FROM,
        sandbox_hash=sb_man["content_sha256"],
        pit_hash=pit_hash,
    )
    payload["artifact_sha256"] = sha256_hex(canonical(payload["discoveries"]))
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(payload, indent=1), encoding="utf-8")
    _cached_discoveries.cache_clear()
    return payload


@lru_cache(maxsize=1)
def _cached_discoveries(path_str: str) -> dict[str, Any] | None:
    p = Path(path_str)
    if not p.exists():
        return None
    return json.loads(p.read_text(encoding="utf-8"))


def load_discoveries(
    *,
    category: str | None = None,
    verdict: str | None = None,
    lane: str | None = None,
    limit: int = 100,
    findings_path: Path = FINDINGS_FILE,
) -> dict[str, Any]:
    """Read-only API projection of packaged empirical discoveries."""
    lim = max(1, min(200, int(limit)))
    if category and category not in VALID_CATEGORIES:
        raise ValueError(f"invalid category {category!r}; expected {sorted(VALID_CATEGORIES)}")
    if verdict and verdict not in VALID_VERDICTS:
        raise ValueError(f"invalid verdict {verdict!r}; expected {sorted(VALID_VERDICTS)}")
    if lane and lane not in VALID_LANES:
        raise ValueError(f"invalid lane {lane!r}; expected {sorted(VALID_LANES)}")

    data = _cached_discoveries(str(findings_path))
    if data is None:
        return {
            "contract": CONTRACT,
            "status": "unavailable",
            "discoveries": [],
            "summary": {"total_hypotheses_tested": 0, "by_verdict": {}, "by_category": {}},
            "governance": {"holdout_used": False, "agent_holdout_access": "forbidden", "pit_lock_from": LR.LOCK_FROM},
        }

    items = list(data.get("discoveries") or [])
    if category:
        items = [x for x in items if x.get("category") == category]
    if verdict:
        items = [x for x in items if x.get("verdict") == verdict]
    if lane:
        items = [x for x in items if x.get("lane") == lane]

    return {
        **data,
        "status": "available",
        "filters": {"category": category, "verdict": verdict, "lane": lane, "limit": lim},
        "filtered_count": len(items),
        "discoveries": items[:lim],
    }


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    sub = ap.add_subparsers(dest="cmd", required=True)
    run_p = sub.add_parser("run", help="Execute pre-holdout discovery scan on local datasets and write packaged artifact")
    run_p.add_argument("--out", type=Path, default=FINDINGS_FILE)
    args = ap.parse_args(argv)
    if args.cmd == "run":
        res = run_discovery(out_path=args.out)
        print(json.dumps({"contract": res["contract"], "summary": res["summary"], "out": str(args.out)}, indent=2))
        return 0
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
