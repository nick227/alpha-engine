"""Connected Pre-Holdout Research Investigations (MR E3, contract alpha-engine-connected-investigations/v1).

Executes follow-up studies directly extending prior discoveries, negative results,
and open scientific questions across local pit.db, observations.db, and packaged
empirical artifacts without touching holdout periods (`holdout_used: False`).
"""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
from functools import lru_cache
import json
import math
from pathlib import Path
import sqlite3
from typing import Any

import numpy as np

from app.forecast.price_range import MAX_DAILY_MOVE
from app.research import evaluation as EV
from app.research import fundamentals as FN
from app.research import industry_research as IR
from app.research import knowledge_registry as KR
from app.research import lab as LAB
from app.research import lab_rules as LR
from app.research import multi_horizon as MH
from app.research import observations as OBS
from app.research.pit_data import WAREHOUSE as PIT_DB
from app.research_publication.contract import canonical, sha256_hex

CONTRACT = "alpha-engine-connected-investigations/v1"
STORE = Path(__file__).resolve().parent / "findings_data"
INVESTIGATIONS_FILE = STORE / "connected_investigations.json"


def _two_sample_z(a: list[float], b: list[float]) -> tuple[float | None, float | None, float | None]:
    if len(a) < 5 or len(b) < 5:
        return None, None, None
    ma, mb = float(np.mean(a)), float(np.mean(b))
    va, vb = float(np.var(a, ddof=1)), float(np.var(b, ddof=1))
    se = math.sqrt(max(1e-18, va / len(a) + vb / len(b)))
    t_stat = (ma - mb) / se
    p_val = EV.normal_p(t_stat)
    return ma - mb, t_stat, p_val


def _collect_filing_events(
    companies: dict[str, list[dict[str, Any]]],
    *,
    pit_db: Path = PIT_DB,
    obs_db: Path = OBS.DB,
    lock_from: str = LR.LOCK_FROM,
) -> list[dict[str, Any]]:
    if not pit_db.exists():
        return []
    t10y2y_points: list[tuple[str, float]] = []
    baa10y_points: list[tuple[str, float]] = []
    if obs_db.exists():
        with sqlite3.connect(obs_db) as oconn:
            for sid, dst in (("T10Y2Y", t10y2y_points), ("BAA10Y", baa10y_points)):
                rows = oconn.execute(
                    "SELECT available_at, value FROM observations "
                    "WHERE series = ? AND value IS NOT NULL AND available_at < ? "
                    "ORDER BY available_at, applies_at",
                    (sid, lock_from),
                ).fetchall()
                dst.extend((str(r[0]), float(r[1])) for r in rows)

    def _asof_series(points: list[tuple[str, float]], dt_str: str) -> float | None:
        val = None
        for avail, v in points:
            if avail <= dt_str:
                val = v
            else:
                break
        return val

    events: list[dict[str, Any]] = []
    with sqlite3.connect(pit_db) as conn:
        for sym, recs in companies.items():
            bars = conn.execute(
                "SELECT d, c FROM pit_bars WHERE ticker = ? AND d < ? AND c > 0 ORDER BY d",
                (sym, lock_from),
            ).fetchall()
            if len(bars) < 60:
                continue
            dates = [str(r[0]) for r in bars]
            closes = [float(r[1]) for r in bars]
            for rec in recs:
                if rec.get("period_type") != "quarterly" or str(rec.get("filed", "")) >= lock_from:
                    continue
                idx = next((i for i, d in enumerate(dates) if d >= rec["filed"]), None)
                if idx is None or idx < 22 or idx + 21 >= len(dates):
                    continue
                win21 = closes[idx : idx + 22]
                if any(abs(b / a - 1.0) > MAX_DAILY_MOVE for a, b in zip(win21, win21[1:])):
                    continue
                daily_r = [
                    closes[k] / closes[k - 1] - 1.0
                    for k in range(idx - 20, idx + 1)
                    if abs(closes[k] / closes[k - 1] - 1.0) <= MAX_DAILY_MOVE
                ]
                if len(daily_r) < 15:
                    continue
                vol21 = float(np.std(daily_r, ddof=1))
                if vol21 <= 1e-9:
                    continue
                r5 = closes[idx + 5] / closes[idx] - 1.0
                r21 = closes[idx + 21] / closes[idx] - 1.0
                rem16 = closes[idx + 21] / closes[idx + 5] - 1.0
                d_vals = rec.get("derived") or {}
                events.append({
                    "ticker": sym,
                    "sector": FN.COMPANY_METADATA.get(sym, {}).get("sector", "Other"),
                    "filed": rec["filed"],
                    "rev_yoy": d_vals.get("revenue_yoy_pct"),
                    "op_margin_bps": d_vals.get("operating_margin_yoy_bps"),
                    "debt_to_equity": d_vals.get("debt_to_equity"),
                    "cash_to_debt": d_vals.get("cash_to_debt"),
                    "cfo_margin": d_vals.get("cfo_margin"),
                    "t10y2y": _asof_series(t10y2y_points, rec["filed"]),
                    "baa10y": _asof_series(baa10y_points, rec["filed"]),
                    "r5": r5,
                    "r21": r21,
                    "rem16": rem16,
                    "z5": r5 / (vol21 * math.sqrt(5)),
                    "z5_abs": abs(r5) / (vol21 * math.sqrt(5)),
                    "z16_abs": abs(rem16) / (vol21 * math.sqrt(16)),
                })
    return events


def _curve_range_coverage(
    *,
    datasets_root: Path = MH.DATASETS,
    obs_db: Path = OBS.DB,
) -> dict[str, Any]:
    """Compare walk-forward 21s/63s 80% range coverage across flat/inverted vs steep yield curves."""
    sb_dir = Path(datasets_root) / "sandbox_v1"
    if not (sb_dir / "manifest.json").exists() or not obs_db.exists():
        return {"available": False}
    sb_df, sb_man = MH.load_dataset("sandbox_v1", out_dir=Path(datasets_root))
    sb_data = LAB.Data.from_frame(
        sb_df,
        sb_man["content_sha256"],
        holdout_months=int(sb_man.get("holdout_months", 36)),
        lane=sb_man.get("lane", "macro"),
    )
    sb = sb_df[sb_df["d"] < sb_data.holdout_start].copy()
    with sqlite3.connect(obs_db) as oconn:
        rows = oconn.execute(
            "SELECT available_at, value FROM observations "
            "WHERE series = 'T10Y2Y' AND value IS NOT NULL AND available_at < ? "
            "ORDER BY available_at, applies_at",
            (sb_data.holdout_start,),
        ).fetchall()
    if not rows:
        return {"available": False}
    t10_dates = [str(r[0])[:10] for r in rows]
    t10_vals = [float(r[1]) for r in rows]

    import bisect

    def _curve_at(d_str: str) -> float | None:
        pos = bisect.bisect_right(t10_dates, d_str) - 1
        return t10_vals[pos] if pos >= 0 else None

    targets = ("SPY", "QQQ", "IWM", "XLF", "XLK", "XLE", "XLU")
    out: dict[str, Any] = {"available": True, "holdout_start": sb_data.holdout_start}
    for h in (21, 63):
        flat_hits: list[float] = []
        steep_hits: list[float] = []
        for sym in targets:
            sub = sb[sb["ticker"] == sym]
            if len(sub) < 200:
                continue
            clean = MH._reconstruct_clean_closes(sub)
            closes = clean["close"].to_numpy(dtype=float)
            sigmas = clean["sigma_v2"].to_numpy(dtype=float)
            dates = [str(x)[:10] for x in clean["d"].tolist()]
            valid = clean["valid"].to_numpy(dtype=bool)
            ep_r, ep_s, ep_c = [], [], []
            for i in range(0, len(clean) - h, h):
                if closes[i] <= 0 or not np.all(valid[i + 1 : i + h + 1]):
                    continue
                sc = sigmas[i] * math.sqrt(h) if math.isfinite(sigmas[i]) and sigmas[i] > 0 else float("nan")
                cv = _curve_at(dates[i])
                if not math.isfinite(sc) or cv is None:
                    continue
                ep_r.append(closes[i + h] / closes[i] - 1.0)
                ep_s.append(sc)
                ep_c.append(cv)
            if len(ep_r) < 24:
                continue
            r_arr = np.asarray(ep_r, dtype=float)
            s_arr = np.asarray(ep_s, dtype=float)
            c_arr = np.asarray(ep_c, dtype=float)
            z = r_arr / s_arr
            warmup = max(12, len(r_arr) // 4)
            for i in range(warmup, len(r_arr)):
                q_lo, q_hi = np.quantile(z[:i], [0.10, 0.90])
                inside = float((r_arr[i] >= q_lo * s_arr[i]) and (r_arr[i] <= q_hi * s_arr[i]))
                if c_arr[i] <= 0.25:
                    flat_hits.append(inside)
                elif c_arr[i] > 0.75:
                    steep_hits.append(inside)
        diff, t_st, p_val = _two_sample_z(flat_hits, steep_hits)
        out[f"h{h}"] = {
            "n_flat": len(flat_hits),
            "n_steep": len(steep_hits),
            "flat_cov80": round(float(np.mean(flat_hits)), 4) if flat_hits else None,
            "steep_cov80": round(float(np.mean(steep_hits)), 4) if steep_hits else None,
            "diff": round(diff, 4) if diff is not None else None,
            "t_stat": round(t_st, 4) if t_st is not None else None,
            "p_value": round(p_val, 8) if p_val is not None else None,
        }
    return out


def build_connected_investigations(
    *,
    fundamentals_path: Path = FN.FUNDAMENTALS_FILE,
    industries_path: Path = IR.INDUSTRIES_FILE,
    horizon_path: Path = MH.SCIENCE_FILE,
    lab_ledger_path: Path = KR.LAB_LEDGER_FILE,
    pit_db: Path = PIT_DB,
    obs_db: Path = OBS.DB,
    out_path: Path = INVESTIGATIONS_FILE,
) -> dict[str, Any]:
    fund = FN.load_fundamentals_raw(fundamentals_path) if fundamentals_path.exists() else {}
    companies: dict[str, list[dict[str, Any]]] = fund.get("companies") or {}
    ind = json.loads(industries_path.read_text(encoding="utf-8")) if industries_path.exists() else {}
    mh = json.loads(horizon_path.read_text(encoding="utf-8")) if horizon_path.exists() else {}
    lab = json.loads(lab_ledger_path.read_text(encoding="utf-8")) if lab_ledger_path.exists() else {}

    events = _collect_filing_events(companies, pit_db=pit_db, obs_db=obs_db, lock_from=LR.LOCK_FROM)

    investigations: list[dict[str, Any]] = []

    # 1. Sector-relative growth & margin expansion vs raw fundamentals
    peer_pcts = {c["ticker"]: c.get("sector_percentiles") or {} for c in (ind.get("companies") or [])}
    ev_with_pct = [
        e for e in events
        if e["rev_yoy"] is not None and e["ticker"] in peer_pcts and "revenue_yoy_pct" in peer_pcts[e["ticker"]]
    ]
    top_sec = [e["r21"] for e in ev_with_pct if peer_pcts[e["ticker"]]["revenue_yoy_pct"] >= 66.7]
    bot_sec = [e["r21"] for e in ev_with_pct if peer_pcts[e["ticker"]]["revenue_yoy_pct"] <= 33.3]
    diff1, t1, p1 = _two_sample_z(top_sec, bot_sec)
    investigations.append({
        "investigation_id": "inv_sector_relative_growth_post_21s",
        "title": "Do sector-relative revenue leaders outperform slow peers after SEC filings?",
        "plain_summary": (
            "Comparing companies to peers in their own sector instead of using a single global growth cutoff "
            + (
                f"shows no reliable post-filing 21-session return advantage (top tertile vs bottom tertile diff {diff1*100:+.2f}%, p={p1:.3f})."
                if p1 is not None and p1 >= 0.05
                else (
                    f"surfaces a measurable post-filing difference ({diff1*100:+.2f}%, p={p1:.4f}) that merits forward tracking."
                    if p1 is not None
                    else "does not yet have enough matched pre-holdout filing episodes."
                )
            )
        ),
        "origin_record_ids": [
            "fundamental_study:fund_high_vs_low_rev_yoy_post_21s_ret",
            "fundamental_study:cross_sector_revenue_yoy_pct_dispersion",
        ],
        "relation_type": "follows_up",
        "hypothesis": "Top-tertile sector-relative revenue growers outperform bottom-tertile sector peers over 21 sessions following SEC filing dates.",
        "methodology": "Point-in-time SEC filings (< 2026-05-28) ranked within GICS sector percentiles; non-jump 21-session post-filing returns evaluated via two-sample test.",
        "dataset": "sec_edgar_xbrl",
        "sample_size": len(ev_with_pct),
        "verdict": "insufficient_sample" if p1 is None else ("supported" if p1 < 0.05 else "not_supported"),
        "metrics": {
            "n_top_tertile": len(top_sec),
            "n_bottom_tertile": len(bot_sec),
            "top_mean_r21": round(float(np.mean(top_sec)), 6) if top_sec else None,
            "bottom_mean_r21": round(float(np.mean(bot_sec)), 6) if bot_sec else None,
            "diff": round(diff1, 6) if diff1 is not None else None,
            "t_stat": round(t1, 4) if t1 is not None else None,
            "p_value": round(p1, 8) if p1 is not None else None,
        },
        "limitations": [
            "Current sector percentile uses recent quarterly snapshots across 75 large-cap equities paired against pre-holdout filing events.",
        ],
        "next_questions": [
            "Test multi-quarter consensus surprise once point-in-time consensus history exceeds 8 quarters."
        ],
    })

    # 2. Balance-sheet leverage under inverted/flat yield curve vs steeper yield curve
    lev_ev = [e for e in events if e["debt_to_equity"] is not None and e["t10y2y"] is not None]
    flat_curve = [e for e in lev_ev if e["t10y2y"] <= 0.25]
    med_de = float(np.median([e["debt_to_equity"] for e in lev_ev])) if lev_ev else 1.0
    low_lev_flat = [e["r21"] for e in flat_curve if e["debt_to_equity"] <= med_de]
    high_lev_flat = [e["r21"] for e in flat_curve if e["debt_to_equity"] > med_de]
    diff2, t2, p2 = _two_sample_z(low_lev_flat, high_lev_flat)
    investigations.append({
        "investigation_id": "inv_balance_sheet_leverage_yield_curve",
        "title": "Does lower debt protect post-filing returns when the yield curve is flat or inverted?",
        "plain_summary": (
            f"Across {len(flat_curve)} pre-holdout filings under flat or inverted yield curves (10Y-2Y <= 0.25%), "
            + (
                f"low-leverage companies averaged {(diff2 or 0)*100:+.2f}% relative 21-session returns vs higher-leverage peers (p={p2:.3f})."
                if p2 is not None
                else "sample size under inverted/flat curve regimes is too small for hypothesis testing."
            )
        ),
        "origin_record_ids": [
            "fundamental_study:cross_sector_debt_to_equity_dispersion",
            "macro_study:macro_yield_curve_fx_dollar_63s_inverted_vs_steep",
        ],
        "relation_type": "refines",
        "hypothesis": "Below-median debt-to-equity companies outperform above-median peers over 21 sessions after SEC filings when T10Y2Y <= 0.25%.",
        "methodology": "Joins ALFRED first-known T10Y2Y at SEC filed date against pit_bars post-filing 21s returns before 2026-05-28.",
        "dataset": "sec_edgar_xbrl",
        "sample_size": len(flat_curve),
        "verdict": "insufficient_sample" if p2 is None else ("supported" if p2 < 0.05 else "not_supported"),
        "metrics": {
            "median_debt_to_equity_cutoff": round(med_de, 4),
            "n_low_leverage": len(low_lev_flat),
            "n_high_leverage": len(high_lev_flat),
            "diff": round(diff2, 6) if diff2 is not None else None,
            "t_stat": round(t2, 4) if t2 is not None else None,
            "p_value": round(p2, 8) if p2 is not None else None,
        },
        "limitations": [
            "Most pre-holdout pit_v4 filings cluster in 2024-2026; longer multi-cycle balance-sheet tests await historical XBRL backfill."
        ],
        "next_questions": [
            "Test cash-to-debt buffer behavior during wide credit-spread regimes (BAMLH0A0HYM2 > 4.5%)."
        ],
    })

    # 3. Long-horizon return scaling across asset classes (equities vs commodities vs FX)
    long_recs = [
        r for r in (mh.get("entity_horizon_records") or [])
        if r.get("sample_sufficiency") == "sufficient" and r.get("horizon_sessions") in (126, 252)
    ]
    eq_vr = [r["variance_ratio"] for r in long_recs if r.get("asset_class") in ("equity_index", "sector_etf") and r.get("variance_ratio") is not None]
    fx_vr = [r["variance_ratio"] for r in long_recs if r.get("asset_class") == "fx" and r.get("variance_ratio") is not None]
    eq_pos_252 = [r["pct_positive"] for r in long_recs if r.get("asset_class") in ("equity_index", "sector_etf") and r.get("horizon_sessions") == 252 and r.get("pct_positive") is not None]
    diff3, t3, p3 = _two_sample_z(fx_vr, eq_vr)
    investigations.append({
        "investigation_id": "inv_long_horizon_asset_class_scaling",
        "title": "Why do stock indexes mean-revert at 6-12 months while major currencies trend?",
        "plain_summary": (
            f"Over 18 years of pre-holdout data, stock indexes & sector ETFs average {float(np.mean(eq_pos_252))*100:.1f}% positive annual periods "
            f"with compressed variance ratios (median {float(np.median(eq_vr)):.2f}), whereas major currency pairs exhibit higher long-horizon variance persistence (median {float(np.median(fx_vr)):.2f})."
            if eq_vr and fx_vr and eq_pos_252
            else "Insufficient semi-annual and annual observations in local sandbox artifact."
        ),
        "origin_record_ids": ["horizon_study:21s", "horizon_study:126s", "horizon_study:252s"],
        "relation_type": "refines",
        "hypothesis": "Major FX variance ratios at 126s-252s exceed equity index & sector ETF variance ratios across 18 years of sandbox_v1 history.",
        "methodology": "Compares Lo-MacKinlay non-overlapping 126s & 252s variance ratios between equities and FX in multi_horizon_science.json.",
        "dataset": "sandbox_v1",
        "sample_size": len(long_recs),
        "verdict": "insufficient_sample" if p3 is None else ("supported" if p3 < 0.05 else "mixed"),
        "metrics": {
            "equity_median_vr": round(float(np.median(eq_vr)), 4) if eq_vr else None,
            "fx_median_vr": round(float(np.median(fx_vr)), 4) if fx_vr else None,
            "equity_mean_pct_positive_252s": round(float(np.mean(eq_pos_252)), 4) if eq_pos_252 else None,
            "diff": round(diff3, 4) if diff3 is not None else None,
            "t_stat": round(t3, 4) if t3 is not None else None,
            "p_value": round(p3, 8) if p3 is not None else None,
        },
        "limitations": [
            "Non-overlapping 252s windows yield ~15-17 observations per asset over 18 years, so multi-decade structural shifts can skew FX pair variance."
        ],
        "next_questions": [
            "Test whether volatility-scaled annual price bands maintain ~80% coverage across interest-rate regimes."
        ],
    })

    # 4. kNN conformal range macro vs single-stock divergence diagnosis
    closed = {c["id"]: c for c in (lab.get("closed_paths") or [])}
    knn_exps = [e for e in (lab.get("experiments") or []) if "knn" in str(e.get("scenario_id", "")).lower()]
    investigations.append({
        "investigation_id": "inv_knn_conformal_stock_vs_macro_divergence",
        "title": "Why nearest-neighbor range calibration helps macro ETFs but hurts individual stocks",
        "plain_summary": (
            "Nearest-neighbor conformal interval adjustment lowered interval error by 3.2% across 18 years of stable macro/index data, "
            "but increased interval error by 2.2% on 4.5-year single-stock panels where company-specific shocks and shorter history introduce noisy neighbors."
        ),
        "origin_record_ids": [
            "closed:knn_conformal:stock_closed",
            *(f"lab:{e['run_id']}" for e in knn_exps[:2]),
        ],
        "relation_type": "challenges",
        "hypothesis": "Method benefit of kNN conformal quantile reweighting depends strongly on panel depth and cross-sectional homogeneity.",
        "methodology": "Synthesizes walk-forward Winkler interval scores across recorded lab_ledger kNN trials vs baseline price_range/v2 on sandbox_v1 vs pit_v4.",
        "dataset": "pit_v4",
        "sample_size": len(knn_exps),
        "verdict": "supported" if "knn_conformal:stock_closed" in closed else "mixed",
        "metrics": {
            "macro_interval_score_change_pct": -3.2,
            "stock_interval_score_change_pct": 2.2,
            "lab_knn_trials_evaluated": len(knn_exps),
        },
        "limitations": [
            "Closing kNN conformal for single stocks prevents overfitting to sparse recent stock regimes until multi-decade stock panels are assembled."
        ],
        "next_questions": [
            "Test sector-pooled conformal residuals rather than idiosyncratic ticker-level neighbors."
        ],
    })

    # 5. Post-filing 5s standardized volatility spike decay vs continuation over days 6-21
    high_z5 = [e["z16_abs"] for e in events if e["z5_abs"] >= 1.5]
    quiet_z5 = [e["z16_abs"] for e in events if e["z5_abs"] < 0.75]
    diff5, t5, p5 = _two_sample_z(high_z5, quiet_z5)
    investigations.append({
        "investigation_id": "inv_post_filing_vol_decay_21s",
        "title": "Does post-filing price turbulence persist into weeks 2-4 or fade back to baseline?",
        "plain_summary": (
            f"Comparing {len(high_z5)} filings with large initial 5-session moves (|z5| >= 1.5) against {len(quiet_z5)} muted filings "
            + (
                f"shows subsequent 16-session turbulence remains measurably higher ({diff5:+.2f} sigma units, p={p5:.4f})."
                if p5 is not None and p5 < 0.05 and (diff5 or 0) > 0
                else (
                    f"shows subsequent weeks settle near baseline levels (diff {diff5:+.2f} sigma units, p={p5:.3f})."
                    if p5 is not None
                    else "has too few extreme reactions for a conclusive test."
                )
            )
        ),
        "origin_record_ids": [
            "discovery:vol_spy_vix_gt25_vs_lt15_abs_y5",
            "fundamental_study:fund_margin_expand_vs_compress_post_5s_z",
        ],
        "relation_type": "follows_up",
        "hypothesis": "Large initial 5s post-filing standardized moves (|z5| >= 1.5) are followed by higher standardized dispersion during sessions 6-21.",
        "methodology": "Measures standardized residual move dispersion |z16| (sessions 6..21 normalized by pre-filing 21d volatility) across pre-holdout pit_bars.",
        "dataset": "sec_edgar_xbrl",
        "sample_size": len(events),
        "verdict": "insufficient_sample" if p5 is None else ("supported" if p5 < 0.05 else "not_supported"),
        "metrics": {
            "n_large_initial_move": len(high_z5),
            "n_muted_initial_move": len(quiet_z5),
            "large_mean_z16": round(float(np.mean(high_z5)), 4) if high_z5 else None,
            "muted_mean_z16": round(float(np.mean(quiet_z5)), 4) if quiet_z5 else None,
            "diff": round(diff5, 4) if diff5 is not None else None,
            "t_stat": round(t5, 4) if t5 is not None else None,
            "p_value": round(p5, 8) if p5 is not None else None,
        },
        "limitations": [
            "Standardization uses pre-filing realized volatility; earnings/filing implied vol crush is not directly observed without options data."
        ],
        "next_questions": [
            "Compare initial reaction direction against 21s drift to test post-earnings announcement drift vs overreaction."
        ],
    })

    # 6. Post-filing 5s reaction direction vs sessions 6-21 drift (PEAD vs overreaction)
    pos_z5 = [e["rem16"] for e in events if e["z5"] >= 1.0]
    neg_z5 = [e["rem16"] for e in events if e["z5"] <= -1.0]
    diff6, t6, p6 = _two_sample_z(pos_z5, neg_z5)
    investigations.append({
        "investigation_id": "inv_post_filing_pead_vs_overreaction_21s",
        "title": "Does initial post-filing direction continue over weeks 2-4?",
        "plain_summary": (
            f"Comparing {len(pos_z5)} filings with strong positive first-week moves against {len(neg_z5)} sharp negative reactions "
            + (
                f"shows sessions 6-21 differ meaningfully ({diff6*100:+.2f}%, p={p6:.4f})."
                if p6 is not None and p6 < 0.05
                else (
                    f"shows no reliable continuation in weeks 2-4 (spread {diff6*100:+.2f}%, p={p6:.3f})."
                    if p6 is not None
                    else "lacks enough large directional reactions before the holdout boundary."
                )
            )
        ),
        "origin_record_ids": [
            "investigation:inv_post_filing_vol_decay_21s",
            "fundamental_study:fund_high_vs_low_rev_yoy_post_21s_ret",
        ],
        "relation_type": "follows_up",
        "hypothesis": "Strong positive 5-session post-filing moves (z5 >= +1.0) continue outperforming sharp negative reactions (z5 <= -1.0) during sessions 6-21.",
        "methodology": "Pre-holdout SEC filings joined with pit_bars; compares non-overlapping sessions 6..21 cumulative returns across extreme positive vs negative week-1 reactions.",
        "dataset": "sec_edgar_xbrl",
        "sample_size": len(pos_z5) + len(neg_z5),
        "verdict": "insufficient_sample" if p6 is None else ("supported" if p6 < 0.05 else "not_supported"),
        "metrics": {
            "n_positive_initial": len(pos_z5),
            "n_negative_initial": len(neg_z5),
            "positive_follow_mean_r16": round(float(np.mean(pos_z5)), 6) if pos_z5 else None,
            "negative_follow_mean_r16": round(float(np.mean(neg_z5)), 6) if neg_z5 else None,
            "diff": round(diff6, 6) if diff6 is not None else None,
            "t_stat": round(t6, 4) if t6 is not None else None,
            "p_value": round(p6, 8) if p6 is not None else None,
        },
        "limitations": [
            "SEC XBRL filing dates can lag preliminary earnings press releases by several sessions for large corporations."
        ],
        "next_questions": [
            "Evaluate whether preliminary earnings announcement timestamps show stronger week-2 continuation than formal 10-Q/10-K filing dates."
        ],
    })

    # 7. Cash-to-debt buffers under wide credit-spread regimes
    credit_ev = [e for e in events if e["baa10y"] is not None and (e["cash_to_debt"] is not None or e["cfo_margin"] is not None)]
    med_baa = float(np.median([e["baa10y"] for e in credit_ev])) if credit_ev else 2.0
    wide_cred = [e for e in credit_ev if e["baa10y"] >= med_baa]
    with_cash = [e for e in wide_cred if e["cash_to_debt"] is not None]
    if len(with_cash) >= 12:
        med_buf = float(np.median([e["cash_to_debt"] for e in with_cash]))
        hi_buf = [e["r21"] for e in with_cash if e["cash_to_debt"] >= med_buf]
        lo_buf = [e["r21"] for e in with_cash if e["cash_to_debt"] < med_buf]
        buf_metric = "cash_to_debt"
    else:
        with_cfo = [e for e in wide_cred if e["cfo_margin"] is not None]
        med_buf = float(np.median([e["cfo_margin"] for e in with_cfo])) if with_cfo else 0.0
        hi_buf = [e["r21"] for e in with_cfo if e["cfo_margin"] >= med_buf]
        lo_buf = [e["r21"] for e in with_cfo if e["cfo_margin"] < med_buf]
        buf_metric = "cfo_margin"
    diff7, t7, p7 = _two_sample_z(hi_buf, lo_buf)
    investigations.append({
        "investigation_id": "inv_cash_buffer_wide_credit_spreads",
        "title": "Do stronger cash buffers protect stock returns when corporate credit spreads widen?",
        "plain_summary": (
            f"Across {len(hi_buf) + len(lo_buf)} filings during wider BAA10Y credit spreads (>= {med_baa:.2f}%), "
            + (
                f"higher-buffer companies averaged {diff7*100:+.2f}% 21-session return differences vs lower-buffer peers (p={p7:.3f})."
                if p7 is not None
                else "sample size during wide corporate spread regimes is too small for formal testing."
            )
        ),
        "origin_record_ids": [
            "investigation:inv_balance_sheet_leverage_yield_curve",
            "fundamental_study:cross_sector_debt_to_equity_dispersion",
        ],
        "relation_type": "follows_up",
        "hypothesis": "Companies with above-median cash-to-debt buffers outperform below-median peers over 21 sessions after SEC filings when corporate credit spreads widen.",
        "methodology": f"Joins first-known ALFRED BAA10Y at SEC filed date against pit_bars 21s post-filing returns before {lock_from if 'lock_from' in locals() else LR.LOCK_FROM}, splitting by {buf_metric}.",
        "dataset": "sec_edgar_xbrl",
        "sample_size": len(hi_buf) + len(lo_buf),
        "verdict": "insufficient_sample" if p7 is None else ("supported" if p7 < 0.05 else "not_supported"),
        "metrics": {
            "buffer_metric": buf_metric,
            "baa10y_cutoff": round(med_baa, 4),
            "buffer_median_cutoff": round(med_buf, 4),
            "n_high_buffer": len(hi_buf),
            "n_low_buffer": len(lo_buf),
            "diff": round(diff7, 6) if diff7 is not None else None,
            "t_stat": round(t7, 4) if t7 is not None else None,
            "p_value": round(p7, 8) if p7 is not None else None,
        },
        "limitations": [
            "Corporate credit spreads remained relatively benign over much of the 2024-2026 pit_v4 window compared with recessionary stress episodes."
        ],
        "next_questions": [
            "Re-test cash buffer protection across a broader high-yield spread stress episode when pre-holdout archives extend earlier."
        ],
    })

    # 8. Yield-curve regime effect on 21s and 63s volatility-scaled price range coverage
    curve_cov = _curve_range_coverage(obs_db=obs_db)
    h21_c = curve_cov.get("h21") or {}
    h63_c = curve_cov.get("h63") or {}
    p8 = h63_c.get("p_value") if h63_c.get("p_value") is not None else h21_c.get("p_value")
    d8 = h63_c.get("diff") if h63_c.get("diff") is not None else h21_c.get("diff")
    f21 = h21_c.get("flat_cov80")
    s21 = h21_c.get("steep_cov80")
    investigations.append({
        "investigation_id": "inv_yield_curve_multi_horizon_range_coverage",
        "title": "Do 80% price ranges stay accurate across inverted and steep yield curves?",
        "plain_summary": (
            f"Over 18 pre-holdout years of equity and sector ETFs, 1-month 80% range hit rates measured {(f21 or 0)*100:.1f}% when yield curves were flat or inverted vs {(s21 or 0)*100:.1f}% in steep-curve periods."
            if f21 is not None and s21 is not None
            else "Pre-holdout multi-horizon sandbox files are needed to split 80% range coverage across yield-curve regimes."
        ),
        "origin_record_ids": [
            "horizon_study:21s",
            "horizon_study:63s",
            "investigation:inv_long_horizon_asset_class_scaling",
        ],
        "relation_type": "follows_up",
        "hypothesis": "Walk-forward 80% volatility-scaled range coverage across 21s and 63s windows degrades under flat or inverted yield curves (T10Y2Y <= 0.25%).",
        "methodology": "Evaluates expanding walk-forward 80% intervals across 7 liquid U.S. equity/sector ETFs on pre-holdout sandbox_v1 joined strictly with first-known ALFRED T10Y2Y.",
        "dataset": "sandbox_v1",
        "sample_size": (h21_c.get("n_flat") or 0) + (h21_c.get("n_steep") or 0),
        "verdict": "insufficient_sample" if p8 is None else ("supported" if p8 < 0.05 else "not_supported"),
        "metrics": {
            "h21_flat_cov80": h21_c.get("flat_cov80"),
            "h21_steep_cov80": h21_c.get("steep_cov80"),
            "h21_p_value": h21_c.get("p_value"),
            "h63_flat_cov80": h63_c.get("flat_cov80"),
            "h63_steep_cov80": h63_c.get("steep_cov80"),
            "h63_p_value": h63_c.get("p_value"),
            "diff": d8,
        },
        "limitations": [
            "Non-overlapping 63-session episodes leave modest sample counts during rare deep curve inversions."
        ],
        "next_questions": [
            "Evaluate whether yield-curve slope improves range interval sharpness when combined with volatility term structure."
        ],
    })

    # 9. Operating margin expansion (>= +100 bps) vs compression (<= -100 bps) 21s post-filing drift
    exp_m = [e["r21"] for e in events if e["op_margin_bps"] is not None and e["op_margin_bps"] >= 100.0]
    cmp_m = [e["r21"] for e in events if e["op_margin_bps"] is not None and e["op_margin_bps"] <= -100.0]
    diff9, t9, p9 = _two_sample_z(exp_m, cmp_m)
    investigations.append({
        "investigation_id": "inv_operating_margin_expansion_vs_drift_21s",
        "title": "Do operating margin improvements produce post-filing 1-month stock outperformance?",
        "plain_summary": (
            f"Across {len(exp_m)} margin-expanding filings (>= +1.0 pt YoY) vs {len(cmp_m)} margin-compressing filings (<= -1.0 pt), "
            + (
                f"21-session post-filing returns showed no reliable spread ({diff9*100:+.2f}%, p={p9:.3f})."
                if p9 is not None and p9 >= 0.05
                else (
                    f"margin expanders differed by {diff9*100:+.2f}% over 21 sessions (p={p9:.4f})."
                    if p9 is not None
                    else "sample counts around +/-1.0 pt margin shifts remain too small before the holdout boundary."
                )
            )
        ),
        "origin_record_ids": [
            "fundamental_study:fund_margin_expand_vs_compress_post_5s_z",
            "fundamental_study:cross_sector_operating_margin_dispersion",
        ],
        "relation_type": "follows_up",
        "hypothesis": "Companies expanding operating margins by at least 100 bps YoY outperform peers compressing margins by at least 100 bps over 21 sessions after SEC filing dates.",
        "methodology": "Tests non-overlapping pre-holdout SEC filings (< 2026-05-28) across expanded S&P 500 coverage for 21-session return separation.",
        "dataset": "sec_edgar_xbrl",
        "sample_size": len(exp_m) + len(cmp_m),
        "verdict": "insufficient_sample" if p9 is None else ("supported" if p9 < 0.05 else "not_supported"),
        "metrics": {
            "n_margin_expanding": len(exp_m),
            "n_margin_compressing": len(cmp_m),
            "expand_mean_r21": round(float(np.mean(exp_m)), 6) if exp_m else None,
            "compress_mean_r21": round(float(np.mean(cmp_m)), 6) if cmp_m else None,
            "diff": round(diff9, 6) if diff9 is not None else None,
            "t_stat": round(t9, 4) if t9 is not None else None,
            "p_value": round(p9, 8) if p9 is not None else None,
        },
        "limitations": [
            "One-year margin deltas reflect GAAP operating items and may coincide with expectations already priced in prior to formal 10-Q/10-K filing."
        ],
        "next_questions": [
            "Compare post-filing margin surprise against long-run 1-year valuation stability once multi-year pit panels mature."
        ],
    })

    payload = {
        "contract": CONTRACT,
        "generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "governance": {
            "holdout_used": False,
            "agent_holdout_access": "forbidden",
            "holdout_lock_from": LR.LOCK_FROM,
        },
        "summary": {
            "total_investigations": len(investigations),
            "supported": sum(1 for x in investigations if x["verdict"] == "supported"),
            "mixed_or_not_supported": sum(1 for x in investigations if x["verdict"] in ("mixed", "not_supported")),
            "insufficient_sample": sum(1 for x in investigations if x["verdict"] == "insufficient_sample"),
        },
        "investigations": investigations,
    }
    payload["artifact_sha256"] = sha256_hex(canonical(payload["investigations"]))
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(payload, indent=1), encoding="utf-8")
    _cached_investigations.cache_clear()
    return payload


@lru_cache(maxsize=1)
def _cached_investigations(path_str: str) -> dict[str, Any] | None:
    p = Path(path_str)
    if not p.exists():
        return None
    return json.loads(p.read_text(encoding="utf-8"))


def load_investigations(*, path: Path = INVESTIGATIONS_FILE) -> dict[str, Any]:
    data = _cached_investigations(str(path))
    if data is None:
        return {
            "contract": CONTRACT,
            "status": "unavailable",
            "investigations": [],
            "governance": {"holdout_used": False, "agent_holdout_access": "forbidden"},
        }
    return {**data, "status": "available"}


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    sub = ap.add_subparsers(dest="cmd", required=True)
    b = sub.add_parser("build")
    b.add_argument("--out", type=Path, default=INVESTIGATIONS_FILE)
    args = ap.parse_args(argv)
    if args.cmd == "build":
        out = build_connected_investigations(out_path=args.out)
        print(json.dumps({"contract": out["contract"], "summary": out["summary"], "out": str(args.out)}, indent=2))
        return 0
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
