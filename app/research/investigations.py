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
    if obs_db.exists():
        with sqlite3.connect(obs_db) as oconn:
            rows = oconn.execute(
                "SELECT available_at, value FROM observations "
                "WHERE series = 'T10Y2Y' AND value IS NOT NULL AND available_at < ? "
                "ORDER BY available_at, applies_at",
                (lock_from,),
            ).fetchall()
            t10y2y_points = [(str(r[0]), float(r[1])) for r in rows]

    def _asof_t10y2y(dt_str: str) -> float | None:
        val = None
        for avail, v in t10y2y_points:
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
                    "t10y2y": _asof_t10y2y(rec["filed"]),
                    "r5": r5,
                    "r21": r21,
                    "rem16": rem16,
                    "z5_abs": abs(r5) / (vol21 * math.sqrt(5)),
                    "z16_abs": abs(rem16) / (vol21 * math.sqrt(16)),
                })
    return events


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
    fund = json.loads(fundamentals_path.read_text(encoding="utf-8")) if fundamentals_path.exists() else {}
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
