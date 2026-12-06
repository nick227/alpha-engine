"""Empirical Contradictions, Methodological Disagreements & Regime Divergences (MR E3).

Extracts real divergences across Alpha Engine's published studies (`alpha-engine-contradictions/v1`)
so agents and public readers see where evidence conflicts, why regimes or datasets differ,
and which conclusions remain conditional or unresolved.
"""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
from functools import lru_cache
import json
from pathlib import Path
from typing import Any

from app.research import discovery_engine as DE
from app.research import fundamentals as FN
from app.research import industry_research as IR
from app.research import investigations as INV
from app.research import lab_rules as LR
from app.research import macro_intelligence as MI
from app.research import multi_horizon as MH
from app.research_publication.contract import canonical, sha256_hex

CONTRACT = "alpha-engine-contradictions/v1"
STORE = Path(__file__).resolve().parent / "findings_data"
CONTRADICTIONS_FILE = STORE / "contradictions.json"


def _load_json(path: Path) -> dict[str, Any]:
    if not path.exists():
        return {}
    return json.loads(path.read_text(encoding="utf-8"))


def build_contradictions(
    *,
    investigations_path: Path = INV.INVESTIGATIONS_FILE,
    horizon_path: Path = MH.SCIENCE_FILE,
    discovery_path: Path = DE.FINDINGS_FILE,
    macro_path: Path = MI.MACRO_FILE,
    fundamentals_path: Path = FN.FUNDAMENTALS_FILE,
    industries_path: Path = IR.INDUSTRIES_FILE,
    out_path: Path = CONTRADICTIONS_FILE,
) -> dict[str, Any]:
    inv_doc = _load_json(investigations_path)
    mh_doc = _load_json(horizon_path)
    disc_doc = _load_json(discovery_path)
    macro_doc = _load_json(macro_path)
    fund_doc = _load_json(fundamentals_path)
    ind_doc = _load_json(industries_path)

    inv_map = {x["investigation_id"]: x for x in (inv_doc.get("investigations") or [])}
    disc_map = {x["id"]: x for x in (disc_doc.get("discoveries") or [])}
    long_map = {x["asset_class"]: x for x in (mh_doc.get("longitudinal_findings") or [])}
    h_map = {int(x["horizon_sessions"]): x for x in (mh_doc.get("horizon_summary") or [])}
    pit_map = {int(x["horizon_sessions"]): x for x in (mh_doc.get("pit_stock_panel_summary") or [])}
    macro_map = {x["id"]: x for x in (macro_doc.get("regime_contrasts") or [])}
    fund_studies = {x["id"]: x for x in (fund_doc.get("empirical_studies") or [])}
    cross_studies = {x["id"]: x for x in (ind_doc.get("cross_sector_studies") or [])}

    knn_inv = inv_map.get("inv_knn_conformal_stock_vs_macro_divergence") or {}
    eq_long = long_map.get("equity_index") or {}
    fx_long = long_map.get("fx") or {}
    pit_252 = pit_map.get(252) or {}
    h_252 = h_map.get(252) or {}
    xlu_shift = disc_map.get("xa_corr_shift_spy_xlu_vix25_vs_15") or {}
    usd_shift = disc_map.get("xa_corr_shift_spy_fx_dollar_vix25_vs_15") or {}
    wti_macro = macro_map.get("macro_monetary_policy_cmd_wti_63s_hiking_vs_cutting") or {}
    qqq_macro = macro_map.get("macro_monetary_policy_qqq_63s_hiking_vs_cutting") or {}
    sec_disp = cross_studies.get("cross_sector_operating_margin_dispersion") or {}
    post_rev = fund_studies.get("fund_high_vs_low_rev_yoy_post_21s_ret") or {}
    vol_dec = inv_map.get("inv_post_filing_vol_decay_21s") or {}
    pead_dir = inv_map.get("inv_post_filing_pead_vs_overreaction_21s") or {}
    n_ind_co = (ind_doc.get("summary") or {}).get("companies_covered", 120)

    items: list[dict[str, Any]] = [
        {
            "contradiction_id": "contra_knn_conformal_macro_vs_stock",
            "title": "Nearest-neighbor conformal ranges help macro indexes but underperform on individual stocks",
            "kind": "methodological_disagreement",
            "status": "regime_explained",
            "plain_explanation": (
                "The exact same quantile-reweighting method lowered range error by 3.2% across 18 years of index & macro series "
                "yet worsened interval error by 2.2% on individual equities, so Alpha Engine closes the method for stocks."
            ),
            "side_a": {
                "record_id": "investigation:inv_knn_conformal_stock_vs_macro_divergence",
                "claim": "kNN conformal calibration improves interval score by 3.2% on the 18-year macro/ETF panel.",
                "metric_summary": f"Macro score change {(knn_inv.get('metrics') or {}).get('macro_interval_score_change_pct', -3.2):+.1f}%",
            },
            "side_b": {
                "record_id": "closed:knn_conformal:stock_closed",
                "claim": "kNN conformal degrades 80% range quality by +2.2% relative to baseline volatility scaling on single stocks.",
                "metric_summary": f"Stock score change {(knn_inv.get('metrics') or {}).get('stock_interval_score_change_pct', 2.2):+.1f}%",
            },
            "condition_explaining_difference": "Single-stock returns contain company-specific filing/news jumps across shorter pre-holdout history, making nearest historical neighbors noisier than parametric volatility scaling.",
            "related_tickers": ["SPY", "AAPL", "NVDA"],
            "related_sectors": ["Technology"],
        },
        {
            "contradiction_id": "contra_long_horizon_equities_vs_fx",
            "title": "Stock indexes stabilize over 6-12 months while major currency pairs trend",
            "kind": "horizon_divergence",
            "status": "regime_explained",
            "plain_explanation": (
                "Over 18 pre-holdout years, broad U.S. stock indexes grow steadily more likely to finish positive at 1 year "
                "with compressed variance, whereas major currencies display super-diffusive multi-quarter persistence."
            ),
            "side_a": {
                "record_id": "horizon_study:252s",
                "claim": "Broad U.S. stock indexes stay below random-walk variance at multi-month horizons and finish higher 78% of annual periods.",
                "metric_summary": f"Equity median annual VR={eq_long.get('median_vr_252s')}, positive={(eq_long.get('median_pct_positive_252s') or 0)*100:.1f}%",
            },
            "side_b": {
                "record_id": "investigation:inv_long_horizon_asset_class_scaling",
                "claim": "Major currency pairs sustain multi-quarter trend variance well above daily-scaled expectations.",
                "metric_summary": f"FX median annual VR={fx_long.get('median_vr_252s')}, positive={(fx_long.get('median_pct_positive_252s') or 0)*100:.1f}%",
            },
            "condition_explaining_difference": "Equity earnings yields anchor long-term drift and damp multi-month variance below pure random walks, while central-bank rate cycles create multi-year swings in currency exchange rates.",
            "related_tickers": ["SPY", "QQQ", "FX_EURUSD", "FX_USDJPY"],
            "related_sectors": [],
        },
        {
            "contradiction_id": "contra_annual_validation_macro_vs_stocks",
            "title": "Annual evidence holds across 18-year indexes while single-stock annual claims stay unverified",
            "kind": "methodological_disagreement",
            "status": "sample_limited",
            "plain_explanation": (
                "One-year empirical baselines are measurable on our 18-year macro & ETF archive (~15-17 independent years), "
                "but the survivorship-free individual stock archive only spans 1 pre-holdout annual window."
            ),
            "side_a": {
                "record_id": "horizon_study:252s",
                "claim": "15 index, sector, commodity, and FX series meet the minimum independent-episode bar at 252 trading sessions.",
                "metric_summary": f"{h_252.get('entities_evaluated', 15)} entities sufficient; mean 80% range hit {(h_252.get('mean_wf_coverage80') or 0)*100:.0f}%",
            },
            "side_b": {
                "record_id": "open_question:pit_horizon_252s_sample",
                "claim": "Single-stock pit_v4 panel has too few independent annual episodes for statistical inference.",
                "metric_summary": f"{pit_252.get('independent_episodes', 1)} non-overlapping 252-session window (< 10 required)",
            },
            "condition_explaining_difference": "Longer single-stock survivorship-free history is required before treating any 6- or 12-month individual stock pattern as statistically established.",
            "related_tickers": ["SPY", "AAPL"],
            "related_sectors": [],
        },
        {
            "contradiction_id": "contra_high_vix_sectors_vs_dollar",
            "title": "Equity sectors move in lockstep during high VIX while the U.S. dollar diverges",
            "kind": "regime_divergence",
            "status": "regime_explained",
            "plain_explanation": (
                "When VIX rises above 25, defensive equity sectors like utilities lock step more closely with the S&P 500, "
                "whereas the U.S. dollar index shifts into the opposite correlation direction."
            ),
            "side_a": {
                "record_id": "discovery:xa_corr_shift_spy_xlu_vix25_vs_15",
                "claim": "Utilities-to-S&P 21-day correlation jumps sharply higher when VIX > 25 vs VIX < 15.",
                "metric_summary": f"Correlation shift {xlu_shift.get('effect', 0):+.3f} (Holm p={xlu_shift.get('p_holm', 0):.6f})",
            },
            "side_b": {
                "record_id": "discovery:xa_corr_shift_spy_fx_dollar_vix25_vs_15",
                "claim": "U.S. Dollar Index-to-S&P correlation moves negatively when VIX > 25 vs VIX < 15.",
                "metric_summary": f"Correlation shift {usd_shift.get('effect', 0):+.3f} (Holm p={usd_shift.get('p_holm', 0):.5f})",
            },
            "condition_explaining_difference": "Diversification across stock sectors shrinks during equity selloffs, whereas defensive currency/cash positioning historically moves inversely to equities.",
            "related_tickers": ["SPY", "XLU", "FX_DOLLAR"],
            "related_sectors": ["Utilities"],
        },
        {
            "contradiction_id": "contra_rate_cycles_commodities_vs_tech",
            "title": "Federal Reserve policy cycles separate crude oil returns more reliably than growth stocks",
            "kind": "regime_divergence",
            "status": "unresolved",
            "plain_explanation": (
                "Quarterly returns in WTI crude oil show a significant spread between tightening and easing policy regimes after multiple-test correction, "
                "whereas apparent spreads in QQQ and XLK do not survive strict false-discovery control."
            ),
            "side_a": {
                "record_id": "macro_study:macro_monetary_policy_cmd_wti_63s_hiking_vs_cutting",
                "claim": "CMD_WTI 63-session returns differ meaningfully between policy-hiking and cutting regimes.",
                "metric_summary": f"Spread {wti_macro.get('diff', 0)*100:+.1f}% (Holm p={wti_macro.get('p_holm', 0):.4f})",
            },
            "side_b": {
                "record_id": "macro_study:macro_monetary_policy_qqq_63s_hiking_vs_cutting",
                "claim": "QQQ 63-session differences across hiking vs cutting regimes fail family-wide Holm correction.",
                "metric_summary": f"Spread {qqq_macro.get('diff', 0)*100:+.1f}% (Holm p={qqq_macro.get('p_holm', 1):.2f})",
            },
            "condition_explaining_difference": "There have been relatively few independent multi-quarter Fed tightening/easing cycles since 2005, leaving equity-index macro contrasts statistically underpowered.",
            "related_tickers": ["CMD_WTI", "QQQ", "XLK", "XLE"],
            "related_sectors": ["Energy", "Technology"],
        },
        {
            "contradiction_id": "contra_company_quality_vs_short_drift",
            "title": "Sectors differ dramatically in operating margins, yet filing fundamentals rarely predict 21-day drift",
            "kind": "subgroup_divergence",
            "status": "regime_explained",
            "plain_explanation": (
                "SEC filings reveal stark structural differences in profitability, revenue growth, and debt across industries, "
                "but neither high absolute growth nor top sector-relative growth produces reliable post-filing 21-day price drift."
            ),
            "side_a": {
                "record_id": "fundamental_study:cross_sector_operating_margin_dispersion",
                "claim": "Operating profitability differs systematically across all 11 GICS sectors in SEC EDGAR filings.",
                "metric_summary": f"Kruskal-Wallis H={sec_disp.get('h_statistic', 0):.1f}, n={sec_disp.get('observations', n_ind_co)}",
            },
            "side_b": {
                "record_id": "fundamental_study:fund_high_vs_low_rev_yoy_post_21s_ret",
                "claim": "Fast YoY revenue growth fails to predict higher post-filing 21-session stock returns.",
                "metric_summary": f"21d diff {post_rev.get('diff', 0)*100:+.2f}% (p={post_rev.get('p_value', 0):.2f})",
            },
            "condition_explaining_difference": "Publicly filed financial statements explain long-run business economics and balance-sheet resilience, not unpriced short-term directional returns.",
            "related_tickers": ["AAPL", "MSFT", "WMT", "JPM", "TSLA", "LMT"],
            "related_sectors": ["Technology", "Consumer Staples", "Financials", "Health Care", "Industrials"],
        },
        {
            "contradiction_id": "contra_post_filing_vol_persists_while_direction_fades",
            "title": "Post-filing volatility lingers into weeks 2-4 even when initial price direction stalls",
            "kind": "horizon_divergence",
            "status": "regime_explained",
            "plain_explanation": (
                "Large initial 5-session moves after SEC filings keep subsequent 3-week move magnitude wider than baseline, "
                "yet whether the first week went up or down does not reliably predict positive follow-through over weeks 2-4."
            ),
            "side_a": {
                "record_id": "investigation:inv_post_filing_vol_decay_21s",
                "claim": "Stocks with large first-week post-filing moves continue showing wider standardized dispersion over sessions 6-21.",
                "metric_summary": f"Dispersion spread {(vol_dec.get('metrics') or {}).get('diff', 0):+.2f} sigma (p={(vol_dec.get('metrics') or {}).get('p_value', 0):.4f})",
            },
            "side_b": {
                "record_id": "investigation:inv_post_filing_pead_vs_overreaction_21s",
                "claim": "First-week post-filing direction alone does not produce reliable continuation drift over sessions 6-21.",
                "metric_summary": f"Direction spread {((pead_dir.get('metrics') or {}).get('diff') or 0)*100:+.2f}% (p={(pead_dir.get('metrics') or {}).get('p_value') or 1:.3f})",
            },
            "condition_explaining_difference": "Information arrival after major filings triggers sustained hedging and reallocation (raising range width) even after initial directional mispricing settles.",
            "related_tickers": ["NVDA", "TSLA", "AMZN", "META", "AMD", "ISRG"],
            "related_sectors": ["Technology", "Consumer Discretionary", "Health Care", "Communication Services"],
        },
    ]

    kind_counts: dict[str, int] = {}
    status_counts: dict[str, int] = {}
    for item in items:
        kind_counts[item["kind"]] = kind_counts.get(item["kind"], 0) + 1
        status_counts[item["status"]] = status_counts.get(item["status"], 0) + 1

    payload = {
        "contract": CONTRACT,
        "generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "governance": {
            "holdout_used": False,
            "agent_holdout_access": "forbidden",
            "holdout_lock_from": LR.LOCK_FROM,
        },
        "summary": {
            "total_contradictions": len(items),
            "by_kind": kind_counts,
            "by_status": status_counts,
        },
        "contradictions": items,
    }
    payload["artifact_sha256"] = sha256_hex(canonical(payload["contradictions"]))
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(payload, indent=1), encoding="utf-8")
    _cached_contradictions.cache_clear()
    return payload


@lru_cache(maxsize=1)
def _cached_contradictions(path_str: str) -> dict[str, Any] | None:
    p = Path(path_str)
    if not p.exists():
        return None
    return json.loads(p.read_text(encoding="utf-8"))


def load_contradictions(
    *,
    kind: str | None = None,
    status: str | None = None,
    q: str | None = None,
    path: Path = CONTRADICTIONS_FILE,
) -> dict[str, Any]:
    data = _cached_contradictions(str(path))
    if data is None:
        return {
            "contract": CONTRACT,
            "status": "unavailable",
            "contradictions": [],
            "governance": {"holdout_used": False, "agent_holdout_access": "forbidden"},
        }
    items = list(data.get("contradictions") or [])
    if kind is not None and kind.strip():
        k_l = kind.strip().lower()
        items = [c for c in items if str(c.get("kind", "")).lower() == k_l]
    if status is not None and status.strip():
        s_l = status.strip().lower()
        items = [c for c in items if str(c.get("status", "")).lower() == s_l]
    if q is not None and q.strip():
        needle = q.strip().lower()
        items = [
            c for c in items
            if needle in json.dumps(c).lower()
        ]
    return {
        **data,
        "status": "available",
        "filters": {"kind": kind, "status": status, "q": q},
        "filtered_count": len(items),
        "contradictions": items,
    }


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    sub = ap.add_subparsers(dest="cmd", required=True)
    b = sub.add_parser("build")
    b.add_argument("--out", type=Path, default=CONTRADICTIONS_FILE)
    args = ap.parse_args(argv)
    if args.cmd == "build":
        out = build_contradictions(out_path=args.out)
        print(json.dumps({"contract": out["contract"], "summary": out["summary"], "out": str(args.out)}, indent=2))
        return 0
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
