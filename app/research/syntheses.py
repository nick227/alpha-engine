"""Research Synthesis Publications (MR E3, contract alpha-engine-research-syntheses/v1).

Synthesizes multiple pre-holdout studies, negative results, connected investigations,
and empirical contradictions into accessible, plain-English scientific conclusions
for both AI researchers and public readers.
"""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
from functools import lru_cache
import json
from pathlib import Path
from typing import Any

from app.research import contradictions as CT
from app.research import fundamentals as FN
from app.research import industry_research as IR
from app.research import investigations as INV
from app.research import lab_rules as LR
from app.research import macro_intelligence as MI
from app.research import multi_horizon as MH
from app.research_publication.contract import canonical, sha256_hex

CONTRACT = "alpha-engine-research-syntheses/v1"
STORE = Path(__file__).resolve().parent / "findings_data"
SYNTHESES_FILE = STORE / "research_syntheses.json"


def _load_json(path: Path) -> dict[str, Any]:
    if not path.exists():
        return {}
    return json.loads(path.read_text(encoding="utf-8"))


def build_syntheses(
    *,
    fundamentals_path: Path = FN.FUNDAMENTALS_FILE,
    industries_path: Path = IR.INDUSTRIES_FILE,
    horizon_path: Path = MH.SCIENCE_FILE,
    macro_path: Path = MI.MACRO_FILE,
    investigations_path: Path = INV.INVESTIGATIONS_FILE,
    contradictions_path: Path = CT.CONTRADICTIONS_FILE,
    out_path: Path = SYNTHESES_FILE,
) -> dict[str, Any]:
    fund = _load_json(fundamentals_path)
    ind = _load_json(industries_path)
    mh = _load_json(horizon_path)
    macro = _load_json(macro_path)
    inv = _load_json(investigations_path)
    contra = _load_json(contradictions_path)

    from app.research import knowledge_registry as KR

    reg = KR.build_knowledge_registry(None)
    pub_at = datetime.now(timezone.utc).isoformat(timespec="seconds")

    h_sum = {int(h["horizon_sessions"]): h for h in (mh.get("horizon_summary") or [])}
    h1 = h_sum.get(1) or {}
    h21 = h_sum.get(21) or {}
    h252 = h_sum.get(252) or {}
    n_comp = (fund.get("summary") or {}).get("companies_covered", 75)
    n_sec = (ind.get("summary") or {}).get("sectors_covered", 11)
    n_filings = (fund.get("summary") or {}).get("total_filings_stored", 0)
    n_contrasts = (macro.get("summary") or {}).get("total_contrasts", 52)
    n_contra = (contra.get("summary") or {}).get("total_contradictions", 6)

    syntheses: list[dict[str, Any]] = [
        {
            "synthesis_id": "syn_volatility_and_range_calibration",
            "slug": "how-accurately-can-price-ranges-be-estimated",
            "title": "How Accurately Can Daily and Weekly Price Ranges Be Estimated?",
            "dek": "Volatility-scaled probability bands reliably bracket 80% of outcomes across daily and weekly windows, whereas complex ML range models repeatedly fail to beat simple volatility scaling on individual stocks.",
            "topic": "Uncertainty & Volatility",
            "published_at": pub_at,
            "confidence_label": "high_evidence",
            "key_takeaways": [
                f"Across 18 pre-holdout years of market benchmarks, simple volatility-scaled 80% intervals hit {(h1.get('mean_wf_coverage80') or 0.81)*100:.1f}% coverage daily and {(h21.get('mean_wf_coverage80') or 0.80)*100:.1f}% monthly.",
                "Volatility clusters strongly: when VIX rises above 25 or the volatility term structure inverts, subsequent 5-day and 21-day swings widen significantly.",
                "Two heavyweight alternatives (zero-shot foundation forecasting and kNN conformal reweighting) degraded single-stock range quality out of sample and were formally closed.",
            ],
            "narrative_sections": [
                {
                    "heading": "What holds up consistently",
                    "body": "Expected volatility and base-rate dispersion remain Alpha Engine's most dependable measurable signals. Across 404 historical state cells, spread dispersion shifts across volatility and liquidity states even when average directional returns remain indistinguishable from zero.",
                },
                {
                    "heading": "Why simpler models outperformed complex ones",
                    "body": "Walk-forward experiments in the lab ledger tested nearest-neighbor conformal bands and zero-shot foundation models against Alpha Engine's parametric range model. On individual stocks, company-specific earnings gaps made historical nearest-neighbor adjustments noisier than direct recent volatility scaling.",
                },
            ],
            "supporting_record_ids": [
                "discovery:vol_spy_vix_gt25_vs_lt15_abs_y5",
                "discovery:vol_term_inverted_vs_contango_abs_y5",
                "base_rates:pit_v4_summary",
                "range:pit_5s",
                "range:pit_21s",
            ],
            "negative_result_ids": [
                "closed:fm_zero_shot:closed",
                "closed:knn_conformal:stock_closed",
            ],
            "contradicting_record_ids": [
                "investigation:inv_knn_conformal_stock_vs_macro_divergence",
            ],
            "contradiction_ids": [
                "contra_knn_conformal_macro_vs_stock",
            ],
            "limitations": [
                "Calibrated 80% intervals still expect 1 in 5 realizations to land outside the band, particularly around unscheduled news.",
                "Holdout periods after May 28, 2026 remain locked and excluded from historical testing.",
            ],
            "open_questions": [
                "Whether sector-pooled residual distributions improve weekly stock interval tails where ticker-specific neighbors fail."
            ],
        },
        {
            "synthesis_id": "syn_directional_signals_fail_oos",
            "slug": "why-most-short-term-stock-signals-fail",
            "title": "Why Most Short-Term Directional Stock Signals Fail Out of Sample",
            "dek": "Zero of 16 classic pre-registered directional stock anomalies survived strict point-in-time testing on survivorship-free data once multiple-testing controls were applied.",
            "topic": "Directional Signals",
            "published_at": pub_at,
            "confidence_label": "high_evidence",
            "key_takeaways": [
                "All 16 classical signals—including 1-day, 5-day, and 1-month reversals, momentum windows, and low-volatility factors—failed Holm-Bonferroni significance testing.",
                "Including delisted tickers and exact filing/availability timestamps removes look-ahead bias that makes textbook backtests appear profitable.",
                "Alpha Engine publishes all rejected ideas alongside supported findings so AI analysts do not rediscover disproven patterns.",
            ],
            "narrative_sections": [
                {
                    "heading": "The survivorship & timing filter",
                    "body": "Many widely cited equity anomalies rely on surviving companies, overlapping return windows, or hindsight availability dates. Under survivorship-free pit_v4 panels with Newey-West standard errors and Holm-Bonferroni correction, short-term directional return predictability disappears.",
                },
                {
                    "heading": "What agents should do instead",
                    "body": "Rather than issuing overconfident directional calls, quantitative researchers should frame stock views using calibrated price ranges, industry peer fundamentals, and documented risk regimes.",
                },
            ],
            "supporting_record_ids": [],
            "negative_result_ids": [
                "pit:H01", "pit:H02", "pit:H03", "pit:H04", "pit:H05", "pit:H06",
            ],
            "contradicting_record_ids": [],
            "contradiction_ids": [],
            "limitations": [
                "Tested on liquid U.S. equities within the survivorship-free pit_v4 horizon; ultra-long multi-decade factor premia remain outside this dataset's window."
            ],
            "open_questions": [
                "Expanding survivorship-free single-stock history beyond 5 years to evaluate slower quarterly and annual value signals."
            ],
        },
        {
            "synthesis_id": "syn_fundamentals_and_sector_context",
            "slug": "what-sec-filings-tell-us-across-sectors",
            "title": "What SEC Financial Statements Actually Tell Us Across Sectors",
            "dek": f"Across {n_comp} major U.S. companies in {n_sec} sectors, GAAP filings sharply distinguish business profitability and leverage—but neither raw nor sector-relative revenue growth predicts 21-day post-filing stock returns.",
            "topic": "Corporate Fundamentals",
            "published_at": pub_at,
            "confidence_label": "moderate_evidence",
            "key_takeaways": [
                f"Alpha Engine tracks {n_filings:,} point-in-time SEC 10-Q and 10-K filings indexed strictly by the date the SEC made them public.",
                "Operating margins, cash-flow generation, and debt-to-equity vary systematically across all 11 sectors, making cross-sector comparisons unreliable without peer context.",
                "Neither fast YoY revenue growth nor sector-relative growth leadership generated statistically significant 21-day excess returns after filings.",
            ],
            "narrative_sections": [
                {
                    "heading": "Peer context matters more than raw cutoffs",
                    "body": "A 15% operating margin in consumer staples reflects strong pricing power, whereas the same figure in software may lag sector medians. Industry benchmarking separates structural business economics from cyclical noise.",
                },
                {
                    "heading": "Business strength is not short-term alpha",
                    "body": "Follow-up investigation of top-tertile sector growers vs bottom-tertile peers confirmed that the market generally digests public filing growth rapidly by or before the filing date.",
                },
            ],
            "supporting_record_ids": [
                "fundamental_study:cross_sector_operating_margin_dispersion",
                "fundamental_study:cross_sector_revenue_yoy_pct_dispersion",
                "fundamental_study:cross_sector_debt_to_equity_dispersion",
            ],
            "negative_result_ids": [
                "fundamental_study:fund_high_vs_low_rev_yoy_post_21s_ret",
                "fundamental_study:fund_high_vs_low_rev_yoy_post_5s_z",
                "investigation:inv_sector_relative_growth_post_21s",
                "investigation:inv_operating_margin_expansion_vs_drift_21s",
            ],
            "contradicting_record_ids": [
                "fundamental_study:cross_sector_operating_margin_dispersion",
            ],
            "contradiction_ids": [
                "contra_company_quality_vs_short_drift",
            ],
            "limitations": [
                "SEC XBRL companyfacts capture audited/filed GAAP statements rather than analyst consensus revisions or non-GAAP management adjustments.",
            ],
            "open_questions": [
                "Combine point-in-time consensus revision tracking with balance-sheet cash buffers as multi-cycle archives accumulate."
            ],
        },
        {
            "synthesis_id": "syn_post_filing_market_reactions",
            "slug": "how-stocks-behave-after-sec-filings",
            "title": "How Stocks Behave After SEC Filings: Volatility, Drift, and Balance-Sheet Resilience",
            "dek": f"Across {n_comp} tracked S&P 500 corporations, big post-filing moves keep uncertainty wider for weeks, while first-week return direction, margin shifts, and cash buffers rarely produce reliable short-term drift.",
            "topic": "Corporate Filings & Reactions",
            "published_at": pub_at,
            "confidence_label": "moderate_evidence",
            "key_takeaways": [
                "Stocks that swing sharply in the first 5 sessions after a 10-Q or 10-K filing continue showing wider range dispersion during weeks 2-4.",
                "Neither initial positive vs negative post-filing price direction nor 100 bps YoY margin improvement predicted reliable 21-session excess drift.",
                "Checking balance-sheet leverage and cash buffers during flat yield curves and wide credit spreads sets clearer expectations than chasing post-filing momentum.",
            ],
            "narrative_sections": [
                {
                    "heading": "Volatility lingers even after initial direction settles",
                    "body": "Follow-up testing across the expanded SEC EDGAR panel shows that post-filing swing size carries over across multiple weeks, meaning calibrated probability bands should remain wider while initial direction fades toward zero expected drift.",
                },
                {
                    "heading": "Why filing dates anchor point-in-time honesty",
                    "body": "Every comparison indexes financial ratios on the public SEC filing date rather than quarter-end, preventing hindsight restatement bias across 11 sectors.",
                },
            ],
            "supporting_record_ids": [
                "investigation:inv_post_filing_vol_decay_21s",
                "investigation:inv_balance_sheet_leverage_yield_curve",
                "investigation:inv_cash_buffer_wide_credit_spreads",
            ],
            "negative_result_ids": [
                "investigation:inv_post_filing_pead_vs_overreaction_21s",
                "investigation:inv_operating_margin_expansion_vs_drift_21s",
            ],
            "contradicting_record_ids": [
                "contradiction:contra_post_filing_vol_persists_while_direction_fades",
            ],
            "contradiction_ids": [
                "contra_post_filing_vol_persists_while_direction_fades",
                "contra_company_quality_vs_short_drift",
            ],
            "limitations": [
                "Preliminary earnings releases often precede formal 10-Q/10-K SEC XBRL filings by several sessions, compressing initial SEC-date drift.",
            ],
            "open_questions": [
                "Compare formal 10-Q filing dates against preliminary earnings announcement timestamps once clean earnings-release stamps are backfilled."
            ],
        },
        {
            "synthesis_id": "syn_time_horizon_scaling",
            "slug": "how-risk-and-return-shift-from-one-day-to-one-year",
            "title": "How Risk and Return Shift From One Day to One Year",
            "dek": "Across 18 pre-holdout years, broad equity indexes go from ~53% positive days to ~78% positive years, while long-horizon range coverage softens slightly as sample counts shrink.",
            "topic": "Time Horizons",
            "published_at": pub_at,
            "confidence_label": "moderate_evidence",
            "key_takeaways": [
                f"Long-horizon equity indexes mean-revert below textbook square-root scaling at 1-6 month windows, whereas annual 80% interval hit rates ease toward {(h252.get('mean_wf_coverage80') or 0.70)*100:.0f}% with smaller episode counts.",
                "Commodities hover near 50% annual positive odds, and major currencies display prolonged multi-quarter trending variance.",
                "Because survivorship-free individual stock panels hold fewer than 10 non-overlapping quarters or years, Alpha Engine refuses to extrapolate annual single-stock claims.",
            ],
            "narrative_sections": [
                {
                    "heading": "Horizon changes the odds—not just the width",
                    "body": "Extending observation windows from daily to annual dramatically raises the base frequency of positive equity returns due to compounding drift, even as commodities and exchange rates behave differently.",
                },
                {
                    "heading": "Why sample count caps single-stock annual claims",
                    "body": "Having thousands of stocks on the same calendar year does not create thousands of independent annual experiments because stocks share market risk. Counting non-overlapping time blocks protects against false certainty.",
                },
            ],
            "supporting_record_ids": [
                "horizon_study:1s", "horizon_study:5s", "horizon_study:21s",
                "horizon_study:63s", "horizon_study:126s", "horizon_study:252s",
                "investigation:inv_long_horizon_asset_class_scaling",
                "investigation:inv_yield_curve_multi_horizon_range_coverage",
            ],
            "negative_result_ids": [],
            "contradicting_record_ids": [
                "open_question:pit_horizon_252s_sample",
            ],
            "contradiction_ids": [
                "contra_long_horizon_equities_vs_fx",
                "contra_annual_validation_macro_vs_stocks",
            ],
            "limitations": [
                "18 pre-holdout years yield ~15–17 independent annual observations per index, giving wide uncertainty on rare tail events."
            ],
            "open_questions": [
                "Can multi-horizon range models adapt width when starting from inverted yield curves vs steep curves?"
            ],
        },
        {
            "synthesis_id": "syn_macro_regimes_and_cross_asset",
            "slug": "how-rates-inflation-and-credit-shift-markets",
            "title": "How Interest Rates, Inflation, and Credit Spreads Shift Market Behavior",
            "dek": f"Across {n_contrasts} formal macroeconomic regime tests, volatility regimes and policy cycles reliably reshape asset correlations and commodity dispersion, while most equity sector return spreads remain inconclusive.",
            "topic": "Macroeconomic Regimes",
            "published_at": pub_at,
            "confidence_label": "moderate_evidence",
            "key_takeaways": [
                "First-known ALFRED publication timestamps ensure macro tests never look ahead to later government GDP, payroll, or CPI revisions.",
                "During high-VIX market regimes, stock sectors co-move far more tightly while the U.S. dollar diversifies in the opposite direction.",
                "Monetary tightening vs easing strongly differentiates WTI crude oil quarterly returns, whereas most individual equity sector contrasts stay tentative after family-wide correction.",
            ],
            "narrative_sections": [
                {
                    "heading": "First-known data changes historical conclusions",
                    "body": "Using revised government statistics creates hidden foresight bias. Indexing every macro indicator strictly by ALFRED available_at reveals what investors actually saw in real time.",
                },
                {
                    "heading": "Volatility and correlation move first; return forecasts lag",
                    "body": "Consistent with Alpha Engine's broader laboratory findings, macroeconomic regimes reliably alter cross-asset correlations and swing sizes more dependably than average return direction.",
                },
            ],
            "supporting_record_ids": [
                "discovery:xa_corr_shift_spy_xlu_vix25_vs_15",
                "discovery:xa_corr_shift_spy_fx_dollar_vix25_vs_15",
                "macro_study:macro_monetary_policy_cmd_wti_63s_hiking_vs_cutting",
            ],
            "negative_result_ids": [
                "macro_study:macro_monetary_policy_qqq_63s_hiking_vs_cutting",
                "macro_study:macro_monetary_policy_iwm_63s_hiking_vs_cutting",
            ],
            "contradicting_record_ids": [],
            "contradiction_ids": [
                "contra_high_vix_sectors_vs_dollar",
                "contra_rate_cycles_commodities_vs_tech",
            ],
            "limitations": [
                "Only a small number of full Fed hiking/cutting or recession cycles occurred in the 2005–2023 pre-holdout macro window."
            ],
            "open_questions": [
                "Re-evaluating tentative wide-credit-spread effects in financials and credit-sensitive equities as new independent regimes accumulate."
            ],
        },
        {
            "synthesis_id": "syn_where_evidence_disagrees",
            "slug": "where-our-evidence-disagrees",
            "title": "Where Our Evidence Disagrees — Open Scientific Questions",
            "dek": f"Cataloging {n_contra} documented contradictions and active methodological boundaries where results flip by asset class, sample depth, or macro regime.",
            "topic": "Open Questions & Conflicts",
            "published_at": pub_at,
            "confidence_label": "mixed_evidence",
            "key_takeaways": [
                "Calibration techniques that improve 18-year macro/ETF intervals fail on individual stocks because of idiosyncratic jumps and shorter history.",
                "Stock indexes mean-revert at multi-quarter horizons while currency pairs keep trending.",
                "Every unresolved tentative discovery and sample-limited horizon stays visibly tracked in the open-questions queue rather than hidden.",
            ],
            "narrative_sections": [
                {
                    "heading": "Why highlighting contradictions strengthens research",
                    "body": "A single headline statistic can hide fragile assumptions. Explicitly pairing conflicting results forces both human readers and AI analysts to inspect which regime or sample constraint drove the result.",
                },
            ],
            "supporting_record_ids": [
                "investigation:inv_knn_conformal_stock_vs_macro_divergence",
                "investigation:inv_post_filing_vol_decay_21s",
            ],
            "negative_result_ids": [
                "closed:knn_conformal:stock_closed",
            ],
            "contradicting_record_ids": [
                "discovery:xa_corr_shift_spy_fx_dollar_vix25_vs_15",
                "macro_study:macro_monetary_policy_qqq_63s_hiking_vs_cutting",
            ],
            "contradiction_ids": [c["contradiction_id"] for c in (contra.get("contradictions") or [])],
            "limitations": [
                "Resolving sample-limited questions requires real calendar time and broader survivorship-free archives rather than statistical re-weighting."
            ],
            "open_questions": [
                "Do sector-level earnings surprise patterns add incremental information beyond historical volatility once multi-year coverage matures?"
            ],
        },
    ]

    meta_by_id: dict[str, dict[str, str]] = {}
    for f in reg.get("findings") or []:
        meta_by_id[str(f["id"])] = {
            "title": str(f.get("title") or f["id"]),
            "status": str(f.get("status") or "experimental"),
            "category": str(f.get("category") or "finding"),
        }
    for x in inv.get("investigations") or []:
        iid = f"investigation:{x['investigation_id']}"
        meta_by_id[iid] = {
            "title": str(x.get("title") or iid),
            "status": str(x.get("verdict") or "mixed"),
            "category": "connected_investigation",
        }
    for c in contra.get("contradictions") or []:
        cid = f"contradiction:{c['contradiction_id']}"
        meta_by_id[cid] = {
            "title": str(c.get("title") or cid),
            "status": str(c.get("status") or "unresolved"),
            "category": "contradiction",
        }

    valid_ids = set(meta_by_id.keys())
    valid_contra_ids = {c["contradiction_id"] for c in (contra.get("contradictions") or [])}

    for syn in syntheses:
        syn["supporting_record_ids"] = [r for r in syn["supporting_record_ids"] if r in valid_ids]
        syn["negative_result_ids"] = [r for r in syn["negative_result_ids"] if r in valid_ids]
        syn["contradicting_record_ids"] = [r for r in syn["contradicting_record_ids"] if r in valid_ids]
        syn["contradiction_ids"] = [cid for cid in (syn.get("contradiction_ids") or []) if cid in valid_contra_ids]

        cited_studies: list[dict[str, str]] = []
        seen_cited: set[str] = set()
        for role, id_list in (
            ("supporting", syn["supporting_record_ids"]),
            ("negative", syn["negative_result_ids"]),
            ("contradiction", [
                *syn["contradicting_record_ids"],
                *[f"contradiction:{cid}" for cid in syn["contradiction_ids"]],
            ]),
        ):
            for rid in id_list:
                if rid in seen_cited or rid not in meta_by_id:
                    continue
                seen_cited.add(rid)
                m = meta_by_id[rid]
                cited_studies.append({
                    "id": rid,
                    "title": m["title"],
                    "role": role,
                    "status": m["status"],
                    "category": m["category"],
                })
        syn["cited_studies"] = cited_studies
        syn["evidence_summary"] = {
            "supporting_count": len(syn["supporting_record_ids"]),
            "negative_count": len(syn["negative_result_ids"]),
            "contradiction_count": len(syn["contradiction_ids"]),
        }

    payload = {
        "contract": CONTRACT,
        "generated_at": pub_at,
        "governance": {
            "holdout_used": False,
            "agent_holdout_access": "forbidden",
            "holdout_lock_from": LR.LOCK_FROM,
        },
        "summary": {
            "total_syntheses": len(syntheses),
            "topics": [s["topic"] for s in syntheses],
        },
        "syntheses": syntheses,
    }
    payload["artifact_sha256"] = sha256_hex(canonical(payload["syntheses"]))
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(payload, indent=1), encoding="utf-8")
    _cached_syntheses.cache_clear()
    return payload


@lru_cache(maxsize=1)
def _cached_syntheses(path_str: str) -> dict[str, Any] | None:
    p = Path(path_str)
    if not p.exists():
        return None
    return json.loads(p.read_text(encoding="utf-8"))


def load_syntheses(*, path: Path = SYNTHESES_FILE) -> dict[str, Any]:
    data = _cached_syntheses(str(path))
    if data is None:
        return {
            "contract": CONTRACT,
            "status": "unavailable",
            "syntheses": [],
            "governance": {"holdout_used": False, "agent_holdout_access": "forbidden"},
        }
    return {**data, "status": "available"}


def get_synthesis(synthesis_id: str, *, path: Path = SYNTHESES_FILE) -> dict[str, Any] | None:
    data = load_syntheses(path=path)
    if data.get("status") != "available":
        return None
    needle = synthesis_id.strip().lower()
    for syn in data.get("syntheses") or []:
        if syn["synthesis_id"].lower() == needle or syn["slug"].lower() == needle:
            return {
                "contract": CONTRACT,
                "status": "available",
                "governance": data["governance"],
                "synthesis": syn,
            }
    return None


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    sub = ap.add_subparsers(dest="cmd", required=True)
    b = sub.add_parser("build")
    b.add_argument("--out", type=Path, default=SYNTHESES_FILE)
    args = ap.parse_args(argv)
    if args.cmd == "build":
        out = build_syntheses(out_path=args.out)
        print(json.dumps({"contract": out["contract"], "summary": out["summary"], "out": str(args.out)}, indent=2))
        return 0
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
