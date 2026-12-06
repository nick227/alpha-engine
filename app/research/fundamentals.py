"""Point-in-time SEC EDGAR Fundamental Intelligence (MR 5, contract alpha-engine-fundamental-intelligence/v1).

Fetches XBRL company facts from SEC EDGAR locally, indexes every filing strictly by SEC
`filed` date (the day the financial statement became knowable), persists vintages in local
`~/alpha-research/warehouse/observations.db`, and runs a pre-holdout post-filing study against
local survivorship-free `pit.db` daily bars (`filed < LOCK_FROM`).

Large XBRL filings stay local; only compact summary & history (< 200 KB) ship in `findings_data/`.
"""
from __future__ import annotations

import argparse
from datetime import date, datetime, timezone
from functools import lru_cache
import json
import math
from pathlib import Path
import sqlite3
import time
from typing import Any
import urllib.error
import urllib.request

import numpy as np

from app.forecast.price_range import MAX_DAILY_MOVE
from app.research import evaluation as EV
from app.research import lab_rules as LR
from app.research import observations as OBS
from app.research.pit_data import WAREHOUSE as PIT_DB
from app.research_publication.contract import canonical, sha256_hex

CONTRACT = "alpha-engine-fundamental-intelligence/v1"
STORE = Path(__file__).resolve().parent / "findings_data"
FUNDAMENTALS_FILE = STORE / "fundamental_intelligence.json"

CORE_TICKERS = (
    # Original 20 core tickers preserved
    "AAPL", "MSFT", "NVDA", "AMZN", "GOOGL", "META", "JPM", "XOM", "ORCL", "UNH",
    "HD", "PG", "CAT", "LLY", "AVGO", "BAC", "CVX", "WMT", "KO", "COST",
    # Expanded cross-sector S&P 500 liquid leaders (75 total across all 11 GICS sectors)
    "CRM", "ADBE", "AMD", "INTC", "CSCO",
    "WFC", "GS", "MS", "V", "MA", "BLK",
    "JNJ", "ABBV", "MRK", "PFE", "TMO", "ABT",
    "MCD", "NKE", "LOW", "SBUX", "TJX",
    "PEP", "MDLZ", "CL",
    "COP", "SLB", "EOG", "MPC",
    "HON", "UNP", "UPS", "GE", "RTX", "DE",
    "NFLX", "DIS", "CMCSA", "VZ",
    "NEE", "DUK", "SO", "D", "AEP",
    "PLD", "AMT", "EQIX", "SPG", "O",
    "LIN", "APD", "SHW", "FCX", "NEM", "ECL",
)

COMPANY_METADATA: dict[str, dict[str, str]] = {
    "AAPL": {"name": "Apple Inc.", "sector": "Technology", "industry": "Consumer Hardware & Ecosystem"},
    "MSFT": {"name": "Microsoft Corp.", "sector": "Technology", "industry": "Enterprise Software & Cloud"},
    "NVDA": {"name": "NVIDIA Corp.", "sector": "Technology", "industry": "Semiconductors"},
    "AVGO": {"name": "Broadcom Inc.", "sector": "Technology", "industry": "Semiconductors & Infrastructure Software"},
    "ORCL": {"name": "Oracle Corp.", "sector": "Technology", "industry": "Enterprise Software & Databases"},
    "CRM": {"name": "Salesforce Inc.", "sector": "Technology", "industry": "Cloud Applications"},
    "ADBE": {"name": "Adobe Inc.", "sector": "Technology", "industry": "Creative & Document Software"},
    "AMD": {"name": "Advanced Micro Devices Inc.", "sector": "Technology", "industry": "Semiconductors"},
    "INTC": {"name": "Intel Corp.", "sector": "Technology", "industry": "Semiconductors"},
    "CSCO": {"name": "Cisco Systems Inc.", "sector": "Technology", "industry": "Networking Hardware & Security"},
    "JPM": {"name": "JPMorgan Chase & Co.", "sector": "Financials", "industry": "Diversified Banking"},
    "BAC": {"name": "Bank of America Corp.", "sector": "Financials", "industry": "Diversified Banking"},
    "WFC": {"name": "Wells Fargo & Co.", "sector": "Financials", "industry": "Diversified Banking"},
    "GS": {"name": "Goldman Sachs Group Inc.", "sector": "Financials", "industry": "Investment Banking & Markets"},
    "MS": {"name": "Morgan Stanley", "sector": "Financials", "industry": "Wealth & Investment Banking"},
    "V": {"name": "Visa Inc.", "sector": "Financials", "industry": "Payment Networks"},
    "MA": {"name": "Mastercard Inc.", "sector": "Financials", "industry": "Payment Networks"},
    "BLK": {"name": "BlackRock Inc.", "sector": "Financials", "industry": "Asset Management"},
    "UNH": {"name": "UnitedHealth Group Inc.", "sector": "Health Care", "industry": "Managed Care & Health Services"},
    "LLY": {"name": "Eli Lilly & Co.", "sector": "Health Care", "industry": "Pharmaceuticals"},
    "JNJ": {"name": "Johnson & Johnson", "sector": "Health Care", "industry": "Pharmaceuticals & MedTech"},
    "ABBV": {"name": "AbbVie Inc.", "sector": "Health Care", "industry": "Biopharmaceuticals"},
    "MRK": {"name": "Merck & Co. Inc.", "sector": "Health Care", "industry": "Pharmaceuticals"},
    "PFE": {"name": "Pfizer Inc.", "sector": "Health Care", "industry": "Pharmaceuticals"},
    "TMO": {"name": "Thermo Fisher Scientific Inc.", "sector": "Health Care", "industry": "Life Sciences Tools"},
    "ABT": {"name": "Abbott Laboratories", "sector": "Health Care", "industry": "Medical Devices & Diagnostics"},
    "AMZN": {"name": "Amazon.com Inc.", "sector": "Consumer Discretionary", "industry": "E-Commerce & Cloud Infrastructure"},
    "HD": {"name": "Home Depot Inc.", "sector": "Consumer Discretionary", "industry": "Home Improvement Retail"},
    "MCD": {"name": "McDonald's Corp.", "sector": "Consumer Discretionary", "industry": "Restaurants"},
    "NKE": {"name": "NIKE Inc.", "sector": "Consumer Discretionary", "industry": "Apparel & Footwear"},
    "LOW": {"name": "Lowe's Cos. Inc.", "sector": "Consumer Discretionary", "industry": "Home Improvement Retail"},
    "SBUX": {"name": "Starbucks Corp.", "sector": "Consumer Discretionary", "industry": "Specialty Retail & Coffee"},
    "TJX": {"name": "TJX Cos. Inc.", "sector": "Consumer Discretionary", "industry": "Off-Price Retail"},
    "PG": {"name": "Procter & Gamble Co.", "sector": "Consumer Staples", "industry": "Household & Personal Products"},
    "WMT": {"name": "Walmart Inc.", "sector": "Consumer Staples", "industry": "Broadline Retail & Grocery"},
    "KO": {"name": "Coca-Cola Co.", "sector": "Consumer Staples", "industry": "Beverages"},
    "COST": {"name": "Costco Wholesale Corp.", "sector": "Consumer Staples", "industry": "Warehouse Clubs"},
    "PEP": {"name": "PepsiCo Inc.", "sector": "Consumer Staples", "industry": "Beverages & Snacks"},
    "MDLZ": {"name": "Mondelez International Inc.", "sector": "Consumer Staples", "industry": "Packaged Foods"},
    "CL": {"name": "Colgate-Palmolive Co.", "sector": "Consumer Staples", "industry": "Household & Personal Products"},
    "XOM": {"name": "Exxon Mobil Corp.", "sector": "Energy", "industry": "Integrated Oil & Gas"},
    "CVX": {"name": "Chevron Corp.", "sector": "Energy", "industry": "Integrated Oil & Gas"},
    "COP": {"name": "ConocoPhillips", "sector": "Energy", "industry": "Oil & Gas Exploration"},
    "SLB": {"name": "SLB (Schlumberger)", "sector": "Energy", "industry": "Oilfield Services"},
    "EOG": {"name": "EOG Resources Inc.", "sector": "Energy", "industry": "Oil & Gas Exploration"},
    "MPC": {"name": "Marathon Petroleum Corp.", "sector": "Energy", "industry": "Refining & Marketing"},
    "CAT": {"name": "Caterpillar Inc.", "sector": "Industrials", "industry": "Heavy Machinery"},
    "HON": {"name": "Honeywell International Inc.", "sector": "Industrials", "industry": "Industrial Conglomerates"},
    "UNP": {"name": "Union Pacific Corp.", "sector": "Industrials", "industry": "Railroads"},
    "UPS": {"name": "United Parcel Service Inc.", "sector": "Industrials", "industry": "Parcel & Logistics"},
    "GE": {"name": "GE Aerospace", "sector": "Industrials", "industry": "Aerospace & Defense"},
    "RTX": {"name": "RTX Corp.", "sector": "Industrials", "industry": "Aerospace & Defense"},
    "DE": {"name": "Deere & Co.", "sector": "Industrials", "industry": "Agricultural & Heavy Machinery"},
    "GOOGL": {"name": "Alphabet Inc.", "sector": "Communication Services", "industry": "Interactive Media & Search"},
    "META": {"name": "Meta Platforms Inc.", "sector": "Communication Services", "industry": "Social & Digital Advertising"},
    "NFLX": {"name": "Netflix Inc.", "sector": "Communication Services", "industry": "Streaming Entertainment"},
    "DIS": {"name": "Walt Disney Co.", "sector": "Communication Services", "industry": "Media & Entertainment"},
    "CMCSA": {"name": "Comcast Corp.", "sector": "Communication Services", "industry": "Cable & Broadband"},
    "VZ": {"name": "Verizon Communications Inc.", "sector": "Communication Services", "industry": "Telecom Services"},
    "NEE": {"name": "NextEra Energy Inc.", "sector": "Utilities", "industry": "Electric & Renewable Utilities"},
    "DUK": {"name": "Duke Energy Corp.", "sector": "Utilities", "industry": "Regulated Electric Utilities"},
    "SO": {"name": "Southern Co.", "sector": "Utilities", "industry": "Regulated Electric Utilities"},
    "D": {"name": "Dominion Energy Inc.", "sector": "Utilities", "industry": "Multi-Utilities"},
    "AEP": {"name": "American Electric Power Co.", "sector": "Utilities", "industry": "Electric Utilities"},
    "PLD": {"name": "Prologis Inc.", "sector": "Real Estate", "industry": "Industrial Logistics REITs"},
    "AMT": {"name": "American Tower Corp.", "sector": "Real Estate", "industry": "Wireless Tower REITs"},
    "EQIX": {"name": "Equinix Inc.", "sector": "Real Estate", "industry": "Data Center REITs"},
    "SPG": {"name": "Simon Property Group Inc.", "sector": "Real Estate", "industry": "Retail Mall REITs"},
    "O": {"name": "Realty Income Corp.", "sector": "Real Estate", "industry": "Net Lease REITs"},
    "LIN": {"name": "Linde plc", "sector": "Materials", "industry": "Industrial Gases"},
    "APD": {"name": "Air Products & Chemicals Inc.", "sector": "Materials", "industry": "Industrial Gases"},
    "SHW": {"name": "Sherwin-Williams Co.", "sector": "Materials", "industry": "Specialty Coatings"},
    "FCX": {"name": "Freeport-McMoRan Inc.", "sector": "Materials", "industry": "Copper & Mining"},
    "NEM": {"name": "Newmont Corp.", "sector": "Materials", "industry": "Gold Mining"},
    "ECL": {"name": "Ecolab Inc.", "sector": "Materials", "industry": "Water & Hygiene Chemicals"},
}

SEC_USER_AGENT = "AlphaEngineResearch/1.0 (research@tradeloom.local)"
SEC_PACE_SECONDS = 0.2

CONCEPT_MAP: dict[str, tuple[str, ...]] = {
    "revenue": (
        "RevenueFromContractWithCustomerExcludingAssessedTax",
        "Revenues",
        "SalesRevenueNet",
        "RevenuesNetOfInterestExpense",
        "InterestAndDividendIncomeOperating",
    ),
    "gross_profit": ("GrossProfit",),
    "operating_income": ("OperatingIncomeLoss",),
    "net_income": ("NetIncomeLoss",),
    "eps_diluted": ("EarningsPerShareDiluted",),
    "cfo": ("NetCashProvidedByUsedInOperatingActivities",),
}

INSTANT_CONCEPT_MAP: dict[str, tuple[str, ...]] = {
    "total_assets": ("Assets",),
    "total_liabilities": ("Liabilities",),
    "stockholders_equity": (
        "StockholdersEquity",
        "StockholdersEquityIncludingPortionAttributableToNoncontrollingInterest",
    ),
    "cash_and_equivalents": (
        "CashAndCashEquivalentsAtCarryingValue",
        "CashCashEquivalentsAndShortTermInvestments",
        "CashAndDueFromBanks",
    ),
    "long_term_debt": (
        "LongTermDebtNoncurrent",
        "LongTermDebt",
        "LongTermDebtAndCapitalLeaseObligations",
    ),
}

OBS_SERIES_MAP = {
    "revenue": "sec_revenue_q",
    "gross_profit": "sec_gross_profit_q",
    "operating_income": "sec_operating_income_q",
    "net_income": "sec_net_income_q",
    "eps_diluted": "sec_eps_diluted_q",
    "cfo": "sec_cfo_q",
    "total_assets": "sec_total_assets_q",
    "total_liabilities": "sec_total_liabilities_q",
    "stockholders_equity": "sec_equity_q",
    "cash_and_equivalents": "sec_cash_q",
    "long_term_debt": "sec_lt_debt_q",
}


def _sec_get(url: str, *, retries: int = 3) -> dict[str, Any]:
    headers = {"User-Agent": SEC_USER_AGENT, "Accept-Encoding": "identity"}
    last_err: Exception | None = None
    for attempt in range(retries):
        try:
            req = urllib.request.Request(url, headers=headers)
            with urllib.request.urlopen(req, timeout=30) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except (urllib.error.HTTPError, urllib.error.URLError, TimeoutError, ValueError) as exc:
            last_err = exc
            time.sleep(0.5 * (attempt + 1))
    raise RuntimeError(f"SEC fetch failed for {url}: {last_err}")


def fetch_cik_map(tickers: tuple[str, ...] = CORE_TICKERS) -> dict[str, str]:
    raw = _sec_get("https://www.sec.gov/files/company_tickers.json")
    wanted = {t.upper() for t in tickers}
    out: dict[str, str] = {}
    for entry in raw.values():
        t = str(entry.get("ticker", "")).upper()
        if t in wanted and t not in out:
            out[t] = f"{int(entry['cik_str']):010d}"
    return out


def extract_discrete_periods(facts_payload: dict[str, Any], ticker: str, *, max_periods: int = 20) -> list[dict[str, Any]]:
    """Extract point-in-time discrete quarterly (10-Q ~90d) and annual (10-K ~365d) flow + balance-sheet filings."""
    us_gaap = (facts_payload.get("facts") or {}).get("us-gaap") or {}
    # Keyed by (end_date, filed_date, period_type) -> metric dict
    by_filing: dict[tuple[str, str, str], dict[str, Any]] = {}

    for metric, concepts in CONCEPT_MAP.items():
        unit_pref = "USD/shares" if metric == "eps_diluted" else "USD"
        chosen_items: list[tuple[int, dict[str, Any]]] = []
        # Collect all candidate items across priority concept aliases (different periods use different ASC 606 tags)
        for prio, concept in enumerate(concepts):
            units = (us_gaap.get(concept) or {}).get("units") or {}
            items = units.get(unit_pref)
            if not items and metric == "eps_diluted":
                items = next(iter(units.values()), []) if units else []
            if not items:
                continue
            for item in items:
                chosen_items.append((prio, item))

        # Keep highest-priority concept per (end, filed, period_type)
        best_for_key: dict[tuple[str, str, str], tuple[int, float, str]] = {}
        for prio, item in chosen_items:
            form = str(item.get("form", ""))
            if form not in ("10-Q", "10-K"):
                continue
            start_s, end_s, filed_s = item.get("start"), item.get("end"), item.get("filed")
            val = item.get("val")
            if not (start_s and end_s and filed_s and isinstance(val, (int, float)) and math.isfinite(float(val))):
                continue
            try:
                dur = (date.fromisoformat(str(end_s)[:10]) - date.fromisoformat(str(start_s)[:10])).days
            except ValueError:
                continue
            if 55 <= dur <= 115 and form in ("10-Q", "10-K"):
                ptype = "quarterly"
            elif 335 <= dur <= 390 and form == "10-K":
                ptype = "annual"
            else:
                continue
            k = (str(end_s)[:10], str(filed_s)[:10], ptype)
            prev = best_for_key.get(k)
            if prev is None or prio < prev[0]:
                best_for_key[k] = (prio, float(val), form)

        for k, (_prio, fval, form) in best_for_key.items():
            rec = by_filing.setdefault(k, {
                "ticker": ticker,
                "period_end": k[0],
                "filed": k[1],
                "period_type": k[2],
                "form": form,
                "metrics": {},
            })
            rec["metrics"][metric] = round(fval, 4 if metric == "eps_diluted" else 2)

    # Extract instant balance-sheet values indexed strictly by (end, filed) and attach to matching flow filings
    instant_by_end_filed: dict[tuple[str, str], dict[str, float]] = {}
    for metric, concepts in INSTANT_CONCEPT_MAP.items():
        best_inst: dict[tuple[str, str], tuple[int, float]] = {}
        for prio, concept in enumerate(concepts):
            items = ((us_gaap.get(concept) or {}).get("units") or {}).get("USD") or []
            for item in items:
                form = str(item.get("form", ""))
                if form not in ("10-Q", "10-K") or item.get("start"):
                    continue
                end_s, filed_s, val = item.get("end"), item.get("filed"), item.get("val")
                if not (end_s and filed_s and isinstance(val, (int, float)) and math.isfinite(float(val))):
                    continue
                k2 = (str(end_s)[:10], str(filed_s)[:10])
                prev = best_inst.get(k2)
                if prev is None or prio < prev[0]:
                    best_inst[k2] = (prio, float(val))
        for k2, (_prio, fval) in best_inst.items():
            instant_by_end_filed.setdefault(k2, {})[metric] = round(fval, 2)

    for (end_d, filed_d, _ptype), rec in by_filing.items():
        inst_metrics = instant_by_end_filed.get((end_d, filed_d))
        if inst_metrics:
            rec["metrics"].update(inst_metrics)

    # Collapse restatements keeping earliest filing per (period_end, period_type) so we reflect original point-in-time release
    earliest_by_period: dict[tuple[str, str], dict[str, Any]] = {}
    for rec in sorted(by_filing.values(), key=lambda r: (r["period_end"], r["filed"])):
        if "revenue" not in rec["metrics"] and "net_income" not in rec["metrics"]:
            continue
        pk = (rec["period_end"], rec["period_type"])
        if pk not in earliest_by_period:
            earliest_by_period[pk] = rec

    ordered = sorted(earliest_by_period.values(), key=lambda r: (r["filed"], r["period_end"]))
    return _enrich_growth_and_margins(ordered)[-max_periods:]


def _pct_change(cur: float | None, prev: float | None) -> float | None:
    if cur is None or prev is None or abs(prev) < 1e-6:
        return None
    return round((cur - prev) / abs(prev), 6)


def _ratio(num: float | None, den: float | None) -> float | None:
    if num is None or den is None or abs(den) < 1e-6:
        return None
    return round(num / den, 6)


def _enrich_growth_and_margins(records: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Compute YoY growth and profitability margins comparing same period_type ~365 days earlier (<= filed)."""
    enriched: list[dict[str, Any]] = []
    for idx, rec in enumerate(records):
        m = rec["metrics"]
        end_dt = date.fromisoformat(rec["period_end"])
        prior_match = None
        for prev in reversed(records[:idx]):
            if prev["period_type"] != rec["period_type"]:
                continue
            gap = (end_dt - date.fromisoformat(prev["period_end"])).days
            if 335 <= gap <= 395:
                prior_match = prev
                break

        rev = m.get("revenue")
        gp = m.get("gross_profit")
        opinc = m.get("operating_income")
        ni = m.get("net_income")
        eps = m.get("eps_diluted")
        cfo = m.get("cfo")
        equity = m.get("stockholders_equity")
        cash = m.get("cash_and_equivalents")
        ltd = m.get("long_term_debt")

        gross_margin = _ratio(gp, rev)
        op_margin = _ratio(opinc, rev)
        net_margin = _ratio(ni, rev)
        cfo_margin = _ratio(cfo, rev)
        debt_to_equity = _ratio(ltd, equity) if (equity is not None and equity > 0 and ltd is not None) else None
        cash_to_debt = _ratio(cash, ltd) if (ltd is not None and ltd > 0 and cash is not None) else None

        prev_m = (prior_match or {}).get("metrics") or {}
        prev_op_margin = _ratio(prev_m.get("operating_income"), prev_m.get("revenue"))
        op_margin_yoy_bps = (
            round((op_margin - prev_op_margin) * 10000.0, 1)
            if op_margin is not None and prev_op_margin is not None
            else None
        )

        derived_raw = {
            "revenue_yoy_pct": _pct_change(rev, prev_m.get("revenue")),
            "net_income_yoy_pct": _pct_change(ni, prev_m.get("net_income")),
            "eps_yoy_pct": _pct_change(eps, prev_m.get("eps_diluted")),
            "gross_margin": gross_margin,
            "operating_margin": op_margin,
            "net_margin": net_margin,
            "cfo_margin": cfo_margin,
            "operating_margin_yoy_bps": op_margin_yoy_bps,
            "cfo_to_net_income": _ratio(cfo, ni) if (ni is not None and ni > 0) else None,
            "debt_to_equity": debt_to_equity,
            "cash_to_debt": cash_to_debt,
        }
        # Strip null derived fields and omit redundant per-record ticker to keep packaged JSON compact.
        compact_rec = {k: v for k, v in rec.items() if k != "ticker"}
        enriched.append({
            **compact_rec,
            "derived": {k: v for k, v in derived_raw.items() if v is not None},
        })
    return enriched


def _persist_to_observations(records: list[tuple[str, dict[str, Any]]], obs_db: Path = OBS.DB) -> int:
    rows: list[tuple] = []
    for sym, rec in records:
        if rec["period_type"] != "quarterly":
            continue
        for metric, series in OBS_SERIES_MAP.items():
            val = rec["metrics"].get(metric)
            if val is None:
                continue
            meta = json.dumps({"form": rec["form"], "source": "sec_edgar_xbrl"})
            rows.append((series, rec.get("ticker") or sym, rec["period_end"], rec["filed"], float(val), rec["filed"], meta))
    if not rows:
        return 0
    conn = OBS.connect(obs_db)
    try:
        n = OBS.upsert(conn, rows)
        conn.commit()
        return n
    finally:
        conn.close()


def _post_filing_event_study(
    filings_by_ticker: dict[str, list[dict[str, Any]]],
    *,
    pit_db: Path = PIT_DB,
    lock_from: str = LR.LOCK_FROM,
) -> list[dict[str, Any]]:
    """Measure pre-holdout 5s & 21s post-filing returns & standardized volatility against local pit.db."""
    if not pit_db.exists():
        return []
    events: list[dict[str, Any]] = []
    with sqlite3.connect(pit_db) as conn:
        for ticker, recs in filings_by_ticker.items():
            bars = conn.execute(
                "SELECT d, c FROM pit_bars WHERE ticker = ? AND d < ? AND c > 0 ORDER BY d",
                (ticker, lock_from),
            ).fetchall()
            if len(bars) < 60:
                continue
            dates = [str(r[0]) for r in bars]
            closes = [float(r[1]) for r in bars]
            # Locate first trading day >= filed date where post-21s window finishes < lock_from
            for rec in recs:
                if rec["period_type"] != "quarterly" or rec["filed"] >= lock_from:
                    continue
                idx = next((i for i, d in enumerate(dates) if d >= rec["filed"]), None)
                if idx is None or idx < 22 or idx + 21 >= len(dates):
                    continue
                c0 = closes[idx]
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
                win5 = closes[idx : idx + 6]
                win21 = closes[idx : idx + 22]
                if any(abs(b / a - 1.0) > MAX_DAILY_MOVE for a, b in zip(win21, win21[1:])):
                    continue
                r5 = closes[idx + 5] / c0 - 1.0
                r21 = closes[idx + 21] / c0 - 1.0
                events.append({
                    "ticker": ticker,
                    "filed": rec["filed"],
                    "rev_yoy": rec["derived"].get("revenue_yoy_pct"),
                    "op_margin_bps": rec["derived"].get("operating_margin_yoy_bps"),
                    "r5": r5,
                    "r21": r21,
                    "z5_abs": abs(r5) / (vol21 * math.sqrt(5)),
                    "z21_abs": abs(r21) / (vol21 * math.sqrt(21)),
                })

    if not events:
        return []

    def _summarize_contrast(test_id: str, hypothesis: str, grp_a: list[float], grp_b: list[float]) -> dict[str, Any] | None:
        if len(grp_a) < 5 or len(grp_b) < 5:
            return {
                "id": test_id,
                "hypothesis": hypothesis,
                "n_high": len(grp_a),
                "n_low": len(grp_b),
                "verdict": "insufficient_sample",
                "note": "Pre-holdout filing overlap with pit_bars (<2026-05-28) has too few events for inferential testing.",
            }
        ma, mb = float(np.mean(grp_a)), float(np.mean(grp_b))
        se = math.sqrt(max(1e-18, float(np.var(grp_a, ddof=1)) / len(grp_a) + float(np.var(grp_b, ddof=1)) / len(grp_b)))
        t_stat = (ma - mb) / se
        p_val = EV.normal_p(t_stat)
        return {
            "id": test_id,
            "hypothesis": hypothesis,
            "n_high": len(grp_a),
            "n_low": len(grp_b),
            "high_mean": round(ma, 6),
            "low_mean": round(mb, 6),
            "diff": round(ma - mb, 6),
            "t_stat": round(t_stat, 4),
            "p_value": round(p_val, 8),
            "verdict": "supported" if p_val < 0.05 else "not_supported",
        }

    with_rev = [e for e in events if e["rev_yoy"] is not None]
    with_margin = [e for e in events if e["op_margin_bps"] is not None]
    studies = [
        _summarize_contrast(
            "fund_high_vs_low_rev_yoy_post_21s_ret",
            "Post-filing 21s equity returns differ when YoY revenue growth >= 10% vs < 10% (pre-holdout pit_bars).",
            [e["r21"] for e in with_rev if e["rev_yoy"] >= 0.10],
            [e["r21"] for e in with_rev if e["rev_yoy"] < 0.10],
        ),
        _summarize_contrast(
            "fund_margin_expand_vs_compress_post_5s_z",
            "Post-filing 5s standardized move dispersion |z5| differs when operating margins expand vs compress YoY.",
            [e["z5_abs"] for e in with_margin if e["op_margin_bps"] > 0],
            [e["z5_abs"] for e in with_margin if e["op_margin_bps"] <= 0],
        ),
        _summarize_contrast(
            "fund_high_vs_low_rev_yoy_post_5s_z",
            "Post-filing 5s standardized move dispersion |z5| differs for >= 10% YoY revenue growth vs < 10%.",
            [e["z5_abs"] for e in with_rev if e["rev_yoy"] >= 0.10],
            [e["z5_abs"] for e in with_rev if e["rev_yoy"] < 0.10],
        ),
    ]
    return [s for s in studies if s is not None]


def build_fundamental_intelligence(
    *,
    tickers: tuple[str, ...] = CORE_TICKERS,
    obs_db: Path = OBS.DB,
    pit_db: Path = PIT_DB,
    out_path: Path = FUNDAMENTALS_FILE,
    persist_observations: bool = True,
) -> dict[str, Any]:
    cik_map = fetch_cik_map(tickers)
    companies: dict[str, list[dict[str, Any]]] = {}
    all_obs_records: list[tuple[str, dict[str, Any]]] = []
    failed: list[dict[str, str]] = []

    for ticker in tickers:
        cik = cik_map.get(ticker.upper())
        if not cik:
            failed.append({"ticker": ticker, "reason": "cik_not_found"})
            continue
        try:
            facts = _sec_get(f"https://data.sec.gov/api/xbrl/companyfacts/CIK{cik}.json")
            recs = extract_discrete_periods(facts, ticker.upper(), max_periods=20)
            if recs:
                sym = ticker.upper()
                companies[sym] = recs
                all_obs_records.extend((sym, r) for r in recs)
            else:
                failed.append({"ticker": ticker, "reason": "no_discrete_periods"})
        except Exception as exc:
            failed.append({"ticker": ticker, "reason": str(exc)[:180]})
        time.sleep(SEC_PACE_SECONDS)

    if persist_observations and all_obs_records:
        _persist_to_observations(all_obs_records, obs_db=obs_db)

    studies = _post_filing_event_study(companies, pit_db=pit_db, lock_from=LR.LOCK_FROM)

    sectors_covered = sorted({
        COMPANY_METADATA.get(sym, {}).get("sector", "Other")
        for sym in companies
    })
    payload = {
        "contract": CONTRACT,
        "generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "source": "SEC EDGAR XBRL companyfacts API (discrete 10-Q quarterly & 10-K annual filings)",
        "governance": {
            "point_in_time_key": "sec_filed_date",
            "holdout_used": False,
            "agent_holdout_access": "forbidden",
            "holdout_lock_from": LR.LOCK_FROM,
        },
        "summary": {
            "companies_covered": len(companies),
            "sectors_covered": sectors_covered,
            "total_filings_stored": sum(len(v) for v in companies.values()),
            "failed_tickers": failed,
        },
        "company_metadata": {
            sym: COMPANY_METADATA[sym] for sym in sorted(companies) if sym in COMPANY_METADATA
        },
        "companies": companies,
        "empirical_studies": studies,
        "limitations": [
            "SEC XBRL companyfacts omit unaudited non-GAAP adjustments and company-provided guidance.",
            "Post-filing event studies only cover filings within pit_bars pre-holdout span (< 2026-05-28).",
            "Point-in-time cutoff strictly enforces filed <= as_of to eliminate restatement/filing look-ahead.",
        ],
    }
    payload["artifact_sha256"] = sha256_hex(canonical(payload["companies"]))
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(payload, separators=(",", ":")), encoding="utf-8")
    _cached_fundamentals.cache_clear()
    return payload


@lru_cache(maxsize=1)
def _cached_fundamentals(path_str: str) -> dict[str, Any] | None:
    p = Path(path_str)
    if not p.exists():
        return None
    return json.loads(p.read_text(encoding="utf-8"))


def load_fundamentals(
    *,
    ticker: str | None = None,
    sector: str | None = None,
    as_of: str | None = None,
    include_history: bool = False,
    fundamentals_path: Path = FUNDAMENTALS_FILE,
) -> dict[str, Any]:
    """Read-only point-in-time query: when `as_of` is passed, strips every filing with filed > as_of."""
    if as_of is not None:
        date.fromisoformat(as_of)

    data = _cached_fundamentals(str(fundamentals_path))
    if data is None:
        return {
            "contract": CONTRACT,
            "status": "unavailable",
            "companies": [],
            "governance": {"point_in_time_key": "sec_filed_date", "holdout_used": False, "agent_holdout_access": "forbidden"},
        }

    raw_companies: dict[str, list[dict[str, Any]]] = data.get("companies") or {}
    meta_map: dict[str, dict[str, str]] = data.get("company_metadata") or {}
    if ticker is not None:
        sym = ticker.strip().upper()
        if sym not in raw_companies:
            raise ValueError(f"unknown or uncovered ticker {sym!r}")
        selected_syms = [sym]
    else:
        selected_syms = sorted(raw_companies.keys())
        if sector is not None:
            sec_l = sector.strip().lower()
            selected_syms = [
                s for s in selected_syms
                if str((meta_map.get(s) or COMPANY_METADATA.get(s) or {}).get("sector", "")).lower() == sec_l
            ]

    out_companies: list[dict[str, Any]] = []
    for sym in selected_syms:
        filings = [
            f for f in raw_companies.get(sym, [])
            if as_of is None or str(f.get("filed", "")) <= as_of
        ]
        filings.sort(key=lambda r: (r["filed"], r["period_end"]))
        latest = filings[-1] if filings else None
        latest_q = next((f for f in reversed(filings) if f.get("period_type") == "quarterly"), None)
        meta = meta_map.get(sym) or COMPANY_METADATA.get(sym) or {}
        entry: dict[str, Any] = {
            "ticker": sym,
            "name": meta.get("name", sym),
            "sector": meta.get("sector"),
            "industry": meta.get("industry"),
            "filings_known_count": len(filings),
            "filings_first_filed": filings[0]["filed"] if filings else None,
            "filings_latest_filed": latest["filed"] if latest else None,
            "latest_filing": latest,
            "latest_quarterly": latest_q,
        }
        if include_history or ticker is not None:
            entry["history"] = filings
        out_companies.append(entry)

    return {
        "contract": CONTRACT,
        "status": "available",
        "generated_at": data.get("generated_at"),
        "source": data.get("source"),
        "filters": {
            "ticker": ticker.strip().upper() if ticker else None,
            "sector": sector,
            "as_of": as_of,
            "include_history": bool(include_history),
        },
        "summary": data.get("summary"),
        "companies": out_companies,
        "empirical_studies": data.get("empirical_studies") or [],
        "governance": data.get("governance"),
        "limitations": data.get("limitations"),
    }


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    sub = ap.add_subparsers(dest="cmd", required=True)
    b = sub.add_parser("build", help="Fetch SEC EDGAR XBRL fundamentals locally and write packaged JSON")
    b.add_argument("--out", type=Path, default=FUNDAMENTALS_FILE)
    args = ap.parse_args(argv)
    if args.cmd == "build":
        out = build_fundamental_intelligence(out_path=args.out)
        print(json.dumps({
            "contract": out["contract"],
            "summary": out["summary"],
            "empirical_studies": out["empirical_studies"],
            "out": str(args.out),
        }, indent=2))
        return 0
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
