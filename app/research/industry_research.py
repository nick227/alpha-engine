"""Comparative Company & Industry Point-in-Time Fundamental Research (MR E1).

Builds sector benchmarks, within-sector peer percentiles, financial stability comparisons,
and cross-sector empirical studies strictly from point-in-time SEC EDGAR filings
(`fundamental_intelligence.json`) and pre-holdout post-filing price behavior (`< LOCK_FROM`).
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
from app.research import fundamentals as FN
from app.research import lab_rules as LR
from app.research.pit_data import WAREHOUSE as PIT_DB
from app.research_publication.contract import canonical, sha256_hex

CONTRACT = "alpha-engine-industry-research/v1"
STORE = Path(__file__).resolve().parent / "findings_data"
INDUSTRIES_FILE = STORE / "industry_research.json"

BENCHMARK_METRICS = (
    "revenue_yoy_pct",
    "gross_margin",
    "operating_margin",
    "net_margin",
    "cfo_margin",
    "debt_to_equity",
    "cash_to_debt",
)


def _distribution_stats(values: list[float]) -> dict[str, Any] | None:
    clean = sorted(float(v) for v in values if v is not None and math.isfinite(float(v)))
    if not clean:
        return None
    arr = np.asarray(clean, dtype=float)
    return {
        "n": len(clean),
        "p25": round(float(np.quantile(arr, 0.25)), 6),
        "median": round(float(np.quantile(arr, 0.50)), 6),
        "p75": round(float(np.quantile(arr, 0.75)), 6),
        "min": round(float(arr.min()), 6),
        "max": round(float(arr.max()), 6),
    }


def _percentile_rank(value: float | None, peer_values: list[float], *, lower_is_better: bool = False) -> float | None:
    if value is None or not math.isfinite(float(value)):
        return None
    clean = [float(v) for v in peer_values if v is not None and math.isfinite(float(v))]
    if len(clean) < 2:
        return None
    x = float(value)
    if lower_is_better:
        count_worse_or_equal = sum(1 for v in clean if v > x or abs(v - x) < 1e-12)
        # Rank where lower value (e.g. debt_to_equity) yields higher percentile score
        strictly_worse = sum(1 for v in clean if v > x)
        ties = sum(1 for v in clean if abs(v - x) < 1e-12)
        rank = (strictly_worse + 0.5 * max(0, ties - 1)) / max(1, len(clean) - 1)
    else:
        strictly_lower = sum(1 for v in clean if v < x)
        ties = sum(1 for v in clean if abs(v - x) < 1e-12)
        rank = (strictly_lower + 0.5 * max(0, ties - 1)) / max(1, len(clean) - 1)
    return round(float(max(0.0, min(100.0, rank * 100.0))), 1)


def _latest_metrics_for_company(filings: list[dict[str, Any]]) -> tuple[dict[str, Any] | None, dict[str, float]]:
    if not filings:
        return None, {}
    # Prefer latest quarterly filing for operating flow + balance sheet, fall back to latest filing if missing a key
    ordered = sorted(filings, key=lambda r: (r["filed"], r["period_end"]))
    latest = ordered[-1]
    latest_q = next((f for f in reversed(ordered) if f.get("period_type") == "quarterly"), latest)
    extracted: dict[str, float] = {}
    for k in BENCHMARK_METRICS:
        for src in (latest_q, latest):
            val = (src.get("derived") or {}).get(k)
            if val is not None and math.isfinite(float(val)):
                extracted[k] = float(val)
                break
        if k not in extracted:
            for prev in reversed(ordered[:-1]):
                val = (prev.get("derived") or {}).get(k)
                if val is not None and math.isfinite(float(val)):
                    extracted[k] = float(val)
                    break
    return latest_q, extracted


def _post_filing_returns_by_sector(
    companies: dict[str, list[dict[str, Any]]],
    meta_map: dict[str, dict[str, str]],
    *,
    pit_db: Path = PIT_DB,
    lock_from: str = LR.LOCK_FROM,
) -> dict[str, list[float]]:
    if not pit_db.exists():
        return {}
    by_sector: dict[str, list[float]] = {}
    with sqlite3.connect(pit_db) as conn:
        for sym, recs in companies.items():
            sector = (meta_map.get(sym) or FN.COMPANY_METADATA.get(sym) or {}).get("sector")
            if not sector:
                continue
            bars = conn.execute(
                "SELECT d, c FROM pit_bars WHERE ticker = ? AND d < ? AND c > 0 ORDER BY d",
                (sym, lock_from),
            ).fetchall()
            if len(bars) < 40:
                continue
            dates = [str(r[0]) for r in bars]
            closes = [float(r[1]) for r in bars]
            for rec in recs:
                if rec.get("period_type") != "quarterly" or str(rec.get("filed", "")) >= lock_from:
                    continue
                idx = next((i for i, d in enumerate(dates) if d >= rec["filed"]), None)
                if idx is None or idx + 21 >= len(dates) or closes[idx] <= 0:
                    continue
                win = closes[idx : idx + 22]
                if any(abs(b / a - 1.0) > MAX_DAILY_MOVE for a, b in zip(win, win[1:])):
                    continue
                by_sector.setdefault(sector, []).append(closes[idx + 21] / closes[idx] - 1.0)
    return by_sector


def _kruskal_wallis_h(groups: list[list[float]]) -> dict[str, Any] | None:
    valid_groups = [g for g in groups if len(g) >= 2]
    if len(valid_groups) < 3:
        return None
    pooled = [(val, g_idx) for g_idx, grp in enumerate(valid_groups) for val in grp]
    n_total = len(pooled)
    if n_total < 10:
        return None
    pooled.sort(key=lambda pair: pair[0])
    ranks_sum = [0.0] * len(valid_groups)
    i = 0
    while i < n_total:
        j = i + 1
        while j < n_total and abs(pooled[j][0] - pooled[i][0]) < 1e-12:
            j += 1
        avg_rank = (i + 1 + j) / 2.0
        for k in range(i, j):
            ranks_sum[pooled[k][1]] += avg_rank
        i = j
    h_stat = (12.0 / (n_total * (n_total + 1))) * sum(
        (ranks_sum[g_idx] ** 2) / len(grp) for g_idx, grp in enumerate(valid_groups)
    ) - 3.0 * (n_total + 1)
    df = len(valid_groups) - 1
    # Wilson-Hilferty chi-squared approximation check vs asymptotic critical threshold (~p < 0.05)
    z_approx = (((h_stat / max(1, df)) ** (1.0 / 3.0)) - (1.0 - 2.0 / (9.0 * df))) / math.sqrt(2.0 / (9.0 * df)) if h_stat > 0 else -5.0
    from app.research import evaluation as EV
    p_val = EV.normal_p(z_approx) / 2.0 if z_approx > 0 else 1.0
    return {
        "groups": len(valid_groups),
        "observations": n_total,
        "h_statistic": round(float(h_stat), 4),
        "df": df,
        "approx_p_value": round(float(min(1.0, max(0.0, p_val))), 8),
        "significant_dispersion": bool(p_val < 0.05),
    }


def _plain_sector_takeaway(sector: str, count: int, bench: dict[str, Any]) -> str:
    op = bench.get("operating_margin")
    rev = bench.get("revenue_yoy_pct")
    de = bench.get("debt_to_equity")
    parts: list[str] = [f"{sector} covers {count} tracked companies."]
    if op is not None:
        parts.append(f"Typical operating margin sits at {op['median'] * 100:.1f}% (middle half {op['p25'] * 100:.1f}% to {op['p75'] * 100:.1f}%).")
    if rev is not None:
        parts.append(f"Median revenue growth is {rev['median'] * 100:+.1f}% year over year.")
    if de is not None:
        parts.append(f"Typical long-term debt to equity is {de['median']:.2f}x.")
    return " ".join(parts)


def build_industry_research(
    *,
    fundamentals_path: Path = FN.FUNDAMENTALS_FILE,
    pit_db: Path = PIT_DB,
    out_path: Path = INDUSTRIES_FILE,
) -> dict[str, Any]:
    if not fundamentals_path.exists():
        raise FileNotFoundError(f"fundamental intelligence file not found: {fundamentals_path}")
    fund = json.loads(fundamentals_path.read_text(encoding="utf-8"))
    companies: dict[str, list[dict[str, Any]]] = fund.get("companies") or {}
    meta_map: dict[str, dict[str, str]] = fund.get("company_metadata") or {}

    company_rows_raw: list[dict[str, Any]] = []
    by_sector_metrics: dict[str, dict[str, list[float]]] = {}
    by_sector_tickers: dict[str, list[str]] = {}

    for sym in sorted(companies.keys()):
        filings = companies.get(sym) or []
        latest_q, metrics = _latest_metrics_for_company(filings)
        if not latest_q:
            continue
        meta = meta_map.get(sym) or FN.COMPANY_METADATA.get(sym) or {}
        sector = str(meta.get("sector") or "Other")
        industry = str(meta.get("industry") or sector)
        name = str(meta.get("name") or sym)
        by_sector_tickers.setdefault(sector, []).append(sym)
        sec_m = by_sector_metrics.setdefault(sector, {m: [] for m in BENCHMARK_METRICS})
        for m in BENCHMARK_METRICS:
            if m in metrics:
                sec_m[m].append(metrics[m])
        company_rows_raw.append({
            "ticker": sym,
            "name": name,
            "sector": sector,
            "industry": industry,
            "latest_filed": latest_q["filed"],
            "latest_period_end": latest_q["period_end"],
            "metrics": {k: round(v, 6) for k, v in metrics.items()},
        })

    post_ret_by_sector = _post_filing_returns_by_sector(companies, meta_map, pit_db=pit_db, lock_from=LR.LOCK_FROM)

    sectors: list[dict[str, Any]] = []
    for sector in sorted(by_sector_tickers.keys()):
        tickers = sorted(by_sector_tickers[sector])
        sec_m = by_sector_metrics[sector]
        benchmarks = {
            m: stats
            for m in BENCHMARK_METRICS
            if (stats := _distribution_stats(sec_m.get(m) or [])) is not None
        }
        ret_stats = _distribution_stats(post_ret_by_sector.get(sector) or [])
        sectors.append({
            "sector": sector,
            "company_count": len(tickers),
            "tickers": tickers,
            "benchmarks": benchmarks,
            "post_filing_21s_return": ret_stats,
            "plain_takeaway": _plain_sector_takeaway(sector, len(tickers), benchmarks),
        })

    sector_metric_lookup = by_sector_metrics
    companies_out: list[dict[str, Any]] = []
    for row in company_rows_raw:
        sector = row["sector"]
        sec_vals = sector_metric_lookup.get(sector, {})
        pct: dict[str, float] = {}
        for m in ("revenue_yoy_pct", "gross_margin", "operating_margin", "net_margin", "cfo_margin"):
            pr = _percentile_rank(row["metrics"].get(m), sec_vals.get(m) or [])
            if pr is not None:
                pct[m] = pr
        stab = _percentile_rank(row["metrics"].get("debt_to_equity"), sec_vals.get("debt_to_equity") or [], lower_is_better=True)
        if stab is not None:
            pct["balance_sheet_stability"] = stab
        peers = [t for t in by_sector_tickers.get(sector, []) if t != row["ticker"]]
        companies_out.append({
            **row,
            "sector_percentiles": pct,
            "peer_tickers": peers,
        })

    cross_sector_studies: list[dict[str, Any]] = []
    for metric, title in (
        ("operating_margin", "Operating profitability differs systematically across GICS sectors."),
        ("revenue_yoy_pct", "Year-over-year revenue growth rates diverge across GICS sectors."),
        ("debt_to_equity", "Long-term debt leverage differs meaningfully across GICS sectors."),
    ):
        groups = [by_sector_metrics[s["sector"]].get(metric) or [] for s in sectors]
        kw = _kruskal_wallis_h(groups)
        if kw:
            cross_sector_studies.append({
                "id": f"cross_sector_{metric}_dispersion",
                "metric": metric,
                "hypothesis": title,
                "verdict": "supported" if kw["significant_dispersion"] else "not_supported",
                **kw,
            })

    payload = {
        "contract": CONTRACT,
        "generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "source": "SEC EDGAR XBRL filings indexed by filed date + pre-holdout pit_bars",
        "governance": {
            "point_in_time_key": "sec_filed_date",
            "holdout_used": False,
            "agent_holdout_access": "forbidden",
            "holdout_lock_from": LR.LOCK_FROM,
        },
        "summary": {
            "sectors_covered": len(sectors),
            "companies_covered": len(companies_out),
            "cross_sector_studies_count": len(cross_sector_studies),
        },
        "sectors": sectors,
        "companies": companies_out,
        "cross_sector_studies": cross_sector_studies,
        "limitations": [
            "Tracked companies represent large liquid S&P 500 constituents rather than the full small-cap universe.",
            "Sector comparisons use latest reported quarterly SEC XBRL figures indexed strictly by filed date.",
            "Financials (banks and insurers) do not report standard GAAP gross profit or traditional industrial debt-to-equity.",
        ],
    }
    payload["artifact_sha256"] = sha256_hex(canonical(payload["sectors"]))
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(payload, separators=(",", ":")), encoding="utf-8")
    _cached_industries.cache_clear()
    return payload


@lru_cache(maxsize=1)
def _cached_industries(path_str: str) -> dict[str, Any] | None:
    p = Path(path_str)
    if not p.exists():
        return None
    return json.loads(p.read_text(encoding="utf-8"))


def load_industries(
    *,
    sector: str | None = None,
    tickers: str | None = None,
    limit: int = 80,
    industries_path: Path = INDUSTRIES_FILE,
) -> dict[str, Any]:
    data = _cached_industries(str(industries_path))
    if data is None:
        return {
            "contract": CONTRACT,
            "status": "unavailable",
            "sectors": [],
            "companies": [],
            "cross_sector_studies": [],
            "governance": {"point_in_time_key": "sec_filed_date", "holdout_used": False, "agent_holdout_access": "forbidden"},
        }
    sectors = list(data.get("sectors") or [])
    companies = list(data.get("companies") or [])
    if sector is not None and sector.strip():
        sec_l = sector.strip().lower()
        sectors = [s for s in sectors if str(s.get("sector", "")).lower() == sec_l]
        companies = [c for c in companies if str(c.get("sector", "")).lower() == sec_l]
    if tickers is not None and tickers.strip():
        wanted = {t.strip().upper() for t in tickers.split(",") if t.strip()}
        companies = [c for c in companies if str(c.get("ticker", "")).upper() in wanted]
    lim = max(1, min(200, int(limit)))
    return {
        "contract": CONTRACT,
        "status": "available",
        "generated_at": data.get("generated_at"),
        "artifact_sha256": data.get("artifact_sha256"),
        "filters": {"sector": sector, "tickers": tickers, "limit": lim},
        "summary": data.get("summary"),
        "sectors": sectors,
        "companies": companies[:lim],
        "cross_sector_studies": data.get("cross_sector_studies") or [],
        "governance": data.get("governance"),
        "limitations": data.get("limitations") or [],
    }


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    sub = ap.add_subparsers(dest="cmd", required=True)
    b = sub.add_parser("build", help="Build industry_research.json from packaged fundamentals")
    b.add_argument("--fundamentals", type=Path, default=FN.FUNDAMENTALS_FILE)
    b.add_argument("--out", type=Path, default=INDUSTRIES_FILE)
    args = ap.parse_args(argv)
    if args.cmd == "build":
        out = build_industry_research(fundamentals_path=args.fundamentals, out_path=args.out)
        print(json.dumps({"contract": out["contract"], "summary": out["summary"], "out": str(args.out)}, indent=2))
        return 0
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
