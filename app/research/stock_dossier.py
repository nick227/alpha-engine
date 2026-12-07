"""Stock-Specific Evidence Dossiers & Directory (MR E4, contract alpha-engine-stock-dossier/v1).

Combines SEC EDGAR point-in-time financials, sector/industry peer comparisons,
live calibrated `price_range/v2` uncertainty bands, bounded historical analogs,
and connected Knowledge Registry findings into one attributable dossier per ticker.
"""
from __future__ import annotations

import json
import math
import sqlite3
from datetime import datetime, timezone
from typing import Any

from app.internal_read_v1 import market_research as MR
from app.internal_read_v1.research_console.common import table_present
from app.market_data.bars_store import session_bars
from app.research import analogs as AN
from app.research import contradictions as CT
from app.research import fundamentals as FN
from app.research import industry_research as IR
from app.research import investigations as INV
from app.research import knowledge_registry as KR
from app.research import lab_rules as LR
from app.research import library_service as LS
from app.research import syntheses as SYN
from app.research_publication.contract import canonical, sha256_hex

CONTRACT = "alpha-engine-stock-dossier/v1"
DIRECTORY_CONTRACT = "alpha-engine-stock-directory/v1"


def _latest_session_in_db(conn: sqlite3.Connection | None) -> str | None:
    if conn is None or not table_present(conn, "price_bars"):
        return None
    row = conn.execute(
        "SELECT MAX(substr(timestamp, 1, 10)) FROM price_bars "
        "WHERE tenant_id = 'default' AND timeframe = '1d' AND close > 0"
    ).fetchone()
    return str(row[0])[:10] if row and row[0] else None


def _trailing_behavior(conn: sqlite3.Connection | None, symbol: str, latest_session: str | None) -> dict[str, Any] | None:
    if conn is None or latest_session is None or not table_present(conn, "price_bars"):
        return None
    bars = session_bars(conn, symbol, columns="close", through=latest_session, last=70)
    if not bars or len(bars) < 6:
        return None
    closes = [float(b[1]) for b in bars if b[1] and float(b[1]) > 0]
    if len(closes) < 6:
        return None
    last_close = closes[-1]
    ret_5s = (closes[-1] / closes[-6] - 1.0) if len(closes) >= 6 else None
    ret_21s = (closes[-1] / closes[-22] - 1.0) if len(closes) >= 22 else None
    ret_63s = (closes[-1] / closes[-64] - 1.0) if len(closes) >= 64 else None
    daily_rets = [
        closes[i] / closes[i - 1] - 1.0
        for i in range(max(1, len(closes) - 21), len(closes))
        if abs(closes[i] / closes[i - 1] - 1.0) <= 0.50
    ]
    ann_vol = None
    if len(daily_rets) >= 10:
        mean_r = sum(daily_rets) / len(daily_rets)
        var_r = sum((x - mean_r) ** 2 for x in daily_rets) / (len(daily_rets) - 1)
        ann_vol = math.sqrt(var_r) * math.sqrt(252.0)
    return {
        "as_of_session": str(bars[-1][0]),
        "last_close": round(last_close, 4),
        "return_5s": round(ret_5s, 6) if ret_5s is not None else None,
        "return_21s": round(ret_21s, 6) if ret_21s is not None else None,
        "return_63s": round(ret_63s, 6) if ret_63s is not None else None,
        "realized_vol_21s_ann": round(ann_vol, 4) if ann_vol is not None else None,
    }


def _plain_dossier_summary(
    *,
    ticker: str,
    name: str,
    sector: str | None,
    fund_entry: dict[str, Any] | None,
    ind_row: dict[str, Any] | None,
    price_range: dict[str, Any] | None,
    analogs: dict[str, Any] | None,
) -> list[str]:
    lines: list[str] = []
    if fund_entry and fund_entry.get("latest_quarterly"):
        lq = fund_entry["latest_quarterly"]
        der = lq.get("derived") or {}
        rev_g = der.get("revenue_yoy_pct")
        op_m = der.get("operating_margin")
        sec_txt = f" in {sector}" if sector else ""
        parts = [f"{name} ({ticker}){sec_txt} last filed quarterly SEC numbers on {lq['filed']}."]
        if rev_g is not None and op_m is not None:
            parts.append(f"Revenue grew {rev_g * 100:+.1f}% year over year with an operating margin of {op_m * 100:.1f}%.")
        elif op_m is not None:
            parts.append(f"Operating margin stood at {op_m * 100:.1f}%.")
        lines.append(" ".join(parts))

    if ind_row and ind_row.get("sector_percentiles"):
        pcts = ind_row["sector_percentiles"]
        op_p = pcts.get("operating_margin")
        stab_p = pcts.get("balance_sheet_stability")
        cmp_parts = []
        if op_p is not None:
            cmp_parts.append(f"higher operating margin than {op_p:.0f}% of tracked {sector} peers")
        if stab_p is not None:
            cmp_parts.append(f"lower leverage than {stab_p:.0f}% of peers")
        if cmp_parts:
            lines.append("Within its sector, the company shows " + " and ".join(cmp_parts) + ".")

    if price_range and (price_range.get("horizons") or {}).get("21"):
        h21 = price_range["horizons"]["21"]
        lines.append(
            f"Calibrated 1-month uncertainty spans {h21['lower80']:.2f} to {h21['upper80']:.2f} "
            f"(80% expected interval around {price_range['close']:.2f})."
        )
    elif analogs and analogs.get("outcome_distribution"):
        od = analogs["outcome_distribution"]
        lines.append(
            f"Across {od['sample_size']} comparable historical setups, 1-month returns landed between "
            f"{od['p10'] * 100:+.1f}% and {od['p90'] * 100:+.1f}% most of the time."
        )

    if not lines:
        lines.append(f"Evidence dossier for {name} ({ticker}) combining currently available Alpha Engine datasets.")
    return lines


def _kind(sym: str) -> str:
    """Security kind from the canonical registry identity (ETFs with price ranges are not companies)."""
    from app.securities.registry import identity_config

    return identity_config()["kinds"].get(sym, ("company", ""))[0]


def _etf_name(sym: str) -> str | None:
    from app.securities.registry import identity_config

    hit = identity_config()["kinds"].get(sym)
    return hit[1] if hit else None


def list_stock_directory(conn: sqlite3.Connection | None) -> dict[str, Any]:
    """Lightweight searchable directory of all covered equities."""
    fn_all = FN.load_fundamentals(include_history=False)
    ind_all = IR.load_industries(limit=200)
    ind_by_sym = {c["ticker"]: c for c in (ind_all.get("companies") or [])}

    live_tickers: set[str] = set()
    if conn is not None and table_present(conn, "price_range_forecasts"):
        for r in conn.execute("SELECT DISTINCT ticker FROM price_range_forecasts").fetchall():
            live_tickers.add(str(r[0]).upper())

    entries: list[dict[str, Any]] = []
    seen: set[str] = set()
    for comp in fn_all.get("companies") or []:
        sym = str(comp["ticker"]).upper()
        seen.add(sym)
        lq = comp.get("latest_quarterly") or comp.get("latest_filing") or {}
        der = lq.get("derived") or {}
        ind_row = ind_by_sym.get(sym) or {}
        entries.append({
            "ticker": sym,
            "kind": _kind(sym),
            "name": comp.get("name") or sym,
            "sector": comp.get("sector"),
            "industry": comp.get("industry"),
            "latest_filed": comp.get("filings_latest_filed"),
            "filings_count": comp.get("filings_known_count", 0),
            "has_live_range": sym in live_tickers,
            "revenue_yoy_pct": der.get("revenue_yoy_pct"),
            "operating_margin": der.get("operating_margin"),
            "net_margin": der.get("net_margin"),
            "cfo_margin": der.get("cfo_margin"),
            "debt_to_equity": der.get("debt_to_equity"),
            "sector_percentiles": ind_row.get("sector_percentiles") or {},
        })

    for sym in sorted(live_tickers - seen):
        meta = FN.COMPANY_METADATA.get(sym) or {}
        entries.append({
            "ticker": sym,
            "kind": _kind(sym),
            "name": meta.get("name") or _etf_name(sym) or sym,
            "sector": meta.get("sector"),
            "industry": meta.get("industry"),
            "latest_filed": None,
            "filings_count": 0,
            "has_live_range": True,
            "revenue_yoy_pct": None,
            "operating_margin": None,
            "net_margin": None,
            "cfo_margin": None,
            "debt_to_equity": None,
            "sector_percentiles": {},
        })

    return LS._sanitize_json({
        "contract": DIRECTORY_CONTRACT,
        "generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "governance": {
            "point_in_time_key": "sec_filed_date",
            "holdout_used": False,
            "agent_holdout_access": "forbidden",
            "holdout_lock_from": LR.LOCK_FROM,
        },
        "summary": {
            "total_stocks": len(entries),
            "with_fundamentals": sum(1 for e in entries if e["filings_count"] > 0),
            "with_live_range": sum(1 for e in entries if e["has_live_range"]),
            "by_kind": {k: sum(1 for e in entries if e["kind"] == k) for k in sorted({e["kind"] for e in entries})},
        },
        "stocks": entries,
    })


def build_stock_dossier(conn: sqlite3.Connection | None, ticker: str, *, as_of: str | None = None) -> dict[str, Any] | None:
    """Build a unified, attributable research dossier for one stock."""
    sym = ticker.strip().upper()
    if not sym:
        return None

    fund_entry = None
    try:
        loaded_fn = FN.load_fundamentals(ticker=sym, as_of=as_of, include_history=True)
        fund_entry = (loaded_fn.get("companies") or [None])[0]
    except ValueError:
        fund_entry = None

    ind_all = IR.load_industries(tickers=sym, limit=5)
    ind_row = (ind_all.get("companies") or [None])[0]
    sector = (fund_entry or {}).get("sector") or (ind_row or {}).get("sector") or (FN.COMPANY_METADATA.get(sym) or {}).get("sector")
    sector_benchmark = None
    if sector:
        sec_full = IR.load_industries(sector=sector, limit=5)
        sector_benchmark = (sec_full.get("sectors") or [None])[0]

    latest_session = as_of or _latest_session_in_db(conn)
    trailing = _trailing_behavior(conn, sym, latest_session)

    price_range = None
    range_reliability = None
    market_state = None
    if conn is not None and latest_session is not None:
        try:
            pack = MR.context_pack(conn, ticker=sym, session=latest_session)
            price_range = pack.get("priceRange")
            range_reliability = pack.get("rangeReliability")
            market_state = pack.get("marketState")
        except Exception:
            pass

    analogs_summary = None
    if conn is not None:
        try:
            an = AN.find_historical_analogs(conn, ticker=sym, as_of=as_of, horizon=21, top_k=20, mode="ticker")
            if an.get("status") == "available":
                analogs_summary = {
                    "anchor_session": an.get("anchor_session"),
                    "horizon_sessions": 21,
                    "outcome_distribution": an.get("outcome_distribution"),
                    "nearest_matches": (an.get("analogs") or [])[:5],
                    "limitations": an.get("limitations") or [],
                }
        except ValueError:
            analogs_summary = None

    has_live_bars = trailing is not None or price_range is not None
    if fund_entry is None and ind_row is None and not has_live_bars:
        return None

    meta = FN.COMPANY_METADATA.get(sym) or {}
    name = (fund_entry or {}).get("name") or (ind_row or {}).get("name") or meta.get("name") or sym
    industry = (fund_entry or {}).get("industry") or (ind_row or {}).get("industry") or meta.get("industry")

    # Select relevant scientific records mentioning this ticker, sector, or core fundamental/range evidence
    reg = KR.build_knowledge_registry(conn)
    contra = CT.load_contradictions()
    syn = SYN.load_syntheses()
    inv = INV.load_investigations()

    relevant_records: list[dict[str, Any]] = []
    seen_rec: set[str] = set()

    def _push_rec(rec_id: str, title: str, kind: str, status: str, reason: str) -> None:
        if rec_id in seen_rec:
            return
        seen_rec.add(rec_id)
        relevant_records.append({
            "record_id": rec_id,
            "title": title,
            "kind": kind,
            "status": status,
            "relevance": reason,
        })

    for item in inv.get("investigations") or []:
        _push_rec(f"investigation:{item['investigation_id']}", item["title"], "connected_investigation", item["verdict"], "Applies across tracked equities")

    relevant_contradictions: list[dict[str, Any]] = []
    for c in contra.get("contradictions") or []:
        if sym in (c.get("related_tickers") or []) or (sector and sector in (c.get("related_sectors") or [])) or c["kind"] == "subgroup_divergence":
            _push_rec(f"contradiction:{c['contradiction_id']}", c["title"], "contradiction", c["status"], f"Related to {sector or sym}")
            if len(relevant_contradictions) < 4:
                relevant_contradictions.append({
                    "contradiction_id": c["contradiction_id"],
                    "title": c["title"],
                    "status": c["status"],
                    "plain_explanation": c["plain_explanation"],
                })

    for f in reg.get("findings") or []:
        txt = json.dumps(f).lower()
        if sym.lower() in txt or (sector and sector.lower() in txt) or f["category"] in ("fundamental_study", "base_rates"):
            _push_rec(f["id"], f["title"], f["category"], f["status"], f"Relevant to {sym} / fundamentals")
        if len(relevant_records) >= 12:
            break

    allowed_topics = {
        "Corporate Fundamentals",
        "Uncertainty & Volatility",
        "Directional Signals",
        "Open Questions & Conflicts",
    }
    if fund_entry is not None:
        allowed_topics.add("Corporate Filings & Reactions")

    relevant_syntheses = [
        {
            "synthesis_id": s["synthesis_id"],
            "slug": s["slug"],
            "title": s["title"],
            "dek": s["dek"],
            "topic": s["topic"],
        }
        for s in (syn.get("syntheses") or [])
        if s["topic"] in allowed_topics
    ]

    plain_summary = _plain_dossier_summary(
        ticker=sym,
        name=name,
        sector=sector,
        fund_entry=fund_entry,
        ind_row=ind_row,
        price_range=price_range,
        analogs=analogs_summary,
    )

    limitations = [
        "SEC filings are indexed strictly by public SEC `filed` dates; unaudited consensus estimates are excluded.",
        "Calibrated price ranges describe uncertainty bounds around current prices, not directional forecasts.",
        "Research holdout periods (< 2026-05-28 gate) remain locked for model training and validation.",
    ]

    payload = {
        "contract": CONTRACT,
        "generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "identity": {
            "ticker": sym,
            "name": name,
            "sector": sector,
            "industry": industry,
            "coverage_flags": {
                "has_fundamentals": fund_entry is not None,
                "has_industry_peers": ind_row is not None,
                "has_live_range": price_range is not None,
                "has_trailing_bars": trailing is not None,
                "has_analogs": analogs_summary is not None,
            },
        },
        "plain_summary": plain_summary,
        "uncertainty_and_behavior": {
            "trailing": trailing,
            "price_range": price_range,
            "range_reliability": range_reliability,
            "market_state": market_state,
        },
        "fundamentals": fund_entry,
        "industry_comparison": {
            "company": ind_row,
            "sector_benchmark": sector_benchmark,
        } if (ind_row or sector_benchmark) else None,
        "historical_analogs": analogs_summary,
        "scientific_evidence": {
            "records": relevant_records[:12],
            "syntheses": relevant_syntheses,
            "contradictions": relevant_contradictions,
        },
        "limitations": limitations,
        "governance": {
            "point_in_time_key": "sec_filed_date",
            "holdout_used": False,
            "agent_holdout_access": "forbidden",
            "holdout_lock_from": LR.LOCK_FROM,
        },
    }
    payload["dossier_sha256"] = sha256_hex(canonical({"ticker": sym, "identity": payload["identity"], "fundamentals_count": (fund_entry or {}).get("filings_known_count")}))
    return LS._sanitize_json(payload)
