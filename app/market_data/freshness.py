"""Data freshness: is each research input current enough to compute on today?

Exchange-traded symbols are measured in *sessions* behind the market reference (the latest
SPY/QQQ bar), counted from the reference's own stored session dates, so exchange holidays are
never mistaken for staleness. The reference itself must be recent against the wall clock, which
separates "the market data job has not run" from "this symbol is not being ingested".
"""
from __future__ import annotations

import sqlite3
from datetime import date, datetime, timezone
from typing import Any

import numpy as np

from app.market_data import fred as fred_store
from app.market_data.bars_store import last_bar_dates
from app.market_data.config import fred_series, load_config, resolve_universe

REFERENCE_SYMBOLS = ("SPY", "QQQ")


class StaleDataError(RuntimeError):
    def __init__(self, message: str, report: dict[str, Any]) -> None:
        super().__init__(message)
        self.report = report


def _reference_sessions(conn: sqlite3.Connection, limit: int = 90) -> list[str]:
    marks = ",".join("?" * len(REFERENCE_SYMBOLS))
    rows = conn.execute(
        f"SELECT DISTINCT substr(timestamp, 1, 10) AS d FROM price_bars WHERE tenant_id = 'default' "
        f"AND timeframe = '1d' AND close > 0 AND ticker IN ({marks}) ORDER BY d DESC LIMIT ?",
        (*REFERENCE_SYMBOLS, limit),
    ).fetchall()
    # session rows only: weekday dates (legacy intraday/mock rows share the date prefix and are harmless)
    return sorted({r[0] for r in rows if date.fromisoformat(r[0]).weekday() < 5})


def build_report(conn: sqlite3.Connection, *, today: date | None = None, cfg: dict[str, Any] | None = None,
                 universe: dict[str, list[str]] | None = None) -> dict[str, Any]:
    cfg = cfg or load_config()
    fcfg = cfg["freshness"]
    today = today or datetime.now(timezone.utc).date()
    sessions = _reference_sessions(conn)
    reference = sessions[-1] if sessions else None
    ref_age = int(np.busday_count(date.fromisoformat(reference), today)) if reference else None
    ref_ok = reference is not None and ref_age <= int(fcfg["reference_max_age_business_days"])
    max_lag = int(fcfg["max_lag_sessions"])
    crypto = {str(s).upper() for s in fcfg.get("crypto_symbols") or []}
    crypto_max = int(fcfg["crypto_max_lag_days"])
    universe = universe if universe is not None else resolve_universe(conn, cfg)

    tiers_out: dict[str, Any] = {}
    for tier, symbols in universe.items():
        latest = last_bar_dates(conn, symbols)
        stale, missing = [], []
        for s in symbols:
            d = latest.get(s)
            if d is None:
                missing.append(s)
                continue
            if s in crypto:
                if (today - date.fromisoformat(d)).days > crypto_max:
                    stale.append({"symbol": s, "last": d})
                continue
            lag = sum(1 for x in sessions if x > d) if sessions else None
            if lag is None or lag > max_lag:
                stale.append({"symbol": s, "last": d, "lag_sessions": lag})
        n = len(symbols)
        current = n - len(stale) - len(missing)
        coverage = (current / n) if n else 1.0
        need = float((fcfg.get("min_coverage") or {}).get(tier, 1.0))
        tiers_out[tier] = {"symbols": n, "current": current, "coverage": round(coverage, 4), "min_coverage": need,
                           "ok": bool(ref_ok and coverage >= need), "stale": stale[:50],
                           "stale_count": len(stale), "missing": missing[:50], "missing_count": len(missing)}

    fred_out: dict[str, Any] = {}
    lat = fred_store.latest_dates(conn)
    freq = {k.upper(): v for k, v in (fcfg.get("fred_frequency") or {}).items()}
    ages = fcfg["fred_max_age_days"]
    for s in fred_series(cfg):
        d = lat.get(s)
        allowed = int(ages[freq.get(s, "daily")])
        age = (today - date.fromisoformat(d)).days if d else None
        fred_out[s] = {"last": d, "age_days": age, "max_age_days": allowed, "ok": age is not None and age <= allowed}

    ok = ref_ok and all(t["ok"] for t in tiers_out.values()) and all(f["ok"] for f in fred_out.values())
    return {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "today": today.isoformat(),
        "ok": ok,
        "reference": {"symbols": list(REFERENCE_SYMBOLS), "latest_session": reference,
                      "age_business_days": ref_age, "ok": ref_ok},
        "tiers": tiers_out,
        "fred": fred_out,
    }


def require_fresh(conn: sqlite3.Connection, *, tiers: list[str], fred: list[str] | None = None,
                  today: date | None = None) -> dict[str, Any]:
    """Fail closed: raise StaleDataError unless the named tiers (and FRED series) are current."""
    report = build_report(conn, today=today)
    problems = []
    if not report["reference"]["ok"]:
        problems.append(f"market reference stale (latest {report['reference']['latest_session']})")
    for t in tiers:
        info = report["tiers"].get(t)
        if info is None:
            problems.append(f"unknown tier {t}")
        elif not info["ok"]:
            problems.append(f"{t}: coverage {info['coverage']:.2%} < {info['min_coverage']:.0%}")
    for s in fred or []:
        info = report["fred"].get(s.upper())
        if info is None or not info["ok"]:
            problems.append(f"FRED {s} stale ({(info or {}).get('last')})")
    if problems:
        raise StaleDataError("; ".join(problems), report)
    return report
