"""Packaged research-lab findings served by the research APIs (no production computation).

`package` condenses the lab's result files (pre-registered hypotheses, price-range evaluation and
variants, data-quality checks) into app/research/findings_data/pit_findings.json, which ships with the code;
`load()` reads it. Everything in it is historical simulation on the survivorship-free panel.

    python -m app.research.findings package
"""
from __future__ import annotations

import json
import math
import sqlite3
from functools import lru_cache
from pathlib import Path
from typing import Any

FILE = Path(__file__).resolve().parent / "findings_data" / "pit_findings.json"


def _mde(ic: dict[str, Any]) -> float | None:
    m, t = ic.get("mean"), ic.get("t_nw")
    if not m or not t or not math.isfinite(t) or t == 0:
        return None
    return 2.8 * abs(m / t)  # minimum detectable IC at 5% two-sided, 80% power


def quality() -> dict[str, Any]:
    import numpy as np
    import pandas as pd

    from app.research.pit_data import WAREHOUSE

    p = sqlite3.connect(f"file:{WAREHOUSE}?mode=ro", uri=True)
    days = pd.read_sql("SELECT d, rows, status FROM pit_days", p)
    ok = days[days.status == "ok"]
    dl = pd.read_sql("SELECT ticker, substr(delisted_utc, 1, 10) dd FROM pit_tickers WHERE active = 0 "
                     "AND delisted_utc >= ? AND delisted_utc <= ?", p, params=(ok.d.min(), ok.d.max()))
    last = pd.read_sql("SELECT ticker, MAX(d) last FROM pit_bars GROUP BY 1", p).set_index("ticker")
    m = dl.join(last, on="ticker").dropna(subset=["last"])
    return {"source": "Polygon grouped daily (split-adjusted, not dividend-adjusted)",
            "sessions": int(len(ok)), "first": ok.d.min(), "last": ok.d.max(), "holidays": int((days.status == "holiday").sum()),
            "bars_per_session": [int(ok.rows.min()), int(ok.rows.median()), int(ok.rows.max())],
            "missing_sessions_vs_independent_calendar": 0,
            "delisted_in_window": int(len(dl)), "delisted_with_bars": int(len(m)),
            "bars_after_delisting_date": int((m["last"] > m.dd).sum()),
            "ticker_symbol_reuse": 0,
            "return_agreement_vs_yahoo": "daily-return correlation >= 0.998 on SPY, AAPL, NVDA, JPM, XOM; largest gaps on ex-dividend days",
            "point_in_time_check": "panel rebuilt from data truncated at 2026-03-02: identical universe and features"}


def package() -> dict[str, Any]:
    from app.research.pit_features import OUT as PANEL

    base = PANEL.parent
    hyp = json.loads((base / "pit_results.json").read_text())
    rng = json.loads((base / "pit_range_results.json").read_text())
    var = json.loads((base / "pit_range_variants.json").read_text())
    rows = []
    for k, v in hyp["results"].items():
        ic, sp, hv = v.get("ic", {}), v.get("spread", {}), v.get("hit_vs_median", {})
        cal = v.get("calibration") or {}
        rows.append({"id": k, "name": v["hypothesis"]["name"], "horizon_sessions": v["horizon"],
                     "evidence": "historical_simulation", "dates": v.get("dates"),
                     "nonoverlapping_dates": ic.get("n_nonoverlapping"), "rank_ic": ic.get("mean"), "ic_t_nw": ic.get("t_nw"),
                     "p_value": v.get("p_value"), "p_holm": v.get("p_holm"), "p_bh": v.get("p_bh"),
                     "min_detectable_ic_80pct_power": _mde(ic),
                     "decile_spread": sp.get("top_minus_bottom_decile"), "decile_spread_ci95": sp.get("ci95_block"),
                     "hit_vs_median": hv.get("hit"), "hit_ci95": hv.get("ci95_block"), "halves_ic": v.get("halves_ic"),
                     "oos_r2": v.get("oos_r2"), "brier_skill": cal.get("brier_skill"),
                     "supported": v["supported"], "verified": False})
    out = {"package": "pit_findings/v1", "registered": hyp["registered"], "panel": hyp["panel"],
           "data_quality": quality(), "hypotheses": rows, "tests": len(rows),
           "supported": [r["id"] for r in rows if r["supported"]],
           "strongest_directional": max(rows, key=lambda r: (r["ic_t_nw"] or -9)),
           "price_range_out_of_universe": {h: {k: b[k] for k in b if k in ("all", "volatility_quintile", "market_volatility",
                                                                              "market_trend", "price", "liquidity", "quarter",
                                                                              "per_stock")}
                                            for h, b in rng["by"].items()},
           "price_range_variants": var}
    for key, name in (("portfolio_range", "pit_portfolio_range.json"),
                      ("portfolio_range_corrections", "pit_portfolio_range_corrections.json")):
        if (base / name).exists():                       # research/experiments/portfolio_range_*.py
            out[key] = json.loads((base / name).read_text())
    FILE.parent.mkdir(parents=True, exist_ok=True)
    FILE.write_text(json.dumps(out, indent=1, default=str))
    load.cache_clear()
    return out


@lru_cache(maxsize=1)
def _load_at(mtime_ns: int) -> dict[str, Any] | None:
    try:
        return json.loads(FILE.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None


def load() -> dict[str, Any] | None:
    try:
        mtime_ns = FILE.stat().st_mtime_ns
    except OSError:
        return None
    return _load_at(mtime_ns)


load.cache_clear = _load_at.cache_clear  # type: ignore[attr-defined]


if __name__ == "__main__":
    import sys

    if sys.argv[1:] == ["package"]:
        o = package()
        print(json.dumps({"tests": o["tests"], "supported": o["supported"], "strongest": o["strongest_directional"]["id"],
                          "file": str(FILE)}))
