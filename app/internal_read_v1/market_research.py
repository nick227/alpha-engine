"""Bounded research projection of the existing price-context calculator (contract alpha-engine-market-research/v1.1).

v1.1 adds, without changing anything v1 returned, an AI context pack for the requested session:
  priceRange         latest price_range/v2 forecasts known by the session (the forecasts route's research-mode
                     rules: feature_session <= session, created_at by the end of the session day UTC)
  rangeReliability   pooled historical-simulation and forward coverage known by the same cutoff (not ticker-specific)
  marketState        VIX close, VIX / VIX3M and SPY 21-session realized volatility from stored macro-tier bars
  directionalSignal  validated strategies in strategy_forward_performance (as of now)
  summary            2-4 deterministic sentences built only from the fields above
Every addition is absent when its data is unavailable; nothing is filled with a default.

v1.2 adds baseRates (app/research/base_rates.py): today's state from the stock's stored bars at the session (VIX
from marketState), the matching cells of the lab-built historical table with their sample sizes and stability
labels, and one sentence. Historical frequencies, not a forecast. Omitted for sessions before the table's as-of.
"""
from __future__ import annotations

from datetime import date, datetime, time, timedelta, timezone
import math
import sqlite3

import pandas as pd

from app.core.price_context import build_price_context_for_event_with_resolution, default_benchmark_tickers
from app.internal_read_v1.regime_read import regime_series
from app.research_publication.contract import bars_fingerprint
from app.research_publication.service import load_bars

CONTRACT = "alpha-engine-market-research/v1.2"
VIX_ELEVATED, VIX_STRESSED = 20.0, 30.0       # summary wording only: calm < 20 <= elevated < 30 <= stressed
TERM_STRUCTURE_CONTANGO_MAX = 0.98
TERM_STRUCTURE_INVERTED_MIN = 1.02
VOL_SPREAD_ALIGNED_BAND = 3.0                # vol points: |VIX - SPY 21d realized| < 3 -> aligned
RANGE_HORIZONS = (5, 21)


def build_market_research(conn: sqlite3.Connection, *, ticker: str, session: str, bars_loader=load_bars) -> dict:
    day = date.fromisoformat(session)
    end = datetime.combine(day, time.max, timezone.utc)
    benchmarks = tuple(s for s in default_benchmark_tickers() if s != ticker)
    loaded = bars_loader(conn, [ticker, *benchmarks], 260, until=session)
    frames, snapshots = {}, {}
    unavailable = []
    for symbol in [ticker, *benchmarks]:
        rows = [r for r in loaded.get(symbol, []) if isinstance(r, (list, tuple)) and len(r) == 6
                and isinstance(r[0], str) and r[0] <= session]
        if not rows or len(rows) < 21 or rows[-1][0] != session:
            unavailable.append(symbol)
            continue
        if any(not all(isinstance(n, (int, float)) and math.isfinite(n) for n in r[1:])
               or min(r[1:5]) <= 0 or r[5] < 0 or r[2] < max(r[1], r[4])
               or r[3] > min(r[1], r[4]) for r in rows):
            unavailable.append(symbol)
            continue
        if any(a[0] >= b[0] for a, b in zip(rows, rows[1:])):
            unavailable.append(symbol)
            continue
        snapshots[symbol] = rows
        frames[symbol] = pd.DataFrame(rows, columns=['timestamp', 'open', 'high', 'low', 'close', 'volume'])
        frames[symbol]['timestamp'] = pd.to_datetime(frames[symbol]['timestamp'], utc=True)
    base = {"contract": CONTRACT, "symbol": ticker, "asOfSession": session,
            "source": "alpha-engine price_context and session bars", "unavailableSymbols": unavailable,
            "method": "build_price_context_for_event_with_resolution/1d",
            "units": {"returns": "fraction", "returnHorizons": "calendar_days", "prices": "USD"},
            "limitations": ["Reconstructed from currently stored bars; not a historical data-vintage guarantee.",
                            "Relative return is not correlation or evidence of causality.",
                            "Prices are as stored; corporate-action discontinuities may affect results.",
                            "Ranges describe the size of likely moves, not their direction."]}
    pack = context_pack(conn, ticker=ticker, session=session) if conn is not None else {}
    if ticker not in frames:
        return {**base, "status": "unavailable", **pack, **_summary(ticker, session, None, pack)}
    context = build_price_context_for_event_with_resolution(
        ticker_bars=frames[ticker], event_ts=end, timeframe='1d',
        horizons_minutes=(1440, 10080, 43200),
        benchmark_bars_by_ticker={s: frames[s] for s in benchmarks if s in frames},
        benchmark_tickers=benchmarks)
    keys = ['entry_price', 'realized_volatility', 'volume_ratio', 'vwap_distance', 'range_expansion', 'zscore_20']
    # The shared calculator also produces future labels and coarse placeholder values.
    # Only expose actual backward-looking metrics; insufficient windows remain absent.
    for suffix, days in [('1d', 1), ('7d', 7), ('30d', 30)]:
        if snapshots[ticker][0][0] <= (day - timedelta(days=days)).isoformat():
            keys.append(f'return_{suffix}')
    metrics = {k: context[k] for k in keys if isinstance(context.get(k), (int, float))
               and math.isfinite(context[k])}
    relative = {k: v for k, v in context.items() if k.startswith('rel_return_')
                and k.split('_vs_')[0].removeprefix('rel_') in metrics and math.isfinite(v)}
    rows = snapshots[ticker]
    regimes = regime_series([r[0] for r in rows], [r[4] for r in rows])
    return {**base, "status": "available", "metrics": metrics, **pack,
            **_summary(ticker, session, metrics.get("entry_price"), pack),
            "benchmarks": context.get('benchmarks', {}), "relativeReturns": relative,
            "regime": regimes[-1] if regimes else None,
            "barFingerprints": {s: bars_fingerprint(r) for s, r in snapshots.items()},
            "observedSessions": {s: {"first": r[0][0], "last": r[-1][0], "count": len(r)}
                                 for s, r in snapshots.items()}}


# ── v1.1 context pack ──────────────────────────────────────────────────────────────────────────────────

def _cutoff(session: str) -> str:
    """Known by the end of the session day (UTC): the endpoint's as-of rule for bars, applied to forecasts."""
    return f"{session}T23:59:59.999Z"


def _price_range(conn: sqlite3.Connection, ticker: str, session: str) -> tuple[dict | None, dict | None]:
    from app.internal_read_v1.research_console.common import table_present
    from app.internal_read_v1.research_console.forecasts import _research_forecasts

    if not table_present(conn, "price_range_forecasts"):
        return None, None
    res = _research_forecasts(conn, ticker=ticker, horizon=None, cutoff=_cutoff(session), limit=10, offset=0)
    rows = [r for r in (res.get("latest") or {}).get("rows") or [] if r["horizon_sessions"] in RANGE_HORIZONS]
    price_range = None
    if rows:
        price_range = {
            "method": rows[0]["method"], "featureSession": rows[0]["feature_session"],
            "availableAt": max(r["available_at"] for r in rows), "close": rows[0]["close"],
            "horizons": {str(r["horizon_sessions"]): {
                "lower80": r["lower80"], "upper80": r["upper80"], "lower50": r["lower50"], "upper50": r["upper50"],
                "width80Pct": r["width80_pct"], "width50Pct": r["width50_pct"]} for r in rows},
            "units": {"bounds": "USD", "widthPct": "fraction of close"}}
    cal = res.get("calibration") or {}
    hist = [{"horizonSessions": c["horizon_sessions"], "coverage80": c["coverage80"], "coverage50": c["coverage50"],
             "n": c["forecasts"], "asOf": c["computed_at"], "testWindow": c["test_window"]}
            for c in cal.get("historical_simulation") or [] if c["horizon_sessions"] in RANGE_HORIZONS]
    fwd = [{"horizonSessions": c["horizon_sessions"], "coverage80": c["coverage80"], "coverage50": c["coverage50"],
            "n": c["forecasts"], "forecastDates": c["forecast_dates"], "asOf": session, "status": c["status"]}
           for c in cal.get("forward") or [] if c["horizon_sessions"] in RANGE_HORIZONS]
    reliability = None
    if hist or fwd:
        reliability = {"scope": "pooled across the forecast universe; not specific to this ticker",
                       "target": {"coverage80": 0.80, "coverage50": 0.50}}
        if hist:
            reliability["historicalSimulation"] = hist
        if fwd:
            reliability["forward"] = fwd
    return price_range, reliability


def _close_on(conn: sqlite3.Connection, symbol: str, session: str, last: int = 1) -> list[float] | None:
    from app.market_data.bars_store import session_bars

    rows = session_bars(conn, symbol, through=session, last=last)
    if len(rows) < last or not rows or rows[-1][0] != session:
        return None
    return [float(r[1]) for r in rows]


def _market_state_interpretations(out: dict) -> tuple[dict, list[str]]:
    """Deterministic research facts for marketState; keys are emitted only when underlying inputs exist."""
    interpretations: dict = {}
    if "vixClose" in out:
        vix = float(out["vixClose"])
        level = "calm" if vix < VIX_ELEVATED else "elevated" if vix < VIX_STRESSED else "stressed"
        bucket = "<15" if vix < 15.0 else "15-25" if vix <= 25.0 else ">25"
        interpretations["volatilityLevel"] = {
            "state": level,
            "baseRateBucket": bucket,
            "thresholds": {"elevatedAt": VIX_ELEVATED, "stressedAt": VIX_STRESSED},
            "fact": (
                f"VIX closed at {vix:.2f}, in the {level} volatility band "
                f"(thresholds: <{VIX_ELEVATED:.0f} calm, {VIX_ELEVATED:.0f}-{VIX_STRESSED:.0f} elevated, "
                f">={VIX_STRESSED:.0f} stressed; base-rate bucket {bucket})."
            ),
        }
    if "vixToVix3m" in out:
        ratio = float(out["vixToVix3m"])
        if ratio < TERM_STRUCTURE_CONTANGO_MAX:
            ts_state = "contango"
            ts_desc = "contango (3-month implied volatility exceeds near-term VIX; normal upward-sloping term structure)"
        elif ratio > TERM_STRUCTURE_INVERTED_MIN:
            ts_state = "inverted"
            ts_desc = "inverted / backwardated (near-term VIX exceeds 3-month implied volatility; near-term stress)"
        else:
            ts_state = "flat"
            ts_desc = "flat (near-term VIX and 3-month VIX3M are near parity)"
        interpretations["termStructure"] = {
            "state": ts_state,
            "ratio": round(ratio, 4),
            "aboveParity": ratio > 1.0,
            "thresholds": {
                "contangoBelow": TERM_STRUCTURE_CONTANGO_MAX,
                "invertedAbove": TERM_STRUCTURE_INVERTED_MIN,
            },
            "fact": (
                f"VIX/VIX3M ratio is {ratio:.4f} ({ts_desc}; "
                f"ratio < {TERM_STRUCTURE_CONTANGO_MAX:.2f} is contango, "
                f"> {TERM_STRUCTURE_INVERTED_MIN:.2f} is inverted)."
            ),
        }
    if "vixClose" in out and "spyRealizedVol21" in out:
        vix_pct = float(out["vixClose"])
        realized_pct = float(out["spyRealizedVol21"]) * 100.0
        spread = round(vix_pct - realized_pct, 2)
        if spread >= VOL_SPREAD_ALIGNED_BAND:
            vr_state = "implied_above_realized"
            vr_desc = "implied volatility trades at a premium above 21-session realized volatility"
        elif spread <= -VOL_SPREAD_ALIGNED_BAND:
            vr_state = "realized_above_implied"
            vr_desc = "21-session realized volatility exceeds VIX implied volatility"
        else:
            vr_state = "aligned"
            vr_desc = "VIX implied volatility and 21-session SPY realized volatility are aligned"
        interpretations["impliedVsRealized"] = {
            "state": vr_state,
            "vixImpliedVolPct": round(vix_pct, 2),
            "spyRealizedVol21Pct": round(realized_pct, 2),
            "spreadVolPoints": spread,
            "alignedBandVolPoints": VOL_SPREAD_ALIGNED_BAND,
            "fact": (
                f"VIX implied volatility ({vix_pct:.2f}%) vs SPY 21-session annualized realized volatility "
                f"({realized_pct:.2f}%) is a {spread:+.2f} vol-point spread ({vr_desc})."
            ),
        }
    return interpretations, [item["fact"] for item in interpretations.values()]


def _market_state(conn: sqlite3.Connection, session: str) -> dict | None:
    from app.internal_read_v1.research_console.common import table_present

    if not table_present(conn, "price_bars"):
        return None
    out: dict = {}
    vix, vix3m = _close_on(conn, "^VIX", session), _close_on(conn, "^VIX3M", session)
    if vix:
        out["vixClose"] = vix[-1]
        if vix3m:
            out["vixToVix3m"] = vix[-1] / vix3m[-1]
    spy = _close_on(conn, "SPY", session, last=22)
    if spy:
        r = [b / a - 1.0 for a, b in zip(spy, spy[1:])]
        mean = sum(r) / len(r)
        out["spyRealizedVol21"] = math.sqrt(sum((x - mean) ** 2 for x in r) / (len(r) - 1) * 252)
    if not out:
        return None
    interpretations, facts = _market_state_interpretations(out)
    return {"asOfSession": session, **out,
            "interpretations": interpretations,
            "researchFacts": facts,
            "units": {"vixClose": "index points", "vixToVix3m": "ratio (> 1: near-term stress above 3-month)",
                      "spyRealizedVol21": "annualized standard deviation of 21 daily returns"}}


def _directional(conn: sqlite3.Connection) -> dict | None:
    from app.engine.forward_evaluation import METHOD as EVAL_METHOD
    from app.internal_read_v1.research_console.common import fetch_one, table_present

    if not table_present(conn, "strategy_forward_performance"):
        return None
    row = fetch_one(conn, "SELECT COUNT(DISTINCT CASE WHEN validated_edge = 1 THEN strategy_id END) AS n, "
                          "MAX(computed_at) AS at FROM strategy_forward_performance WHERE tenant_id = 'default'") or {}
    n = int(row.get("n") or 0)
    out = {"status": "validated" if n else "none_validated", "validatedStrategies": n, "method": EVAL_METHOD}
    if row.get("at"):
        out["asOf"] = row["at"]
    return out


def context_pack(conn: sqlite3.Connection, *, ticker: str, session: str) -> dict:
    price_range, reliability = _price_range(conn, ticker, session)
    market = _market_state(conn, session)
    parts = {"priceRange": price_range, "rangeReliability": reliability,
             "marketState": market, "directionalSignal": _directional(conn),
             "baseRates": _base_rates(conn, ticker, session, market)}
    return {k: v for k, v in parts.items() if v is not None}


def _money(x: float) -> str:
    return f"${x:,.2f}"


def _summary(ticker: str, session: str, close: float | None, pack: dict) -> dict:
    """2-4 sentences, deterministic, stating only numbers present in the response."""
    out = []
    if isinstance(close, (int, float)):
        out.append(f"{ticker} closed at {_money(close)} on {session}.")
    pr = pack.get("priceRange")
    h5 = (pr or {}).get("horizons", {}).get("5")
    if h5:
        half = h5["width80Pct"] / 2 * 100
        stale = "" if pr["featureSession"] == session else f" (forecast made on {pr['featureSession']})"
        text = (f"Over the next 5 sessions its 80% range is {_money(h5['lower80'])}-{_money(h5['upper80'])} "
                f"(about ±{half:.1f}%){stale}")
        hist = [c for c in (pack.get("rangeReliability") or {}).get("historicalSimulation", [])
                if c["horizonSessions"] == 5]
        if hist:
            text += f"; historically such ranges held about {hist[0]['coverage80'] * 100:.0f}% of the time across stocks"
        out.append(text + ".")
    elif out:
        out.append("No range forecast is available as of this session.")
    vix = (pack.get("marketState") or {}).get("vixClose")
    if isinstance(vix, (int, float)):
        level = "calm" if vix < VIX_ELEVATED else "elevated" if vix < VIX_STRESSED else "stressed"
        out.append(f"Market volatility is {level} (VIX {vix:.1f}).")
    ds = pack.get("directionalSignal")
    if ds:
        out.append("No directional signal is validated." if ds["status"] == "none_validated" else
                   f"{ds['validatedStrategies']} strategies have a validated directional edge.")
    return {"summary": " ".join(out[:4])} if out else {}


# ── v1.2 historical base rates ─────────────────────────────────────────────────────────────────────────

def _cell_out(row: dict) -> dict:
    from app.research import base_rates as B

    out = {"n": int(row["n"]), "episodes": int(row["episodes"]), "label": row["label"]}
    if row["episodes"] >= B.MIN_EPISODES:                      # under the minimum: counts only, no percentages
        out.update({k: float(row[k]) for k in ("pct_up", "median", "p10", "p90", "mean", "diff_from_normal")})
        out["diff_ci95"] = [float(row["diff_ci_low"]), float(row["diff_ci_high"])]
        if row.get("spread_ratio") is not None and row["spread_ratio"] == row["spread_ratio"]:
            out["spread_ratio"] = float(row["spread_ratio"])
            out["spread_ci95"] = [float(row["spread_ci_low"]), float(row["spread_ci_high"])]
            out["spread_label"] = row["spread_label"]
        if row.get("std_spread_ratio") is not None and row["std_spread_ratio"] == row["std_spread_ratio"]:
            out["std_spread_ratio"] = float(row["std_spread_ratio"])
            out["std_spread_ci95"] = [float(row["std_spread_ci_low"]), float(row["std_spread_ci_high"])]
            out["std_spread_label"] = row["std_spread_label"]
    return out


def _base_rates(conn: sqlite3.Connection, ticker: str, session: str, market: dict | None) -> dict | None:
    from app.market_data.bars_store import session_bars
    from app.research import base_rates as B

    loaded = B.load()
    if loaded is None or not table_present_bars(conn):
        return None
    man, table = loaded
    head = {"tableAsOf": man["tableAsOf"], "dataset": man["dataset"], "builtAt": man["built_at"],
            "evidence": "historical frequencies pooled over the survivorship-free panel (~1,000 stocks a day); "
                        "not a forecast", "minEpisodes": man["min_episodes"]}
    if session < man["tableAsOf"]:
        return {**head, "status": "unavailable", "reason": "table built after session"}
    rows = session_bars(conn, ticker, through=session, last=B.VOL_WINDOW + 70)
    if not rows or rows[-1][0] != session:
        return {**head, "status": "unavailable", "reason": f"no stored bar for {ticker} on {session}"}
    values = B.state_from_closes([float(r[1]) for r in rows])
    vix = (market or {}).get("vixClose")
    values["mkt"] = float(vix) if isinstance(vix, (int, float)) else None
    state = {k: {"value": v, "bucket": B.bucket(k, v)} for k, v in values.items() if v is not None}
    if "move1" not in state:
        return {**head, "status": "unavailable", "reason": "today's move is not measurable (missing bar or a "
                                                           "price discontinuity)", "state": state}
    views = []
    for view, dims in B.VIEWS.items():
        if any(d not in state for d in dims):
            continue
        cell = "|".join(f"{d}={state[d]['bucket']}" for d in dims)
        sub = table[(table.view == view) & (table.cell == cell)]
        views.append({"view": view, "dimensions": list(dims), "cell": cell,
                      "horizons": {str(int(r["horizon"])): _cell_out(r) for r in sub.to_dict("records")}})
    out = {**head, "status": "available", "state": state, "views": views,
           "units": {"move1": "today's return in units of the stock's daily volatility (sigma_v2)",
                     "volst": "percentile of today's volatility within the stock's last 252 sessions",
                     "dhigh": "close / highest close of the last 126 sessions", "mkt": "VIX close",
                     "returns": "fraction, close to close"}}
    sentence = _base_rate_sentence(views)
    if sentence:
        out["summary"] = sentence
    return out


def table_present_bars(conn: sqlite3.Connection) -> bool:
    from app.internal_read_v1.research_console.common import table_present

    return table_present(conn, "price_bars")


def _base_rate_sentence(views: list[dict]) -> str | None:
    """One sentence, numbers and labels from the views only: 'historically', never a prediction."""
    from app.research import base_rates as B

    for v in sorted(views, key=lambda v: -len(v["dimensions"])):          # the most specific cell first
        h5 = v["horizons"].get("5")
        if h5 and h5["episodes"] >= B.MIN_EPISODES:
            what = "situations like today's" if v["view"] == "full" else "days with a similar move"
            avg = ("the average outcome differed from normal" if h5["label"] == B.LABEL_DIFFERS
                   else "the average outcome was not different from normal")
            if h5.get("std_spread_label") in ("more than its usual range", "less than its usual range"):
                size = (f"{h5['std_spread_ratio']:.1f}× more than" if h5["std_spread_ratio"] > 1
                        else f"{h5['std_spread_ratio']:.1f}× as much as")
                return (f"Historically, after {what} ({h5['episodes']} independent episodes) stocks moved {size} "
                        f"their usual 5-session range; {avg}.")
            tail = ("a reliable difference from a normal week" if h5["label"] == B.LABEL_DIFFERS
                    else "no reliable difference from a normal week")
            return (f"Historically, {what} ({h5['episodes']} independent episodes) were followed by a rise "
                    f"{h5['pct_up'] * 100:.0f}% of the time over 5 sessions; {tail}.")
    counts = [v["horizons"]["5"]["episodes"] for v in views if "5" in v["horizons"]]
    if counts:
        return f"Too few similar past situations ({max(counts)} independent episodes) to give percentages."
    return None
