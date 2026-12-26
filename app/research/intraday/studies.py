"""Study procedures. Each takes the spec and an in-memory intraday_bars connection holding the frozen snapshot."""
from __future__ import annotations

import sqlite3
from typing import Any, Callable

from app.daytrade import evaluate as daytrade_eval
from app.daytrade import setups as S
from app.market_data import intraday_bars as store
from app.research.intraday import as_traded as AT
from app.research.intraday import evaluator as EV


def setup_replay(spec: dict, bars_for: Callable[[str], sqlite3.Connection], *,
                 adjustments: dict[str, dict[str, tuple[float, float]]] | None = None) -> dict[str, Any]:
    """Replays the day-trade setups chronologically (app.daytrade.evaluate.replay_ticker, unchanged), then
    evaluates each setup against the matched random-entry benchmark. `bars_for(ticker)` returns an intraday_bars
    connection holding that ticker's frozen bars; one ticker is in memory at a time.

    method.price_basis: `adjusted` (default, as the 12-21 study ran) or `as_traded` (each session at the prices
    traded that day; see as_traded.py). `as_traded` needs `adjustments` and refuses a ticker whose factors don't
    share the snapshot's adjustment epoch."""
    ds, method = spec["dataset"], spec["method"]
    feed = ds.get("feed", "sip")
    setups = tuple(method["setups"])
    reps = int(method.get("bootstrap_reps", 5000))
    bench_cfg = method.get("benchmark") or {}
    draws = int(bench_cfg.get("draws", 20))
    use_bench = bench_cfg.get("kind") == "matched_random_entry"
    as_traded_basis = method.get("price_basis", "adjusted") == "as_traded"
    if as_traded_basis and adjustments is None:
        raise ValueError("price_basis as_traded needs adjustment factors")
    epoch: dict[str, dict] = {}
    skipped: dict[str, int] = {}
    rows: list[dict] = []
    benchmark: dict[tuple, float] | None = {} if use_bench else None
    for t in ds["tickers"]:
        conn = bars_for(t)
        try:
            if as_traded_basis:
                adj = adjustments[t]
                check = AT.epoch_check(conn, t, {d: v[1] for d, v in adj.items()}, feed)
                epoch[t] = check
                if not check["ok"]:
                    raise RuntimeError(f"{t}: adjustment factors don't match the snapshot (median gap {check['median_gap']})")
                replayed, info = AT.replay_ticker(conn, t, {d: v[0] for d, v in adj.items()}, feed=feed, setups=setups,
                                                  until=ds["end"])
                skipped[t] = info["sessions_without_factor"]
            else:
                replayed = daytrade_eval.replay_ticker(conn, t, feed=feed, setups=setups, until=ds["end"])
            mine = [r for r in replayed if r["session"] >= ds["start"]]
            if use_bench:
                cache = {}
                for r in mine:
                    if r["result"] not in EV.RESOLVED:
                        continue
                    if r["session"] not in cache:
                        clock = daytrade_eval.clock_for(r["session"])
                        rth = S.regular(store.read_session(conn, t, r["session"], feed), clock)
                        cache[r["session"]] = (AT.scale_bars(rth, r["factor"]) if as_traded_basis else rth, clock)
                    rth, clock = cache[r["session"]]
                    benchmark[(t, r["session"], r["setup"])] = EV.random_entry_r(
                        rth, clock, r["setup"], r["entry"] - r["stop"], draws=draws,
                        seed=EV._seed(spec["id"], t, r["session"], r["setup"]))
        finally:
            conn.close()
        rows += mine
    summaries = {s: EV.summarize([r for r in rows if r["setup"] == s], benchmark=benchmark, reps=reps,
                                 seed=EV._seed(spec["id"], s)) for s in setups}
    EV.verdicts(summaries)
    for s in summaries.values():
        s["minimum_detectable_difference"] = EV.minimum_detectable_effect(s)
    return {"summaries": summaries, "rows": rows,
            "price_basis": {"basis": "as_traded" if as_traded_basis else "adjusted", "epoch_check": epoch or None,
                            "sessions_without_factor": skipped or None},
            "rules": {"outcome": list(S.OUTCOME_RULES), "friction_per_share": S.FRICTION_PER_SHARE, "reward_r": S.REWARD_R,
                      "setup_version": S.VERSION, "verdict": EV.__doc__.split("Verdict (fixed before any run):")[1].split("A backtest")[0].strip()}}


def compare_reproduction(spec: dict, summaries: dict[str, dict]) -> dict[str, Any]:
    """Each originally reported figure against the reproduction, within the declared tolerance."""
    rep = spec["reproduces"]
    tol = rep["tolerance"]
    parts = {}
    for setup, exp in rep["expected"].items():
        got = summaries.get(setup) or {}
        n, avg = got.get("n"), got.get("avg_r")
        n_ok = n is not None and abs(n - exp["n"]) <= tol["n_relative"] * exp["n"]
        r_ok = avg is not None and abs(avg - exp["avg_r"]) <= tol["avg_r_absolute"] + 1e-9
        parts[setup] = {"expected": exp, "reproduced": {"n": n, "avg_r": avg}, "n_within_tolerance": n_ok,
                        "avg_r_within_tolerance": r_ok, "status": "reproduced" if n_ok and r_ok else "not_reproduced"}
    for item in rep.get("not_reproducible", []):
        parts[item["part"]] = {"status": "not_reproducible", "reason": item["reason"]}
    statuses = {p["status"] for p in parts.values()}
    overall = "reproduced" if statuses <= {"reproduced", "not_reproducible"} and "reproduced" in statuses else (
        "partially_reproduced" if "reproduced" in statuses else "not_reproduced")
    return {"overall": overall, "parts": parts, "tolerance": tol}


PROCEDURES: dict[str, Callable[..., dict]] = {"setup_replay": setup_replay}
