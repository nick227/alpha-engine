"""Study procedures. Each takes the spec and an in-memory intraday_bars connection holding the frozen snapshot."""
from __future__ import annotations

import sqlite3
from typing import Any, Callable

from app.daytrade import evaluate as daytrade_eval
from app.daytrade import setups as S
from app.market_data import intraday_bars as store
from app.research.intraday import evaluator as EV


def setup_replay(spec: dict, conn: sqlite3.Connection) -> dict[str, Any]:
    """Replays the day-trade setups chronologically (app.daytrade.evaluate.replay_ticker, unchanged), then
    evaluates each setup against the matched random-entry benchmark."""
    ds, method = spec["dataset"], spec["method"]
    setups = tuple(method["setups"])
    reps = int(method.get("bootstrap_reps", 5000))
    bench_cfg = method.get("benchmark") or {}
    rows: list[dict] = []
    for t in ds["tickers"]:
        rows += [r for r in daytrade_eval.replay_ticker(conn, t, feed=ds.get("feed", "sip"), setups=setups, until=ds["end"])
                 if r["session"] >= ds["start"]]
    benchmark = None
    if bench_cfg.get("kind") == "matched_random_entry":
        draws = int(bench_cfg.get("draws", 20))
        benchmark, cache = {}, {}
        for r in rows:
            if r["result"] not in EV.RESOLVED:
                continue
            key = (r["ticker"], r["session"])
            if key not in cache:
                clock = daytrade_eval.clock_for(r["session"])
                cache[key] = (S.regular(store.read_session(conn, r["ticker"], r["session"], ds.get("feed", "sip")), clock), clock)
            rth, clock = cache[key]
            benchmark[(r["ticker"], r["session"], r["setup"])] = EV.random_entry_r(
                rth, clock, r["setup"], r["entry"] - r["stop"], draws=draws,
                seed=EV._seed(spec["id"], r["ticker"], r["session"], r["setup"]))
    summaries = {s: EV.summarize([r for r in rows if r["setup"] == s], benchmark=benchmark, reps=reps,
                                 seed=EV._seed(spec["id"], s)) for s in setups}
    EV.verdicts(summaries)
    for s in summaries.values():
        s["minimum_detectable_difference"] = EV.minimum_detectable_effect(s)
    return {"summaries": summaries, "rows": rows,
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


PROCEDURES: dict[str, Callable[[dict, sqlite3.Connection], dict]] = {"setup_replay": setup_replay}
