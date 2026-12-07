"""Session record (alpha-engine-session/v1): the canonical account of one market session.

For a market session it reports:
* **stages**: every lifecycle attempt with state, duration and the specific failure reason;
* **run days**: the UTC days whose runs belong to the session, separating the day new market data
  produced it from later re-checks (weekends, holidays) that found no newer session;
* **calculations**: per output, what the session's runs generated, what already existed, the method
  version, processed securities and the source of every count;
* **evaluations**: forward evaluations that resolved at the session;
* **freshness**: how far the session is behind the market, and the market-data tiers;
* **artifacts**: reference datasets that come from the research build, not from the session;
* **service**: whether the API process is initializing, ready or recovering from a failed start.

Counts state their source: ``table:<name>`` (read from stored rows), ``run`` (recorded by the run in
``research_runs``), ``status_file`` (the stage's latest status file, used only when it belongs to the same
run), or ``not_recorded`` (runs before P1 did not keep that count).
"""
from __future__ import annotations

import json
import re
import sqlite3
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any, Callable

from app.contracts.outputs import get as output

CONTRACT = "alpha-engine-session/v1"
SESSION_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
OK = "succeeded"


def _stage_names() -> tuple[str, ...]:
    from app.jobs.research_lifecycle import STAGE_NAMES

    return STAGE_NAMES


def _depends() -> dict[str, tuple[str, ...]]:
    from app.jobs.research_lifecycle import DEPENDS

    return DEPENDS


def _seconds(start: str | None, end: str | None) -> float | None:
    try:
        return round((datetime.fromisoformat(str(end)) - datetime.fromisoformat(str(start))).total_seconds(), 1)
    except (TypeError, ValueError):
        return None


def _has_table(conn: sqlite3.Connection, name: str) -> bool:
    return conn.execute("SELECT 1 FROM sqlite_master WHERE type IN ('table','view') AND name = ?", (name,)).fetchone() is not None


# ── Attribution of runs to sessions ────────────────────────────────────────────────────────────────────
def _all_runs(conn: sqlite3.Connection) -> list[dict[str, Any]]:
    if not _has_table(conn, "research_runs"):
        return []
    rows = conn.execute("SELECT id, cycle_id, stage, market_session, utc_day, attempt, state, reason, started_at, "
                        "finished_at, summary_json FROM research_runs ORDER BY started_at").fetchall()
    out = []
    for r in rows:
        d = dict(r)
        try:
            d["summary"] = json.loads(d.pop("summary_json") or "{}")
        except ValueError:
            d["summary"] = {}
        out.append(d)
    return out


def attribute(runs: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Set ``session`` on every run. Session stages carry their session. A market-data run belongs to the
    session whose stages ran on the same UTC day: it may be logged against the previous session when
    live bars for the new session arrived while it ran. With no such stages that day (weekend or
    holiday re-check) it keeps the session it found."""
    day_session: dict[str, str] = {}
    for r in runs:
        if r["stage"] != "market_data" and r["market_session"] and r["utc_day"] not in day_session:
            day_session[r["utc_day"]] = r["market_session"]
    for r in runs:
        r["session"] = day_session.get(r["utc_day"], r["market_session"]) if r["stage"] == "market_data" else r["market_session"]
    return runs


def _attempt(r: dict[str, Any]) -> dict[str, Any]:
    s = r["summary"]
    detail = s.get("error") or s.get("detail")
    if not detail and s.get("errors"):
        detail = s["errors"] if isinstance(s["errors"], (list, dict)) else str(s["errors"])
    return {"id": r["id"], "cycle_id": r["cycle_id"], "utc_day": r["utc_day"], "attempt": r["attempt"],
            "state": r["state"], "reason": r["reason"], "detail": detail or None,
            "counted": r["state"] != "skipped", "started_at": r["started_at"], "finished_at": r["finished_at"],
            "duration_seconds": _seconds(r["started_at"], r["finished_at"]), "output_run_id": s.get("run_id")}


# ── Stages ─────────────────────────────────────────────────────────────────────────────────────────────
def _stage(name: str, rows: list[dict[str, Any]], ok_by_stage: dict[str, bool]) -> dict[str, Any]:
    from app.jobs.research_lifecycle import MAX_ATTEMPTS

    attempts = [_attempt(r) for r in rows]
    success = next((a for a in attempts if a["state"] == OK), None)
    last = attempts[-1] if attempts else None
    if success:
        state, reason = OK, None
    elif last and last["state"] == "running" and not last["finished_at"]:
        state, reason = "running", None
    elif not attempts:
        needs = [n for n in _depends().get(name, ()) if not ok_by_stage.get(n)]
        state, reason = "not_run", (f"needs {', '.join(needs)}" if needs else "not yet due")
    elif sum(1 for a in attempts if a["counted"]) >= MAX_ATTEMPTS:
        state, reason = "exhausted", last["reason"] or last["detail"]
    else:
        state, reason = last["state"], last["reason"] or last["detail"]
    failures = [{"attempt": a["attempt"], "utc_day": a["utc_day"], "state": a["state"],
                 "reason": a["reason"], "detail": a["detail"], "counted": a["counted"]}
                for a in attempts if a["state"] != OK]
    return {"stage": name, "state": state, "reason": reason, "attempts": len(attempts),
            "run_id": (success or {}).get("output_run_id"), "duration_seconds": (success or {}).get("duration_seconds"),
            "total_seconds": round(sum(a["duration_seconds"] or 0 for a in attempts), 1),
            "started_at": attempts[0]["started_at"] if attempts else None,
            "finished_at": (success or last or {}).get("finished_at"),
            "failures": failures, "history": attempts}


def _status(stages: list[dict[str, Any]]) -> tuple[str, list[str]]:
    reasons = [f"{s['stage']}: {s['state']}" + (f" ({s['reason']})" if s["reason"] else "")
               for s in stages if s["state"] != OK]
    if all(s["state"] == OK for s in stages):
        return "complete", []
    if any(s["state"] == "running" for s in stages):
        return "running", reasons
    if any(s["state"] in ("failed", "exhausted", "blocked", "partial") for s in stages):
        return "failed", reasons
    return "incomplete", reasons


# ── Run days ───────────────────────────────────────────────────────────────────────────────────────────
def _bars_written(summary: dict[str, Any]) -> dict[str, Any] | None:
    bars = (summary.get("counts") or {}).get("bars")
    if not isinstance(bars, dict):
        return None
    return {k: sum(int((t or {}).get(k) or 0) for t in bars.values()) for k in ("inserted", "corrected", "unchanged")}


def _run_days(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    days: dict[str, list[dict[str, Any]]] = {}
    for r in rows:
        days.setdefault(r["utc_day"], []).append(r)
    session_day = next((d for d in sorted(days) if any(r["stage"] != "market_data" for r in days[d])), None)
    out = []
    for d in sorted(days):
        rs = days[d]
        weekend = date.fromisoformat(d).weekday() >= 5
        if d == session_day:
            kind = "session_run"
        elif session_day and d > session_day or not session_day:
            kind = "weekend_recheck" if weekend else "recheck"
        else:
            kind = "market_data_only"
        md = [r for r in rs if r["stage"] == "market_data" and r["state"] == OK]
        out.append({"utc_day": d, "kind": kind, "weekend": weekend, "new_session": kind == "session_run",
                    "stages": [f"{r['stage']}:{r['state']}" for r in rs],
                    "bars_written": _bars_written(md[-1]["summary"]) if md else None,
                    "note": None if kind == "session_run" else
                    "no newer market session; downstream stages did not run (bars may be corrected or backfilled)"})
    return out


# ── Calculations ───────────────────────────────────────────────────────────────────────────────────────
def _status_file(stage: str, db: str | None, attempt: dict[str, Any] | None) -> dict[str, Any] | None:
    """The stage's latest status file, only when it was written by this attempt."""
    if not db or not attempt:
        return None
    from app.jobs.research_lifecycle import stage_status

    try:
        st = stage_status(stage, db) or {}
    except Exception:
        return None
    run_id = (attempt.get("summary") or {}).get("run_id")
    if run_id and st.get("run_id") == run_id:
        return st
    fin = st.get("finished_at")
    if not run_id and fin and attempt.get("started_at") and attempt.get("finished_at") \
            and attempt["started_at"] <= fin <= attempt["finished_at"]:
        return st
    return None


def _counts_for(stage: str, row: dict[str, Any] | None, db: str | None) -> tuple[dict[str, Any], str]:
    if not row:
        return {}, "not_recorded"
    c = (row["summary"] or {}).get("counts")
    if c:
        return c, "run"
    st = _status_file(stage, db, row)
    if st:
        from app.jobs.research_lifecycle import _counts

        return _counts(st), "status_file"
    return {}, "not_recorded"


def _calc(output_id: str, **kw: Any) -> dict[str, Any]:
    o = output(output_id)
    base = {"output_id": output_id, "title": o.title, "class": o.cls, "status": o.status,
            "count_definition": o.count_definition, "method": o.method}
    base.update(kw)
    return base


def _method_version(m: str | None) -> dict[str, Any] | None:
    if not m:
        return None
    head, _, ver = str(m).partition("/")
    return {"id": m, "family": head, "version": ver or None}


def _safe(fn: Callable[[], dict[str, Any]], output_id: str) -> dict[str, Any]:
    try:
        return fn()
    except sqlite3.OperationalError as exc:
        return _calc(output_id, provenance="unavailable", error=str(exc)[:200])


def _calculations(conn: sqlite3.Connection, session: str, ok_rows: dict[str, dict[str, Any] | None],
                  db: str | None) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    md = ok_rows.get("market_data")

    # Market data: bars and macro vintages (counts recorded by the run from P1 on).
    def bars() -> dict[str, Any]:
        c, src = _counts_for("market_data", md, db)
        fresh = (md or {}).get("summary", {}).get("freshness") or {}
        tiers = c.get("bars") or {}
        written = _bars_written({"counts": c}) if tiers else None
        return _calc("daily_bars", stage="market_data", run_id=(md or {}).get("id"), provenance=(
            "generated" if written and written["inserted"] else "existing" if written else
            ("not_recorded" if md else "not_produced")),
            processed_securities=sum(int(t.get("symbols") or 0) for t in tiers.values()) if tiers else None,
            counts={"by_tier": tiers or None, "written": written,
                    "coverage": {k: {x: v.get(x) for x in ("coverage", "stale_count", "missing_count")}
                                 for k, v in (fresh.get("tiers") or {}).items()} or None},
            counts_source=src)
    out.append(bars())

    def macro() -> dict[str, Any]:
        c, src = _counts_for("market_data", md, db)
        m = c.get("macro")
        return _calc("macro_series", stage="market_data", provenance=(
            "generated" if m and m.get("written") else "existing" if m else ("not_recorded" if md else "not_produced")),
            counts=m, counts_source=src)
    out.append(macro())

    # Discovery (experimental screens) and the internal feature snapshot.
    disc = ok_rows.get("discovery")

    def discovery() -> dict[str, Any]:
        s = (disc or {}).get("summary") or {}
        as_of = s.get("as_of_date")
        stored = None
        if as_of and _has_table(conn, "discovery_candidates"):
            r = conn.execute("SELECT COUNT(*), COUNT(DISTINCT symbol), COUNT(DISTINCT strategy_type) FROM discovery_candidates "
                             "WHERE tenant_id = 'default' AND as_of_date = ?", (as_of,)).fetchone()
            stored = {"rows": r[0], "symbols": r[1], "strategies": r[2]}
        persisted = (s.get("persisted") or {}).get("candidates")
        c, src = _counts_for("discovery", disc, db)
        return _calc("discovery_screens", stage="discovery", run_id=s.get("run_id"),
                     method_recorded=_method_version(c.get("source")),
                     provenance="generated" if persisted else ("existing" if stored and stored["rows"] else "not_produced"),
                     processed_securities=c.get("scored"),
                     counts={"candidates_persisted": persisted, "by_strategy": s.get("strategies"),
                             "stored_for_as_of": stored, "as_of_date": as_of, "universe": c.get("universe"),
                             "excluded": c.get("excluded")},
                     counts_source="run" if s else "not_recorded", stored_source="table:discovery_candidates")
    out.append(_safe(discovery, "discovery_screens"))

    def features() -> dict[str, Any]:
        s = (disc or {}).get("summary") or {}
        rows = (s.get("persisted") or {}).get("feature_rows")
        return _calc("features", stage="discovery", run_id=s.get("run_id"),
                     provenance="generated" if rows else "not_produced",
                     counts={"feature_rows": rows}, counts_source="run" if s else "not_recorded")
    out.append(features())

    # Technical predictions (experimental).
    pred = ok_rows.get("predictions")

    def predictions() -> dict[str, Any]:
        s = (pred or {}).get("summary") or {}
        rid = s.get("run_id")
        stored = None
        if rid and _has_table(conn, "predictions"):
            r = conn.execute("SELECT COUNT(*), COUNT(DISTINCT ticker), COUNT(DISTINCT strategy_id) FROM predictions "
                             "WHERE run_id = ?", (rid,)).fetchone()
            stored = {"rows": r[0], "tickers": r[1], "strategies": r[2]}
        p = s.get("persisted") or {}
        c, src = _counts_for("predictions", pred, db)
        return _calc("technical_predictions", stage="predictions", run_id=rid,
                     method_recorded=_method_version(c.get("source")),
                     provenance="generated" if p.get("inserted") else ("existing" if p.get("duplicates_ignored") else "not_produced"),
                     processed_securities=c.get("tickers") or (stored or {}).get("tickers"),
                     counts={"emitted": s.get("predictions"), "inserted": p.get("inserted"),
                             "duplicates_ignored": p.get("duplicates_ignored"),
                             "strategies_run": len(s.get("strategies") or []),
                             "strategies_skipped": [x.get("id") for x in s.get("skipped_strategies") or [] if isinstance(x, dict)],
                             "stored_for_run": stored, "by_strategy": c.get("by_strategy")},
                     counts_source="run" if s else "not_recorded", stored_source="table:predictions")
    out.append(_safe(predictions, "technical_predictions"))

    # Price ranges: production and shadow methods share one table, told apart by method.
    rng = ok_rows.get("ranges")
    rsum = (rng or {}).get("summary") or {}
    rid = rsum.get("run_id")
    by_method: dict[str, dict[str, Any]] = {}
    if _has_table(conn, "price_range_forecasts"):
        for m, run, h, n, t in conn.execute(
                "SELECT method, run_id, horizon_sessions, COUNT(*), COUNT(DISTINCT ticker) FROM price_range_forecasts "
                "WHERE feature_session = ? GROUP BY method, run_id, horizon_sessions", (session,)):
            e = by_method.setdefault(m, {"this_run": 0, "other_runs": 0, "tickers": 0, "horizons": {}, "run_ids": set()})
            # Shadow methods write under the same run with a suffix: "<run_id>-shadow-<name>".
            mine = bool(rid) and (run == rid or str(run).startswith(f"{rid}-"))
            e["this_run" if mine else "other_runs"] += n
            e["tickers"] = max(e["tickers"], t)
            e["horizons"][str(h)] = e["horizons"].get(str(h), 0) + n
            e["run_ids"].add(run)
    for oid in ("price_range", "price_range_etf_shadow", "price_range_twopart_shadow"):
        m = output(oid).method
        e = by_method.get(m or "", {})
        out.append(_calc(oid, stage="ranges", run_id=rid, method_recorded=_method_version(m),
                         provenance="generated" if e.get("this_run") else ("existing" if e.get("other_runs") else "not_produced"),
                         processed_securities=e.get("tickers") or None,
                         counts={"forecasts_this_run": e.get("this_run", 0), "forecasts_other_runs": e.get("other_runs", 0),
                                 "by_horizon": e.get("horizons") or None},
                         counts_source="table:price_range_forecasts"))

    def calibration() -> dict[str, Any]:
        rows = []
        if rid and _has_table(conn, "price_range_calibration"):
            rows = [{"method": m, "horizon": h, "forecasts": n, "coverage80": c80, "coverage50": c50,
                     "coverage80_ci": [lo, hi], "mean_width80_pct": w, "test_start": ts, "test_end": te}
                    for m, h, n, c80, c50, lo, hi, w, ts, te in conn.execute(
                        "SELECT method, horizon_sessions, forecasts, coverage80, coverage50, coverage80_ci_low, "
                        "coverage80_ci_high, mean_width80_pct, test_start, test_end FROM price_range_calibration "
                        "WHERE run_id = ? ORDER BY method, horizon_sessions", (rid,))]
        return _calc("range_calibration_backtest", stage="ranges", run_id=rid, evidence_kind="backtest",
                     provenance="generated" if rows else "not_produced", counts={"rows": len(rows), "by_method": rows},
                     counts_source="table:price_range_calibration")
    out.append(_safe(calibration, "range_calibration_backtest"))

    # Forward evaluations that resolved at this session.
    def range_forward() -> dict[str, Any]:
        rows = []
        if _has_table(conn, "price_range_forecasts"):
            rows = [{"method": m, "horizon": h, "evaluated": n, "inside80_rate": round(i80, 4) if i80 is not None else None,
                     "inside50_rate": round(i50, 4) if i50 is not None else None}
                    for m, h, n, i80, i50 in conn.execute(
                        "SELECT method, horizon_sessions, COUNT(*), AVG(inside80), AVG(inside50) FROM price_range_forecasts "
                        "WHERE realized_session = ? GROUP BY method, horizon_sessions ORDER BY method, horizon_sessions",
                        (session,))]
        return _calc("range_forward_coverage", stage="ranges", evidence_kind="forward",
                     provenance="generated" if rows else ("none_resolved" if rng else "not_produced"),
                     counts={"evaluated": sum(r["evaluated"] for r in rows), "by_method": rows},
                     counts_source="table:price_range_forecasts (realized_session)")
    out.append(_safe(range_forward, "range_forward_coverage"))

    ev = ok_rows.get("evaluation")

    def strategy_forward() -> dict[str, Any]:
        s = (ev or {}).get("summary") or {}
        erid = s.get("run_id")
        o = s.get("outcomes") or {}
        cons = s.get("consensus") or {}
        c, _src = _counts_for("evaluation", ev, db)
        return _calc("strategy_forward_evaluation", stage="evaluation", run_id=erid, evidence_kind="forward",
                     method_recorded=_method_version(c.get("source")),
                     provenance="generated" if ev else "not_produced",
                     counts={"scored": o.get("scored"), "pending": o.get("pending"), "quarantined": o.get("quarantined"),
                             "validated_strategies": cons.get("validated_strategies"),
                             "discovery_outcomes_scored": (c.get("discovery_scoring") or {}).get("scored")},
                     counts_source="run" if s else "not_recorded")
    out.append(_safe(strategy_forward, "strategy_forward_evaluation"))

    # Live bars and simulation observations (separate 22:00 job; history from the observations table).
    def observations() -> dict[str, Any]:
        rows = []
        if _has_table(conn, "simulation_observations_v1"):
            rows = [{"model_version": m, "observations": n, "symbols": s}
                    for m, n, s in conn.execute("SELECT model_version, COUNT(*), COUNT(DISTINCT symbol) FROM "
                                                "simulation_observations_v1 WHERE session = ? GROUP BY model_version", (session,))]
        return _calc("simulation_observation", stage="live_bars", provenance="generated" if rows else "not_produced",
                     processed_securities=max((r["symbols"] for r in rows), default=None),
                     counts={"by_model_version": rows}, counts_source="table:simulation_observations_v1")
    out.append(_safe(observations, "simulation_observation"))

    live = None
    if db:
        try:
            from app.jobs.live_bars import read_status

            st = read_status(db) or {}
            if st.get("market_date") == session:
                live = st
        except Exception:
            live = None
    out.append(_calc("live_bars", stage="live_bars", provenance=(
        "generated" if live and live.get("inserted") else "existing" if live else "not_recorded"),
        processed_securities=len(live.get("tickers") or []) if live else None,
        counts={k: live.get(k) for k in ("inserted", "corrected", "unchanged", "missing", "state", "finished_at")} if live else None,
        counts_source="status_file" if live else "not_recorded"))

    def publications() -> dict[str, Any]:
        rows = []
        if _has_table(conn, "research_publications"):
            rows = [{"status": s, "mode": m, "strategy": k, "count": n} for s, m, k, n in conn.execute(
                "SELECT status, mode, strategy_key, COUNT(*) FROM research_publications WHERE market_date = ? "
                "GROUP BY status, mode, strategy_key", (session,))]
        return _calc("research_publication", stage="publisher", provenance="generated" if rows else "not_produced",
                     counts={"by_status": rows, "accepted": sum(r["count"] for r in rows if r["status"] == "accepted")},
                     counts_source="table:research_publications")
    out.append(_safe(publications, "research_publication"))

    out.append(_calc("market_regime", stage=None, provenance="on_request", counts=None,
                     note="computed from stored bars when requested; not stored per session"))
    return out


# ── Freshness, artifacts, service ──────────────────────────────────────────────────────────────────────
def _freshness(conn: sqlite3.Connection, session: str, md: dict[str, Any] | None, recorded: list[str]) -> dict[str, Any]:
    from app.market_data.freshness import _reference_sessions

    try:
        market = _reference_sessions(conn, limit=90)
    except sqlite3.OperationalError:
        market = []
    latest = market[-1] if market else None
    lag = len([s for s in market if s > session]) if market else None
    fresh = (md or {}).get("summary", {}).get("freshness") or {}
    return {"latest_market_session": latest, "latest_recorded_session": recorded[0] if recorded else None,
            "is_latest": session == latest, "sessions_behind_market": lag,
            "reference": fresh.get("reference"), "fred_stale": fresh.get("fred_stale"),
            "tiers_ok": {k: v.get("ok") for k, v in (fresh.get("tiers") or {}).items()} or None}


def _artifacts() -> dict[str, Any]:
    from app.contracts.outputs import OUTPUTS
    from app.research.incremental_refresh import load_refresh_status

    st = load_refresh_status()
    return {"note": "reference datasets from the research build; not produced by sessions",
            "build": {"generated_at": st.get("generated_at"), "mode": st.get("mode"), "status": st.get("status")},
            "outputs": [{"output_id": o.output_id, "title": o.title, "provenance": "artifact"}
                        for o in OUTPUTS if o.cls == "reference_dataset" and o.schedule == "research_build"]}


def service(db: str | None) -> dict[str, Any]:
    from app.ops import service_status

    cur = service_status.current()
    return {"state": cur.get("state"), "boot_id": cur.get("boot_id"), "code_sha": cur.get("code_sha"),
            "process_started_at": cur.get("process_started_at"), "ready_at": cur.get("ready_at"),
            "initialization_seconds": cur.get("initialization_seconds"), "preflight": cur.get("preflight"),
            "last_failed_start": service_status.last_failure(db) if db else None}


# ── Readiness ──────────────────────────────────────────────────────────────────────────────────────────
# Outputs computed on request from stored bars: ready once the session's market data succeeded.
ON_REQUEST_FROM = {"market_regime": "market_data", "expectation_grades": "market_data"}
READY_STATES = {"ready", "artifact", "on_request"}


def _readiness(stages: list[dict[str, Any]], calcs: list[dict[str, Any]], artifacts: dict[str, Any]) -> dict[str, Any]:
    """Per output: is it available for this session, derived from the inventory schedule.

    ``lifecycle:<stage>`` → the stage's state for the session; ``live_bars`` → stored rows for the session;
    ``on_request`` → computable once its source stage succeeded; ``research_build`` → an artifact with a build date,
    not session-bound; ``publisher`` → produced by the separate publisher service (not tracked here).
    Consumers decide which outputs they require (Trading Platform policy); this only states availability.
    """
    from app.contracts.outputs import OUTPUTS

    state_of = {s["stage"]: s for s in stages}
    calc = {c["output_id"]: c for c in calcs}

    def stage_state(name: str) -> tuple[str, str | None]:
        st = state_of.get(name)
        if not st or st["state"] in ("not_run", "pending"):
            return "pending", f"{name} has not run for this session" + (f" ({st['reason']})" if st and st.get("reason") else "")
        if st["state"] == OK:
            return "ready", None
        if st["state"] == "running":
            return "pending", f"{name} is running"
        return "failed", f"{name}: {st['state']}" + (f" ({st['reason']})" if st.get("reason") else "")

    out: dict[str, Any] = {}
    for o in OUTPUTS:
        if o.status in ("legacy", "internal"):
            continue
        sched = o.schedule or ""
        if sched.startswith("lifecycle:"):
            state, reason = stage_state(sched.split(":", 1)[1])
            source = sched
        elif sched == "live_bars":
            prov = (calc.get(o.output_id) or {}).get("provenance")
            state, reason = ("ready", None) if prov in ("generated", "existing") else ("pending", f"live bars: {prov or 'not recorded'}")
            source = "live_bars"
        elif sched == "on_request":
            base = ON_REQUEST_FROM.get(o.output_id)
            if base:
                s2, reason = stage_state(base)
                state = "on_request" if s2 == "ready" else s2
                source = f"on_request:{base}"
            else:
                state, reason, source = "on_request", None, "on_request"
        elif sched == "research_build":
            state, reason, source = "artifact", None, "research_build"
        else:
            state, reason, source = "not_tracked", f"produced by {sched or 'another service'}", sched or None
        out[o.output_id] = {"state": state, "status": o.status, "class": o.cls, "source": source,
                            **({"reason": reason} if reason else {}),
                            **({"build_generated_at": artifacts["build"]["generated_at"]} if state == "artifact" else {})}
    by: dict[str, list[str]] = {}
    for oid, r in out.items():
        by.setdefault(r["state"], []).append(oid)
    return {"legend": {"ready": "produced for this session", "on_request": "computable now from this session's data",
                       "artifact": "research build output, not session-bound (see build_generated_at)",
                       "pending": "not yet produced for this session", "failed": "its stage failed for this session",
                       "not_tracked": "produced by a separate service"},
            "summary": {k: sorted(v) for k, v in sorted(by.items())}, "outputs": out}


# ── Public API ─────────────────────────────────────────────────────────────────────────────────────────
def _by_session(conn: sqlite3.Connection) -> dict[str, list[dict[str, Any]]]:
    grouped: dict[str, list[dict[str, Any]]] = {}
    for r in attribute(_all_runs(conn)):
        if r["session"]:
            grouped.setdefault(r["session"], []).append(r)
    return grouped


def _stages_for(rows: list[dict[str, Any]]) -> tuple[list[dict[str, Any]], dict[str, dict[str, Any] | None]]:
    ok: dict[str, bool] = {}
    stages, ok_rows = [], {}
    for name in _stage_names():
        rs = [r for r in rows if r["stage"] == name]
        if name == "market_data":
            # The session's market data is the run on the session day (later days are re-checks).
            first_day = min((r["utc_day"] for r in rows if r["stage"] != "market_data"), default=None)
            if first_day:
                rs = [r for r in rs if r["utc_day"] <= first_day] or rs
        st = _stage(name, rs, ok)
        ok[name] = st["state"] == OK
        ok_rows[name] = next((r for r in rs if r["state"] == OK), None)
        stages.append(st)
    return stages, ok_rows


def _headline(rows: list[dict[str, Any]]) -> dict[str, Any]:
    def s(stage: str) -> dict[str, Any]:
        return next((r["summary"] for r in rows if r["stage"] == stage and r["state"] == OK), {})
    return {"discovery_candidates": (s("discovery").get("persisted") or {}).get("candidates"),
            "predictions_inserted": (s("predictions").get("persisted") or {}).get("inserted"),
            "range_forecasts": (s("ranges").get("persisted") or {}).get("forecasts_written"),
            "outcomes_scored": (s("evaluation").get("outcomes") or {}).get("scored")}


def list_sessions(conn: sqlite3.Connection, *, limit: int = 20, before: str | None = None, db: str | None = None) -> dict[str, Any]:
    grouped = _by_session(conn)
    keys = sorted(grouped, reverse=True)
    if before:
        keys = [k for k in keys if k < before]
    items = []
    for k in keys[:limit]:
        rows = grouped[k]
        stages, _ = _stages_for(rows)
        status, reasons = _status(stages)
        days = _run_days(rows)
        items.append({"session": k, "status": status, "reasons": reasons,
                      "stages": {s["stage"]: s["state"] for s in stages},
                      "duration_seconds": round(sum(s["duration_seconds"] or 0 for s in stages), 1),
                      "run_days": len(days), "rechecks": sum(1 for d in days if not d["new_session"]),
                      "headline": _headline(rows)})
    return {"contract": CONTRACT, "generated_at": datetime.now(timezone.utc).isoformat(), "service": service(db),
            "latest_session": keys[0] if keys else None, "count": len(items),
            "next_before": items[-1]["session"] if len(keys) > limit and items else None, "sessions": items}


def session_record(conn: sqlite3.Connection, session: str, *, db: str | None = None) -> dict[str, Any] | None:
    grouped = _by_session(conn)
    rows = grouped.get(session)
    if not rows:
        return None
    stages, ok_rows = _stages_for(rows)
    status, reasons = _status(stages)
    calcs = _calculations(conn, session, ok_rows, db)
    by_id = {c["output_id"]: c for c in calcs}
    recorded = sorted(grouped, reverse=True)
    return {
        "contract": CONTRACT, "generated_at": datetime.now(timezone.utc).isoformat(),
        "session": session, "status": status, "reasons": reasons,
        "previous_session": next((s for s in recorded if s < session), None),
        "next_session": next((s for s in reversed(recorded) if s > session), None),
        "duration_seconds": round(sum(s["duration_seconds"] or 0 for s in stages), 1),
        "stages": stages,
        "run_days": _run_days(rows),
        "calculations": calcs,
        "evaluations": {
            "range_forward": by_id["range_forward_coverage"]["counts"],
            "strategy_forward": {k: by_id["strategy_forward_evaluation"]["counts"].get(k)
                                 for k in ("scored", "pending", "quarantined", "validated_strategies",
                                           "discovery_outcomes_scored")},
        },
        "freshness": _freshness(conn, session, ok_rows.get("market_data"), recorded),
        "artifacts": (artifacts := _artifacts()),
        "readiness": _readiness(stages, calcs, artifacts),
        "service": service(db),
        "provenance_legend": {
            "generated": "written by this session's run", "existing": "stored for the session by an earlier run",
            "not_produced": "the stage did not produce it for this session", "on_request": "computed when requested",
            "none_resolved": "the evaluation ran; no earlier output resolved at this session",
            "not_recorded": "the run did not record this count (runs before P1)", "artifact": "research build output",
            "unavailable": "the source table could not be read"},
    }


def valid_session(s: str) -> bool:
    if not SESSION_RE.match(s or ""):
        return False
    try:
        date.fromisoformat(s)
        return True
    except ValueError:
        return False


def open_ro(db: str) -> sqlite3.Connection:
    conn = sqlite3.connect(f"file:{Path(db).resolve()}?mode=ro", uri=True, timeout=30)
    conn.row_factory = sqlite3.Row
    return conn
