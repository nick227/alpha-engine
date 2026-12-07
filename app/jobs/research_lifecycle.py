"""Autonomous daily research lifecycle on Railway (research-lifecycle/v1).

One dependency-ordered cycle per market session, entirely from Railway-reachable sources:

    market_data → discovery → predictions → ranges → evaluation

* **Order and dependencies.** A stage runs only when every earlier stage has succeeded for the
  same market session. ``market_data`` runs once per UTC day and determines the session (the
  latest stored SPY/QQQ bar); later stages are keyed by that session, so a weekend run does not
  repeat a finished session.
* **Execution history.** Every attempt is appended to ``research_runs`` (never updated in place
  except for its own finish fields): stage, session, attempt, state, timing, storage, summary.
* **Failure recovery.** Stages are idempotent. A failed or lock-blocked stage is retried on the next
  tick, up to ``MAX_ATTEMPTS`` per session; later stages wait. ``blocked`` (stale inputs) is
  retried too, since a later refresh can clear it.
* **Storage monitoring.** Before each writing stage free space is checked against the
  market-data floor (``max(ALPHA_PIPELINE_MIN_FREE_MB, reserve) + margin``); below it the stage is
  recorded as ``blocked: storage`` and nothing is written.
* **Completion.** A session is complete when all four stages succeeded for it
  (``GET /api/research-data/lifecycle``, ``python -m app.jobs.research_lifecycle --verify``).

    python -m app.jobs.research_lifecycle --once         # run what is due now
    python -m app.jobs.research_lifecycle --verify       # completion report, read-only
    ALPHA_RESEARCH_LIFECYCLE_ENABLED=true                # in-process schedule (after UTC hour, default 22)
"""
from __future__ import annotations

import argparse
import json
import logging
import os
import shutil
import sqlite3
import threading
import uuid
from dataclasses import dataclass
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any, Callable

logger = logging.getLogger("research_lifecycle")

SCHEMA = "research-lifecycle/v1"
MAX_ATTEMPTS = 3                 # counted attempts per stage and key; lock waits ('skipped') don't count
INTERRUPTED_AFTER_HOURS = 2      # a 'running' row older than this was cut off (crash, redeploy)
UTC_HOUR = int(os.environ.get("ALPHA_RESEARCH_LIFECYCLE_UTC_HOUR", "22"))
TICK_SECONDS = 600

DDL = """
CREATE TABLE IF NOT EXISTS research_runs (
    id TEXT PRIMARY KEY,
    cycle_id TEXT NOT NULL,
    stage TEXT NOT NULL,
    market_session TEXT,
    utc_day TEXT NOT NULL,
    attempt INTEGER NOT NULL,
    state TEXT NOT NULL,             -- running | succeeded | partial | blocked | skipped | failed
    reason TEXT,
    started_at TEXT NOT NULL,
    finished_at TEXT,
    free_mb INTEGER,
    db_mb INTEGER,
    summary_json TEXT NOT NULL DEFAULT '{}'
);
CREATE INDEX IF NOT EXISTS idx_research_runs_session ON research_runs(market_session, stage, started_at);
CREATE INDEX IF NOT EXISTS idx_research_runs_day ON research_runs(utc_day, stage, started_at);
"""


@dataclass(frozen=True)
class Stage:
    name: str
    run: Callable[[str], dict[str, Any]]
    ok_states: tuple[str, ...]   # states that satisfy downstream dependencies
    writes: bool = True


def _market_data(db: str) -> dict[str, Any]:
    """Succeeds when the market reference and every bar tier are fresh — what discovery and
    predictions require (each re-checks it). FRED only feeds ML features, where the strict
    FeatureBuilder already treats a stale series as missing, so stale FRED is reported, not blocking."""
    from app.jobs import market_data

    rec = market_data.refresh(db, trigger="lifecycle")
    fresh = rec.get("freshness") or {}
    bars_ok = (fresh.get("reference") or {}).get("ok") and bool(fresh.get("tiers")) and all(
        t.get("ok") for t in fresh["tiers"].values())
    if rec.get("state") in ("succeeded", "partial") and bars_ok:
        note = "bars fresh" + (f"; FRED stale: {fresh.get('fred_stale')}" if fresh.get("fred_stale") else "")
        rec = {**rec, "state": "succeeded", "note": note}
    elif rec.get("state") == "succeeded":
        rec = {**rec, "state": "partial", "note": "bar tiers not fresh"}
    return rec


def _discovery(db: str) -> dict[str, Any]:
    from app.discovery import autonomous

    return autonomous.run(db, trigger="lifecycle")


def _predictions(db: str) -> dict[str, Any]:
    from app.engine import daily_predictions

    return daily_predictions.run(db, trigger="lifecycle")


def _ranges(db: str) -> dict[str, Any]:
    from app.forecast import price_range

    return price_range.run(db, trigger="lifecycle")


def _evaluation(db: str) -> dict[str, Any]:
    from app.engine import forward_evaluation

    return forward_evaluation.run(db, trigger="lifecycle")


STAGES: tuple[Stage, ...] = (
    Stage("market_data", _market_data, ("succeeded",)),
    Stage("discovery", _discovery, ("succeeded",)),
    Stage("predictions", _predictions, ("succeeded",)),
    Stage("ranges", _ranges, ("succeeded",)),
    Stage("evaluation", _evaluation, ("succeeded",)),
)
STAGE_NAMES = tuple(s.name for s in STAGES)
# What each stage needs to have succeeded first (same market session; market_data: same UTC day).
# Price ranges read only bars, so a failed discovery or predictions stage no longer withholds them.
# Stages not listed (custom stage tuples) depend on the stage before them.
DEPENDS: dict[str, tuple[str, ...]] = {
    "discovery": ("market_data",),
    "predictions": ("discovery",),
    "ranges": ("market_data",),
    "evaluation": ("discovery", "predictions", "ranges"),
}


def stage_status(stage: str, db: str) -> dict[str, Any] | None:
    """The status file a stage already writes for its latest run (no separate task log)."""
    if stage == "market_data":
        from app.jobs.market_data import read_status
    elif stage == "discovery":
        from app.discovery.autonomous import read_status
    elif stage == "predictions":
        from app.engine.daily_predictions import read_status
    elif stage == "ranges":
        from app.forecast.price_range import read_status
    elif stage == "evaluation":
        from app.engine.forward_evaluation import read_status
    else:
        return None
    return read_status(db)


def ensure_schema(conn: sqlite3.Connection) -> None:
    conn.executescript(DDL)


def _storage(db: str) -> dict[str, int]:
    du = shutil.disk_usage(Path(db).resolve().parent)
    return {"free_mb": int(du.free // 2**20), "db_mb": int(Path(db).stat().st_size // 2**20) if Path(db).is_file() else 0}


def _floor_mb() -> int:
    from app.market_data.config import load_config
    from app.market_data.storage import floor_mb

    return floor_mb(load_config()["storage"])


def market_session(conn: sqlite3.Connection) -> str | None:
    from app.market_data.freshness import _reference_sessions

    s = _reference_sessions(conn, limit=10)
    return s[-1] if s else None


def _attempts(conn: sqlite3.Connection, *, stage: str, key_col: str, key: str) -> list[sqlite3.Row]:
    return conn.execute(f"SELECT * FROM research_runs WHERE stage = ? AND {key_col} = ? ORDER BY started_at",
                        (stage, key)).fetchall()


def _counted(rows: list[sqlite3.Row]) -> int:
    return sum(1 for r in rows if r["state"] != "skipped")


def mark_interrupted(conn: sqlite3.Connection, now: datetime) -> int:
    cutoff = datetime.fromtimestamp(now.timestamp() - INTERRUPTED_AFTER_HOURS * 3600, timezone.utc).isoformat()
    cur = conn.execute("UPDATE research_runs SET state = 'failed', reason = 'interrupted', finished_at = ? "
                       "WHERE state = 'running' AND started_at < ?", (now.isoformat(), cutoff))
    return cur.rowcount


def _succeeded(rows: list[sqlite3.Row], ok: tuple[str, ...]) -> bool:
    return any(r["state"] in ok for r in rows)


def _counts(rec: dict[str, Any]) -> dict[str, Any]:
    """Compact per-run counts for the session record (alpha-engine-session/v1). Recorded from P1 on;
    earlier runs only have the fields kept by ``_summarize``."""
    out: dict[str, Any] = {}
    tiers = rec.get("tiers")
    if isinstance(tiers, dict):
        keys = ("symbols", "fetched", "inserted", "corrected", "unchanged", "missing_count", "failed_requests", "state")
        out["bars"] = {t: {k: v.get(k) for k in keys if k in v} for t, v in tiers.items() if isinstance(v, dict)}
    fred = rec.get("fred")
    if isinstance(fred, dict):
        rows = [v for v in fred.values() if isinstance(v, dict)]
        out["macro"] = {"series": len(rows), "written": sum(int(v.get("written") or 0) for v in rows),
                        "unchanged": sum(int(v.get("unchanged") or 0) for v in rows),
                        "failed": sorted(k for k, v in fred.items() if isinstance(v, dict) and v.get("state") not in (None, "succeeded"))}
    for k in ("tickers", "universe", "scored", "method", "source", "forecasts", "evaluated", "excluded",
              "discovery_scoring", "no_context", "dry_run"):
        if k in rec:
            out[k] = len(rec[k]) if k == "tickers" and isinstance(rec[k], list) else rec[k]
    shadow = rec.get("shadow")
    if isinstance(shadow, dict):
        out["shadow"] = {k: shadow.get(k) for k in ("forecasts", "persisted", "state")}
    bt = rec.get("backtest")
    if isinstance(bt, dict):
        out["backtest"] = {h: {k: v.get(k) for k in ("forecasts", "coverage80", "coverage50", "mean_width80_pct")}
                           for h, v in bt.items() if isinstance(v, dict)}
    by = rec.get("by_strategy")
    if isinstance(by, dict):
        out["by_strategy"] = by
    return out


def _summarize(rec: dict[str, Any]) -> dict[str, Any]:
    keep = ("state", "reason", "detail", "error", "as_of_date", "feature_session", "strategies", "predictions",
            "persisted", "outcomes", "consensus", "freshness", "budget", "errors", "skipped_strategies", "run_id")
    out = {k: rec[k] for k in keep if k in rec}
    counts = _counts(rec)
    if counts:
        out["counts"] = counts
    return out


def run_due(db: str, *, now: datetime | None = None, stages: tuple[Stage, ...] = STAGES) -> dict[str, Any]:
    """Run every stage that is due, in order. A stage that does not succeed holds back the stages that depend
    on it (DEPENDS); independent stages still run."""
    now = now or datetime.now(timezone.utc)
    day = now.date().isoformat()
    cycle_id = f"cyc_{uuid.uuid4().hex[:12]}"
    conn = sqlite3.connect(db, timeout=60)
    conn.row_factory = sqlite3.Row
    ensure_schema(conn)
    interrupted = mark_interrupted(conn, now)
    conn.commit()
    out: dict[str, Any] = {"schema": SCHEMA, "cycle_id": cycle_id, "utc_day": day, "stages": {},
                           "interrupted_marked": interrupted}
    ok: dict[str, bool] = {}
    try:
        session = market_session(conn)
        for pos, stage in enumerate(stages):
            needs = DEPENDS.get(stage.name, (stages[pos - 1].name,) if pos else ())
            blocked = [n for n in needs if not ok.get(n, False)]
            if blocked:
                out["stages"][stage.name] = {"state": "waiting", "reason": f"needs {', '.join(blocked)}"}
                ok[stage.name] = False
                continue
            # market data is keyed by UTC day (it discovers the session); the rest by market session
            if stage.name == "market_data":
                key_col, key = "utc_day", day
            else:
                session = market_session(conn)
                if session is None:
                    out["stages"][stage.name] = {"state": "waiting", "reason": "no market session"}
                    ok[stage.name] = False
                    continue
                key_col, key = "market_session", session
            prior = _attempts(conn, stage=stage.name, key_col=key_col, key=key)
            if _succeeded(prior, stage.ok_states):
                out["stages"][stage.name] = {"state": "done", "key": key}
                ok[stage.name] = True
                continue
            if _counted(prior) >= MAX_ATTEMPTS:
                out["stages"][stage.name] = {"state": "exhausted", "attempts": _counted(prior), "key": key}
                ok[stage.name] = False
                continue
            storage = _storage(db)
            floor = _floor_mb()
            rid = f"rr_{uuid.uuid4().hex[:12]}"
            started = datetime.now(timezone.utc).isoformat()
            conn.execute("INSERT INTO research_runs (id, cycle_id, stage, market_session, utc_day, attempt, state, "
                         "started_at, free_mb, db_mb) VALUES (?, ?, ?, ?, ?, ?, 'running', ?, ?, ?)",
                         (rid, cycle_id, stage.name, session, day, len(prior) + 1, started,
                          storage["free_mb"], storage["db_mb"]))
            conn.commit()
            if stage.writes and storage["free_mb"] < floor:
                rec = {"state": "blocked", "reason": "storage", "detail": f"free {storage['free_mb']} MB < floor {floor} MB"}
            else:
                try:
                    rec = stage.run(db)
                except Exception as exc:  # a stage crash is recorded, never silent
                    rec = {"state": "failed", "error": f"{type(exc).__name__}: {exc}"[:500]}
            state = str(rec.get("state") or "failed")
            sess_after = market_session(conn) if stage.name == "market_data" else session
            conn.execute("UPDATE research_runs SET state = ?, reason = ?, finished_at = ?, market_session = ?, "
                         "summary_json = ? WHERE id = ?",
                         (state, rec.get("reason"), datetime.now(timezone.utc).isoformat(), sess_after,
                          json.dumps(_summarize(rec), default=str)[:20000], rid))
            conn.commit()
            out["stages"][stage.name] = {"state": state, "attempt": len(prior) + 1, "reason": rec.get("reason")}
            ok[stage.name] = state in stage.ok_states
        out["market_session"] = market_session(conn)
        out["complete"] = completion(conn, out["market_session"])["complete"] if out["market_session"] else False
        return out
    finally:
        conn.close()


def completion(conn: sqlite3.Connection, session: str | None) -> dict[str, Any]:
    if not session:
        return {"market_session": None, "complete": False, "stages": {}}
    stages: dict[str, Any] = {}
    for stage in STAGES:
        if stage.name == "market_data":
            rows = conn.execute("SELECT * FROM research_runs WHERE stage = 'market_data' AND market_session = ? "
                                "ORDER BY started_at", (session,)).fetchall()
        else:
            rows = _attempts(conn, stage=stage.name, key_col="market_session", key=session)
        last = rows[-1] if rows else None
        stages[stage.name] = {"succeeded": _succeeded(rows, stage.ok_states), "attempts": len(rows),
                              "last_state": last["state"] if last else None,
                              "last_finished_at": last["finished_at"] if last else None}
    return {"market_session": session, "complete": all(s["succeeded"] for s in stages.values()), "stages": stages}


def lifecycle_qualification(conn: sqlite3.Connection, *, run_id: str | None, now: datetime,
                            max_age_hours: int = 72) -> list[str]:
    """Suppression reasons from verified lifecycle completion (empty = the lifecycle qualifies).

    Used by the recommendation gate in place of the legacy pipeline's prediction_jobs record:
    the latest recorded session must have all stages succeeded, must not be behind the market,
    its predictions stage must have produced `run_id`, and its evaluation (which writes the
    evidence-gated consensus) must have finished within `max_age_hours`.
    """
    if conn.execute("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'research_runs'").fetchone() is None:
        return ["LIFECYCLE_UNAVAILABLE"]
    row = conn.execute("SELECT MAX(market_session) FROM research_runs WHERE stage = 'evaluation' "
                       "AND state = 'succeeded'").fetchone()
    session = row[0] if row else None
    if not session or not completion(conn, session)["complete"]:
        return ["LIFECYCLE_INCOMPLETE"]
    reasons: list[str] = []
    market = market_session(conn)
    if market and market > session:
        reasons.append("LIFECYCLE_BEHIND_MARKET")
    pred = conn.execute("SELECT summary_json FROM research_runs WHERE stage = 'predictions' AND state = 'succeeded' "
                        "AND market_session = ? ORDER BY started_at DESC LIMIT 1", (session,)).fetchone()
    produced = json.loads(pred[0] or "{}").get("run_id") if pred else None
    if not run_id or produced != run_id:
        reasons.append("LIFECYCLE_RUN_MISMATCH")
    ev = conn.execute("SELECT finished_at FROM research_runs WHERE stage = 'evaluation' AND state = 'succeeded' "
                      "AND market_session = ? ORDER BY started_at DESC LIMIT 1", (session,)).fetchone()
    try:
        finished = datetime.fromisoformat(str(ev[0]).replace("Z", "+00:00"))
        fresh = 0 <= (now - finished).total_seconds() <= max_age_hours * 3600
    except (TypeError, ValueError):
        fresh = False
    if not fresh:
        reasons.append("LIFECYCLE_STALE")
    return reasons


def report(db: str, *, history: int = 40) -> dict[str, Any]:
    """Read-only lifecycle report: completion of the latest session, recent history, storage."""
    conn = sqlite3.connect(f"file:{Path(db).resolve()}?mode=ro", uri=True)
    conn.row_factory = sqlite3.Row
    try:
        has = conn.execute("SELECT 1 FROM sqlite_master WHERE name = 'research_runs'").fetchone()
        session = market_session(conn)
        out: dict[str, Any] = {"schema": SCHEMA, "generated_at": datetime.now(timezone.utc).isoformat(),
                               "enabled": LifecycleScheduler.is_enabled(), "storage": _storage(db),
                               "storage_floor_mb": _floor_mb()}
        if not has:
            return {**out, "market_session": session, "complete": False, "history": [], "sessions": []}
        out.update(completion(conn, session))
        out["sessions"] = [completion(conn, r[0]) for r in conn.execute(
            "SELECT DISTINCT market_session FROM research_runs WHERE market_session IS NOT NULL "
            "ORDER BY market_session DESC LIMIT 10")]
        out["history"] = [{**dict(r), "summary": json.loads(r["summary_json"] or "{}")} for r in conn.execute(
            "SELECT id, cycle_id, stage, market_session, utc_day, attempt, state, reason, started_at, finished_at, "
            "free_mb, db_mb, summary_json FROM research_runs ORDER BY started_at DESC LIMIT ?", (history,))]
        for h in out["history"]:
            h.pop("summary_json", None)
        return out
    finally:
        conn.close()


class LifecycleScheduler:
    """Ticks every 10 minutes after UTC_HOUR; ``run_due`` decides what (if anything) is due."""

    def __init__(self, db_path: str) -> None:
        self.db_path = db_path
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None

    @staticmethod
    def is_enabled() -> bool:
        return os.environ.get("ALPHA_RESEARCH_LIFECYCLE_ENABLED", "").strip().lower() == "true"

    def _loop(self) -> None:
        while not self._stop.is_set():
            try:
                if datetime.now(timezone.utc).hour >= UTC_HOUR:
                    out = run_due(self.db_path)
                    logger.info("research lifecycle: %s", {k: v.get("state") for k, v in out["stages"].items()})
            except Exception as exc:
                logger.error("research lifecycle error: %s", exc)
            self._stop.wait(TICK_SECONDS)

    def start(self) -> None:
        if self._thread is None or not self._thread.is_alive():
            self._stop.clear()
            self._thread = threading.Thread(target=self._loop, daemon=True, name="research_lifecycle")
            self._thread.start()

    def stop(self) -> None:
        self._stop.set()


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    g = ap.add_mutually_exclusive_group(required=True)
    g.add_argument("--once", action="store_true")
    g.add_argument("--verify", action="store_true")
    ap.add_argument("--db", default=os.environ.get("ALPHA_DB_PATH", "data/alpha.db"))
    a = ap.parse_args()
    if a.once:
        out = run_due(a.db)
        print(json.dumps(out, indent=2, default=str))
        return 0
    rep = report(a.db, history=12)
    print(json.dumps(rep, indent=2, default=str))
    return 0 if rep.get("complete") else 1


if __name__ == "__main__":
    raise SystemExit(main())
