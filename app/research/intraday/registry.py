"""Study registry and run ledger.

Every study is a YAML spec in research/studies/intraday/<id>.yaml, written before it runs. Every run, including
failed, refused and unsupported ones, gets:
  a ledger row       (~/alpha-research/warehouse/intraday/ledger.db, table intraday_runs)
  a results file     (app/research/findings_data/intraday/<study>/<run_id>.json, committed)
  an index entry     (app/research/findings_data/intraday/index.json, committed)
Per-trade rows stay on the research machine (runs/<run_id>.parquet) and are recorded by sha256.
"""
from __future__ import annotations

import hashlib
import json
import os
import resource
import sqlite3
import time
import traceback
import uuid
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any

import pandas as pd
import yaml

from app.market_data import intraday_bars as store
from app.research.intraday import calendar as research_calendar
from app.research.intraday import as_traded, paths, quality, snapshot, studies

KINDS = ("reproduction", "experiment")
REQUIRED = ("id", "kind", "title", "question", "pre_registered_at", "dataset", "method", "decision_rule")

LEDGER_SCHEMA = """
CREATE TABLE IF NOT EXISTS intraday_runs (
    run_id TEXT PRIMARY KEY, study_id TEXT NOT NULL, kind TEXT NOT NULL, spec_sha TEXT NOT NULL,
    snapshot_id TEXT, data_hash TEXT, code_sha TEXT, code_dirty INTEGER, holdout_access INTEGER NOT NULL,
    started_at TEXT NOT NULL, finished_at TEXT, duration_s REAL, peak_rss_mb REAL,
    status TEXT NOT NULL, outcome TEXT, results_path TEXT, error TEXT
);
"""


class SpecError(ValueError):
    pass


def spec_path(study_id: str) -> Path:
    return paths.SPECS / f"{study_id}.yaml"


def load_spec(study_id: str) -> tuple[dict, str]:
    p = spec_path(study_id)
    if not p.exists():
        raise SpecError(f"no spec {p}")
    raw = p.read_bytes()
    return _iso_dates(yaml.safe_load(raw)), hashlib.sha256(raw).hexdigest()


def _iso_dates(v: Any) -> Any:
    """YAML reads 2025-11-17 as a date; studies compare ISO strings, so dates become strings everywhere."""
    if isinstance(v, dict):
        return {k: _iso_dates(x) for k, x in v.items()}
    if isinstance(v, list):
        return [_iso_dates(x) for x in v]
    return v.isoformat() if isinstance(v, (date, datetime)) else v


def validate(spec: dict, study_id: str) -> None:
    missing = [k for k in REQUIRED if k not in spec]
    if missing:
        raise SpecError(f"spec missing {missing}")
    if spec["id"] != study_id:
        raise SpecError("spec id must match its file name")
    if spec["kind"] not in KINDS:
        raise SpecError(f"kind must be one of {KINDS}")
    date.fromisoformat(str(spec["pre_registered_at"]))
    ds = spec["dataset"]
    for k in ("tickers", "start", "end"):
        if k not in ds:
            raise SpecError(f"dataset.{k} required")
    if spec["method"].get("procedure") not in studies.PROCEDURES:
        raise SpecError(f"unknown procedure {spec['method'].get('procedure')}")
    if spec["kind"] == "reproduction":
        rep = spec.get("reproduces") or {}
        for k in ("study_date", "source", "expected", "tolerance"):
            if k not in rep:
                raise SpecError(f"reproduces.{k} required for a reproduction")
    touches_holdout = str(ds["end"]) >= paths.HOLDOUT_FROM
    if touches_holdout and not (spec.get("holdout_access") or {}).get("reason"):
        raise SpecError(f"dataset reaches the locked holdout (from {paths.HOLDOUT_FROM}); "
                        "only a declared holdout_access with a reason may read it, and every such run is ledgered")
    if touches_holdout and spec["kind"] == "experiment":
        raise SpecError("a new experiment may not read the holdout; reproductions of earlier studies only")


def _ledger() -> sqlite3.Connection:
    paths.root().mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(paths.ledger_db())
    conn.executescript(LEDGER_SCHEMA)
    return conn


def _write_json(p: Path, obj: Any) -> None:
    p.parent.mkdir(parents=True, exist_ok=True)
    tmp = p.with_suffix(".tmp")
    tmp.write_text(json.dumps(obj, indent=2, sort_keys=True, default=str) + "\n", encoding="utf-8")
    os.replace(tmp, p)


def _index_add(entry: dict) -> None:
    p = paths.RESULTS / "index.json"
    rows = json.loads(p.read_text(encoding="utf-8")) if p.exists() else []
    rows = [r for r in rows if r["run_id"] != entry["run_id"]] + [entry]
    _write_json(p, sorted(rows, key=lambda r: r["started_at"]))


def previous_runs(study_id: str) -> list[dict]:
    p = paths.RESULTS / "index.json"
    rows = json.loads(p.read_text(encoding="utf-8")) if p.exists() else []
    return [r for r in rows if r["study_id"] == study_id]


def run(study_id: str, *, db_path: str | Path | None = None, alpha_db: str | None = None,
        reps: int | None = None) -> dict:
    """Run one study and record it, whatever happens."""
    run_id = f"ir_{datetime.now(timezone.utc):%Y%m%d}_{uuid.uuid4().hex[:8]}"
    started = datetime.now(timezone.utc).isoformat()
    t0 = time.monotonic()
    spec, spec_sha, m, result, error, status = None, None, None, None, None, "failed"
    calendar_used = None
    adjustments_used = None
    code = snapshot.code_commit()
    try:
        spec, spec_sha = load_spec(study_id)
        try:
            validate(spec, study_id)
        except SpecError:
            status = "refused"
            raise
        if reps:
            spec["method"]["bootstrap_reps"] = reps
        ds = spec["dataset"]
        daily = quality.daily_from_alpha_db(alpha_db) if alpha_db and Path(alpha_db).exists() else None
        with research_calendar.research_calendar() as cal_info:
            calendar_used = cal_info
            # A window the calendar doesn't cover would silently lose sessions (the 2026-12-26 truncation).
            if not research_calendar.covered(str(ds["start"]), str(ds["end"]), store.sessions()):
                status = "refused"
                raise SpecError(f"dataset {ds['start']}..{ds['end']} is outside the session calendar "
                                f"({min(store.sessions())}..{max(store.sessions())})")
            if ds.get("snapshot_id"):
                m = snapshot.manifest(ds["snapshot_id"])
            else:
                m = snapshot.freeze(db_path or paths.bars_db(), ds["tickers"], str(ds["start"]), str(ds["end"]),
                                    feed=ds.get("feed", "sip"), daily=daily)
            sid, feed = m["snapshot_id"], ds.get("feed", "sip")
            extra = {}
            if spec["method"].get("price_basis") == "as_traded":
                adj_id = ds.get("adjustments_id") or as_traded.freeze(ds["tickers"], str(ds["start"]), str(ds["end"]))["adjustments_id"]
                adjustments_used = adj_id
                extra["adjustments"] = as_traded.load(adj_id)
            result = studies.PROCEDURES[spec["method"]["procedure"]](
                spec, lambda t: snapshot.to_sqlite({t: snapshot.load_ticker(sid, t, m=m)}, feed), **extra)
            covered_sessions = sorted({r["session"] for r in result.get("rows", [])})
            result["coverage"] = {"first_session": covered_sessions[0] if covered_sessions else None,
                                  "last_session": covered_sessions[-1] if covered_sessions else None,
                                  "sessions": len(covered_sessions)}
        status = "completed"
    except Exception as exc:  # recorded, never silent
        error = f"{type(exc).__name__}: {exc}"
        if status != "refused":
            error += "\n" + traceback.format_exc(limit=4)
    duration = round(time.monotonic() - t0, 2)
    peak = round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024, 1)
    rows_ref = None
    if result and result.get("rows"):
        paths.run_rows().mkdir(parents=True, exist_ok=True)
        rp = paths.run_rows() / f"{run_id}.parquet"
        frame = pd.DataFrame(result["rows"])
        if "levels" in frame:
            frame["levels"] = frame["levels"].map(lambda v: json.dumps(v, sort_keys=True, default=str))
        frame.to_parquet(rp, index=False)
        rows_ref = {"path": str(rp), "rows": len(result["rows"]), "sha256": snapshot._sha256(rp)}
    record: dict[str, Any] = {
        "contract": "alpha-engine-intraday-run/v1", "run_id": run_id, "study_id": study_id,
        "kind": spec.get("kind") if spec else None, "title": spec.get("title") if spec else None,
        "question": spec.get("question") if spec else None, "status": status, "error": error,
        "spec_sha256": spec_sha, "spec": spec, "code": code,
        "snapshot": {k: m[k] for k in ("snapshot_id", "data_hash", "rows", "bytes", "dataset", "source")} if m else None,
        "calendar": calendar_used,
        "adjustments_id": adjustments_used,
        "quality": (m or {}).get("quality", {}).get("totals"),
        "holdout_access": bool(spec and str(spec["dataset"]["end"]) >= paths.HOLDOUT_FROM),
        "started_at": started, "finished_at": datetime.now(timezone.utc).isoformat(),
        "measurements": {"duration_s": duration, "peak_rss_mb": peak, "api_requests": 0},
        "trade_rows": rows_ref,
    }
    earlier = [r for r in previous_runs(study_id) if r.get("status") == "completed"]
    record["spec_changed_since_first_run"] = bool(earlier and spec_sha and any(r.get("spec_sha256") != spec_sha for r in earlier))
    outcome = None
    if result:
        record["summaries"] = result["summaries"]
        record["coverage"] = result.get("coverage")
        record["price_basis"] = result.get("price_basis")
        record["rules"] = result["rules"]
        if spec["kind"] == "reproduction":
            record["reproduction"] = studies.compare_reproduction(spec, result["summaries"])
            outcome = record["reproduction"]["overall"]
        else:
            outcome = ",".join(f"{k}:{v['verdict']}" for k, v in result["summaries"].items())
    record["outcome"] = outcome
    out = paths.RESULTS / study_id / f"{run_id}.json"
    _write_json(out, record)
    _index_add({"run_id": run_id, "study_id": study_id, "kind": record["kind"], "status": status, "outcome": outcome,
                "spec_sha256": spec_sha, "snapshot_id": record["snapshot"]["snapshot_id"] if m else None,
                "started_at": started, "results": str(out.relative_to(paths.REPO))})
    with _ledger() as conn:
        conn.execute("INSERT INTO intraday_runs VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                     (run_id, study_id, record["kind"] or "", spec_sha or "", m and m["snapshot_id"], m and m["data_hash"],
                      code["sha"], int(bool(code["dirty"])), int(record["holdout_access"]), started, record["finished_at"],
                      duration, peak, status, outcome, str(out), error))
    return record


def annotate(run_id: str, note: str) -> dict:
    """Append a dated note to a recorded run (results file and index). The recorded results are never edited."""
    files = list(paths.RESULTS.glob(f"*/{run_id}.json"))
    if len(files) != 1:
        raise KeyError(run_id)
    entry = {"at": datetime.now(timezone.utc).isoformat(timespec="seconds"), "note": note}
    doc = json.loads(files[0].read_text())
    doc.setdefault("annotations", []).append(entry)
    _write_json(files[0], doc)
    idx_path = paths.RESULTS / "index.json"
    idx = json.loads(idx_path.read_text())
    for r in idx:
        if r["run_id"] == run_id:
            r.setdefault("annotations", []).append(entry)
    _write_json(idx_path, idx)
    return entry
