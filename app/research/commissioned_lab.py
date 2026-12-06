"""Bounded experiment request queue, pre-registration, and signed result storage (MR 1).

Requests map strictly to bounded `app.research.lab.Scenario` specifications (`screen` or
`full` stages only; holdout is strictly forbidden). Large datasets and model execution stay on the
local worker (`commissioned_worker.py`); Railway stores only compact queue & summary metadata.
"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
import json
import re
import sqlite3
from typing import Any
import uuid

from app.internal_read_v1.research_console.common import table_present
from app.research import lab as LAB
from app.research import lab_features as LF
from app.research import lab_rules as LR
from app.research_publication.contract import canonical, sha256_hex

REQUEST_CONTRACT = "alpha-engine-experiment-request/v1"
RESULT_CONTRACT = "alpha-engine-lab-result/v1"

ALLOWED_STAGES = frozenset({"screen", "full"})
ALLOWED_DATASETS: dict[str, str] = {"pit_v4": "stock", "sandbox_v1": "macro"}
VALID_STATUSES = frozenset({"queued", "running", "published", "failed", "cancelled"})

MAX_ACTIVE_REQUESTS = 25
MAX_AGENT_REQUESTS_24H = 10
MAX_FAMILY_REQUESTS_7D = 20
LEASE_SECONDS = 1800

_AGENT_RE = re.compile(r"^[a-z0-9_-]{2,48}$")
_FAMILY_RE = re.compile(r"^[a-z0-9_-]{2,64}$")
_REQ_ID_RE = re.compile(r"^req_[a-zA-Z0-9_-]{4,64}$")
_RUN_ID_RE = re.compile(r"^[a-zA-Z0-9_:-]{4,80}$")
_WORKER_RE = re.compile(r"^[a-zA-Z0-9._:-]{2,64}$")
_WIN_PATH_RE = re.compile(r"(^|[\s\"'])[A-Za-z]:\\")

_DDL = """
CREATE TABLE IF NOT EXISTS commissioned_experiments (
    request_id TEXT PRIMARY KEY,
    preregistration_hash TEXT NOT NULL,
    scenario_hash TEXT NOT NULL,
    requested_by_agent TEXT NOT NULL,
    ledger_question_ref TEXT,
    hypothesis TEXT NOT NULL,
    family TEXT NOT NULL,
    lane TEXT NOT NULL,
    dataset TEXT NOT NULL,
    target TEXT NOT NULL,
    method TEXT NOT NULL,
    baseline TEXT NOT NULL,
    horizon INTEGER NOT NULL,
    stage TEXT NOT NULL,
    inputs_json TEXT NOT NULL,
    params_json TEXT NOT NULL,
    status TEXT NOT NULL,
    worker_id TEXT,
    claimed_at TEXT,
    lease_expires_at TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    error_reason TEXT
);
CREATE INDEX IF NOT EXISTS idx_comm_exp_status_created
    ON commissioned_experiments(status, created_at);
CREATE INDEX IF NOT EXISTS idx_comm_exp_dedupe
    ON commissioned_experiments(scenario_hash, dataset, stage, status);
CREATE INDEX IF NOT EXISTS idx_comm_exp_agent_created
    ON commissioned_experiments(requested_by_agent, created_at);
CREATE INDEX IF NOT EXISTS idx_comm_exp_family_created
    ON commissioned_experiments(family, created_at);

CREATE TABLE IF NOT EXISTS commissioned_experiment_results (
    result_id TEXT PRIMARY KEY,
    request_id TEXT NOT NULL UNIQUE,
    preregistration_hash TEXT NOT NULL,
    scenario_hash TEXT NOT NULL,
    dataset_hash TEXT NOT NULL,
    run_id TEXT NOT NULL,
    worker_id TEXT NOT NULL,
    publisher_key_id TEXT NOT NULL,
    stage TEXT NOT NULL,
    lane TEXT NOT NULL,
    verdict TEXT NOT NULL,
    summary_json TEXT NOT NULL,
    published_at TEXT NOT NULL
);
"""


class CommissionedLabError(ValueError):
    """Raised when an experiment request or result violates contract or governance rules."""


class QuotaExceededError(CommissionedLabError):
    """Raised when active queue, agent 24h, or family 7d quotas are exhausted."""


def ensure_schema(conn: sqlite3.Connection) -> None:
    conn.executescript(_DDL)


def _now_utc(now: datetime | None = None) -> datetime:
    dt = now or datetime.now(timezone.utc)
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _iso(dt: datetime) -> str:
    return dt.isoformat(timespec="seconds")


def validate_and_preregister(payload: Any) -> dict[str, Any]:
    """Validate an incoming experiment request and compute scenario + pre-registration hashes."""
    if not isinstance(payload, dict):
        raise CommissionedLabError("request body must be a JSON object")

    contract = payload.get("contract")
    if contract is not None and contract != REQUEST_CONTRACT:
        raise CommissionedLabError(f"unsupported contract {contract!r}; expected {REQUEST_CONTRACT!r}")

    if payload.get("allow_holdout") or payload.get("holdout") or str(payload.get("stage", "screen")).strip().lower() == "holdout":
        raise CommissionedLabError("holdout_forbidden_for_commissioned_experiments")

    stage = str(payload.get("stage", "screen")).strip().lower()
    if stage not in ALLOWED_STAGES:
        raise CommissionedLabError(f"stage must be one of {sorted(ALLOWED_STAGES)}")

    raw_agent = payload.get("requested_by_agent")
    if not isinstance(raw_agent, str) or not _AGENT_RE.match(raw_agent.strip().lower()):
        raise CommissionedLabError("requested_by_agent must be a lowercase slug (2..48 chars)")
    agent = raw_agent.strip().lower()

    raw_hypothesis = payload.get("hypothesis")
    if not isinstance(raw_hypothesis, str) or not (10 <= len(raw_hypothesis.strip()) <= 500):
        raise CommissionedLabError("hypothesis must be 10..500 characters")
    hypothesis = raw_hypothesis.strip()

    raw_family = payload.get("family")
    if not isinstance(raw_family, str) or not _FAMILY_RE.match(raw_family.strip().lower()):
        raise CommissionedLabError("family must be a lowercase slug (2..64 chars)")
    family = raw_family.strip().lower()

    dataset = payload.get("dataset")
    if not isinstance(dataset, str) or dataset.strip() not in ALLOWED_DATASETS:
        raise CommissionedLabError(f"dataset must be one of {sorted(ALLOWED_DATASETS)}")
    dataset = dataset.strip()
    dataset_lane = ALLOWED_DATASETS[dataset]

    lane = str(payload.get("lane", dataset_lane)).strip().lower()
    if lane not in LR.LANES:
        raise CommissionedLabError(f"lane must be one of {LR.LANES}")

    target = str(payload.get("target", "")).strip()
    if target not in LAB.TARGETS:
        raise CommissionedLabError(f"unknown target {target!r} ({sorted(LAB.TARGETS)})")

    method = str(payload.get("method", "")).strip()
    if method not in LAB.METHODS:
        raise CommissionedLabError(f"unknown method {method!r} ({LAB.METHODS})")

    baseline = str(payload.get("baseline", "")).strip()
    allowed_baselines = LAB.TARGETS[target]["baselines"]
    if baseline not in allowed_baselines:
        raise CommissionedLabError(f"baseline {baseline!r} must be one of {allowed_baselines} for {target}")

    horizon = payload.get("horizon")
    if isinstance(horizon, bool) or not isinstance(horizon, int) or horizon != LAB.TARGETS[target]["h"]:
        raise CommissionedLabError(f"horizon must equal {LAB.TARGETS[target]['h']} for target {target}")

    raw_inputs = payload.get("inputs")
    if not isinstance(raw_inputs, list) or not (1 <= len(raw_inputs) <= 12) or not all(isinstance(x, str) and x.strip() for x in raw_inputs):
        raise CommissionedLabError("inputs must be a list of 1..12 non-empty feature expressions")

    params = payload.get("params") or {}
    if not isinstance(params, dict):
        raise CommissionedLabError("params must be an object")

    q_ref = payload.get("ledger_question_ref")
    if q_ref is not None:
        if not isinstance(q_ref, str) or len(q_ref.strip()) > 128 or not q_ref.strip():
            raise CommissionedLabError("ledger_question_ref must be a non-empty string <= 128 chars")
        q_ref = q_ref.strip()

    req_id = payload.get("request_id")
    if req_id is not None:
        if not isinstance(req_id, str) or not _REQ_ID_RE.match(req_id.strip()):
            raise CommissionedLabError("request_id must match ^req_[a-zA-Z0-9_-]{4,64}$")
        req_id = req_id.strip()
    else:
        req_id = f"req_{uuid.uuid4().hex[:16]}"

    scenario_dict = {
        "id": req_id,
        "hypothesis": hypothesis,
        "family": family,
        "inputs": list(raw_inputs),
        "target": target,
        "method": method,
        "baseline": baseline,
        "horizon": horizon,
        "params": params,
        "lane": lane,
    }
    try:
        sc = LAB.Scenario.from_dict(scenario_dict)
        cols = set().union(*(LF.columns_used(expr) for expr in sc.inputs))
        LR.check_lane(sc.lane, sc.id, dataset_lane, cols)
    except (LAB.LabError, LF.ExpressionError, LR.RuleError) as exc:
        raise CommissionedLabError(str(exc)) from None

    # Exclude non-deterministic/caller-chosen request_id from scenario_hash so dedupe compares
    # the scientific specification itself; Scenario.hash() keys on sc.id, so build canonical body without id.
    spec_for_hash = {
        "hypothesis": sc.hypothesis,
        "family": sc.family,
        "inputs": sc.inputs,
        "target": sc.target,
        "method": sc.method,
        "baseline": sc.baseline,
        "horizon": sc.horizon,
        "params": sc.params,
        "lane": sc.lane,
    }
    scenario_hash = sha256_hex(canonical(spec_for_hash))
    prereg_body = {
        "contract": REQUEST_CONTRACT,
        "requested_by_agent": agent,
        "ledger_question_ref": q_ref,
        "dataset": dataset,
        "stage": stage,
        "scenario_hash": scenario_hash,
        **spec_for_hash,
    }
    prereg_hash = sha256_hex(canonical(prereg_body))

    return {
        "request_id": req_id,
        "preregistration_hash": prereg_hash,
        "scenario_hash": scenario_hash,
        "lab_scenario_hash": sc.hash(),
        "requested_by_agent": agent,
        "ledger_question_ref": q_ref,
        "hypothesis": sc.hypothesis,
        "family": sc.family,
        "lane": sc.lane,
        "dataset": dataset,
        "target": sc.target,
        "method": sc.method,
        "baseline": sc.baseline,
        "horizon": sc.horizon,
        "stage": stage,
        "inputs": sc.inputs,
        "params": sc.params,
        "columns_used": sorted(cols),
    }


def _row_to_request(row: sqlite3.Row | tuple, result_row: tuple | None = None) -> dict[str, Any]:
    (
        request_id, prereg_hash, sc_hash, agent, q_ref, hypothesis, family, lane,
        dataset, target, method, baseline, horizon, stage, inputs_json, params_json,
        status, worker_id, claimed_at, lease_expires_at, created_at, updated_at, error_reason,
    ) = tuple(row)
    out: dict[str, Any] = {
        "contract": REQUEST_CONTRACT,
        "request_id": request_id,
        "preregistration_hash": prereg_hash,
        "scenario_hash": sc_hash,
        "requested_by_agent": agent,
        "ledger_question_ref": q_ref,
        "hypothesis": hypothesis,
        "family": family,
        "lane": lane,
        "dataset": dataset,
        "target": target,
        "method": method,
        "baseline": baseline,
        "horizon": int(horizon),
        "stage": stage,
        "inputs": json.loads(inputs_json),
        "params": json.loads(params_json),
        "status": status,
        "worker_id": worker_id,
        "claimed_at": claimed_at,
        "lease_expires_at": lease_expires_at,
        "created_at": created_at,
        "updated_at": updated_at,
        "error_reason": error_reason,
        "governance": {"holdout_used": False, "agent_holdout_access": "forbidden", "holdout_lock_from": LR.LOCK_FROM},
        "result": None,
    }
    if result_row is not None:
        res_id, _, _, _, ds_hash, run_id, res_worker, key_id, _, _, verdict, summary_json, pub_at = tuple(result_row)
        out["result"] = {
            "contract": RESULT_CONTRACT,
            "result_id": res_id,
            "dataset_hash": ds_hash,
            "run_id": run_id,
            "worker_id": res_worker,
            "publisher_key_id": key_id,
            "verdict": verdict,
            "published_at": pub_at,
            **json.loads(summary_json),
        }
    return out


_REQ_COLS = (
    "request_id, preregistration_hash, scenario_hash, requested_by_agent, ledger_question_ref, "
    "hypothesis, family, lane, dataset, target, method, baseline, horizon, stage, inputs_json, "
    "params_json, status, worker_id, claimed_at, lease_expires_at, created_at, updated_at, error_reason"
)
_RES_COLS = (
    "result_id, request_id, preregistration_hash, scenario_hash, dataset_hash, run_id, "
    "worker_id, publisher_key_id, stage, lane, verdict, summary_json, published_at"
)


def get_request(conn: sqlite3.Connection, request_id: str) -> dict[str, Any] | None:
    """Read-only fetch of one commissioned experiment request + result if published."""
    if not table_present(conn, "commissioned_experiments"):
        return None
    row = conn.execute(
        f"SELECT {_REQ_COLS} FROM commissioned_experiments WHERE request_id = ?",
        (request_id,),
    ).fetchone()
    if row is None:
        return None
    res_row = None
    if table_present(conn, "commissioned_experiment_results"):
        res_row = conn.execute(
            f"SELECT {_RES_COLS} FROM commissioned_experiment_results WHERE request_id = ?",
            (request_id,),
        ).fetchone()
    return _row_to_request(row, res_row)


def list_requests(
    conn: sqlite3.Connection,
    *,
    status: str | None = None,
    agent: str | None = None,
    family: str | None = None,
    lane: str | None = None,
    limit: int = 50,
) -> dict[str, Any]:
    """Read-only listing of commissioned experiments without mutating an empty database."""
    lim = max(1, min(200, int(limit)))
    if not table_present(conn, "commissioned_experiments"):
        return {
            "contract": REQUEST_CONTRACT,
            "count": 0,
            "quotas": {
                "max_active_requests": MAX_ACTIVE_REQUESTS,
                "max_agent_requests_24h": MAX_AGENT_REQUESTS_24H,
                "max_family_requests_7d": MAX_FAMILY_REQUESTS_7D,
            },
            "governance": {"holdout_used": False, "agent_holdout_access": "forbidden", "holdout_lock_from": LR.LOCK_FROM},
            "requests": [],
        }

    where, params = [], []
    if status:
        st = status.strip().lower()
        if st not in VALID_STATUSES:
            raise CommissionedLabError(f"invalid status filter {status!r}")
        where.append("status = ?")
        params.append(st)
    if agent:
        where.append("requested_by_agent = ?")
        params.append(agent.strip().lower())
    if family:
        where.append("family = ?")
        params.append(family.strip().lower())
    if lane:
        where.append("lane = ?")
        params.append(lane.strip().lower())

    clause = f"WHERE {' AND '.join(where)}" if where else ""
    rows = conn.execute(
        f"SELECT {_REQ_COLS} FROM commissioned_experiments {clause} ORDER BY created_at DESC LIMIT ?",
        (*params, lim),
    ).fetchall()
    has_res = table_present(conn, "commissioned_experiment_results")
    items = []
    for row in rows:
        res_row = None
        if has_res:
            res_row = conn.execute(
                f"SELECT {_RES_COLS} FROM commissioned_experiment_results WHERE request_id = ?",
                (row[0],),
            ).fetchone()
        items.append(_row_to_request(row, res_row))
    return {
        "contract": REQUEST_CONTRACT,
        "count": len(items),
        "quotas": {
            "max_active_requests": MAX_ACTIVE_REQUESTS,
            "max_agent_requests_24h": MAX_AGENT_REQUESTS_24H,
            "max_family_requests_7d": MAX_FAMILY_REQUESTS_7D,
        },
        "governance": {"holdout_used": False, "agent_holdout_access": "forbidden", "holdout_lock_from": LR.LOCK_FROM},
        "requests": items,
    }


def submit_request(
    conn: sqlite3.Connection,
    payload: Any,
    *,
    now: datetime | None = None,
) -> tuple[int, dict[str, Any]]:
    """Pre-register and enqueue a bounded experiment request (deduplicates identical active specs)."""
    spec = validate_and_preregister(payload)
    ensure_schema(conn)
    now_dt = _now_utc(now)
    now_iso = _iso(now_dt)

    conn.execute("BEGIN IMMEDIATE")
    try:
        dup = conn.execute(
            "SELECT request_id FROM commissioned_experiments "
            "WHERE scenario_hash = ? AND dataset = ? AND stage = ? "
            "AND status IN ('queued', 'running', 'published') "
            "ORDER BY created_at DESC LIMIT 1",
            (spec["scenario_hash"], spec["dataset"], spec["stage"]),
        ).fetchone()
        if dup is not None:
            conn.commit()
            return 200, {"deduplicated": True, "request": get_request(conn, str(dup[0]))}

        if conn.execute(
            "SELECT 1 FROM commissioned_experiments WHERE request_id = ?",
            (spec["request_id"],),
        ).fetchone():
            conn.rollback()
            raise CommissionedLabError(f"request_id {spec['request_id']!r} already exists")

        active_count = conn.execute(
            "SELECT COUNT(*) FROM commissioned_experiments WHERE status IN ('queued', 'running')"
        ).fetchone()[0]
        if int(active_count) >= MAX_ACTIVE_REQUESTS:
            conn.rollback()
            raise QuotaExceededError(f"active experiment queue full ({active_count}/{MAX_ACTIVE_REQUESTS})")

        cutoff_24h = _iso(now_dt - timedelta(hours=24))
        agent_count = conn.execute(
            "SELECT COUNT(*) FROM commissioned_experiments "
            "WHERE requested_by_agent = ? AND created_at >= ? AND status != 'cancelled'",
            (spec["requested_by_agent"], cutoff_24h),
        ).fetchone()[0]
        if int(agent_count) >= MAX_AGENT_REQUESTS_24H:
            conn.rollback()
            raise QuotaExceededError(
                f"agent {spec['requested_by_agent']!r} 24h quota reached ({agent_count}/{MAX_AGENT_REQUESTS_24H})"
            )

        cutoff_7d = _iso(now_dt - timedelta(days=7))
        fam_count = conn.execute(
            "SELECT COUNT(*) FROM commissioned_experiments "
            "WHERE family = ? AND created_at >= ? AND status != 'cancelled'",
            (spec["family"], cutoff_7d),
        ).fetchone()[0]
        if int(fam_count) >= MAX_FAMILY_REQUESTS_7D:
            conn.rollback()
            raise QuotaExceededError(
                f"family {spec['family']!r} 7d quota reached ({fam_count}/{MAX_FAMILY_REQUESTS_7D})"
            )

        conn.execute(
            "INSERT INTO commissioned_experiments VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (
                spec["request_id"],
                spec["preregistration_hash"],
                spec["scenario_hash"],
                spec["requested_by_agent"],
                spec["ledger_question_ref"],
                spec["hypothesis"],
                spec["family"],
                spec["lane"],
                spec["dataset"],
                spec["target"],
                spec["method"],
                spec["baseline"],
                spec["horizon"],
                spec["stage"],
                json.dumps(spec["inputs"]),
                json.dumps(spec["params"], sort_keys=True),
                "queued",
                None,
                None,
                None,
                now_iso,
                now_iso,
                None,
            ),
        )
        conn.commit()
    except Exception:
        if conn.in_transaction:
            conn.rollback()
        raise

    return 201, {"deduplicated": False, "request": get_request(conn, spec["request_id"])}


def claim_next_request(
    conn: sqlite3.Connection,
    payload: Any,
    *,
    key_id: str,
    now: datetime | None = None,
) -> dict[str, Any]:
    """Re-queue expired running leases, then atomically claim the oldest queued request."""
    if not isinstance(payload, dict):
        raise CommissionedLabError("claim body must be a JSON object")
    raw_worker = payload.get("worker_id")
    if not isinstance(raw_worker, str) or not _WORKER_RE.match(raw_worker.strip()):
        raise CommissionedLabError("worker_id must be 2..64 safe identifier chars")
    worker_id = raw_worker.strip()

    datasets_filter: list[str] | None = None
    if payload.get("datasets") is not None:
        raw_ds = payload["datasets"]
        if not isinstance(raw_ds, list) or not raw_ds or not all(isinstance(d, str) and d in ALLOWED_DATASETS for d in raw_ds):
            raise CommissionedLabError(f"datasets must be a subset of {sorted(ALLOWED_DATASETS)}")
        datasets_filter = list(dict.fromkeys(raw_ds))

    ensure_schema(conn)
    now_dt = _now_utc(now)
    now_iso = _iso(now_dt)
    lease_iso = _iso(now_dt + timedelta(seconds=LEASE_SECONDS))

    conn.execute("BEGIN IMMEDIATE")
    try:
        # Release timed-out worker leases so stalled local workers never deadlock the queue.
        conn.execute(
            "UPDATE commissioned_experiments "
            "SET status = 'queued', worker_id = NULL, claimed_at = NULL, lease_expires_at = NULL, updated_at = ? "
            "WHERE status = 'running' AND lease_expires_at IS NOT NULL AND lease_expires_at < ?",
            (now_iso, now_iso),
        )
        where_ds = ""
        params: list[Any] = []
        if datasets_filter:
            marks = ",".join("?" * len(datasets_filter))
            where_ds = f" AND dataset IN ({marks})"
            params.extend(datasets_filter)

        row = conn.execute(
            f"SELECT request_id FROM commissioned_experiments WHERE status = 'queued'{where_ds} "
            "ORDER BY created_at ASC LIMIT 1",
            params,
        ).fetchone()
        if row is None:
            conn.commit()
            return {"claimed": False, "publisher_key_id": key_id, "request": None}

        req_id = str(row[0])
        conn.execute(
            "UPDATE commissioned_experiments "
            "SET status = 'running', worker_id = ?, claimed_at = ?, lease_expires_at = ?, updated_at = ? "
            "WHERE request_id = ?",
            (worker_id, now_iso, lease_iso, now_iso, req_id),
        )
        conn.commit()
    except Exception:
        if conn.in_transaction:
            conn.rollback()
        raise

    return {"claimed": True, "publisher_key_id": key_id, "request": get_request(conn, req_id)}


def _contains_forbidden_content(obj: Any) -> str | None:
    if isinstance(obj, dict):
        if "per_date" in obj or "oof_path" in obj:
            return "payload must strip per_date and local oof_path before publication"
        for v in obj.values():
            err = _contains_forbidden_content(v)
            if err:
                return err
    elif isinstance(obj, list):
        for v in obj:
            err = _contains_forbidden_content(v)
            if err:
                return err
    elif isinstance(obj, str):
        if obj.startswith("/home/") or obj.startswith("/Users/") or _WIN_PATH_RE.search(obj):
            return "payload must not expose local filesystem paths"
    return None


def _derive_verdict(status: str, stage: str, vs_baseline: dict[str, Any] | None) -> str:
    if status == "failed":
        return "error"
    vs = vs_baseline or {}
    indep = vs.get("independent_dates")
    if stage == "screen":
        return "inconclusive"
    if not isinstance(indep, int) or indep < 10:
        return "inconclusive"
    if vs.get("better") is True:
        return "supported"
    return "not_supported"


def publish_result(
    conn: sqlite3.Connection,
    payload: Any,
    *,
    key_id: str,
    now: datetime | None = None,
) -> tuple[int, dict[str, Any]]:
    """Verify signed worker result against pre-registered specification and persist summary."""
    if not isinstance(payload, dict):
        raise CommissionedLabError("result body must be a JSON object")
    if payload.get("contract") != RESULT_CONTRACT:
        raise CommissionedLabError(f"result contract must equal {RESULT_CONTRACT!r}")
    if payload.get("holdout_used") is not False:
        raise CommissionedLabError("holdout_used must be strictly false")

    stage = str(payload.get("stage", "")).strip().lower()
    if stage not in ALLOWED_STAGES:
        raise CommissionedLabError(f"stage must be one of {sorted(ALLOWED_STAGES)}")

    req_id = payload.get("request_id")
    if not isinstance(req_id, str) or not req_id.strip():
        raise CommissionedLabError("request_id is required")
    req_id = req_id.strip()

    worker_id = payload.get("worker_id")
    if not isinstance(worker_id, str) or not _WORKER_RE.match(worker_id.strip()):
        raise CommissionedLabError("worker_id is invalid")
    worker_id = worker_id.strip()

    run_id = payload.get("run_id")
    if not isinstance(run_id, str) or not _RUN_ID_RE.match(run_id.strip()):
        raise CommissionedLabError("run_id is invalid")
    run_id = run_id.strip()

    status = str(payload.get("status", "")).strip().lower()
    if status not in ("completed", "failed"):
        raise CommissionedLabError("status must be 'completed' or 'failed'")

    prereg_hash = str(payload.get("preregistration_hash") or "").strip()
    sc_hash = str(payload.get("scenario_hash") or "").strip()
    ds_hash = str(payload.get("dataset_hash") or "").strip()
    if not prereg_hash or not sc_hash or not ds_hash:
        raise CommissionedLabError("preregistration_hash, scenario_hash, and dataset_hash are required")

    content_err = _contains_forbidden_content(payload)
    if content_err:
        raise CommissionedLabError(content_err)

    ensure_schema(conn)
    now_iso = _iso(_now_utc(now))

    conn.execute("BEGIN IMMEDIATE")
    try:
        req = conn.execute(
            "SELECT preregistration_hash, scenario_hash, stage, lane, status, requested_by_agent, ledger_question_ref "
            "FROM commissioned_experiments WHERE request_id = ?",
            (req_id,),
        ).fetchone()
        if req is None:
            conn.rollback()
            raise CommissionedLabError(f"unknown request_id {req_id!r}")

        req_prereg, req_sc_hash, req_stage, req_lane, req_status, req_agent, req_qref = req
        if prereg_hash != req_prereg or sc_hash != req_sc_hash or stage != req_stage:
            conn.rollback()
            raise CommissionedLabError("preregistration_mismatch: result does not match pre-registered request")

        vs_baseline = payload.get("vs_baseline") if isinstance(payload.get("vs_baseline"), dict) else {}
        verdict = _derive_verdict(status, stage, vs_baseline)

        try:
            folds = int(payload.get("folds") or 0)
        except (TypeError, ValueError) as exc:
            conn.rollback()
            raise CommissionedLabError("invalid_folds: folds must be an integer") from exc

        summary_record = {
            "status": status,
            "verdict": verdict,
            "folds": folds,
            "sample": payload.get("sample") or {},
            "metrics": payload.get("metrics") or {},
            "baseline": payload.get("baseline") or {},
            "vs_baseline": vs_baseline,
            "family_trials_at_run": payload.get("family_trials_at_run"),
            "code_commit": payload.get("code_commit"),
            "limitations": list(payload.get("limitations") or []),
            "error_reason": payload.get("error_reason"),
            "requested_by_agent": req_agent,
            "ledger_question_ref": req_qref,
            "holdout_used": False,
            "holdout_lock_from": LR.LOCK_FROM,
        }
        summary_json = json.dumps(summary_record, sort_keys=True)
        result_id = "labres_" + sha256_hex(
            canonical({"request_id": req_id, "preregistration_hash": prereg_hash, "run_id": run_id, "summary": summary_record})
        )[:24]

        existing = conn.execute(
            "SELECT result_id, published_at, verdict FROM commissioned_experiment_results WHERE request_id = ?",
            (req_id,),
        ).fetchone()
        if existing is not None:
            conn.commit()
            if str(existing[0]) == result_id:
                return 200, {
                    "contract": RESULT_CONTRACT,
                    "idempotent": True,
                    "result_id": result_id,
                    "request_id": req_id,
                    "verdict": str(existing[2]),
                    "published_at": str(existing[1]),
                }
            raise CommissionedLabError(f"request_id {req_id!r} already has a published result ({existing[0]})")

        if req_status in ("cancelled",):
            conn.rollback()
            raise CommissionedLabError(f"request_id {req_id!r} is {req_status}")

        conn.execute(
            "INSERT INTO commissioned_experiment_results VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (
                result_id,
                req_id,
                prereg_hash,
                sc_hash,
                ds_hash,
                run_id,
                worker_id,
                key_id,
                stage,
                req_lane,
                verdict,
                summary_json,
                now_iso,
            ),
        )
        new_req_status = "failed" if status == "failed" else "published"
        conn.execute(
            "UPDATE commissioned_experiments "
            "SET status = ?, worker_id = ?, updated_at = ?, error_reason = ? "
            "WHERE request_id = ?",
            (new_req_status, worker_id, now_iso, payload.get("error_reason"), req_id),
        )
        conn.commit()
    except Exception:
        if conn.in_transaction:
            conn.rollback()
        raise

    return 201, {
        "contract": RESULT_CONTRACT,
        "idempotent": False,
        "result_id": result_id,
        "request_id": req_id,
        "verdict": verdict,
        "source_ref": f"alpha-engine:lab-run:{run_id}",
        "published_at": now_iso,
    }
