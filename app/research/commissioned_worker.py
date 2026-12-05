"""Local laboratory worker for commissioned Alpha Engine experiments (MR 1).

Executes pre-registered `alpha-engine-experiment-request/v1` jobs strictly against the local
research warehouse (`pit_v4` / `sandbox_v1`), logs runs + OOF parquets into local `lab.db`,
strips `per_date` and local filesystem paths, and publishes signed summaries (`Ed25519`) back
to Alpha Engine (`POST /api/research/experiments/worker/results`).

Holdout execution is strictly impossible in this worker (`allow_holdout=False` hardcoded).
"""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import sqlite3
import sys
import time
import urllib.error
import urllib.request
from typing import Any

from app.research import lab as LAB
from app.research import lab_rules as LR
from app.research.commissioned_lab import ALLOWED_DATASETS, ALLOWED_STAGES, RESULT_CONTRACT
from app.research.pit_features import DATASETS, load_dataset
from app.research_publication.contract import canonical, sha256_hex, sign_request

_SANDBOX_LIMITATIONS = [
    "Pre-holdout walk-forward evaluation only; locked holdout periods remain untouched.",
    "Trial count incremented in lab.db family_trials; interpret p-values/t-stats with family trial burden.",
]


def _load_key():
    from cryptography.hazmat.primitives.serialization import load_pem_private_key

    pem = os.environ.get("ALPHA_RESEARCH_KEY_PEM", "").strip()
    if pem:
        return load_pem_private_key(pem.replace("\\n", "\n").encode("ascii"), password=None)
    key_file = os.environ.get("ALPHA_RESEARCH_KEY_FILE", "").strip()
    if not key_file:
        raise SystemExit("ALPHA_RESEARCH_KEY_PEM or ALPHA_RESEARCH_KEY_FILE is required")
    return load_pem_private_key(Path(key_file).read_bytes(), password=None)


def _signed_post(base_url: str, path: str, body_obj: dict[str, Any], *, key_id: str, private_key: Any) -> tuple[int, Any]:
    body = canonical(body_obj)
    headers = sign_request(private_key, key_id, "POST", path, body)
    headers["Content-Type"] = "application/json"
    req = urllib.request.Request(base_url.rstrip("/") + path, data=body, method="POST", headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=120) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as err:
        try:
            return err.code, json.loads(err.read().decode("utf-8"))
        except ValueError:
            return err.code, {"error": str(err.reason)}


def _strip_private(obj: Any) -> Any:
    if isinstance(obj, dict):
        return {k: _strip_private(v) for k, v in obj.items() if k not in ("per_date", "oof_path")}
    if isinstance(obj, list):
        return [_strip_private(v) for v in obj]
    return obj


def _spec_hash(sc: LAB.Scenario) -> str:
    return sha256_hex(
        canonical(
            {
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
        )
    )


def _load_data_for_dataset(dataset: str, *, conn: sqlite3.Connection, datasets_root: Path | None, cache_dir: Path | None) -> tuple[LAB.Data, dict[str, Any]]:
    root = datasets_root or DATASETS
    df, manifest = load_dataset(dataset, out_dir=root)
    lane = manifest.get("lane", ALLOWED_DATASETS.get(dataset, "stock"))
    if "holdout_months" in manifest:
        data = LAB.Data.from_frame(
            df,
            manifest["content_sha256"],
            cache_dir=cache_dir,
            holdout_months=int(manifest["holdout_months"]),
            lane=lane,
        )
    else:
        data = LAB.Data.from_frame(
            df,
            manifest["content_sha256"],
            cache_dir=cache_dir,
            lane=lane,
            rolling=True,
            spent=LR.spent(conn),
        )
    return data, manifest


def execute_preregistered_request(
    request_record: dict[str, Any],
    *,
    datasets_root: Path | None = None,
    ledger_path: Path = LAB.LEDGER,
    oof_dir: Path = LAB.OOF_DIR,
    cache_dir: Path | None = LAB.CACHE_DIR,
    worker_id: str = "local-lab-worker",
) -> dict[str, Any]:
    """Execute one pre-registered request locally against the local warehouse and build signed result payload."""
    stage = str(request_record.get("stage", "")).strip().lower()
    if stage not in ALLOWED_STAGES:
        raise LAB.HoldoutLocked(f"stage {stage!r} is forbidden in commissioned worker")

    dataset = str(request_record["dataset"]).strip()
    if dataset not in ALLOWED_DATASETS:
        raise LAB.LabError(f"unsupported dataset {dataset!r}")

    req_id = str(request_record["request_id"])
    sc = LAB.Scenario.from_dict(
        {
            "id": req_id,
            "hypothesis": request_record["hypothesis"],
            "family": request_record["family"],
            "inputs": list(request_record["inputs"]),
            "target": request_record["target"],
            "method": request_record["method"],
            "baseline": request_record["baseline"],
            "horizon": int(request_record["horizon"]),
            "params": dict(request_record.get("params") or {}),
            "lane": str(request_record.get("lane") or ALLOWED_DATASETS[dataset]),
        }
    )
    computed_sc_hash = _spec_hash(sc)
    expected_sc_hash = request_record.get("scenario_hash")
    if expected_sc_hash and computed_sc_hash != expected_sc_hash:
        raise LAB.LabError("scenario_hash mismatch against pre-registered specification")

    conn = LAB._ledger(ledger_path)
    try:
        data, manifest = _load_data_for_dataset(dataset, conn=conn, datasets_root=datasets_root, cache_dir=cache_dir)

        cached = conn.execute(
            "SELECT run_id, folds, metrics_json, baseline_json FROM runs "
            "WHERE scenario_id = ? AND scenario_hash = ? AND dataset_hash = ? AND stage = ? "
            "ORDER BY created_at DESC LIMIT 1",
            (sc.id, sc.hash(), data.dataset_hash, stage),
        ).fetchone()
        if cached is not None:
            run_id = str(cached[0])
            folds_n = int(cached[1])
            metrics_raw = json.loads(cached[2])
            baseline_raw = json.loads(cached[3])
            vs_baseline = _strip_private(metrics_raw.pop("vs_baseline", {}))
            metrics = _strip_private(metrics_raw)
            baseline = _strip_private(baseline_raw)
            reused_cached = True
        else:
            rec = LAB.run_scenario(
                sc,
                data,
                stage=stage,
                conn=conn,
                oof_dir=oof_dir,
                allow_holdout=False,
            )
            run_id = str(rec["run_id"])
            folds_n = int(rec["folds"])
            metrics = _strip_private(rec["metrics"])
            baseline = _strip_private(rec["baseline"])
            vs_baseline = _strip_private(rec["vs_baseline"])
            reused_cached = False

        trial_row = conn.execute(
            "SELECT trials FROM family_trials WHERE family = ?",
            (sc.family,),
        ).fetchone()
        family_trials = int(trial_row[0]) if trial_row else 1
    finally:
        conn.close()

    limitations = list(_SANDBOX_LIMITATIONS)
    if manifest.get("limitations"):
        limitations.extend(str(x) for x in manifest["limitations"])

    sample = {
        "rows": metrics.get("rows", 0),
        "dates": metrics.get("dates", 0),
        "independent_dates": vs_baseline.get("independent_dates", metrics.get("independent_dates", 0)),
        "pre_holdout_end": data.holdout_start,
        "dataset": dataset,
    }
    return {
        "contract": RESULT_CONTRACT,
        "request_id": req_id,
        "preregistration_hash": str(request_record["preregistration_hash"]),
        "scenario_hash": expected_sc_hash or computed_sc_hash,
        "dataset_hash": data.dataset_hash,
        "run_id": run_id,
        "worker_id": worker_id,
        "stage": stage,
        "status": "completed",
        "reused_cached_run": reused_cached,
        "folds": folds_n,
        "sample": sample,
        "metrics": metrics,
        "baseline": baseline,
        "vs_baseline": vs_baseline,
        "family_trials_at_run": family_trials,
        "code_commit": LAB._commit(),
        "limitations": limitations,
        "error_reason": None,
        "holdout_used": False,
    }


def build_failure_result(
    request_record: dict[str, Any],
    *,
    error_reason: str,
    worker_id: str = "local-lab-worker",
) -> dict[str, Any]:
    return {
        "contract": RESULT_CONTRACT,
        "request_id": str(request_record["request_id"]),
        "preregistration_hash": str(request_record["preregistration_hash"]),
        "scenario_hash": str(request_record["scenario_hash"]),
        "dataset_hash": "unavailable",
        "run_id": f"err_{str(request_record['request_id'])[:20]}",
        "worker_id": worker_id,
        "stage": str(request_record.get("stage", "screen")),
        "status": "failed",
        "folds": 0,
        "sample": {},
        "metrics": {},
        "baseline": {},
        "vs_baseline": {},
        "family_trials_at_run": None,
        "code_commit": LAB._commit(),
        "limitations": _SANDBOX_LIMITATIONS,
        "error_reason": str(error_reason)[:300],
        "holdout_used": False,
    }


def poll_once(
    *,
    base_url: str,
    key_id: str,
    private_key: Any,
    worker_id: str,
    datasets: list[str] | None = None,
    datasets_root: Path | None = None,
    ledger_path: Path = LAB.LEDGER,
    oof_dir: Path = LAB.OOF_DIR,
) -> dict[str, Any]:
    claim_body: dict[str, Any] = {"worker_id": worker_id}
    if datasets:
        claim_body["datasets"] = datasets
    st, claimed = _signed_post(
        base_url,
        "/api/research/experiments/worker/claim",
        claim_body,
        key_id=key_id,
        private_key=private_key,
    )
    if st != 200:
        raise RuntimeError(f"claim failed HTTP {st}: {claimed}")
    if not claimed.get("claimed") or not claimed.get("request"):
        return {"claimed": False}

    req_rec = claimed["request"]
    try:
        result_payload = execute_preregistered_request(
            req_rec,
            datasets_root=datasets_root,
            ledger_path=ledger_path,
            oof_dir=oof_dir,
            worker_id=worker_id,
        )
    except Exception as exc:
        result_payload = build_failure_result(req_rec, error_reason=f"{type(exc).__name__}: {exc}", worker_id=worker_id)

    pub_st, pub_res = _signed_post(
        base_url,
        "/api/research/experiments/worker/results",
        result_payload,
        key_id=key_id,
        private_key=private_key,
    )
    return {"claimed": True, "request_id": req_rec["request_id"], "publish_status": pub_st, "publish": pub_res}


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    sub = ap.add_subparsers(dest="cmd", required=True)

    ex = sub.add_parser("execute-local", help="Run a local pre-registered JSON request spec against the local warehouse")
    ex.add_argument("--spec", type=Path, required=True)
    ex.add_argument("--ledger", type=Path, default=LAB.LEDGER)
    ex.add_argument("--oof-dir", type=Path, default=LAB.OOF_DIR)
    ex.add_argument("--datasets-root", type=Path, default=None)
    ex.add_argument("--worker-id", default="local-lab-worker")
    ex.add_argument("--out", type=Path, default=None)

    po = sub.add_parser("poll-once", help="Claim one queued job via signed API, run locally, publish signed summary")
    po.add_argument("--datasets", default="pit_v4,sandbox_v1")

    lp = sub.add_parser("loop", help="Poll and execute continuously")
    lp.add_argument("--datasets", default="pit_v4,sandbox_v1")
    lp.add_argument("--interval", type=int, default=60)

    args = ap.parse_args(argv)
    if args.cmd == "execute-local":
        spec = json.loads(args.spec.read_text(encoding="utf-8"))
        out = execute_preregistered_request(
            spec,
            datasets_root=args.datasets_root,
            ledger_path=args.ledger,
            oof_dir=args.oof_dir,
            worker_id=args.worker_id,
        )
        rendered = json.dumps(out, indent=2)
        if args.out:
            args.out.write_text(rendered + "\n", encoding="utf-8")
        print(rendered)
        return 0

    base_url = os.environ.get("ALPHA_RESEARCH_URL", "").strip()
    key_id = os.environ.get("ALPHA_RESEARCH_KEY_ID", "").strip()
    worker_id = os.environ.get("ALPHA_RESEARCH_WORKER_ID", "local-lab-worker").strip()
    if not base_url or not key_id:
        raise SystemExit("ALPHA_RESEARCH_URL and ALPHA_RESEARCH_KEY_ID are required")
    priv = _load_key()
    datasets = [d.strip() for d in args.datasets.split(",") if d.strip()]

    if args.cmd == "poll-once":
        res = poll_once(base_url=base_url, key_id=key_id, private_key=priv, worker_id=worker_id, datasets=datasets)
        print(json.dumps(res, indent=2))
        return 0

    while True:
        res = poll_once(base_url=base_url, key_id=key_id, private_key=priv, worker_id=worker_id, datasets=datasets)
        print(json.dumps(res), flush=True)
        if not res.get("claimed"):
            time.sleep(max(5, int(args.interval)))


if __name__ == "__main__":
    sys.exit(main())
