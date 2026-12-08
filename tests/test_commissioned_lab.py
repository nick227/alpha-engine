"""Regression tests for MR 1: Commissioned Laboratory queue, pre-registration, worker, and Ed25519 publication."""
from __future__ import annotations

import base64
import time
import itertools
from datetime import datetime, timedelta, timezone
import json
import math
from pathlib import Path
import sqlite3

import numpy as np
import pandas as pd
import pytest

pytest.importorskip("httpx")
pytest.importorskip("cryptography")

from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from starlette.testclient import TestClient

from app.research import commissioned_lab as CL
from app.research import commissioned_worker as CW
from app.research import lab as LAB
from app.research.pit_features import content_hash
from app.research_publication import contract


def _write_synthetic_dataset(out_dir: Path, name: str = "sandbox_v1", lane: str = "macro") -> dict:
    rng = np.random.default_rng(42)
    dates = [d.date().isoformat() for d in pd.bdate_range("2024-01-02", periods=360)]
    tickers = [f"E{i:02d}" for i in range(15)]
    vol = 0.01 + 0.015 * rng.random(len(tickers))
    rets = rng.normal(0, 1, (len(dates), len(tickers))) * vol
    closes = pd.DataFrame(100.0 * np.exp(np.cumsum(rets, axis=0)), index=dates, columns=tickers)
    r1 = closes.pct_change()
    cols = {
        "close": closes,
        "r1": r1,
        "r5": closes / closes.shift(5) - 1.0,
        "vol21": r1.rolling(21, min_periods=15).std(),
        "sigma_v2": r1.rolling(63, min_periods=40).std(),
        "mac_VIXCLS": pd.DataFrame(
            np.tile((18.0 + 3.0 * np.sin(np.arange(len(dates)) / 10.0))[:, None], (1, len(tickers))),
            index=dates,
            columns=tickers,
        ),
    }
    cols["y5"] = closes.shift(-5) / closes - 1.0
    cols["y21"] = closes.shift(-21) / closes - 1.0
    long = pd.concat({k: v.stack(future_stack=True) for k, v in cols.items()}, axis=1)
    long.index.names = ["d", "ticker"]
    long = long.reset_index()
    long["y5_dm"] = long["y5"] - long.groupby("d")["y5"].transform("mean")
    long["z5"] = long["y5"] / (long["sigma_v2"] * math.sqrt(5))
    long = long[long.d >= dates[70]].reset_index(drop=True)

    ds_dir = out_dir / name
    for yr, sub in long.groupby(long["d"].str.slice(0, 4)):
        ydir = ds_dir / f"year={yr}"
        ydir.mkdir(parents=True, exist_ok=True)
        sub.to_parquet(ydir / "part-0.parquet", index=False)

    manifest = {
        "name": name,
        "lane": lane,
        "holdout_months": 3,
        "content_sha256": content_hash(long),
        "limitations": ["Synthetic test dataset"],
    }
    (ds_dir / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
    return manifest


def _sample_request(**overrides) -> dict:
    base = {
        "contract": CL.REQUEST_CONTRACT,
        "requested_by_agent": "claire",
        "ledger_question_ref": "rq_term_structure_range5",
        "hypothesis": "Trailing 21-day realized volatility plus VIX improves 5-session range calibration vs v2.",
        "family": "vol_term_structure",
        "lane": "macro",
        "dataset": "sandbox_v1",
        "target": "range_5s",
        "method": "ridge",
        "baseline": "price_range_v2",
        "horizon": 5,
        "inputs": ["vol21", "mac_VIXCLS"],
        "params": {},
        "stage": "full",
    }
    base.update(overrides)
    return base


@pytest.fixture
def env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    from app.db.repository import AlphaRepository

    key = Ed25519PrivateKey.generate()
    pub = key.public_key().public_bytes(serialization.Encoding.Raw, serialization.PublicFormat.Raw)
    db_path = tmp_path / "railway.db"
    AlphaRepository(db_path=str(db_path)).conn.close()

    monkeypatch.setenv("ALPHA_DB_PATH", str(db_path))
    monkeypatch.setenv("INTERNAL_READ_KEY", "test-internal-key")
    monkeypatch.delenv("INTERNAL_READ_INSECURE", raising=False)
    monkeypatch.setenv("ALPHA_PUBLISHER_KEYS", json.dumps({"lab-worker-1": base64.b64encode(pub).decode("ascii")}))

    from app.internal_read_v1.app import app

    with TestClient(app) as client:
        # Each signature gets its own second: an identical request signed in the same second is byte-identical
        # (Ed25519 is deterministic) and is correctly rejected as a replay (#116).
        clock = itertools.count(int(time.time()))

        def sign(method: str, path_qs: str, obj: dict | None = None, *, bad_sig: bool = False):
            body = contract.canonical(obj) if obj is not None else b""
            headers = contract.sign_request(key, "lab-worker-1", method, path_qs, body, now=next(clock))
            if bad_sig:
                headers[contract.HEADER_SIGNATURE] = base64.b64encode(b"x" * 64).decode("ascii")
            headers["Content-Type"] = "application/json"
            return headers, body

        yield client, db_path, sign, tmp_path


def test_preregistration_holdout_lane_safety_and_dedupe(env) -> None:
    client, _db_path, _sign, _tmp = env
    headers = {"X-Internal-Key": "test-internal-key"}

    # Empty list on clean DB does not require pre-existing table
    empty_res = client.get("/api/research/experiments/requests", headers=headers)
    assert empty_res.status_code == 200
    assert empty_res.json()["count"] == 0

    # Holdout forbidden
    for bad in (_sample_request(stage="holdout"), _sample_request(allow_holdout=True)):
        r = client.post("/api/research/experiments/requests", headers=headers, json=bad)
        assert r.status_code == 422
        assert "holdout" in r.json()["error"].lower()

    # Lane enforcement: mac_VIXCLS rejected on stock-lane dataset pit_v4
    bad_lane = _sample_request(dataset="pit_v4", lane="stock", inputs=["mac_VIXCLS", "vol21"])
    r_lane = client.post("/api/research/experiments/requests", headers=headers, json=bad_lane)
    assert r_lane.status_code == 422

    # Invalid AST expression rejected
    bad_ast = _sample_request(inputs=["__import__('os').system('id')"])
    assert client.post("/api/research/experiments/requests", headers=headers, json=bad_ast).status_code == 422

    # Valid submission -> 201 queued
    r1 = client.post("/api/research/experiments/requests", headers=headers, json=_sample_request())
    assert r1.status_code == 201
    b1 = r1.json()
    assert b1["deduplicated"] is False
    req1 = b1["request"]
    assert req1["status"] == "queued"
    assert req1["governance"]["holdout_used"] is False

    # Identical scientific spec deduplicates -> 200
    r2 = client.post("/api/research/experiments/requests", headers=headers, json=_sample_request(request_id="req_other_id"))
    assert r2.status_code == 200
    assert r2.json()["deduplicated"] is True
    assert r2.json()["request"]["request_id"] == req1["request_id"]


def test_quotas_lease_recovery_ed25519_auth_and_end_to_end_execution(env, monkeypatch: pytest.MonkeyPatch) -> None:
    client, db_path, sign, tmp_path = env
    headers = {"X-Internal-Key": "test-internal-key"}

    ds_root = tmp_path / "datasets"
    _write_synthetic_dataset(ds_root, "sandbox_v1", "macro")

    # Submit pre-registered request via HTTP
    sub = client.post("/api/research/experiments/requests", headers=headers, json=_sample_request())
    assert sub.status_code == 201
    req_rec = sub.json()["request"]
    req_id = req_rec["request_id"]

    # Auth tests on worker routes: missing signature & bad signature -> 401; X-Internal-Key alone -> 401
    assert client.post("/api/research/experiments/worker/claim", json={"worker_id": "w1"}).status_code == 401
    assert client.post("/api/research/experiments/worker/claim", headers=headers, json={"worker_id": "w1"}).status_code == 401
    bad_h, bad_b = sign("POST", "/api/research/experiments/worker/claim", {"worker_id": "w1"}, bad_sig=True)
    assert client.post("/api/research/experiments/worker/claim", headers=bad_h, content=bad_b).status_code == 401

    # Valid Ed25519 worker claim
    ch, cb = sign("POST", "/api/research/experiments/worker/claim", {"worker_id": "w1", "datasets": ["sandbox_v1"]})
    c1 = client.post("/api/research/experiments/worker/claim", headers=ch, content=cb)
    assert c1.status_code == 200
    assert c1.json()["claimed"] is True
    claimed_req = c1.json()["request"]
    assert claimed_req["status"] == "running"

    # Empty queue now
    ch2, cb2 = sign("POST", "/api/research/experiments/worker/claim", {"worker_id": "w2"})
    assert client.post("/api/research/experiments/worker/claim", headers=ch2, content=cb2).json()["claimed"] is False

    # Lease expiration recovers job back to queued so w2 can claim it
    with sqlite3.connect(db_path) as raw_conn:
        past = (datetime.now(timezone.utc) - timedelta(seconds=60)).isoformat(timespec="seconds")
        raw_conn.execute("UPDATE commissioned_experiments SET lease_expires_at = ? WHERE request_id = ?", (past, req_id))
        raw_conn.commit()
    # Resending the earlier signed claim is a replay; the worker signs a new request.
    assert client.post("/api/research/experiments/worker/claim", headers=ch2, content=cb2).status_code == 401
    ch3, cb3 = sign("POST", "/api/research/experiments/worker/claim", {"worker_id": "w2"})
    reclaim = client.post("/api/research/experiments/worker/claim", headers=ch3, content=cb3)
    assert reclaim.status_code == 200
    assert reclaim.json()["claimed"] is True
    assert reclaim.json()["request"]["worker_id"] == "w2"

    # Execute locally on synthetic warehouse dataset via commissioned_worker
    result_payload = CW.execute_preregistered_request(
        reclaim.json()["request"],
        datasets_root=ds_root,
        ledger_path=tmp_path / "lab.db",
        oof_dir=tmp_path / "oof",
        cache_dir=tmp_path / "cache",
        worker_id="w2",
    )
    assert result_payload["holdout_used"] is False
    assert "per_date" not in json.dumps(result_payload)
    assert result_payload["folds"] >= 1

    # Tampered preregistration_hash or holdout_used=True or per_date injection rejected (422)
    for tampered in (
        {**result_payload, "preregistration_hash": "deadbeef"},
        {**result_payload, "holdout_used": True},
        {**result_payload, "metrics": {**result_payload["metrics"], "per_date": {"2024-01-01": 0.1}}},
    ):
        th, tb = sign("POST", "/api/research/experiments/worker/results", tampered)
        assert client.post("/api/research/experiments/worker/results", headers=th, content=tb).status_code == 422

    # Signed result publication -> 201
    ph, pb = sign("POST", "/api/research/experiments/worker/results", result_payload)
    pub = client.post("/api/research/experiments/worker/results", headers=ph, content=pb)
    assert pub.status_code == 201
    pub_json = pub.json()
    assert pub_json["request_id"] == req_id
    assert pub_json["verdict"] in ("supported", "not_supported", "inconclusive")

    # The identical signed delivery again is a replay (401); a newly signed re-submission is idempotent (200).
    assert client.post("/api/research/experiments/worker/results", headers=ph, content=pb).status_code == 401
    ph2, pb2 = sign("POST", "/api/research/experiments/worker/results", result_payload)
    pub2 = client.post("/api/research/experiments/worker/results", headers=ph2, content=pb2)
    assert pub2.status_code == 200
    assert pub2.json()["idempotent"] is True

    # GET detail reflects published summary
    detail = client.get(f"/api/research/experiments/requests/{req_id}", headers=headers)
    assert detail.status_code == 200
    djson = detail.json()
    assert djson["status"] == "published"
    assert djson["result"]["verdict"] == pub_json["verdict"]
    assert djson["result"]["holdout_used"] is False

    # Quota check: 10 requests for another agent succeed, 11th returns 429
    for i in range(CL.MAX_AGENT_REQUESTS_24H):
        resp = client.post(
            "/api/research/experiments/requests",
            headers=headers,
            json=_sample_request(
                requested_by_agent="julian",
                family=f"fam_{i}",
                hypothesis=f"Hypothesis number {i} testing distinct lag window for stability.",
                inputs=[f"vol21 + {i * 0.001}", "mac_VIXCLS"],
            ),
        )
        assert resp.status_code == 201
    q_resp = client.post(
        "/api/research/experiments/requests",
        headers=headers,
        json=_sample_request(
            requested_by_agent="julian",
            family="fam_extra",
            hypothesis="Excess quota request must be cleanly rejected with HTTP 429.",
            inputs=["vol21 + 0.99", "mac_VIXCLS"],
        ),
    )
    assert q_resp.status_code == 429
