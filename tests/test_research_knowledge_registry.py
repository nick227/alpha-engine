"""Tests for the Canonical Research Knowledge Registry (`alpha-engine-research-knowledge/v1`)."""
from __future__ import annotations

import json
import sqlite3
from pathlib import Path

import pytest

pytest.importorskip("httpx")

from app.research import knowledge_registry as KR


def _create_lab_db(path: Path) -> None:
    conn = sqlite3.connect(str(path))
    conn.executescript(
        """
        CREATE TABLE runs (
            run_id TEXT PRIMARY KEY,
            scenario_id TEXT NOT NULL,
            family TEXT NOT NULL,
            target TEXT NOT NULL,
            stage TEXT NOT NULL,
            scenario_hash TEXT NOT NULL,
            dataset_hash TEXT NOT NULL,
            code_commit TEXT,
            folds INTEGER NOT NULL,
            metrics_json TEXT NOT NULL,
            baseline_json TEXT NOT NULL,
            oof_path TEXT,
            created_at TEXT NOT NULL
        );
        CREATE VIEW family_trials AS
            SELECT family, COUNT(*) AS trials, SUM(stage = 'holdout') AS holdout_trials FROM runs GROUP BY family;
        CREATE TABLE holdout_periods (
            period TEXT PRIMARY KEY,
            first_day TEXT NOT NULL,
            last_day TEXT NOT NULL,
            run_id TEXT NOT NULL,
            scenario_id TEXT NOT NULL,
            spent_at TEXT NOT NULL
        );
        """
    )
    conn.execute(
        "INSERT INTO runs VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
        (
            "run_hold_1",
            "state_cluster_range5",
            "state_v2",
            "range_5s",
            "holdout",
            "hash1",
            "ds_hash_123456",
            "abc123",
            1,
            json.dumps({"coverage80": 0.775, "interval_score": 0.221, "per_date": {"2026-06-01": 0.22}, "vs_baseline": {"diff": -0.0002, "better": False}}),
            json.dumps({"name": "price_range_v2", "coverage80": 0.774, "per_date": {"2026-06-01": 0.22}}),
            "/tmp/secret/oof.parquet",
            "2026-12-01T11:15:10+00:00",
        ),
    )
    conn.execute(
        "INSERT INTO runs VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
        (
            "run_closed_1",
            "fm_zero_shot:closed",
            "fm_zero_shot",
            "range_5s",
            "decision",
            "hash2",
            "ds_hash_123456",
            "abc123",
            0,
            json.dumps({"status": "closed", "reason": "Chronos-Bolt zero-shot worse than v2"}),
            json.dumps({}),
            None,
            "2026-12-01T11:15:53+00:00",
        ),
    )
    conn.execute(
        "INSERT INTO runs VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
        (
            "run_knn_1",
            "knn_k200_range5",
            "knn_conformal",
            "range_5s",
            "full",
            "hash3",
            "ds_hash_123456",
            "abc123",
            73,
            json.dumps({"coverage80": 0.735, "interval_score": 0.223, "vs_baseline": {"diff": 0.0048, "better": False}}),
            json.dumps({"name": "price_range_v2", "coverage80": 0.76}),
            "/tmp/secret/knn.parquet",
            "2026-12-01T11:36:51+00:00",
        ),
    )
    conn.execute(
        "INSERT INTO holdout_periods VALUES (?,?,?,?,?,?)",
        ("2026-05-28..2026-11-30", "2026-05-28", "2026-11-30", "run_hold_1", "state_cluster_range5", "2026-12-01T11:15:10+00:00"),
    )
    conn.commit()
    conn.close()


def _alpha_db(path: Path) -> None:
    conn = sqlite3.connect(str(path))
    conn.executescript(
        """
        CREATE TABLE strategy_forward_performance (
            tenant_id TEXT, strategy_id TEXT, horizon TEXT, family TEXT, n INT,
            hits INT, hit_rate REAL, hit_rate_ci_low REAL, hit_rate_ci_high REAL,
            baseline_hit_rate REAL, mean_signed_return REAL, mean_excess_return REAL,
            validated_edge INT, reason TEXT, first_session TEXT, last_exit TEXT, computed_at TEXT
        );
        """
    )
    conn.execute(
        "INSERT INTO strategy_forward_performance VALUES ('default','ml-factor-v1','5d','prediction',10,5,0.5,0.23,0.77,0.5,0.001,0.0,0,'insufficient_sample','2026-11-10','2026-11-20','2026-11-21T00:00:00+00:00')"
    )
    conn.execute(
        "INSERT INTO strategy_forward_performance VALUES ('default','future-strat','5d','prediction',40,30,0.75,0.6,0.86,0.5,0.01,0.005,1,'passes','2026-11-25','2026-12-04','2026-12-04T22:10:00+00:00')"
    )
    conn.commit()
    conn.close()


def test_package_lab_ledger_strips_per_date_and_preserves_governance(tmp_path: Path) -> None:
    db = tmp_path / "lab.db"
    out_file = tmp_path / "lab_ledger.json"
    _create_lab_db(db)

    packaged = KR.package_lab_ledger(lab_db_path=db, out_path=out_file)
    assert packaged["schema"] == KR.LAB_LEDGER_SCHEMA
    assert packaged["holdout_governance"]["agent_holdout_access"] == "forbidden"
    assert len(packaged["holdout_governance"]["spent_periods"]) == 1
    assert {c["id"] for c in packaged["closed_paths"]} == {"fm_zero_shot:closed", "knn_conformal:stock_closed"}

    serialized = out_file.read_text(encoding="utf-8")
    assert "per_date" not in serialized
    assert "/tmp/secret" not in serialized
    assert len(packaged["experiments"]) == 2


def test_knowledge_route_auth_filters_and_as_of_cutoff(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from starlette.testclient import TestClient

    db = tmp_path / "alpha.db"
    _alpha_db(db)
    monkeypatch.setenv("ALPHA_DB_PATH", str(db))
    monkeypatch.setenv("INTERNAL_READ_KEY", "test-secret-key")
    monkeypatch.delenv("INTERNAL_READ_INSECURE", raising=False)

    from app.internal_read_v1.app import app

    with TestClient(app) as client:
        assert client.get("/api/research/knowledge").status_code == 401

        res = client.get("/api/research/knowledge", headers={"X-Internal-Key": "test-secret-key"})
        assert res.status_code == 200
        body = res.json()
        assert body["contract"] == KR.CONTRACT
        assert body["summary"]["directional_hypotheses_tested"] == 16
        assert body["summary"]["directional_hypotheses_supported"] == 0
        assert body["summary"]["base_rate_cells"] == 404
        assert body["summary"]["base_rate_std_dispersion_differences"] == 41
        assert body["experiments"]["holdout_governance"]["agent_holdout_access"] == "forbidden"
        assert len(body["experiments"]["closed_paths"]) >= 1
        assert body["base_rates"]["notable_dispersion_cells"]

        filtered = client.get(
            "/api/research/knowledge?category=directional_hypothesis&status=unsupported",
            headers={"X-Internal-Key": "test-secret-key"},
        )
        assert filtered.status_code == 200
        items = filtered.json()["findings"]
        assert len(items) == 16
        assert all(i["category"] == "directional_hypothesis" and i["status"] == "unsupported" for i in items)

        cutoff_res = client.get(
            "/api/research/knowledge?as_of=2026-11-30",
            headers={"X-Internal-Key": "test-secret-key"},
        )
        assert cutoff_res.status_code == 200
        cutoff_body = cutoff_res.json()
        fwd_ids = {f["id"] for f in cutoff_body["findings"] if f["category"] == "forward_strategy"}
        assert "forward:ml-factor-v1:5d" in fwd_ids
        assert "forward:future-strat:5d" not in fwd_ids
        assert cutoff_body["summary"]["lab_experiments_recorded"] < body["summary"]["lab_experiments_recorded"]
        assert all(
            r["created_at"] <= "2026-11-30T23:59:59.999Z"
            for r in cutoff_body["experiments"]["recent_runs"]
        )

        assert client.get("/api/research/knowledge?as_of=2026-13-99", headers={"X-Internal-Key": "test-secret-key"}).status_code == 422
        assert client.get("/api/research/knowledge?category=invalid", headers={"X-Internal-Key": "test-secret-key"}).status_code == 422
        assert client.get("/api/research/knowledge?status=invalid", headers={"X-Internal-Key": "test-secret-key"}).status_code == 422


def test_auto_publication_of_discoveries_studies_commissioned_results_and_unresolved_questions(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from starlette.testclient import TestClient
    from app.db.repository import AlphaRepository
    from app.research import commissioned_lab as CL
    from app.research import publish_registry as PR

    pub_check = PR.verify_artifacts()
    assert pub_check["status"] == "verified"
    assert pub_check["dangling_edges"] == 0

    db = tmp_path / "pub_reg.db"
    repo = AlphaRepository(db_path=str(db))
    _, sub = CL.submit_request(
        repo.conn,
        {
            "requested_by_agent": "marcus",
            "hypothesis": "Auto-publish negative result into Knowledge Registry upon completion.",
            "family": "auto_pub_test",
            "lane": "macro",
            "dataset": "sandbox_v1",
            "target": "range_5s",
            "method": "ridge",
            "baseline": "price_range_v2",
            "horizon": 5,
            "inputs": ["vol21", "mac_VIXCLS"],
            "stage": "full",
        },
    )
    req = sub["request"]
    CL.publish_result(
        repo.conn,
        {
            "contract": CL.RESULT_CONTRACT,
            "request_id": req["request_id"],
            "preregistration_hash": req["preregistration_hash"],
            "scenario_hash": req["scenario_hash"],
            "dataset_hash": "sha_sandbox_v1",
            "run_id": "run_pub_reg_01",
            "worker_id": "local-1",
            "stage": "full",
            "status": "completed",
            "folds": 25,
            "sample": {"rows": 5000, "dates": 500, "independent_dates": 100},
            "metrics": {"interval_score": 0.13},
            "baseline": {"interval_score": 0.11},
            "vs_baseline": {"diff": 0.02, "t": 1.9, "independent_dates": 100, "better": False},
            "holdout_used": False,
        },
        key_id="lab-worker-1",
    )
    repo.conn.close()

    monkeypatch.setenv("ALPHA_DB_PATH", str(db))
    monkeypatch.setenv("INTERNAL_READ_KEY", "pub-reg-key")
    monkeypatch.delenv("INTERNAL_READ_INSECURE", raising=False)
    from app.internal_read_v1.app import app

    with TestClient(app) as client:
        r = client.get("/api/research/knowledge", headers={"X-Internal-Key": "pub-reg-key"})
        assert r.status_code == 200
        body = r.json()
        cats = {f["category"] for f in body["findings"]}
        for expected in (
            "commissioned_experiment",
            "empirical_discovery",
            "multi_horizon_study",
            "fundamental_study",
            "macro_study",
            "unresolved_question",
        ):
            assert expected in cats
        assert body["summary"]["commissioned_experiments_published"] == 1
        assert body["summary"]["discoveries_supported"] >= 1
        assert body["summary"]["discoveries_not_supported"] >= 1
        assert body["summary"]["unresolved_questions_count"] >= 1
        assert body["laboratory_publications"]["graph_sha256"]

