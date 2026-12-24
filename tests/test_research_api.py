"""End-to-end research API: import, Compare, Discover, jobs, saved results, deletion."""
from __future__ import annotations

import time

from app.research.research_worker import run_once
from tests.research_api_support import compare_config, days, headers

pytest_plugins = ["tests.research_api_support"]


def test_import_compare_discover_saved_and_delete(client, api_env) -> None:
    csv = "date,value\n" + "\n".join(f"{d},{i}" for i, d in enumerate(days(50), 1)) + "\n"
    preview = client.post("/research/v1/datasets/preview", headers=headers(), json={
        "filename": "mine.csv", "content": csv, "pasted": True})
    assert preview.status_code == 200
    imported = client.post("/research/v1/datasets", headers=headers(), json={
        "filename": "mine.csv", "content": csv, "pasted": True, "name": "owned_series",
        "confirm": True, "mapping": preview.json()["proposal"]["mapping"]})
    assert imported.status_code == 200
    dataset_id = imported.json()["datasets"][0]["dataset_id"]
    listed = client.get("/research/v1/datasets", headers=headers())
    assert listed.status_code == 200
    assert any(row["dataset_id"] == "synth:rainfall" for row in listed.json()["datasets"])
    inspect = client.get(f"/research/v1/datasets/{dataset_id}", headers=headers())
    assert inspect.status_code == 200
    sample = client.get("/research/v1/datasets/synth:rainfall/preview", headers=headers())
    assert sample.status_code == 200 and sample.json()["preview_rows"]
    renamed = client.patch(f"/research/v1/datasets/{dataset_id}", headers=headers(), json={"title": "Owned"})
    assert renamed.status_code == 200

    submitted = client.post("/research/v1/jobs", headers=headers(), json={
        "operation": "compare", "configuration": compare_config()})
    assert submitted.status_code == 200
    job_id = submitted.json()["job_id"]
    dup = client.post("/research/v1/jobs", headers=headers(), json={
        "operation": "compare", "configuration": compare_config()})
    assert dup.json()["job_id"] == job_id
    ran = run_once(warehouse=api_env["db"], recover_stale=False)
    assert ran["status"] == "completed"
    polled = client.get(f"/research/v1/jobs/{job_id}", headers=headers())
    assert polled.json()["status"] == "completed"
    assert polled.json()["progress"]["phase"] in {"write", "validate", "correlate", "align", "load", "running"}
    result = client.get(f"/research/v1/results/{job_id}", headers=headers())
    assert result.status_code == 200
    assert result.json()["contract"] == "research_result/v1"
    cached = client.post("/research/v1/jobs", headers=headers(), json={
        "operation": "compare", "configuration": compare_config()})
    assert cached.json()["status"] == "completed"
    assert cached.json()["result_id"] == job_id

    discover = client.post("/research/v1/jobs", headers=headers(), json={
        "operation": "discover",
        "configuration": {
            "left": {"dataset_id": "synth:rainfall", "transform": "diff"},
            "collection": [
                {"dataset_id": "synth:ridership", "transform": "diff"},
                {"dataset_id": "synth:noise", "transform": "diff"},
            ],
            "research_period": {"start": "2018-01-01", "end": "2018-04-30"},
            "methods": ["pearson"], "lags": [0],
        },
    })
    assert discover.status_code == 200
    ran_d = run_once(warehouse=api_env["db"], recover_stale=False)
    assert ran_d["status"] == "completed"
    djob = client.get(f"/research/v1/jobs/{discover.json()['job_id']}", headers=headers()).json()
    assert djob["progress"]["phase"] in {"write", "multiple_testing", "pair"}
    dres = client.get(f"/research/v1/results/{djob['result_id']}", headers=headers())
    assert dres.json()["kind"] == "discovery"

    saved = client.post("/research/v1/saved", headers=headers(), json={
        "result_id": job_id, "title": "Rain vs rides", "notes": "keep"})
    assert saved.status_code == 200
    saved_id = saved.json()["saved_id"]
    reopened = client.get(f"/research/v1/saved/{saved_id}", headers=headers())
    assert reopened.json()["configuration"]["left"]["dataset_id"] == "synth:rainfall"
    assert client.delete(f"/research/v1/saved/{saved_id}", headers=headers()).status_code == 200
    assert client.delete(f"/research/v1/results/{job_id}", headers=headers()).status_code == 200
    assert client.delete(f"/research/v1/datasets/{dataset_id}", headers=headers()).status_code == 200


def test_cancel_queued_job(client, api_env) -> None:
    submitted = client.post("/research/v1/jobs", headers=headers(), json={
        "operation": "compare", "configuration": compare_config()})
    job_id = submitted.json()["job_id"]
    cancelled = client.post(f"/research/v1/jobs/{job_id}/cancel", headers=headers())
    assert cancelled.json()["status"] == "cancelled"
    ran = run_once(warehouse=api_env["db"], recover_stale=False)
    assert ran is None


def test_examples_exclude_synthetic_and_reopen(client) -> None:
    listed = client.get("/research/v1/examples", headers=headers(None))
    ids = [row["id"] for row in listed.json()["examples"]]
    assert "wti_xle_v2" in ids
    assert "rain_rides_v1" not in ids
    assert "synthetic_discover_v1" not in ids
    example = client.get("/research/v1/examples/wti_xle_v2", headers=headers(None)).json()
    assert example["result"]["contract"] == "research_result/v1"
    assert example["configuration"]["mode"] == "exploratory"
    statuses = {row["validation_status"] for row in example["result"]["relationships"]}
    assert "supported" in statuses and "not_supported" in statuses
    weak = client.get("/research/v1/examples/spy_unrate_v1", headers=headers(None)).json()
    assert all(row["validation_status"] == "not_supported" for row in weak["result"]["relationships"])


def test_performance_measurements(client, api_env) -> None:
    t0 = time.perf_counter()
    listed = client.get("/research/v1/datasets", headers=headers())
    list_ms = (time.perf_counter() - t0) * 1000
    assert listed.status_code == 200
    t1 = time.perf_counter()
    submitted = client.post("/research/v1/jobs", headers=headers(), json={
        "operation": "compare", "configuration": compare_config()})
    submit_ms = (time.perf_counter() - t1) * 1000
    t2 = time.perf_counter()
    run_once(warehouse=api_env["db"], recover_stale=False)
    compare_s = time.perf_counter() - t2
    t3 = time.perf_counter()
    polled = client.get(f"/research/v1/jobs/{submitted.json()['job_id']}", headers=headers())
    poll_ms = (time.perf_counter() - t3) * 1000
    assert polled.json()["status"] == "completed"
    assert list_ms < 5000 and submit_ms < 2000 and poll_ms < 1000
    print(f"perf list_ms={list_ms:.1f} submit_ms={submit_ms:.1f} compare_s={compare_s:.3f} poll_ms={poll_ms:.1f}")
