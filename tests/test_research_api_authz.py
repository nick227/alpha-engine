"""Service auth, ownership isolation, cache invalidation and restart recovery."""
from __future__ import annotations

from datetime import datetime, timedelta, timezone

from app.research.job_execute import execute
from app.research.job_runtime import claim, recover, request_cancel
from app.research.job_store import connect
from app.research.research_worker import run_once
from tests.research_api_support import compare_config, headers

pytest_plugins = ["tests.research_api_support"]


def test_missing_key_and_user_are_rejected(client) -> None:
    assert client.get("/research/v1/jobs").status_code == 401
    assert client.get("/research/v1/jobs", headers={"X-Internal-Key": "research-test-key"}).status_code == 401
    assert client.post("/research/v1/jobs", headers=headers(None), json={
        "operation": "compare", "configuration": compare_config()}).status_code == 401


def test_cross_user_cannot_read_jobs_results_saved_or_private_data(client, api_env) -> None:
    csv = "date,value\n2018-01-02,1\n2018-01-03,2\n2018-01-04,3\n"
    imported = client.post("/research/v1/datasets", headers=headers("alice"), json={
        "filename": "a.csv", "content": csv, "pasted": True, "name": "alice_series", "confirm": True})
    dataset_id = imported.json()["datasets"][0]["dataset_id"]
    job = client.post("/research/v1/jobs", headers=headers("alice"), json={
        "operation": "compare", "configuration": compare_config()}).json()
    run_once(warehouse=api_env["db"], recover_stale=False)
    saved = client.post("/research/v1/saved", headers=headers("alice"), json={
        "result_id": job["job_id"], "title": "alice only"}).json()
    bob = headers("bob")
    assert client.get(f"/research/v1/datasets/{dataset_id}", headers=bob).status_code == 404
    assert client.get(f"/research/v1/jobs/{job['job_id']}", headers=bob).status_code == 404
    assert client.get(f"/research/v1/results/{job['job_id']}", headers=bob).status_code == 404
    assert client.get(f"/research/v1/saved/{saved['saved_id']}", headers=bob).status_code == 404
    listed = client.get("/research/v1/datasets", headers=bob).json()
    assert all(row["dataset_id"] != dataset_id for row in listed["datasets"])
    assert listed["private"] == []


def test_replace_invalidates_cached_result(client, api_env) -> None:
    csv = "date,value\n" + "\n".join(
        f"2018-01-{day:02d},{day}" for day in range(2, 28)) + "\n"
    imported = client.post("/research/v1/datasets", headers=headers(), json={
        "filename": "a.csv", "content": csv, "pasted": True, "name": "owned_series", "confirm": True})
    dataset_id = imported.json()["datasets"][0]["dataset_id"]
    cfg = {
        "left": {"dataset_id": dataset_id, "transform": "diff"},
        "right": {"dataset_id": "synth:rainfall", "transform": "diff"},
        "research_period": {"start": "2018-01-01", "end": "2018-01-31"},
        "methods": ["pearson"], "lags": [0],
    }
    first = client.post("/research/v1/jobs", headers=headers(), json={
        "operation": "compare", "configuration": cfg}).json()
    run_once(warehouse=api_env["db"], recover_stale=False)
    cached = client.post("/research/v1/jobs", headers=headers(), json={
        "operation": "compare", "configuration": cfg}).json()
    assert cached["job_id"] == first["job_id"]
    replaced = "date,value\n" + "\n".join(
        f"2018-01-{day:02d},{day + 3}" for day in range(2, 28)) + "\n"
    client.put(f"/research/v1/datasets/{dataset_id}", headers=headers(), json={
        "filename": "b.csv", "content": replaced, "pasted": True, "confirm": True})
    again = client.post("/research/v1/jobs", headers=headers(), json={
        "operation": "compare", "configuration": cfg}).json()
    assert again["job_id"] != first["job_id"]
    assert again["status"] == "queued"


def test_restart_recovers_running_and_honours_cancel(client, api_env) -> None:
    queued = client.post("/research/v1/jobs", headers=headers(), json={
        "operation": "compare", "configuration": compare_config()}).json()
    conn = connect()
    stale = (datetime.now(timezone.utc) - timedelta(minutes=5)).isoformat(timespec="seconds")
    conn.execute("UPDATE jobs SET status = 'running', heartbeat_at = ?, started_at = ? WHERE job_id = ?",
                 (stale, stale, queued["job_id"]))
    conn.commit()
    recover(conn, stale_seconds=0)
    row = conn.execute("SELECT status FROM jobs WHERE job_id = ?", (queued["job_id"],)).fetchone()
    assert row["status"] == "queued"
    conn.execute("UPDATE jobs SET status = 'running', cancel_requested = 1, heartbeat_at = ? WHERE job_id = ?",
                 (stale, queued["job_id"]))
    conn.commit()
    recover(conn, stale_seconds=0)
    row = conn.execute("SELECT status FROM jobs WHERE job_id = ?", (queued["job_id"],)).fetchone()
    conn.close()
    assert row["status"] == "cancelled"
    assert run_once(warehouse=api_env["db"], recover_stale=False) is None


def test_cancel_running_job(client, api_env) -> None:
    submitted = client.post("/research/v1/jobs", headers=headers(), json={
        "operation": "compare", "configuration": compare_config()}).json()
    conn = connect()
    job = claim(conn)
    request_cancel(conn, submitted["job_id"], "alice")
    conn.close()
    finished = execute(job, warehouse=api_env["db"])
    assert finished["status"] == "cancelled"


def test_failed_job_records_error(client, api_env) -> None:
    cfg = compare_config()
    cfg["right"] = {"dataset_id": "synth:missing", "transform": "diff"}
    submitted = client.post("/research/v1/jobs", headers=headers(), json={
        "operation": "compare", "configuration": cfg})
    assert submitted.status_code == 400
    conn = connect()
    conn.execute(
        "INSERT INTO jobs (job_id, owner_id, operation, configuration, spec, dataset_versions, "
        "methodology, fingerprint, status, progress, created_at) VALUES (?,?,?,?,?,?,?,?,?,?,?)",
        ("job_failcase01", "alice", "compare", "{}", 
         '{"id":"job_failcase01","kind":"compare","mode":"exploratory","left":{"dataset_id":"synth:missing","transform":"diff"},'
         '"right":{"dataset_id":"synth:rainfall","transform":"diff"},'
         '"research_period":{"start":"2018-01-01","end":"2018-04-30"},'
         '"methods":["pearson"],"lags":[0],"validation":{"min_n":40,"alpha":0.05},'
         '"promotion":{"allowed":false},"spec_sha256":"x"}',
         "{}", "correlation/v2", "fail", "queued", "{}", "2018-01-01T00:00:00+00:00"))
    conn.commit()
    conn.close()
    ran = run_once(warehouse=api_env["db"], recover_stale=False)
    assert ran["status"] == "failed"
    assert ran["error"]
