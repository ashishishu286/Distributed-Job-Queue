import json
import os
import time
import uuid
import httpx
import pytest

COORDINATOR_URL = os.getenv("COORDINATOR_URL", "http://127.0.0.1:8000")
DATA_DIR = os.getenv("DATA_DIR", "data")
OUTBOX_DIR = os.path.join(DATA_DIR, "outbox")
RECORDS_DIR = os.path.join(DATA_DIR, "records")


@pytest.fixture
def client():
    with httpx.Client(base_url=COORDINATOR_URL, timeout=10.0) as c:
        yield c


def job_body(key: str, job_type: str, max_attempts: int | None = None, **fields) -> dict:
    """Build a POST /jobs body: the handler config goes under `payload`."""
    body = {"idempotency_key": key, "payload": {"type": job_type, **fields}}
    if max_attempts is not None:
        body["max_attempts"] = max_attempts
    return body


def wait_for_status(client: httpx.Client, job_id: str, target_statuses: set[str], timeout: float = 20.0) -> dict:
    deadline = time.time() + timeout
    while time.time() < deadline:
        resp = client.get(f"/jobs/{job_id}")
        resp.raise_for_status()
        job = resp.json()
        if job["status"] in target_statuses:
            return job
        time.sleep(0.25)
    raise AssertionError(f"Job {job_id} did not reach {target_statuses} within {timeout}s")


def test_deterministic_fail_and_dlq_requeue(client: httpx.Client):
    key = f"fail-{uuid.uuid4().hex[:8]}"
    resp = client.post(
        "/jobs",
        json=job_body(key, "fail", max_attempts=2),
    )
    resp.raise_for_status()
    job_id = resp.json()["id"]

    dead_job = wait_for_status(client, job_id, {"dead"})
    assert dead_job["attempt_count"] >= 2
    assert dead_job.get("last_error")

    requeue_resp = client.post(f"/jobs/{job_id}/requeue")
    requeue_resp.raise_for_status()
    assert requeue_resp.json()["status"] == "pending"


def test_outbox_email_idempotency(client: httpx.Client):
    key = f"email-{uuid.uuid4().hex[:8]}"
    payload = job_body(key, "outbox_email", to="alice@example.com", subject="Welcome")

    r1 = client.post("/jobs", json=payload)
    r1.raise_for_status()
    job_id = r1.json()["id"]

    r2 = client.post("/jobs", json=payload)
    assert r2.status_code in (200, 201, 409)

    completed_job = wait_for_status(client, job_id, {"completed"})
    assert completed_job["status"] == "completed"

    outbox_file = os.path.join(OUTBOX_DIR, f"{key}.json")
    assert os.path.exists(outbox_file)

    with open(outbox_file, "r", encoding="utf-8") as f:
        data = json.load(f)
    assert data["idempotency_key"] == key
    assert data["to"] == "alice@example.com"


def test_hard_crash_recovery(client: httpx.Client):
    key = f"crash-{uuid.uuid4().hex[:8]}"
    resp = client.post(
        "/jobs",
        json=job_body(key, "crash", max_attempts=3),
    )
    resp.raise_for_status()
    job_id = resp.json()["id"]

    completed_job = wait_for_status(client, job_id, {"completed"}, timeout=30.0)
    assert completed_job["lease_version"] >= 2

    matching_records = [
        name for name in os.listdir(RECORDS_DIR) if name.startswith(f"{job_id}_")
    ]
    assert len(matching_records) >= 1


def test_stale_lease_version_fencing(client: httpx.Client):
    key = f"fence-{uuid.uuid4().hex[:8]}"
    resp = client.post(
        "/jobs",
        json=job_body(key, "sleep", duration=0.1),
    )
    resp.raise_for_status()
    job_id = resp.json()["id"]

    wait_for_status(client, job_id, {"completed"})

    stale_resp = client.post(
        f"/jobs/{job_id}/complete",
        json={"worker_id": "stale-worker", "lease_version": 999},
    )
    assert stale_resp.status_code == 409

def test_flaky_job_eventual_success(client: httpx.Client):
    key = f"flaky-{uuid.uuid4().hex[:8]}"
    resp = client.post(
        "/jobs",
        json=job_body(key, "flaky", max_attempts=5),
    )
    resp.raise_for_status()
    job_id = resp.json()["id"]

    completed_job = wait_for_status(client, job_id, {"completed"}, timeout=30.0)
    assert completed_job["status"] == "completed"
    # attempt_count only counts failures, so 0 is valid if the first try succeeded
    assert completed_job["attempt_count"] < 5


def test_active_lease_expiry_and_fencing(client: httpx.Client):
    key = f"expiry-{uuid.uuid4().hex[:8]}"
    resp = client.post(
        "/jobs",
        json=job_body(key, "sleep", duration=1.0),
    )
    resp.raise_for_status()
    job_id = resp.json()["id"]

    claim_resp = client.post(
        "/jobs/claim",
        json={"worker_id": "slow-worker"},
    )
    claim_resp.raise_for_status()
    claimed_job = claim_resp.json()
    assert claimed_job is not None
    original_lease_version = claimed_job["lease_version"]

    reaped_or_completed = wait_for_status(client, job_id, {"completed"}, timeout=30.0)
    assert reaped_or_completed["lease_version"] >= original_lease_version

    late_resp = client.post(
        f"/jobs/{job_id}/complete",
        json={
            "worker_id": "slow-worker",
            "lease_version": original_lease_version,
        },
    )
    assert late_resp.status_code == 409