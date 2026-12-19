import concurrent.futures
import json
import os
import time
import uuid
import httpx

COORDINATOR_URL = os.getenv("COORDINATOR_URL", "http://127.0.0.1:8000")
DATA_DIR = os.getenv("DATA_DIR", "data")
OUTBOX_DIR = os.path.join(DATA_DIR, "outbox")
RECORDS_DIR = os.path.join(DATA_DIR, "records")
TIMEOUT_SECONDS = float(os.getenv("CHAOS_TIMEOUT", "90"))


def submit(client: httpx.Client, payload: dict) -> httpx.Response:
    return client.post("/jobs", json=payload)


def run_chaos_stress_test() -> None:
    run_id = uuid.uuid4().hex[:8]
    print(f"Starting chaos stress test run={run_id}")

    expected_completed: set[str] = set()
    expected_dead: set[str] = set()
    crash_jobs: set[str] = set()
    email_keys: list[str] = []

    workloads: list[tuple[str, dict, int]] = []

    for i in range(25):
        workloads.append(
            (
                "completed",
                {
                    "idempotency_key": f"chaos-{run_id}-sleep-{i}",
                    "payload": {"type": "sleep", "duration": 0.1},
                    "max_attempts": 3,
                },
                1,
            )
        )

    for i in range(10):
        workloads.append(
            (
                "completed",
                {
                    "idempotency_key": f"chaos-{run_id}-flaky-{i}",
                    "payload": {"type": "flaky"},
                    "max_attempts": 6,
                },
                1,
            )
        )

    for i in range(10):
        workloads.append(
            (
                "dead",
                {
                    "idempotency_key": f"chaos-{run_id}-fail-{i}",
                    "payload": {"type": "fail"},
                    "max_attempts": 2,
                },
                1,
            )
        )

    for i in range(5):
        workloads.append(
            (
                "crash",
                {
                    "idempotency_key": f"chaos-{run_id}-crash-{i}",
                    "payload": {"type": "crash"},
                    "max_attempts": 3,
                },
                1,
            )
        )

    for i in range(10):
        key = f"chaos-{run_id}-email-{i}"
        email_keys.append(key)
        workloads.append(
            (
                "completed",
                {
                    "idempotency_key": key,
                    "payload": {
                        "type": "outbox_email",
                        "to": f"user{i}@example.com",
                        "subject": f"Chaos test {run_id}",
                    },
                },
                3,
            )
        )

    with httpx.Client(base_url=COORDINATOR_URL, timeout=15.0) as client:
        with concurrent.futures.ThreadPoolExecutor(max_workers=20) as pool:
            tasks = []
            for label, payload, repeat in workloads:
                for _ in range(repeat):
                    tasks.append((label, pool.submit(submit, client, payload)))

            for label, future in tasks:
                resp = future.result()
                if resp.status_code == 409:
                    continue
                resp.raise_for_status()
                job_id = resp.json()["id"]
                if label == "completed":
                    expected_completed.add(job_id)
                elif label == "dead":
                    expected_dead.add(job_id)
                elif label == "crash":
                    expected_completed.add(job_id)
                    crash_jobs.add(job_id)

        all_jobs = expected_completed | expected_dead
        pending = set(all_jobs)
        final_states: dict[str, dict] = {}
        deadline = time.time() + TIMEOUT_SECONDS

        while pending and time.time() < deadline:
            for job_id in list(pending):
                resp = client.get(f"/jobs/{job_id}")
                resp.raise_for_status()
                job = resp.json()
                if job["status"] in ("completed", "dead"):
                    final_states[job_id] = job
                    pending.discard(job_id)
            if pending:
                time.sleep(0.5)

        print("\n--- Chaos Stress Test Verification ---")
        assert not pending, f"Timed out waiting for {len(pending)} jobs: {pending}"
        print(f"All {len(all_jobs)} jobs reached terminal states")

        wrong_completed = [
            jid for jid in expected_completed if final_states[jid]["status"] != "completed"
        ]
        assert not wrong_completed, f"Expected completed but failed: {wrong_completed}"
        print(f"Completed check passed: {len(expected_completed)}/{len(expected_completed)}")

        wrong_dead = [
            jid for jid in expected_dead if final_states[jid]["status"] != "dead"
        ]
        assert not wrong_dead, f"Expected dead (DLQ) but got other status: {wrong_dead}"
        print(f"DLQ check passed: {len(expected_dead)}/{len(expected_dead)}")

        for jid in crash_jobs:
            assert final_states[jid]["lease_version"] >= 2, (
                f"Crash job {jid} completed without lease bump"
            )
        print(f"Crash recovery check passed: {len(crash_jobs)}/{len(crash_jobs)}")

        for key in email_keys:
            outbox_file = os.path.join(OUTBOX_DIR, f"{key}.json")
            assert os.path.exists(outbox_file), f"Missing outbox file for {key}"
            with open(outbox_file, "r", encoding="utf-8") as f:
                data = json.load(f)
            assert data["idempotency_key"] == key
        print(f"Idempotency check passed: {len(email_keys)}/{len(email_keys)} unique outbox files")

        if os.path.isdir(RECORDS_DIR):
            receipts = os.listdir(RECORDS_DIR)
            print(f"Audit receipts in {RECORDS_DIR}: {len(receipts)}")

        print("\nALL CHAOS STRESS CHECKS PASSED")


if __name__ == "__main__":
    run_chaos_stress_test()