import hashlib
import json
import logging
import os
import random
import signal
import socket
import tempfile
import time
from typing import Callable
import httpx

COORDINATOR_URL = os.getenv("COORDINATOR_URL", "http://localhost:8000")
WORKER_ID = os.getenv("WORKER_ID", f"worker-{socket.gethostname()[:8]}")
POLL_INTERVAL = float(os.getenv("POLL_INTERVAL", "0.05"))
DATA_DIR = os.getenv("DATA_DIR", "/app/data")

logging.basicConfig(
    level=logging.INFO,
    format=f"%(asctime)s [{WORKER_ID}] %(message)s",
)
logger = logging.getLogger(__name__)
logging.getLogger("httpx").setLevel(logging.WARNING)  # hide one line per HTTP request

running = True # graceful shutdown flag for docker to stop or keep the execution running
HANDLERS: dict[str, Callable[[dict, dict], None]] = {}


def register_handler(name: str):
    def decorator(func: Callable[[dict, dict], None]):
        HANDLERS[name] = func
        return func
    return decorator


def atomic_write_json(target_path: str, data: dict) -> None:
    parent = os.path.dirname(target_path)
    os.makedirs(parent, exist_ok=True)
    fd, tmp_path = tempfile.mkstemp(dir=parent, suffix=".tmp")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump(data, f)
        os.chmod(tmp_path, 0o644)
        os.replace(tmp_path, target_path)
    except Exception:
        if os.path.exists(tmp_path):
            os.remove(tmp_path)
        raise
# Simple version (fine for basic scripts, risky for distributed systems)
# def simple_write_json(target_path: str, data: dict) -> None:
#     os.makedirs(os.path.dirname(target_path), exist_ok=True)
#     with open(target_path, "w", encoding="utf-8") as f:
#         json.dump(data, f)
# -- Why the simpler one is avoided :-
# Saves JSON safely by writing to a unique temp file in the same folder first (mkstemp),
# fixing its read permissions (chmod 0644), and swapping it into place with os.replace().
# This avoids worker filename collisions, guarantees the target file is never half-written on a crash,
# and cleans up the temp file if anything fails.


def record_effect(job: dict, detail: str) -> None:
    effects_dir = os.path.join(DATA_DIR, "records")
    effect_path = os.path.join(effects_dir, f"{job['id']}_{job['lease_version']}.json")
    entry = {
        "job_id": job["id"],
        "idempotency_key": job["idempotency_key"],
        "worker_id": WORKER_ID,
        "lease_version": job["lease_version"],
        "detail": detail,
        "timestamp": time.time(),
    }
    atomic_write_json(effect_path, entry)


@register_handler("sleep")
def handle_sleep(job: dict, payload: dict) -> None:
    duration = float(payload.get("duration", 0.05))
    time.sleep(duration)
    record_effect(job, f"slept_{duration}s")


@register_handler("fail")
def handle_fail(job: dict, payload: dict) -> None:
    raise RuntimeError("Deterministic failure triggered")


@register_handler("flaky")
def handle_flaky(job: dict, payload: dict) -> None:
    fail_prob = float(payload.get("fail_prob", 0.3))
    time.sleep(float(payload.get("duration", 0.02)))
    if random.random() < fail_prob:
        raise RuntimeError(f"Transient failure (p={fail_prob})")
    record_effect(job, "flaky_succeeded")


@register_handler("crash")
def handle_crash(job: dict, payload: dict) -> None:
    if job["attempt_count"] == 0 and job["lease_version"] == 1:
        logger.critical(f"Simulating hard process crash on job {job['id']}!")
        os._exit(1)
    record_effect(job, "recovered_after_crash")


@register_handler("cpu")
def handle_cpu(job: dict, payload: dict) -> None:
    rounds = int(payload.get("rounds", 15000))
    digest = job["id"].encode()
    for _ in range(rounds):
        digest = hashlib.sha256(digest).digest()
    record_effect(job, f"cpu_{rounds}_rounds")


@register_handler("outbox_email")
def handle_outbox_email(job: dict, payload: dict) -> None:
    outbox_dir = os.path.join(DATA_DIR, "outbox")
    if payload.get("duration"):
        time.sleep(float(payload["duration"]))
    file_path = os.path.join(outbox_dir, f"{job['idempotency_key']}.json")
    email_data = {
        "to": payload.get("to", "user@example.com"),
        "subject": payload.get("subject", "Notification"),
        "idempotency_key": job["idempotency_key"],
        "processed_by": WORKER_ID,
    }
    atomic_write_json(file_path, email_data)
    record_effect(job, f"email_written_{job['idempotency_key']}")


def handle_shutdown(signum, frame):
    global running
    logger.info("Shutdown signal received, stopping after current job...")
    running = False


signal.signal(signal.SIGTERM, handle_shutdown) # Graceful shutdown
signal.signal(signal.SIGINT, handle_shutdown) # Forced shutdown


def execute_job(job: dict) -> None:
    payload = json.loads(job["payload"])
    job_type = payload.get("type", "sleep")
    handler = HANDLERS.get(job_type)
    if not handler:
        raise ValueError(f"Unknown job type: {job_type}")
    handler(job, payload)


def report_complete(client: httpx.Client, job_id: str, lease_version: int) -> None:
    for attempt in range(3):
        try:
            resp = client.post(
                f"/jobs/{job_id}/complete",
                json={"worker_id": WORKER_ID, "lease_version": lease_version},
            )
            if resp.status_code == 409:
                logger.warning(f"Lease lost for job {job_id} (409 Conflict)")
                return
            resp.raise_for_status()
            logger.info(f"Completed job {job_id}")
            return
        except httpx.HTTPError as exc:
            logger.warning(f"Retry {attempt + 1}/3 reporting completion for {job_id}: {exc}")
            time.sleep(0.3 * (attempt + 1))
    logger.error(f"Could not reach coordinator to complete {job_id}; letting lease expire")

def report_fail(client: httpx.Client, job_id: str, lease_version: int, error: str) -> None:
    for attempt in range(3):
        try:
            resp = client.post(
                f"/jobs/{job_id}/fail",
                json={
                    "worker_id": WORKER_ID,
                    "lease_version": lease_version,
                    "error": error,
                },
            )
            if resp.status_code == 409:
                logger.warning(f"Lease lost for job {job_id} (409 Conflict)")
                return
            resp.raise_for_status()
            logger.info(f"Reported failure for job {job_id}")
            return
        except httpx.HTTPError as exc:
            logger.warning(f"Retry {attempt + 1}/3 reporting failure for {job_id}: {exc}")
            time.sleep(0.3 * (attempt + 1))
    logger.error(f"Could not reach coordinator to fail {job_id}; letting lease expire")


def run_worker() -> None:
    logger.info(f"Starting worker {WORKER_ID}, polling {COORDINATOR_URL}")
    with httpx.Client(base_url=COORDINATOR_URL, timeout=10.0) as client:
        while running:
            try:
                resp = client.post(
                    "/jobs/claim",
                    json={"worker_id": WORKER_ID},
                )
                if resp.status_code == 204:
                    time.sleep(POLL_INTERVAL)
                    continue
                resp.raise_for_status()
                job = resp.json()
            except httpx.HTTPError as exc:
                logger.warning(f"Failed to claim job from coordinator: {exc}")
                time.sleep(POLL_INTERVAL)
                continue

            job_id = job["id"]
            lease_version = job["lease_version"]
            logger.info(f"Claimed job {job_id} (lease_version={lease_version})")

            try:
                execute_job(job)
            except Exception as exc:
                logger.exception(f"Job {job_id} failed during execution")
                report_fail(client, job_id, lease_version, str(exc))
            else:
                report_complete(client, job_id, lease_version)

    logger.info(f"Worker {WORKER_ID} shut down cleanly")


if __name__ == "__main__":
    run_worker()