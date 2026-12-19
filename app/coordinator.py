import asyncio
import faulthandler
import json
import logging
import signal
import sys
from contextlib import asynccontextmanager
from typing import Optional
from fastapi import FastAPI, HTTPException, Query, Response, status
from app.database import (
    claim_job,
    complete_job,
    create_job,
    fail_job,
    get_job,
    get_stats,
    init_db,
    list_jobs,
    reclaim_expired_leases,
    requeue_dead_job,
)
from app.models import ClaimRequest, JobCreate, JobResponse, LeaseActionRequest


logging.basicConfig(level=logging.INFO, format="%(asctime)s [COORDINATOR] %(message)s")
logger = logging.getLogger(__name__)

# `kill -USR1 <pid>` writes the stack of every thread to stderr. Handy when the process
# looks hung: it shows exactly where each thread is stuck.
if hasattr(signal, "SIGUSR1"):
    faulthandler.register(signal.SIGUSR1, file=sys.stderr, all_threads=True)


async def lease_reaper_loop() -> None:
    while True:
        try:
            reclaimed = await asyncio.to_thread(reclaim_expired_leases)
            if reclaimed > 0:
                logger.warning(f"Reclaimed {reclaimed} expired lease(s)")
        except Exception as exc:
            logger.error(f"Lease reaper error: {exc}")
        await asyncio.sleep(0.5)


@asynccontextmanager
async def lifespan(app: FastAPI):
    init_db()
    reaper_task = asyncio.create_task(lease_reaper_loop())
    logger.info("Coordinator started and lease reaper running")
    try:
        yield
    finally:
        reaper_task.cancel()
        try:
            await reaper_task
        except asyncio.CancelledError:
            pass


app = FastAPI(title="Mini Distributed Job Queue", lifespan=lifespan)


@app.post("/jobs", response_model=JobResponse)
def submit_job(req: JobCreate, response: Response):
    canonical_payload = json.dumps(req.payload, sort_keys=True)
    job, created, payload_conflict = create_job(
        idempotency_key=req.idempotency_key,
        payload=canonical_payload,
        max_attempts=req.max_attempts,
        lease_seconds=req.lease_seconds,
    )
    if payload_conflict:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail="Idempotency key already used with a different payload",
        )
    response.status_code = status.HTTP_201_CREATED if created else status.HTTP_200_OK
    return job


@app.get("/jobs", response_model=list[JobResponse])
def get_jobs_list(
    status_filter: Optional[str] = Query(default=None, alias="status"),
    limit: int = Query(default=100, ge=1, le=5000),
    offset: int = Query(default=0, ge=0),
):
    return list_jobs(status_filter=status_filter, limit=limit, offset=offset)


@app.post("/jobs/claim", response_model=JobResponse)
def claim_next_job(req: ClaimRequest):
    job = claim_job(worker_id=req.worker_id)
    if not job:
        return Response(status_code=status.HTTP_204_NO_CONTENT)
    return job


@app.post("/jobs/{job_id}/complete")
def mark_job_complete(job_id: str, req: LeaseActionRequest):
    outcome = complete_job(
        job_id=job_id,
        worker_id=req.worker_id,
        lease_version=req.lease_version,
    )
    if outcome == "conflict":
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail="Stale lease or job not running",
        )
    return {"status": "completed", "job_id": job_id, "outcome": outcome}


@app.post("/jobs/{job_id}/fail")
def mark_job_failed(job_id: str, req: LeaseActionRequest):
    new_status = fail_job(
        job_id=job_id,
        worker_id=req.worker_id,
        lease_version=req.lease_version,
        error=req.error,
    )
    if not new_status:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail="Stale lease or job not running",
        )
    return {"status": new_status, "job_id": job_id}


@app.post("/jobs/{job_id}/requeue", response_model=JobResponse)
def requeue_job(job_id: str):
    job, reason = requeue_dead_job(job_id)
    if reason == "not_found":
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Job not found")
    if reason == "not_dead":
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail="Only dead jobs can be requeued",
        )
    return job


@app.get("/jobs/{job_id}", response_model=JobResponse)
def fetch_job(job_id: str):
    job = get_job(job_id)
    if not job:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Job not found")
    return job


@app.get("/health")
def health():
    return {"status": "ok"}


@app.get("/stats")
def fetch_stats():
    return get_stats()