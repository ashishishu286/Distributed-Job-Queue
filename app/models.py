from typing import Any, Optional
from pydantic import BaseModel, Field


class JobCreate(BaseModel):
    idempotency_key: str = Field(..., min_length=1)
    payload: dict[str, Any]
    max_attempts: int = Field(default=3, ge=1, le=20)
    lease_seconds: int = Field(default=10, ge=1, le=3600)


class ClaimRequest(BaseModel):
    worker_id: str = Field(..., min_length=1)


class LeaseActionRequest(BaseModel):
    worker_id: str = Field(..., min_length=1)
    lease_version: int = Field(..., ge=1)
    error: Optional[str] = None


class JobResponse(BaseModel):
    id: str
    idempotency_key: str
    payload: str
    status: str
    worker_id: Optional[str]
    lease_seconds: int
    lease_expires_at: Optional[float]
    lease_version: int
    attempt_count: int
    max_attempts: int
    lease_expiries: int
    last_error: Optional[str]
    next_run_at: float
    created_at: float
    completed_at: Optional[float]