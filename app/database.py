import os
import random
import sqlite3
import time
import uuid
from typing import Optional

DB_PATH = os.getenv("DB_PATH", os.path.join(os.getenv("DATA_DIR", "data"), "jobs.db"))
MAX_LEASE_EXPIRIES = int(os.getenv("MAX_LEASE_EXPIRIES", "10"))


def get_connection() -> sqlite3.Connection:
    os.makedirs(os.path.dirname(DB_PATH), exist_ok=True)
    conn = sqlite3.connect(DB_PATH, timeout=10.0, isolation_level=None, check_same_thread=False)
    conn.row_factory = sqlite3.Row # rows can be accessed by column name, like dictionaries
    conn.execute("PRAGMA journal_mode = WAL;") # WAL mode: readers don't block the writer
    conn.execute("PRAGMA busy_timeout = 5000;")
    conn.execute("PRAGMA synchronous = FULL;")
    return conn


def init_db() -> None:
    assert sqlite3.sqlite_version_info >= (3, 35, 0), "SQLite 3.35+ required for RETURNING"
    conn = get_connection()
    try:
        conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS jobs (
                id TEXT PRIMARY KEY,
                idempotency_key TEXT UNIQUE NOT NULL,
                payload TEXT NOT NULL,
                status TEXT NOT NULL DEFAULT 'pending',
                worker_id TEXT,
                lease_seconds INTEGER NOT NULL DEFAULT 10,
                lease_expires_at REAL,
                lease_version INTEGER NOT NULL DEFAULT 0,
                attempt_count INTEGER NOT NULL DEFAULT 0,
                max_attempts INTEGER NOT NULL DEFAULT 3,
                lease_expiries INTEGER NOT NULL DEFAULT 0,
                last_error TEXT,
                next_run_at REAL NOT NULL,
                created_at REAL NOT NULL,
                completed_at REAL
            );

            CREATE INDEX IF NOT EXISTS idx_jobs_claim
            ON jobs(status, next_run_at, created_at);

            CREATE INDEX IF NOT EXISTS idx_jobs_reaper
            ON jobs(status, lease_expires_at);
            """
        )
    finally:
        conn.close()


def create_job(
    idempotency_key: str,
    payload: str,
    max_attempts: int = 3,
    lease_seconds: int = 10,
) -> tuple[dict, bool, bool]: # returns (job, created, payload_conflict)
    conn = get_connection()
    now = time.time()
    job_id = str(uuid.uuid4())
    try:
        conn.execute("BEGIN IMMEDIATE") # take the write lock up front to avoid lock-upgrade deadlocks
        conn.execute(
            """
            INSERT INTO jobs (id, idempotency_key, payload, max_attempts, lease_seconds, next_run_at, created_at)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (job_id, idempotency_key, payload, max_attempts, lease_seconds, now, now),
        )
        row = conn.execute("SELECT * FROM jobs WHERE id = ?", (job_id,)).fetchone()
        conn.execute("COMMIT")
        return dict(row), True, False
    except sqlite3.IntegrityError:
        conn.execute("ROLLBACK")
        row = conn.execute(
            "SELECT * FROM jobs WHERE idempotency_key = ?", (idempotency_key,)
        ).fetchone()
        existing = dict(row)
        payload_conflict = existing["payload"] != payload
        return existing, False, payload_conflict
    finally:
        conn.close()


def claim_job(worker_id: str) -> Optional[dict]:
    conn = get_connection()
    now = time.time()
    try:
        candidate = conn.execute(
            "SELECT 1 FROM jobs WHERE status = 'pending' AND next_run_at <= ? LIMIT 1;",
            (now,),
        ).fetchone()
        if not candidate:
            return None

        conn.execute("BEGIN IMMEDIATE")
        now = time.time()
        row = conn.execute(
            """
            UPDATE jobs
            SET status = 'running',
                worker_id = ?,
                lease_expires_at = ? + lease_seconds,
                lease_version = lease_version + 1
            WHERE id = (
                SELECT id FROM jobs
                WHERE status = 'pending' AND next_run_at <= ?
                ORDER BY next_run_at ASC, created_at ASC
                LIMIT 1
            )
            AND status = 'pending'
            RETURNING *;
            """,
            (worker_id, now, now),
        ).fetchone()
        conn.execute("COMMIT")
        return dict(row) if row else None
    except Exception:
        if conn.in_transaction:
            conn.execute("ROLLBACK")
        raise
    finally:
        conn.close()


def list_jobs(
    status_filter: Optional[str] = None, limit: int = 100, offset: int = 0
) -> list[dict]:
    conn = get_connection()
    try:
        if status_filter:
            rows = conn.execute(
                "SELECT * FROM jobs WHERE status = ? ORDER BY created_at DESC LIMIT ? OFFSET ?",
                (status_filter, limit, offset),
            ).fetchall()
        else:
            rows = conn.execute(
                "SELECT * FROM jobs ORDER BY created_at DESC LIMIT ? OFFSET ?",
                (limit, offset),
            ).fetchall()
        return [dict(r) for r in rows]
    finally:
        conn.close()


def complete_job(job_id: str, worker_id: str, lease_version: int) -> str:
    conn = get_connection()
    now = time.time()
    try:
        conn.execute("BEGIN IMMEDIATE")
        cursor = conn.execute(
            """
            UPDATE jobs
            SET status = 'completed',
                completed_at = ?,
                worker_id = NULL,
                lease_expires_at = NULL
            WHERE id = ?
              AND worker_id = ?
              AND lease_version = ?
              AND status = 'running';
            """,
            (now, job_id, worker_id, lease_version),
        )
        if cursor.rowcount == 1:
            conn.execute("COMMIT")
            return "completed"

        row = conn.execute(
            "SELECT status, lease_version FROM jobs WHERE id = ?;", (job_id,)
        ).fetchone()
        conn.execute("COMMIT")
        if row and row["status"] == "completed" and row["lease_version"] == lease_version:
            return "already_completed"
        return "conflict"
    except Exception:
        if conn.in_transaction:
            conn.execute("ROLLBACK")
        raise
    finally:
        conn.close()


def fail_job(
    job_id: str, worker_id: str, lease_version: int, error: Optional[str] = None
) -> Optional[str]:
    conn = get_connection()
    now = time.time()
    try:
        conn.execute("BEGIN IMMEDIATE")
        row = conn.execute(
            """
            SELECT attempt_count, max_attempts, lease_expiries FROM jobs
            WHERE id = ? AND worker_id = ? AND lease_version = ? AND status = 'running';
            """,
            (job_id, worker_id, lease_version),
        ).fetchone()
        if not row:
            conn.execute("ROLLBACK")
            return None

        new_status, new_attempts, new_expiries, next_run_at = compute_retry_state(
            row["attempt_count"],
            row["max_attempts"],
            row["lease_expiries"],
            now,
            is_crash_reclaim=False,
        )  # is_crash_reclaim is False for a reported failure and True for the background reaper

        conn.execute(
            """
            UPDATE jobs
            SET status = ?,
                attempt_count = ?,
                lease_expiries = ?,
                last_error = ?,
                next_run_at = ?,
                worker_id = NULL,
                lease_expires_at = NULL
            WHERE id = ? AND worker_id = ? AND lease_version = ? AND status = 'running';
            """,
            (
                new_status,
                new_attempts,
                new_expiries,
                error or "Worker reported failure",
                next_run_at,
                job_id,
                worker_id,
                lease_version,
            ),
        )
        conn.execute("COMMIT")
        return new_status
    except Exception:
        if conn.in_transaction:
            conn.execute("ROLLBACK")
        raise
    finally:
        conn.close()

# Called by the background lease reaper every 0.5s
def reclaim_expired_leases() -> int:
    conn = get_connection()
    now = time.time()
    try:
        has_expired = conn.execute(
            "SELECT 1 FROM jobs WHERE status = 'running' AND lease_expires_at < ? LIMIT 1;",
            (now,),
        ).fetchone()
        if not has_expired:
            return 0

        conn.execute("BEGIN IMMEDIATE")
        now = time.time()
        expired = conn.execute(
            """
            SELECT id, worker_id, attempt_count, max_attempts, lease_expiries, lease_version
            FROM jobs
            WHERE status = 'running' AND lease_expires_at < ?;
            """,
            (now,),
        ).fetchall()

        reclaimed = 0
        for row in expired:
            new_status, new_attempts, new_expiries, next_run_at = compute_retry_state(
                row["attempt_count"],
                row["max_attempts"],
                row["lease_expiries"],
                now,
                is_crash_reclaim=True,
            )
            reason = f"lease expired (worker {row['worker_id']})"
            cursor = conn.execute(
                """
                UPDATE jobs
                SET status = ?,
                    attempt_count = ?,
                    lease_expiries = ?,
                    last_error = ?,
                    next_run_at = ?,
                    worker_id = NULL,
                    lease_expires_at = NULL
                WHERE id = ? AND lease_version = ? AND status = 'running';
                """,
                (
                    new_status,
                    new_attempts,
                    new_expiries,
                    reason,
                    next_run_at,
                    row["id"],
                    row["lease_version"],
                ),
            )
            reclaimed += cursor.rowcount

        conn.execute("COMMIT")
        return reclaimed
    except Exception:
        if conn.in_transaction:
            conn.execute("ROLLBACK")
        raise
    finally:
        conn.close()


def get_job(job_id: str) -> Optional[dict]:
    conn = get_connection()
    try:
        row = conn.execute("SELECT * FROM jobs WHERE id = ?", (job_id,)).fetchone()
        return dict(row) if row else None
    finally:
        conn.close()

# Move a dead job back to pending so workers can run it again
def requeue_dead_job(job_id: str) -> tuple[Optional[dict], str]:
    conn = get_connection()
    now = time.time()
    try:
        conn.execute("BEGIN IMMEDIATE")
        existing = conn.execute("SELECT status FROM jobs WHERE id = ?", (job_id,)).fetchone()
        if not existing:
            conn.execute("ROLLBACK")
            return None, "not_found"
        if existing["status"] != "dead":
            conn.execute("ROLLBACK")
            return None, "not_dead"

        row = conn.execute(
            """
            UPDATE jobs
            SET status = 'pending',
                attempt_count = 0,
                lease_expiries = 0,
                last_error = NULL,
                next_run_at = ?,
                worker_id = NULL,
                lease_expires_at = NULL
            WHERE id = ? AND status = 'dead'
            RETURNING *;
            """,
            (now, job_id),
        ).fetchone()
        conn.execute("COMMIT")
        return dict(row), "requeued"
    except Exception:
        if conn.in_transaction:
            conn.execute("ROLLBACK")
        raise
    finally:
        conn.close()


def get_stats() -> dict:
    conn = get_connection()
    try:
        rows = conn.execute(
            "SELECT status, COUNT(*) as count FROM jobs GROUP BY status;"
        ).fetchall()
        stats = {"pending": 0, "running": 0, "completed": 0, "dead": 0}
        for r in rows:
            stats[r["status"]] = r["count"]
        return stats
    finally:
        conn.close()

def compute_retry_state(
    attempt_count: int,
    max_attempts: int,
    lease_expiries: int,
    now: float,
    is_crash_reclaim: bool = False,
) -> tuple[str, int, int, float]:
    if is_crash_reclaim:
        new_expiries = lease_expiries + 1
        if new_expiries >= MAX_LEASE_EXPIRIES:
            return "dead", attempt_count, new_expiries, now
        return "pending", attempt_count, new_expiries, now

    new_attempts = attempt_count + 1
    if new_attempts >= max_attempts:
        return "dead", new_attempts, lease_expiries, now

    base_backoff = min(2 ** (new_attempts - 1), 60)
    jitter = base_backoff * random.uniform(0.0, 0.25)
    return "pending", new_attempts, lease_expiries, now + base_backoff + jitter