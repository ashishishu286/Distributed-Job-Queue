# Distributed Job Queue

A fault-tolerant job queue built with Python, FastAPI and SQLite. A central coordinator owns all job state, and a pool of workers claims and runs jobs over HTTP.

## Features

- **Lease-based claiming:** a job held by a dead worker is returned to the queue when its lease expires.
- **Fencing tokens:** `lease_version` stops a stale worker from completing or failing a job it no longer owns (`409 Conflict`).
- **Retries:** failed jobs are retried with exponential backoff and jitter.
- **Dead-letter queue:** jobs that reach `max_attempts` become `dead` and can be requeued.
- **Idempotent side effects:** output files are named by `idempotency_key` and written atomically.
- **Graceful shutdown:** on `SIGTERM` or `SIGINT`, a worker finishes its current job before exiting.

## Results

A 10,000-job chaos run with random `SIGKILL`s, frozen zombie workers and coordinator restarts (full report: [`reports/chaos_b825496f.md`](./reports/chaos_b825496f.md)):

| | Count |
|---|---:|
| Lost jobs | **0** |
| Duplicate jobs or corrupt outbox files | **0** |
| Dead jobs | 700 (all deliberate `fail` jobs, 0 unexpected) |
| Faults injected | 71 worker kills, 30 freezes, 3 coordinator kills, 399 self-crashing jobs |
| Stale reports rejected by fencing | 22 |

Run on Python 3.13.9, SQLite 3.51.0, 12 CPU cores. The queue is at-least-once: 29 jobs ran more than once after a worker died, and every repeat was harmless. Reproduce it with `python scripts/chaos_10k.py` (see [Chaos test](#chaos-test-10000-jobs-with-a-lost--duplicate--dead-report)).

## Architecture

```mermaid
flowchart LR
    Client[Client]

    subgraph Coordinator["Coordinator"]
        API["FastAPI"]
        Reaper["Lease Reaper"]
    end

    subgraph WorkerPool["Worker Pool"]
        W1["Worker 1"]
        W2["Worker 2"]
        W3["Worker 3"]
    end

    DB[("SQLite Database")]
    FS[("File Storage: Outbox & Records")]

    Client -->|"Submit job / Check status"| API

    W1 <-->|"Claim / Complete / Fail"| API
    W2 <-->|"Claim / Complete / Fail"| API
    W3 <-->|"Claim / Complete / Fail"| API

    API <-->|"Read / Write job state"| DB
    Reaper -->|"Reclaim expired leases"| DB

    W1 --> FS
    W2 --> FS
    W3 --> FS
```

### Job Lifecycle

```mermaid
stateDiagram-v2
    [*] --> Pending: Submit

    Pending --> Running: Worker claims job

    Running --> Completed: Success
    Running --> Pending: Failure (attempts remaining)
    Running --> Pending: Lease expires
    Running --> Dead: Failure (max attempts reached)

    Dead --> Pending: Manual requeue
```

The coordinator counts attempts and decides between retry and `dead`. Workers only report what happened. Lease expiries are tracked separately from failed attempts.

For the reasoning behind these choices, see the [design notes](./DESIGN.md).

## Quick start

Requires Docker with Docker Compose. Without Docker, run `./run_local.sh` (starts a coordinator and 3 workers; Linux/macOS). On Podman, use `podman-compose up --build --scale worker=3`.

```bash
docker compose up --build
```

This starts one coordinator on `http://localhost:8000` and three workers. To change the worker count:

```bash
docker compose up --build --scale worker=5
```

Submit a job:

```bash
curl -X POST http://localhost:8000/jobs \
  -H "Content-Type: application/json" \
  -d '{"idempotency_key": "welcome-user-42", "payload": {"type": "outbox_email", "to": "user@example.com", "subject": "Welcome"}}'
```

`payload` holds the job type and its settings. Optional top-level fields are `max_attempts` (default 3) and `lease_seconds` (default 10). Check its status, using the `id` returned above:

```bash
curl http://localhost:8000/jobs/<job_id>
```

## API

| Method | Endpoint | Purpose |
|---|---|---|
| `POST` | `/jobs` | Submit a job |
| `GET` | `/jobs` | List jobs (`status`, `limit`, `offset` query parameters) |
| `GET` | `/jobs/{id}` | Get job status |
| `POST` | `/jobs/claim` | Worker claims the next job |
| `POST` | `/jobs/{id}/complete` | Report success |
| `POST` | `/jobs/{id}/fail` | Report failure |
| `POST` | `/jobs/{id}/requeue` | Move a dead job back to `pending` |
| `GET` | `/stats` | Job counts by status |
| `GET` | `/health` | Health check used by Docker Compose |

## Job types

| Type | Behavior | Demonstrates |
|---|---|---|
| `sleep` (default) | Waits for `duration` seconds | Normal execution |
| `fail` | Always raises an error | Retries and dead-letter queue |
| `flaky` | Fails randomly (`fail_prob`, default 0.3) | Recovery through retries |
| `cpu` | Hashes in a loop (`rounds`, default 15000) | CPU-bound work |
| `crash` | Kills the worker on the first run | Lease reclaim after a hard crash |
| `outbox_email` | Writes an email as a JSON file | Idempotent side effects |

`outbox_email` is a simulation and sends no real email.

## Configuration

| Variable | Used by | Value in Docker Compose |
|---|---|---|
| `DATA_DIR` | Coordinator, workers | `/app/data` |
| `DB_PATH` | Coordinator | unset; defaults to `$DATA_DIR/jobs.db` |
| `MAX_LEASE_EXPIRIES` | Coordinator | unset; defaults to `10` |
| `COORDINATOR_URL` | Workers, tests | `http://coordinator:8000` |
| `POLL_INTERVAL` | Workers | `0.5` seconds |

## Tests

Tested with Python 3.13 locally and Python 3.12 in the Docker image.

With the stack running, open a second terminal in the project root:

```bash
pip install -r requirements-dev.txt
pytest -v tests/test_failures.py
```

The tests cover dead-lettering and requeue, duplicate submission, crash recovery, stale-lease rejection, flaky jobs and lease expiry.

## Chaos test: 10,000 jobs with a lost / duplicate / dead report

`scripts/chaos_10k.py` is a self-contained fault-injection run. It starts its own coordinator and workers (no Docker needed), submits 10,000 mixed jobs, and keeps breaking things while they run:

- random workers are killed with `SIGKILL`, with no cleanup
- random workers are frozen with `SIGSTOP` past their lease, then resumed as zombies that try to report with an expired lease
- the coordinator is killed with `SIGKILL` and restarted mid-run, including while jobs are still being submitted
- `crash` jobs make workers exit mid-job
- clients retry failed submits, and a share of jobs are deliberately re-submitted (same payload, then a changed payload)

When every job is terminal, it audits the database, the effect records and the outbox files, writes `reports/chaos_<run>.md` and `.json`, and exits non-zero if any invariant is broken.

```bash
python scripts/chaos_10k.py                          # 10,000 jobs, 6 workers (about 5 to 10 minutes)
python scripts/chaos_10k.py --jobs 500 --workers 4   # quick smoke test
python scripts/chaos_10k.py --seed 7                 # different reproducible workload
python scripts/chaos_10k.py --help                   # all options
```

What the report counts:

| Term | Meaning | Required value |
|---|---|---|
| Lost | An acknowledged job that vanished or never reached `completed` / `dead` | 0 |
| Duplicate | More than one row per idempotency key, a re-submit returning a different id, or a duplicate / corrupt outbox file | 0 |
| Dead | Jobs that used up their retries | Only the deliberate `fail` jobs |
| Re-executed | A handler that ran more than once | Reported, not a failure |

The queue is at-least-once, so re-execution after a worker dies is expected. What has to hold is that repeats are harmless (one valid outbox file per key) and that only the current lease holder can complete a job (fencing).

The script uses `SIGKILL` and `SIGSTOP`, so it runs on Linux and macOS only (on Windows, use WSL).

To check an already running stack instead, use `--url http://localhost:8000 --data-dir ./data`. That mode does no fault injection of its own.

## Project structure

```
.
├── app/
│   ├── coordinator.py    # FastAPI routes and lease reaper loop
│   ├── database.py       # SQLite access, claiming, retry logic
│   ├── models.py         # Request and response models
│   └── worker.py         # Polling loop and job handlers
├── scripts/
│   ├── benchmark.py      # Throughput and latency measurement
│   ├── chaos_stress_test.py  # Small mixed workload against a running stack
│   ├── chaos_10k.py      # 10,000-job fault-injection run with audit report
│   └── diagnose_db.py    # Exercises the database layer without a server
├── run_local.sh          # Coordinator + N workers without Docker
├── Dockerfile
├── docker-compose.yml
├── requirements.txt
├── requirements-dev.txt
├── DESIGN.md
├── reports/              # Chaos run reports (chaos_b825496f is the 10,000-job run)
├── data/                 # Created at runtime
│   ├── outbox/           # One file per idempotency key
│   └── records/          # One file per recorded execution
└── tests/
    ├── __init__.py
    └── test_failures.py
```

## Delivery guarantees

Jobs can run more than once, for example when a worker dies after doing the work but before reporting it. Handlers therefore need to be idempotent. A real email integration would need deduplication by the email provider or a similar mechanism.