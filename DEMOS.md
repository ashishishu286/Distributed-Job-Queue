# Distributed Job Queue · Live demos

For a short interview, run demos 1–4. They show successful processing, duplicate protection, crash recovery and retry limits.

## Start locally

Run one of the following options from the repository root.

### Windows with Python

```powershell
py run_local.py
```

### macOS and Linux

With Python 3, Bash and curl installed, run

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
bash run_local.sh
```

For later runs, activate the environment and start the launcher again.

```bash
source .venv/bin/activate
bash run_local.sh
```

### Docker on any platform

```sh
docker compose up --build
```

Keep the terminal visible. Open [Swagger UI](http://127.0.0.1:8000/docs), [job list](http://127.0.0.1:8000/jobs) and [stats](http://127.0.0.1:8000/stats) in separate tabs.

1. In Swagger, expand **POST /jobs → Try it out**.
2. Replace the entire request body with one JSON block below and click **Execute**.
3. Copy the response `id` into **GET /jobs/{job_id} → Try it out → Execute**. Execute again to refresh, or refresh the job list.

**Running the demo again?** Replace `walk01` with a fresh prefix throughout. Keep the same prefix for demos 1 and 2. Existing keys retrieve earlier jobs.

## 1. Write a simulated welcome email

```json
{
  "idempotency_key": "walk01-email",
  "payload": {
    "type": "outbox_email",
    "to": "user@example.com",
    "subject": "Welcome"
  }
}
```

Expect **201 Created**, then `completed`. Open `data/outbox/walk01-email.json` to show which worker processed it. This writes a file without sending an actual email.

## 2. Repeat a request and detect a conflict

Click **Execute** again with demo 1 unchanged. Expect **200 OK** and the same job ID. The coordinator returns the existing job.

Now submit this changed subject with the same key.

```json
{
  "idempotency_key": "walk01-email",
  "payload": {
    "type": "outbox_email",
    "to": "user@example.com",
    "subject": "Different subject"
  }
}
```

Expect **409 Conflict**. The original job stays unchanged.

## 3. Recover from a worker crash

```json
{
  "idempotency_key": "walk01-crash",
  "payload": {"type": "crash"},
  "lease_seconds": 5,
  "max_attempts": 3
}
```

Watch the terminal. This handler deliberately exits its worker on the first claim. The job stays `running` until the lease expires. The reaper returns it to the queue and a worker claims it again.

After recovery, look for `completed`, `lease_version: 2`, `lease_expiries: 1` and `attempt_count: 0` under normal conditions. The crashed worker never reported a failure. The coordinator counts lease expiries separately.

## 4. Exhaust retries and requeue a dead job

```json
{
  "idempotency_key": "walk01-fail",
  "payload": {"type": "fail"},
  "max_attempts": 3
}
```

Watch `attempt_count` and `last_error`. The coordinator schedules retries with increasing delays and jitter. Three failed attempts in total lead to `dead`. Refresh [dead jobs](http://127.0.0.1:8000/jobs?status=dead).

In Swagger, open **POST /jobs/{job_id}/requeue**, paste the dead job ID and execute. The job returns to `pending`. This handler always fails, so it will eventually become dead again.

## 5. Observe a running job

```json
{
  "idempotency_key": "walk01-sleep",
  "payload": {"type": "sleep", "duration": 8},
  "lease_seconds": 20
}
```

Refresh the job list immediately to see `running` and the assigned worker. Refresh after eight seconds to see `completed`.

## 6. Simulate an intermittent failure

```json
{
  "idempotency_key": "walk01-flaky",
  "payload": {"type": "flaky", "fail_prob": 0.5},
  "max_attempts": 4
}
```

Each attempt has a 50% chance of failing. Immediate success, success after retries and exhausting all attempts are all valid outcomes.

## 7. Run a CPU task

```json
{
  "idempotency_key": "walk01-cpu",
  "payload": {"type": "cpu", "rounds": 15000}
}
```

The worker performs 15,000 hashing rounds. Check for `completed` and the recorded effect under `data/records`.

## Stop

Press **Ctrl+C** in the launch terminal. For Docker, run `docker compose down` afterwards to remove the stopped containers.

