# Design Notes

Why the queue works the way it does. For setup and usage, see the [README](./README.md).

## 1. Coordinator and workers

The coordinator is the single source of truth. It stores every job in SQLite and makes every state decision. Workers hold no durable state: they claim a job, run it and report the result, so any worker can be killed or added at any time.

## 2. Claiming jobs safely

Several workers poll at once, so two of them must never claim the same job. The coordinator performs state changes inside `BEGIN IMMEDIATE` transactions, which take SQLite's write lock before reading. A second claimer cannot select a job while the first is still marking it as `running`.

## 3. Leases

A claim is temporary. If a worker dies, it cannot report anything, and without a time limit the job would stay `running` forever. The lease reaper finds expired leases and returns those jobs to `pending`.

The trade-off is in the lease duration. A short lease recovers quickly but can expire under a slow, healthy worker. A long lease is safer for slow jobs but delays recovery. The worker does not renew its lease while a job runs, so the lease should be longer than the slowest expected job.

## 4. Fencing tokens

A worker whose lease expired may still be running and may report late. Each job carries a `lease_version` that workers send back with every report. When a job is reclaimed its owner is cleared, and the next claim increases the version, so the old worker's report no longer matches and is rejected with `409 Conflict`.

Fencing protects the job's state in the coordinator. It does not undo side effects the stale worker has already produced.

## 5. At-least-once execution

A worker can finish the work and die before reporting it. The coordinator cannot tell this apart from a worker that died before starting, so it runs the job again. Handlers must therefore be safe to repeat.

`outbox_email` names its output after the `idempotency_key`, so a repeat run replaces the same file instead of creating another. Files under `data/records/` include the `lease_version`, which keeps a separate record per claim.

## 6. Two different failures

| What happened | Worker's response |
|---|---|
| The handler raised an exception | Calls `/fail` with the error message |
| The handler succeeded but `/complete` could not be delivered | Retries, then lets the lease expire |

Reporting the second case as a failure would record an error for work that succeeded. Both report calls try up to three times and stop immediately on `409`.

## 7. Retries and the dead-letter queue

The coordinator counts attempts itself, so a worker with stale data cannot skew the count. Exponential backoff gives a struggling dependency time to recover, and jitter stops many failed jobs from retrying at the same moment. A job that uses up `max_attempts` becomes `dead`, keeps its `last_error` and waits for a manual requeue.

## 8. Crash-safe files

Writing directly to the target file could leave it half written if the process died. `atomic_write_json()` writes to a temporary file in the same directory and then swaps it into place with `os.replace()`. Readers see the old file or the new one, never a partial one. Surviving a power loss would also require flushing the data to disk (`fsync`).

## 9. Graceful shutdown

`SIGTERM` (from `docker stop`) and `SIGINT` (Ctrl+C) set a flag instead of killing the process. The worker finishes its current job, reports it and exits. Docker force-kills a container after a grace period (10 seconds by default), and lease expiry covers that case.

## 10. Limitations

- A single coordinator is a single point of failure.
- SQLite allows one writer at a time, which limits throughput.
- Long jobs need a longer lease or a heartbeat that renews it.
- Lease expiries are counted separately from attempts, so a job that always crashes its worker does not use up `max_attempts`. A separate cap, `MAX_LEASE_EXPIRIES` (default 10), sends such a job to `dead`.