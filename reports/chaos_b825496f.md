# Chaos run report: b825496f

- Date: 2026-12-19 17:45
- Jobs submitted: **10,000** | workers: 6 | lease: 5s | seed: 42
- Wall time: **415.5s** | throughput: **24.1 jobs/s** (end to end, under fault injection)
- Environment: Python 3.13.9, SQLite 3.51.0, 12 CPU cores
- Result: **PASS**

## Lost / duplicate / dead

| | Count |
|---|---:|
| Lost jobs (acked but missing, or never reached a terminal state) | **0** |
| Duplicate jobs (extra rows / re-submit returned a different id) | **0** |
| Duplicate or corrupt outbox files | **0** |
| Completed | 9,300 |
| Dead (deliberate `fail` jobs, expected 700) | 700 |
| Unexpected dead | **0** |

## Faults injected

| | Count |
|---|---:|
| Worker processes SIGKILLed | 71 |
| Workers frozen (SIGSTOP) past their lease, then resumed as zombies | 30 |
| Coordinator SIGKILLed and restarted (planned) | 3 |
| Coordinator hangs detected (alive but not answering), stack dumped and restarted | 0 |
| Coordinator exits nobody caused, restarted by the watchdog | 0 |
| Workers that crashed themselves mid-job (`crash` jobs) | 399 |
| Leases that expired and were reclaimed by the reaper | 476 |
| Stale worker reports rejected by fencing (409) | 22 |
| Client submit attempts that failed and were retried | 357 |
| Submits whose ack was lost but the insert had committed (retry returned 200, no duplicate) | 3 |
| Deliberate duplicate submits answered with the original id | 493 |
| Deliberate changed-payload submits rejected (409) | 91 |

## At-least-once behaviour (expected, not a failure)

| | Count |
|---|---:|
| Jobs whose handler ran more than once | 29 |
| Extra executions in total | 29 |
| Executions from a stale lease (fenced, not accepted as the completion) | 29 |
| Jobs that survived at least one lease expiry | 474 |
| Highest lease_version reached | 6 |
| Orphan `.tmp` files left by writers killed mid-write (never visible as results) | 0 |

## Time from submission to completion

p50 205.31s | p95 329.47s | p99 356.37s | max 401.28s

All jobs are submitted up front, so these figures are dominated by time spent waiting in the queue behind the backlog, plus retries and recovery. They are not per-job processing latency.

## Invariants

| Invariant | Result | Detail |
|---|---|---|
| No lost jobs (acked, then missing from DB) | PASS | 0 lost |
| No lost jobs (never acknowledged after retries) | PASS | 0 gave up |
| Every job reached a terminal state | PASS | 0 still pending/running |
| One job row per idempotency key | PASS | 10000 rows for 10000 keys |
| Re-submits return the original job id | PASS | 0 mismatches |
| Changed payload under a used key is rejected (409) | PASS | 0 accepted |
| Only deliberately failing jobs went dead | PASS | 0 unexpected dead, 0 wrong state |
| Every completed job has its winning execution recorded | PASS | 0 missing |
| Outbox: exactly one valid file per completed email job | PASS | 1800/1800 present, 0 bad, 0 stray |

## What the numbers mean

The queue is **at-least-once**: when a worker dies after doing the work but before reporting it, the job runs again. Handlers are idempotent (outbox files are named by idempotency key and written atomically), so repeats leave exactly one valid result. Fencing tokens (`lease_version`) make sure only the current lease holder can complete a job.
