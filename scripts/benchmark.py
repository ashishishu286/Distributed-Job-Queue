import concurrent.futures
import os
import statistics
import time
import uuid
import httpx

COORDINATOR_URL = os.getenv("COORDINATOR_URL", "http://127.0.0.1:8000")
TOTAL_JOBS = int(os.getenv("BENCH_TOTAL_JOBS", "200"))
ENQUEUE_CONCURRENCY = int(os.getenv("BENCH_CONCURRENCY", "20"))
POLL_INTERVAL = float(os.getenv("BENCH_POLL_INTERVAL", "0.25"))
TIMEOUT_SECONDS = float(os.getenv("BENCH_TIMEOUT", "120"))


def enqueue_job(client: httpx.Client, index: int, run_id: str) -> tuple[str, float]:
    key = f"bench-{run_id}-{index}"
    t0 = time.perf_counter()
    resp = client.post(
        "/jobs",
        json={
            "idempotency_key": key,
            "payload": {"type": "sleep", "duration": 0.0},
            "max_attempts": 3,
        },
    )
    resp.raise_for_status()
    return resp.json()["id"], t0


def percentile(values: list[float], pct: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    idx = min(int(len(ordered) * pct), len(ordered) - 1)
    return ordered[idx]


def run_benchmark() -> None:
    run_id = uuid.uuid4().hex[:8]
    print(f"Benchmark run={run_id} | jobs={TOTAL_JOBS} | enqueue_concurrency={ENQUEUE_CONCURRENCY}")

    submit_times: dict[str, float] = {}
    completion_latencies: list[float] = []

    with httpx.Client(base_url=COORDINATOR_URL, timeout=15.0) as client:
        start_enqueue = time.perf_counter()
        with concurrent.futures.ThreadPoolExecutor(max_workers=ENQUEUE_CONCURRENCY) as pool:
            futures = [pool.submit(enqueue_job, client, i, run_id) for i in range(TOTAL_JOBS)]
            for future in concurrent.futures.as_completed(futures):
                job_id, t_submit = future.result()
                submit_times[job_id] = t_submit
        enqueue_elapsed = time.perf_counter() - start_enqueue
        print(f"Enqueued {len(submit_times)} jobs in {enqueue_elapsed:.2f}s ({len(submit_times) / enqueue_elapsed:.1f} jobs/s)")

        pending = set(submit_times.keys())
        failed: set[str] = set()
        deadline = time.time() + TIMEOUT_SECONDS

        while pending and time.time() < deadline:
            finished_now = []
            for job_id in list(pending):
                resp = client.get(f"/jobs/{job_id}")
                resp.raise_for_status()
                status = resp.json()["status"]
                if status == "completed":
                    completion_latencies.append(time.perf_counter() - submit_times[job_id])
                    finished_now.append(job_id)
                elif status == "dead":
                    failed.add(job_id)
                    finished_now.append(job_id)
            for job_id in finished_now:
                pending.discard(job_id)
            if pending:
                time.sleep(POLL_INTERVAL)

        total_elapsed = time.perf_counter() - start_enqueue
        completed_count = len(completion_latencies)
        throughput = completed_count / total_elapsed if total_elapsed > 0 else 0.0

        print("\n--- Benchmark Results ---")
        print(f"Completed:       {completed_count}/{TOTAL_JOBS}")
        print(f"Dead/Failed:     {len(failed)}")
        print(f"Still Pending:   {len(pending)}")
        print(f"Total Elapsed:   {total_elapsed:.2f}s")
        print(f"Throughput:      {throughput:.1f} jobs/s")
        if completion_latencies:
            print(f"Latency avg:     {statistics.mean(completion_latencies):.3f}s")
            print(f"Latency p50:     {percentile(completion_latencies, 0.50):.3f}s")
            print(f"Latency p95:     {percentile(completion_latencies, 0.95):.3f}s")
            print(f"Latency p99:     {percentile(completion_latencies, 0.99):.3f}s")


if __name__ == "__main__":
    run_benchmark()