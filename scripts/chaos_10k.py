#!/usr/bin/env python3
"""10,000-job chaos run with a lost / duplicate / dead report.

What it does
------------
1. Starts its own coordinator and N workers (or uses a stack you already run, see --url).
2. Submits ~10,000 mixed jobs (sleep, cpu, flaky, outbox_email, crash, fail) with client retries.
3. While jobs flow, it injects faults:
     - SIGKILLs random workers (no cleanup, no graceful shutdown)
     - SIGKILLs and restarts the coordinator a few times
     - `crash` jobs make workers call os._exit() mid-job
4. Waits until every job is in a terminal state, then audits the result against
   the database, the effect records and the outbox files, and writes a report.

Usage (from the project root, venv active)
------------------------------------------
    python scripts/chaos_10k.py                       # full run, default settings
    python scripts/chaos_10k.py --jobs 500 --workers 4  # quick smoke test
    python scripts/chaos_10k.py --seed 7              # a different, reproducible workload

Exit code is 0 only if every invariant holds.

Terminology (kept strict on purpose)
------------------------------------
- LOST:       a job the coordinator acknowledged that never reached completed/dead, or vanished.
- DUPLICATE:  (a) more than one job row for one idempotency key, (b) more than one outbox file / a
              corrupted file for one key, (c) a re-submit that returned a different job id.
- RE-EXECUTED: a job whose handler ran more than once. The queue is at-least-once, so this is
              EXPECTED after a worker dies; it is reported, not counted as a failure. What must
              hold is that repeats are harmless (outbox stays exactly-once-visible) and that only
              one execution is accepted as the completion (fencing).
- DEAD:       jobs that exhausted retries. Only the deliberately failing `fail` jobs should be dead.
"""
import argparse
import atexit
import collections
import concurrent.futures as cf
import datetime
import json
import os
import platform
import random
import re
import signal
import socket
import sqlite3
import statistics
import subprocess
import sys
import threading
import time
import uuid
from pathlib import Path

import httpx

ROOT = Path(__file__).resolve().parent.parent

# (job type, share of the workload)
MIX = [
    ("sleep", 0.42),
    ("cpu", 0.10),
    ("flaky", 0.15),
    ("outbox_email", 0.18),
    ("crash", 0.04),
    ("fail", 0.07),
    ("sleep_long", 0.04),
]
WRITES_RECORD = {"sleep", "cpu", "flaky", "outbox_email", "crash", "sleep_long"}


# --------------------------------------------------------------------------- workload
def build_workload(total: int, run_id: str, lease: int, rng: random.Random) -> list[dict]:
    counts = {t: int(total * share) for t, share in MIX}
    counts["sleep"] += total - sum(counts.values())  # remainder goes to plain sleeps
    jobs = []
    for jtype, n in counts.items():
        for i in range(n):
            key = f"chaos-{run_id}-{jtype}-{i}"
            base = {"idempotency_key": key, "lease_seconds": lease}
            if jtype == "sleep":
                payload, attempts = {"type": "sleep", "duration": round(rng.uniform(0, 0.05), 3)}, 3
            elif jtype == "sleep_long":  # long enough that a kill is likely to catch it mid-run
                payload, attempts = {"type": "sleep", "duration": round(rng.uniform(0.5, 1.5), 2)}, 3
            elif jtype == "cpu":
                payload, attempts = {"type": "cpu", "rounds": rng.randint(2000, 8000)}, 3
            elif jtype == "flaky":
                payload, attempts = {"type": "flaky", "fail_prob": 0.3, "duration": 0.01}, 8
            elif jtype == "outbox_email":
                payload = {"type": "outbox_email", "to": f"user{i}@example.com", "subject": f"Chaos {run_id}"}
                attempts = 3
            elif jtype == "crash":
                payload, attempts = {"type": "crash"}, 3
            else:  # fail
                payload, attempts = {"type": "fail"}, 2
            jobs.append(
                {
                    **base,
                    "payload": payload,
                    "max_attempts": attempts,
                    "_kind": jtype,
                    "_expect": "dead" if jtype == "fail" else "completed",
                }
            )
    rng.shuffle(jobs)
    return jobs


def wire(job: dict) -> dict:
    return {k: v for k, v in job.items() if not k.startswith("_")}


# --------------------------------------------------------------------------- process control
class Cluster:
    """Owns the coordinator and worker processes and the fault injection."""

    def __init__(self, args, workdir: Path, port: int):
        self.args = args
        self.workdir = workdir
        self.port = port
        self.url = f"http://127.0.0.1:{port}"
        self.data_dir = workdir / "data"
        self.logs = workdir / "logs"
        self.data_dir.mkdir(parents=True, exist_ok=True)
        self.logs.mkdir(parents=True, exist_ok=True)
        self.coord: subprocess.Popen | None = None
        self.workers: dict[int, subprocess.Popen] = {}
        self.generation: collections.Counter = collections.Counter()
        self.stop = threading.Event()
        self.lock = threading.Lock()
        self.worker_kills = 0
        self.worker_freezes = 0
        self.frozen: set[subprocess.Popen] = set()
        self.coord_lock = threading.Lock()
        self.planned_down = False          # True while WE are restarting the coordinator on purpose
        self.coord_unexpected_exits = 0    # coordinator died without us killing it
        self.coord_hangs = 0               # alive but not answering /health for --hang-after seconds
        self.hang_dumps: list[str] = []
        self.worker_respawns = 0
        self.coord_kills = 0
        self.threads: list[threading.Thread] = []

    def _env(self, **extra) -> dict:
        env = dict(os.environ)
        env.update(
            DATA_DIR=str(self.data_dir),
            DB_PATH=str(self.data_dir / "jobs.db"),
            COORDINATOR_URL=self.url,
            POLL_INTERVAL=str(self.args.poll),
            PYTHONUNBUFFERED="1",
        )
        env.update(extra)
        return env

    def start_coordinator(self) -> None:
        log = open(self.logs / "coordinator.log", "ab")
        self.coord = subprocess.Popen(
            [sys.executable, "-m", "uvicorn", "app.coordinator:app", "--host", "127.0.0.1",
             "--port", str(self.port), "--log-level", "warning", "--no-access-log"],
            cwd=ROOT, env=self._env(), stdout=log, stderr=subprocess.STDOUT,
        )
        deadline = time.time() + 30
        while time.time() < deadline:
            try:
                if httpx.get(f"{self.url}/health", timeout=1.0).status_code == 200:
                    return
            except httpx.HTTPError:
                pass
            time.sleep(0.1)
        raise RuntimeError("coordinator did not become healthy; see " + str(self.logs / "coordinator.log"))

    def spawn_worker(self, slot: int) -> None:
        self.generation[slot] += 1
        wid = f"w{slot}g{self.generation[slot]}"
        log = open(self.logs / f"worker-{slot}.log", "ab")
        self.workers[slot] = subprocess.Popen(
            [sys.executable, "-m", "app.worker"],
            cwd=ROOT, env=self._env(WORKER_ID=wid), stdout=log, stderr=subprocess.STDOUT,
        )

    def start(self) -> None:
        self.start_coordinator()
        for slot in range(self.args.workers):
            self.spawn_worker(slot)
        self.threads = [
            threading.Thread(target=self._watch_workers, daemon=True),
            threading.Thread(target=self._kill_workers, daemon=True),
            threading.Thread(target=self._kill_coordinator, daemon=True),
            threading.Thread(target=self._watch_coordinator, daemon=True),
        ]
        for t in self.threads:
            t.start()

    # respawn any worker that exited (chaos kill OR a `crash` job calling os._exit)
    def _watch_workers(self) -> None:
        while not self.stop.is_set():
            for slot, proc in list(self.workers.items()):
                if proc.poll() is not None and not self.stop.is_set():
                    time.sleep(random.uniform(0.2, 0.8))
                    with self.lock:
                        self.spawn_worker(slot)
                        self.worker_respawns += 1
            time.sleep(0.1)

    def _kill_workers(self) -> None:
        rng = random.Random(self.args.seed + 1)
        while not self.stop.wait(rng.uniform(self.args.kill_min, self.args.kill_max)):
            with self.lock:
                live = [p for p in self.workers.values() if p.poll() is None and p not in self.frozen]
                if not live:
                    continue
                victim = rng.choice(live)
                if rng.random() < self.args.freeze_prob:
                    # Zombie worker: pause it past its lease, then resume. It wakes up still
                    # believing it owns the job and tries to report with a stale lease_version.
                    os.kill(victim.pid, signal.SIGSTOP)
                    self.frozen.add(victim)
                    self.worker_freezes += 1
                    timer = threading.Timer(self.args.lease + rng.uniform(1.0, 3.0), self._resume, args=(victim,))
                    timer.daemon = True
                    timer.start()
                else:
                    victim.kill()  # SIGKILL: no cleanup, no graceful shutdown
                    self.worker_kills += 1

    def _resume(self, proc: subprocess.Popen) -> None:
        self.frozen.discard(proc)
        try:
            os.kill(proc.pid, signal.SIGCONT)
        except (ProcessLookupError, PermissionError):
            pass

    def _kill_coordinator(self) -> None:
        rng = random.Random(self.args.seed + 2)
        if self.stop.wait(self.args.coord_first):
            return
        for _ in range(self.args.coord_kills):
            with self.coord_lock:
                self.planned_down = True
                if self.coord and self.coord.poll() is None:
                    self.coord.kill()
                    self.coord_kills += 1
                    self.coord.wait()
            if self.stop.wait(rng.uniform(1.0, 3.0)):
                return
            with self.coord_lock:
                try:
                    self.start_coordinator()
                finally:
                    self.planned_down = False
            if self.stop.wait(self.args.coord_every):
                return

    def _watch_coordinator(self) -> None:
        """Restart a coordinator that dies on its own; dump stacks and restart one that hangs."""
        unhealthy_since = None
        while not self.stop.wait(2.0):
            try:
                if self.planned_down or self.coord is None:
                    unhealthy_since = None
                    continue
                if self.coord.poll() is not None:
                    with self.coord_lock:
                        if not self.planned_down and self.coord.poll() is not None:
                            self.coord_unexpected_exits += 1
                            print("[chaos] coordinator exited unexpectedly; restarting it", flush=True)
                            self.start_coordinator()
                    unhealthy_since = None
                    continue
                try:
                    healthy = httpx.get(f"{self.url}/health", timeout=3.0).status_code == 200
                except httpx.HTTPError:
                    healthy = False
                if healthy:
                    unhealthy_since = None
                    continue
                unhealthy_since = unhealthy_since or time.time()
                if time.time() - unhealthy_since >= self.args.hang_after:
                    self._handle_hang()
                    unhealthy_since = None
            except Exception as exc:  # the watchdog itself must never die
                print(f"[chaos] watchdog error: {exc!r}", flush=True)

    def _handle_hang(self) -> None:
        with self.coord_lock:
            if self.planned_down or self.coord is None or self.coord.poll() is not None:
                return
            log_path = self.logs / "coordinator.log"
            offset = log_path.stat().st_size if log_path.exists() else 0
            try:
                os.kill(self.coord.pid, signal.SIGUSR1)  # coordinator writes every thread's stack to its log
            except ProcessLookupError:
                return
            time.sleep(2.0)
            dump = ""
            if log_path.exists():
                with open(log_path, "rb") as f:
                    f.seek(offset)
                    dump = f.read().decode(errors="replace")
            self.coord_hangs += 1
            path = self.logs / f"hang_dump_{self.coord_hangs}.txt"
            path.write_text(dump or "(no stack dump was written; the process may have been stopped by a signal)")
            self.hang_dumps.append(str(path))
            print(f"[chaos] coordinator hung for {self.args.hang_after:.0f}s+; stack dump saved to {path}; restarting it", flush=True)
            self.coord.kill()
            self.coord.wait()
            self.start_coordinator()

    def shutdown(self) -> None:
        self.stop.set()
        for proc in list(self.frozen):
            self._resume(proc)
        for t in self.threads:
            t.join(timeout=5)
        for proc in list(self.workers.values()) + ([self.coord] if self.coord else []):
            if proc and proc.poll() is None:
                proc.terminate()
        for proc in list(self.workers.values()) + ([self.coord] if self.coord else []):
            try:
                proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                proc.kill()


# --------------------------------------------------------------------------- submission
class Submitter:
    def __init__(self, url: str):
        self.client = httpx.Client(base_url=url, timeout=10.0, limits=httpx.Limits(max_connections=64))
        self.lock = threading.Lock()
        self.acked: dict[str, str] = {}           # key -> job id
        self.created = 0                          # first-time 201s
        self.attempt_failures = 0                 # connection errors / 5xx that were retried
        self.recovered_after_failure = 0          # retry got 200: the lost ack of a committed insert
        self.resubmit_ok = 0                      # intentional duplicate submit returned 200 + same id
        self.resubmit_bad = 0                     # ... returned a different id / wrong status
        self.conflict_ok = 0                      # changed payload under same key correctly got 409
        self.conflict_bad = 0
        self.gave_up: list[str] = []

    def _post(self, body: dict, give_up_after: float = 180.0) -> tuple[httpx.Response | None, bool]:
        had_failure = False
        deadline = time.time() + give_up_after
        delay = 0.1
        while time.time() < deadline:
            try:
                resp = self.client.post("/jobs", json=body)
                if resp.status_code < 500:
                    return resp, had_failure
                raise httpx.HTTPError(f"server error {resp.status_code}")
            except httpx.HTTPError:
                had_failure = True
                with self.lock:
                    self.attempt_failures += 1
                time.sleep(delay)
                delay = min(delay * 1.5, 1.0)
        return None, had_failure

    def submit(self, job: dict, rng_val: float, dup_rate: float, conflict_rate: float) -> None:
        key = job["idempotency_key"]
        resp, had_failure = self._post(wire(job))
        if resp is None or resp.status_code not in (200, 201):
            with self.lock:
                self.gave_up.append(key)
            return
        job_id = resp.json()["id"]
        with self.lock:
            self.acked[key] = job_id
            if resp.status_code == 201:
                self.created += 1
            elif had_failure:
                self.recovered_after_failure += 1
        # Deliberate duplicate submissions to exercise idempotency
        if rng_val < dup_rate:
            r2, _ = self._post(wire(job))
            ok = r2 is not None and r2.status_code == 200 and r2.json()["id"] == job_id
            with self.lock:
                self.resubmit_ok += ok
                self.resubmit_bad += (not ok)
        elif rng_val < dup_rate + conflict_rate:
            changed = wire(job)
            changed["payload"] = {**job["payload"], "_changed": True}
            r3, _ = self._post(changed)
            ok = r3 is not None and r3.status_code == 409
            with self.lock:
                self.conflict_ok += ok
                self.conflict_bad += (not ok)


# --------------------------------------------------------------------------- audit
def fetch_all_jobs(url: str) -> list[dict]:
    rows, offset = [], 0
    with httpx.Client(base_url=url, timeout=30.0) as c:
        while True:
            for attempt in range(20):
                try:
                    r = c.get("/jobs", params={"limit": 5000, "offset": offset})
                    r.raise_for_status()
                    break
                except httpx.HTTPError:
                    time.sleep(0.5)
            else:
                raise RuntimeError("could not read job list from coordinator")
            page = r.json()
            rows.extend(page)
            if len(page) < 5000:
                return rows
            offset += 5000


def pct(values: list[float], p: float) -> float:
    if not values:
        return 0.0
    s = sorted(values)
    return s[min(int(len(s) * p), len(s) - 1)]


def scan_logs(logs: Path) -> dict:
    out = {"stale_reports_rejected": 0, "worker_self_crashes": 0, "report_gave_up": 0, "lease_reclaims": 0}
    for f in logs.glob("worker-*.log"):
        text = f.read_text(errors="replace")
        out["stale_reports_rejected"] += text.count("Lease lost for job")
        out["worker_self_crashes"] += text.count("Simulating hard process crash")
        out["report_gave_up"] += text.count("letting lease expire")
    coord = logs / "coordinator.log"
    if coord.exists():
        for m in re.finditer(r"Reclaimed (\d+) expired lease", coord.read_text(errors="replace")):
            out["lease_reclaims"] += int(m.group(1))
    return out


def audit(jobs: list[dict], submitter: Submitter, specs: list[dict], data_dir: Path) -> dict:
    by_key = {j["idempotency_key"]: j for j in jobs}
    spec_by_key = {s["idempotency_key"]: s for s in specs}
    a: dict = {}

    # ---- LOST
    a["lost_acked_missing_from_db"] = sorted(k for k in submitter.acked if k not in by_key)
    a["lost_never_acked"] = sorted(submitter.gave_up)
    a["lost_not_terminal"] = sorted(
        k for k, j in by_key.items() if j["status"] not in ("completed", "dead")
    )
    a["unexpected_rows_in_db"] = sorted(k for k in by_key if k not in spec_by_key)

    # ---- DUPLICATE (jobs)
    a["db_rows"] = len(jobs)
    a["unique_keys_submitted"] = len(spec_by_key)
    a["duplicate_job_rows"] = len(jobs) - len({j["idempotency_key"] for j in jobs})
    a["resubmit_id_mismatch"] = submitter.resubmit_bad
    a["conflict_not_rejected"] = submitter.conflict_bad

    # ---- DEAD / state check
    status_counts = collections.Counter(j["status"] for j in jobs)
    a["status_counts"] = dict(status_counts)
    wrong, unexpected_dead = [], []
    dead_by_kind = collections.Counter()
    for k, j in by_key.items():
        s = spec_by_key.get(k)
        if not s:
            continue
        if j["status"] == "dead":
            dead_by_kind[s["_kind"]] += 1
        if j["status"] in ("completed", "dead") and j["status"] != s["_expect"]:
            wrong.append(k)
            if j["status"] == "dead":
                unexpected_dead.append({"key": k, "last_error": j["last_error"], "attempts": j["attempt_count"],
                                        "lease_expiries": j["lease_expiries"]})
    a["dead_by_kind"] = dict(dead_by_kind)
    a["expected_dead"] = sum(1 for s in specs if s["_expect"] == "dead")
    a["unexpected_dead"] = unexpected_dead
    a["wrong_final_state"] = sorted(wrong)

    # ---- RE-EXECUTION and side effects
    records_dir, outbox_dir = data_dir / "records", data_dir / "outbox"
    rec_versions: dict[str, set[int]] = collections.defaultdict(set)
    tmp_orphans = 0
    for d in (records_dir, outbox_dir):
        if d.is_dir():
            tmp_orphans += sum(1 for n in os.listdir(d) if n.endswith(".tmp"))
    if records_dir.is_dir():
        for name in os.listdir(records_dir):
            if name.endswith(".json"):
                job_id, _, ver = name[:-5].rpartition("_")
                rec_versions[job_id].add(int(ver))
    a["tmp_orphans_from_killed_writers"] = tmp_orphans

    missing_winner, reexecuted, extra_execs, stale_execs = [], 0, 0, 0
    for k, j in by_key.items():
        s = spec_by_key.get(k)
        if not s:
            continue
        versions = rec_versions.get(j["id"], set())
        if j["status"] == "completed" and s["_kind"] in WRITES_RECORD:
            if j["lease_version"] not in versions:
                missing_winner.append(k)
        if len(versions) > 1:
            reexecuted += 1
            extra_execs += len(versions) - 1
        stale_execs += len([v for v in versions if j["status"] == "completed" and v != j["lease_version"]])
    a["completed_without_effect_record"] = sorted(missing_winner)
    a["jobs_reexecuted"] = reexecuted
    a["extra_executions"] = extra_execs
    a["stale_executions_fenced"] = stale_execs

    # ---- Outbox exactly-once-visible
    email_keys = {k for k, s in spec_by_key.items() if s["_kind"] == "outbox_email" and k in by_key
                  and by_key[k]["status"] == "completed"}
    outbox_files = {n[:-5] for n in os.listdir(outbox_dir) if n.endswith(".json")} if outbox_dir.is_dir() else set()
    bad_files = []
    for k in email_keys:
        p = outbox_dir / f"{k}.json"
        try:
            data = json.loads(p.read_text())
            if data.get("idempotency_key") != k or data.get("to") != spec_by_key[k]["payload"]["to"]:
                bad_files.append(k)
        except (OSError, ValueError):
            bad_files.append(k)
    a["outbox_expected"] = len(email_keys)
    a["outbox_present"] = len(outbox_files & email_keys)
    a["outbox_missing_or_corrupt"] = sorted(bad_files)
    a["outbox_stray_files"] = sorted(outbox_files - email_keys)

    # ---- Latency (submit -> completed, includes retries/backoff/recovery)
    lat = [j["completed_at"] - j["created_at"] for j in jobs if j["status"] == "completed" and j["completed_at"]]
    a["latency"] = {
        "p50": pct(lat, 0.50), "p95": pct(lat, 0.95), "p99": pct(lat, 0.99), "max": max(lat) if lat else 0.0,
        "mean": statistics.mean(lat) if lat else 0.0,
    }
    a["max_lease_version"] = max((j["lease_version"] for j in jobs), default=0)
    a["jobs_with_lease_expiry"] = sum(1 for j in jobs if j["lease_expiries"] > 0)
    return a


def verdict(a: dict) -> list[tuple[str, bool, str]]:
    """(invariant, passed, detail)"""
    return [
        ("No lost jobs (acked, then missing from DB)", not a["lost_acked_missing_from_db"], f"{len(a['lost_acked_missing_from_db'])} lost"),
        ("No lost jobs (never acknowledged after retries)", not a["lost_never_acked"], f"{len(a['lost_never_acked'])} gave up"),
        ("Every job reached a terminal state", not a["lost_not_terminal"], f"{len(a['lost_not_terminal'])} still pending/running"),
        ("One job row per idempotency key", a["duplicate_job_rows"] == 0 and not a["unexpected_rows_in_db"] and a["db_rows"] == a["unique_keys_submitted"],
         f"{a['db_rows']} rows for {a['unique_keys_submitted']} keys"),
        ("Re-submits return the original job id", a["resubmit_id_mismatch"] == 0, f"{a['resubmit_id_mismatch']} mismatches"),
        ("Changed payload under a used key is rejected (409)", a["conflict_not_rejected"] == 0, f"{a['conflict_not_rejected']} accepted"),
        ("Only deliberately failing jobs went dead", not a["unexpected_dead"] and not a["wrong_final_state"],
         f"{len(a['unexpected_dead'])} unexpected dead, {len(a['wrong_final_state'])} wrong state"),
        ("Every completed job has its winning execution recorded", not a["completed_without_effect_record"],
         f"{len(a['completed_without_effect_record'])} missing"),
        ("Outbox: exactly one valid file per completed email job", not a["outbox_missing_or_corrupt"] and not a["outbox_stray_files"]
         and a["outbox_present"] == a["outbox_expected"],
         f"{a['outbox_present']}/{a['outbox_expected']} present, {len(a['outbox_missing_or_corrupt'])} bad, {len(a['outbox_stray_files'])} stray"),
    ]


# --------------------------------------------------------------------------- report
def render_report(meta: dict, a: dict, chaos: dict, checks: list) -> str:
    sc = a["status_counts"]
    total = a["db_rows"]
    lines = [
        f"# Chaos run report: {meta['run_id']}",
        "",
        f"- Date: {meta['date']}",
        f"- Jobs submitted: **{meta['jobs']:,}** | workers: {meta['workers']} | lease: {meta['lease']}s | seed: {meta['seed']}",
        f"- Wall time: **{meta['elapsed']:.1f}s** | throughput: **{total / meta['elapsed']:.1f} jobs/s** (end to end, under fault injection)",
        f"- Environment: Python {platform.python_version()}, SQLite {sqlite3.sqlite_version}, {os.cpu_count()} CPU cores",
        f"- Result: **{'PASS' if all(c[1] for c in checks) else 'FAIL'}**",
        *([f"- **Warning:** the coordinator hung {chaos['coord_hangs']} time(s) and exited on its own {chaos['coord_unexpected_exits']} time(s). "
           "The job invariants below still held because the watchdog restarted it, but this is a bug to fix. "
           f"Stack dumps: {', '.join(chaos['hang_dumps']) or 'none'}"] if chaos['coord_hangs'] or chaos['coord_unexpected_exits'] else []),
        "",
        "## Lost / duplicate / dead",
        "",
        "| | Count |",
        "|---|---:|",
        f"| Lost jobs (acked but missing, or never reached a terminal state) | **{len(a['lost_acked_missing_from_db']) + len(a['lost_not_terminal']) + len(a['lost_never_acked'])}** |",
        f"| Duplicate jobs (extra rows / re-submit returned a different id) | **{a['duplicate_job_rows'] + a['resubmit_id_mismatch']}** |",
        f"| Duplicate or corrupt outbox files | **{len(a['outbox_missing_or_corrupt']) + len(a['outbox_stray_files'])}** |",
        f"| Completed | {sc.get('completed', 0):,} |",
        f"| Dead (deliberate `fail` jobs, expected {a['expected_dead']:,}) | {sc.get('dead', 0):,} |",
        f"| Unexpected dead | **{len(a['unexpected_dead'])}** |",
        "",
        "## Faults injected",
        "",
        "| | Count |",
        "|---|---:|",
        f"| Worker processes SIGKILLed | {chaos['worker_kills']} |",
        f"| Workers frozen (SIGSTOP) past their lease, then resumed as zombies | {chaos['worker_freezes']} |",
        f"| Coordinator SIGKILLed and restarted (planned) | {chaos['coord_kills']} |",
        f"| Coordinator hangs detected (alive but not answering), stack dumped and restarted | {chaos['coord_hangs']} |",
        f"| Coordinator exits nobody caused, restarted by the watchdog | {chaos['coord_unexpected_exits']} |",
        f"| Workers that crashed themselves mid-job (`crash` jobs) | {chaos['logs']['worker_self_crashes']} |",
        f"| Leases that expired and were reclaimed by the reaper | {chaos['logs']['lease_reclaims']} |",
        f"| Stale worker reports rejected by fencing (409) | {chaos['logs']['stale_reports_rejected']} |",
        f"| Client submit attempts that failed and were retried | {chaos['submit_failures']} |",
        f"| Submits whose ack was lost but the insert had committed (retry returned 200, no duplicate) | {chaos['recovered_after_failure']} |",
        f"| Deliberate duplicate submits answered with the original id | {chaos['resubmit_ok']} |",
        f"| Deliberate changed-payload submits rejected (409) | {chaos['conflict_ok']} |",
        "",
        "## At-least-once behaviour (expected, not a failure)",
        "",
        "| | Count |",
        "|---|---:|",
        f"| Jobs whose handler ran more than once | {a['jobs_reexecuted']:,} |",
        f"| Extra executions in total | {a['extra_executions']:,} |",
        f"| Executions from a stale lease (fenced, not accepted as the completion) | {a['stale_executions_fenced']:,} |",
        f"| Jobs that survived at least one lease expiry | {a['jobs_with_lease_expiry']:,} |",
        f"| Highest lease_version reached | {a['max_lease_version']} |",
        f"| Orphan `.tmp` files left by writers killed mid-write (never visible as results) | {a['tmp_orphans_from_killed_writers']} |",
        "",
        "## Time from submission to completion",
        "",
        f"p50 {a['latency']['p50']:.2f}s | p95 {a['latency']['p95']:.2f}s | p99 {a['latency']['p99']:.2f}s | max {a['latency']['max']:.2f}s",
        "",
        "All jobs are submitted up front, so these figures are dominated by time spent waiting in the queue behind the backlog, "
        "plus retries and recovery. They are not per-job processing latency.",
        "",
        "## Invariants",
        "",
        "| Invariant | Result | Detail |",
        "|---|---|---|",
    ]
    for name, ok, detail in checks:
        lines.append(f"| {name} | {'PASS' if ok else 'FAIL'} | {detail} |")
    if a["unexpected_dead"]:
        lines += ["", "## Unexpected dead jobs (first 10)", ""]
        for u in a["unexpected_dead"][:10]:
            lines.append(f"- `{u['key']}`: {u['last_error']} (attempts {u['attempts']}, lease expiries {u['lease_expiries']})")
    lines += [
        "",
        "## What the numbers mean",
        "",
        "The queue is **at-least-once**: when a worker dies after doing the work but before reporting it, the job runs again. "
        "Handlers are idempotent (outbox files are named by idempotency key and written atomically), so repeats leave exactly one "
        "valid result. Fencing tokens (`lease_version`) make sure only the current lease holder can complete a job.",
        "",
    ]
    return "\n".join(lines)


# --------------------------------------------------------------------------- main
def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--jobs", type=int, default=10_000)
    ap.add_argument("--workers", type=int, default=6)
    ap.add_argument("--lease", type=int, default=5, help="lease_seconds for every job")
    ap.add_argument("--poll", type=float, default=0.2, help="worker idle poll interval")
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--timeout", type=float, default=1200, help="max seconds to wait for completion")
    ap.add_argument("--submit-threads", type=int, default=16)
    ap.add_argument("--kill-min", type=float, default=2.0, help="min seconds between worker kills")
    ap.add_argument("--kill-max", type=float, default=6.0)
    ap.add_argument("--freeze-prob", type=float, default=0.25,
                    help="chance that a fault is a SIGSTOP freeze (zombie worker) instead of a SIGKILL")
    ap.add_argument("--hang-after", type=float, default=30.0,
                    help="seconds the coordinator may ignore /health before it counts as hung (stack dump + restart)")
    ap.add_argument("--coord-kills", type=int, default=3, help="times to SIGKILL + restart the coordinator")
    ap.add_argument("--coord-first", type=float, default=10.0, help="seconds before the first coordinator kill")
    ap.add_argument("--coord-every", type=float, default=30.0, help="seconds between coordinator kills")
    ap.add_argument("--dup-rate", type=float, default=0.05, help="fraction of jobs re-submitted with the same payload")
    ap.add_argument("--conflict-rate", type=float, default=0.01, help="fraction re-submitted with a changed payload")
    ap.add_argument("--workdir", default=None, help="run directory (default chaos_runs/<run_id>)")
    ap.add_argument("--report-dir", default=str(ROOT / "reports"))
    ap.add_argument("--url", default=None, help="use an already-running stack instead of spawning one (no fault injection)")
    ap.add_argument("--data-dir", default=None, help="with --url: that stack's data directory (for outbox/records checks)")
    args = ap.parse_args()

    run_id = uuid.uuid4().hex[:8]
    rng = random.Random(args.seed)
    specs = build_workload(args.jobs, run_id, args.lease, rng)
    workdir = Path(args.workdir or ROOT / "chaos_runs" / run_id)
    cluster: Cluster | None = None

    if args.url:
        url, data_dir = args.url.rstrip("/"), Path(args.data_dir or "data")
        print(f"[{run_id}] using existing stack at {url} (no worker/coordinator kills; data dir {data_dir})")
    else:
        with socket.socket() as s:
            s.bind(("127.0.0.1", 0))
            port = s.getsockname()[1]
        cluster = Cluster(args, workdir, port)
        atexit.register(cluster.shutdown)  # never leave stray processes behind, even on Ctrl+C or an error
        url, data_dir = cluster.url, cluster.data_dir
        print(f"[{run_id}] workdir {workdir}")

    start = time.time()
    try:
        if cluster:
            cluster.start()
            print(f"[{run_id}] coordinator up on {url}, {args.workers} workers started")
        submitter = Submitter(url)
        print(f"[{run_id}] submitting {len(specs):,} jobs with {args.submit_threads} threads")

        def submit_all():
            r = random.Random(args.seed + 3)
            with cf.ThreadPoolExecutor(max_workers=args.submit_threads) as pool:
                futs = [pool.submit(submitter.submit, s, r.random(), args.dup_rate, args.conflict_rate) for s in specs]
                for f in futs:
                    f.result()

        sub_thread = threading.Thread(target=submit_all)
        sub_thread.start()

        deadline = start + args.timeout
        last_print = 0.0
        while time.time() < deadline:
            time.sleep(1.0)
            try:
                stats = httpx.get(f"{url}/stats", timeout=3.0).json()
            except (httpx.HTTPError, ValueError) as exc:
                stats, err = None, type(exc).__name__
            now = time.time()
            if now - last_print >= 5:
                last_print = now
                kills = f"kills w={cluster.worker_kills} c={cluster.coord_kills}" if cluster else ""
                if stats:
                    print(f"[{run_id}] t={now - start:6.1f}s  submitted={len(submitter.acked):>6,}  pending={stats['pending']:>5,} "
                          f"running={stats['running']:>3}  completed={stats['completed']:>6,} dead={stats['dead']:>4,}  {kills}")
                else:
                    extra = f"  hangs={cluster.coord_hangs} unexpected_exits={cluster.coord_unexpected_exits}" if cluster else ""
                    print(f"[{run_id}] t={now - start:6.1f}s  coordinator not answering /stats ({err}); normal only during a planned restart  {kills}{extra}")
            if stats and not sub_thread.is_alive() and stats["pending"] == 0 and stats["running"] == 0 \
                    and stats["completed"] + stats["dead"] >= len(submitter.acked):
                break
        else:
            print(f"[{run_id}] TIMEOUT after {args.timeout:.0f}s; auditing what is there")
        sub_thread.join()
        elapsed = time.time() - start
    finally:
        if cluster:
            cluster.stop.set()  # stop injecting faults before the audit
            for t in cluster.threads:
                t.join(timeout=10)
    # make sure the coordinator is up for the audit
    if cluster and (cluster.coord is None or cluster.coord.poll() is not None):
        cluster.start_coordinator()

    print(f"[{run_id}] auditing...")
    try:
        jobs = fetch_all_jobs(url)
        a = audit(jobs, submitter, specs, data_dir)
        logs = scan_logs(cluster.logs) if cluster else collections.defaultdict(int)
    finally:
        if cluster:
            cluster.shutdown()

    chaos = {
        "worker_kills": cluster.worker_kills if cluster else 0,
        "worker_freezes": cluster.worker_freezes if cluster else 0,
        "coord_hangs": cluster.coord_hangs if cluster else 0,
        "coord_unexpected_exits": cluster.coord_unexpected_exits if cluster else 0,
        "hang_dumps": cluster.hang_dumps if cluster else [],
        "coord_kills": cluster.coord_kills if cluster else 0,
        "logs": logs if cluster else {"worker_self_crashes": 0, "lease_reclaims": 0, "stale_reports_rejected": 0, "report_gave_up": 0},
        "submit_failures": submitter.attempt_failures,
        "recovered_after_failure": submitter.recovered_after_failure,
        "resubmit_ok": submitter.resubmit_ok,
        "conflict_ok": submitter.conflict_ok,
    }
    checks = verdict(a)
    meta = {"run_id": run_id, "date": datetime.datetime.now().strftime("%Y-%m-%d %H:%M"), "jobs": len(specs),
            "workers": args.workers, "lease": args.lease, "seed": args.seed, "elapsed": elapsed}
    report = render_report(meta, a, chaos, checks)

    out = Path(args.report_dir)
    out.mkdir(parents=True, exist_ok=True)
    (out / f"chaos_{run_id}.md").write_text(report)
    (out / f"chaos_{run_id}.json").write_text(json.dumps({"meta": meta, "chaos": chaos, "audit": a,
                                                          "checks": [{"name": n, "passed": ok, "detail": d} for n, ok, d in checks]},
                                                         indent=2, default=str))
    print("\n" + report)
    print(f"Report written to {out / f'chaos_{run_id}.md'}")
    return 0 if all(ok for _, ok, _ in checks) else 1


if __name__ == "__main__":
    sys.exit(main())
