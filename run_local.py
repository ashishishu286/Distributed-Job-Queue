"""Windows: py run_local.py [worker_count]. Press Ctrl+C to stop."""
import argparse
import os
from pathlib import Path
import socket
import subprocess
import sys
import time
from urllib.request import urlopen


def setup():
    env = Path(".venv")
    python = env / ("Scripts/python.exe" if os.name == "nt" else "bin/python")
    if not python.exists():
        subprocess.check_call([sys.executable, "-m", "venv", str(env)])
    subprocess.check_call([str(python), "-m", "pip", "install", "-r", "requirements.txt"])
    return str(python)


def run(python, count, port):
    url = f"http://127.0.0.1:{port}"
    os.environ["COORDINATOR_URL"] = url
    os.environ.setdefault("POLL_INTERVAL", "0.5")
    data = Path(os.environ.get("DATA_DIR") or "data").resolve()
    os.environ["DATA_DIR"] = str(data)
    for folder in ("outbox", "records"):
        (data / folder).mkdir(parents=True, exist_ok=True)

    with socket.socket() as probe:
        probe.bind(("127.0.0.1", port))

    workers = {}
    api = subprocess.Popen([python, "-m", "uvicorn", "app.coordinator:app",
                            "--host", "127.0.0.1", "--port", str(port)])
    try:
        for _ in range(80):
            if api.poll() is not None:
                sys.exit("Coordinator exited. Check the error above.")
            try:
                with urlopen(url + "/health", timeout=1):
                    break
            except OSError:
                time.sleep(0.25)
        else:
            sys.exit("Coordinator health check timed out.")

        def start(name):
            return subprocess.Popen([python, "-m", "app.worker"],
                                    env=dict(os.environ, WORKER_ID=name))

        for i in range(1, count + 1):
            name = f"worker-{i}"
            workers[name] = start(name)
        print(f"Open {url}/docs | {count} workers | Ctrl+C to stop", flush=True)
        while api.poll() is None and workers:
            time.sleep(0.25)
            for name, proc in list(workers.items()):
                code = proc.poll()
                if code == 0:
                    del workers[name]
                elif code is not None:
                    print(f"{name} exited ({code}). Restarting in 1 second.", flush=True)
                    time.sleep(1)
                    if api.poll() is None:
                        workers[name] = start(name)
        if api.poll() not in (None, 0):
            sys.exit("Coordinator stopped unexpectedly.")
    finally:
        # Ctrl+C reaches all processes sharing this console.
        children = [*workers.values(), api]
        deadline = time.monotonic() + 5
        for child in children:
            try:
                child.wait(timeout=max(0, deadline - time.monotonic()))
            except subprocess.TimeoutExpired:
                child.kill()
                child.wait()


if __name__ == "__main__":
    os.chdir(Path(__file__).resolve().parent)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("workers", type=int, nargs="?", default=3)
    parser.add_argument("--port", type=int, default=os.getenv("PORT", "8000"))
    args = parser.parse_args()
    if args.workers < 1 or not 1 <= args.port <= 65535:
        parser.error("Use at least one worker and a port from 1 to 65535.")
    try:
        run(setup(), args.workers, args.port)
    except KeyboardInterrupt:
        print("Stopped.")
    except (OSError, subprocess.CalledProcessError) as error:
        sys.exit(str(error))
