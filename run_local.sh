#!/usr/bin/env bash
# Run the coordinator and N workers locally, without Docker.
# Usage: ./run_local.sh [num_workers]      (default 3, Ctrl+C stops everything)
set -u
cd "$(dirname "$0")"

N="${1:-3}"
PORT="${PORT:-8000}"
PYTHON="${PYTHON:-python}"
export DATA_DIR="${DATA_DIR:-$PWD/data}"
export COORDINATOR_URL="http://127.0.0.1:$PORT"
export POLL_INTERVAL="${POLL_INTERVAL:-0.5}"
mkdir -p "$DATA_DIR/outbox" "$DATA_DIR/records"

pids=()
cleanup() {
    echo; echo "Stopping..."
    kill "${pids[@]}" 2>/dev/null
    wait 2>/dev/null
}
trap cleanup INT TERM EXIT

$PYTHON -m uvicorn app.coordinator:app --host 127.0.0.1 --port "$PORT" &
pids+=($!)

for _ in $(seq 1 40); do
    curl -sf "$COORDINATOR_URL/health" >/dev/null 2>&1 && break
    sleep 0.25
done
curl -sf "$COORDINATOR_URL/health" >/dev/null || { echo "Coordinator failed to start"; exit 1; }

# Each worker restarts after a crash (like Docker's restart policy) and
# exits for good after a clean shutdown (exit code 0).
for i in $(seq 1 "$N"); do
    (
        export WORKER_ID="worker-$i"
        while true; do
            $PYTHON -m app.worker
            [ $? -eq 0 ] && break
            echo "[worker-$i] crashed, restarting in 1s"; sleep 1
        done
    ) &
    pids+=($!)
done

echo "Coordinator on $COORDINATOR_URL with $N workers. Ctrl+C to stop."
wait
