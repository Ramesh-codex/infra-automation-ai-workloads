"""
Worker node: pulls tasks from Redis, executes them concurrently, and
exposes Prometheus metrics on :9100.

Simulates a distributed compute node. Run several replicas (worker-1,
worker-2, worker-3 in docker-compose) to get a multi-node view in Grafana.
"""
import json
import os
import threading
import time

import redis
from prometheus_client import Counter, Gauge, Histogram, start_http_server

from tasks import TaskFailure, run_task

REDIS_HOST = os.getenv("REDIS_HOST", "redis")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))
METRICS_PORT = int(os.getenv("METRICS_PORT", "9100"))
NODE_NAME = os.getenv("NODE_NAME", "worker")
CONCURRENCY = int(os.getenv("CONCURRENCY", "4"))
# Max I/O-bound tasks at once. Set equal to CONCURRENCY to turn the cap off.
IO_CONCURRENCY = int(os.getenv("IO_CONCURRENCY", str(max(1, CONCURRENCY // 2))))
QUEUE_KEY = "ai_tasks"

TASKS_COMPLETED = Counter(
    "worker_tasks_completed_total", "Tasks finished successfully",
    ["node", "task_type"],
)
TASKS_FAILED = Counter(
    "worker_tasks_failed_total", "Tasks that raised an error",
    ["node", "task_type"],
)
TASK_DURATION = Histogram(
    "worker_task_duration_seconds", "Task execution time",
    ["node", "task_type"],
    buckets=[0.25, 0.5, 1, 2, 4, 8, 16],
)
ACTIVE_TASKS = Gauge(
    "worker_active_tasks", "Tasks currently executing", ["node"]
)
IO_PRESSURE = Gauge(
    "worker_io_pressure", "Share of slots busy with I/O-bound tasks", ["node"]
)

_io_active = 0
_lock = threading.Lock()
_io_semaphore = threading.Semaphore(IO_CONCURRENCY)


def _io_pressure() -> float:
    with _lock:
        return min(1.0, _io_active / CONCURRENCY)


def handle(task: dict, r: redis.Redis) -> None:
    global _io_active
    task_type = task["type"]
    io_bound = task_type in ("data_load", "checkpoint")

    ACTIVE_TASKS.labels(node=NODE_NAME).inc()
    start = time.time()
    try:
        if io_bound:
            with _io_semaphore:
                with _lock:
                    _io_active += 1
                IO_PRESSURE.labels(node=NODE_NAME).set(_io_pressure())
                try:
                    run_task(task_type, io_pressure=_io_pressure())
                finally:
                    with _lock:
                        _io_active -= 1
                    IO_PRESSURE.labels(node=NODE_NAME).set(_io_pressure())
        else:
            run_task(task_type, io_pressure=_io_pressure())
        TASKS_COMPLETED.labels(node=NODE_NAME, task_type=task_type).inc()
    except TaskFailure:
        TASKS_FAILED.labels(node=NODE_NAME, task_type=task_type).inc()
        r.rpush("ai_tasks_retry", json.dumps(task))  # scheduler decides on retry
    finally:
        TASK_DURATION.labels(node=NODE_NAME, task_type=task_type).observe(
            time.time() - start
        )
        ACTIVE_TASKS.labels(node=NODE_NAME).dec()

def worker_loop() -> None:
    r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)
    while True:
        item = r.blpop(QUEUE_KEY, timeout=5)
        if item is None:
            continue
        _, payload = item
        handle(json.loads(payload), r)


def main() -> None:
    start_http_server(METRICS_PORT)
    print(f"[{NODE_NAME}] started with {CONCURRENCY} slots", flush=True)
    threads = [
        threading.Thread(target=worker_loop, daemon=True) for _ in range(CONCURRENCY)
    ]
    for t in threads:
        t.start()
    while True:
        time.sleep(60)


if __name__ == "__main__":
    main()
