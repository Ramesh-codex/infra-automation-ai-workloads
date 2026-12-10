"""
Scheduler: generates AI-pipeline tasks and pushes them onto a Redis queue.

Exposes Prometheus metrics on :9000 (queue depth, tasks scheduled, retries).
Workers (worker.py) pull from the queue and report their own metrics.
"""
import json
import os
import random
import time
import uuid

import redis
from prometheus_client import Counter, Gauge, start_http_server

from tasks import random_task_type

REDIS_HOST = os.getenv("REDIS_HOST", "redis")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))
METRICS_PORT = int(os.getenv("METRICS_PORT", "9000"))
# Pause between scheduling cycles. Without it the loop floods Redis with
# thousands of tasks per second and the backlog never drains.
TICK_SECONDS = float(os.getenv("TICK_SECONDS", "1.0"))
# Retry n waits RETRY_BASE_DELAY * 2^(n-1) seconds. 0 = retry on the next tick.
RETRY_BASE_DELAY = float(os.getenv("RETRY_BASE_DELAY", "5"))
QUEUE_KEY = "ai_tasks"
RETRY_KEY = "ai_tasks_retry"

TASKS_SCHEDULED = Counter(
    "scheduler_tasks_scheduled_total", "Tasks pushed to the queue", ["task_type"]
)
QUEUE_DEPTH = Gauge("scheduler_queue_depth", "Current number of pending tasks")
RETRIES_SCHEDULED = Counter(
    "scheduler_retries_total", "Tasks re-queued after failure", ["task_type"]
)
TASKS_EXHAUSTED = Counter(
    "scheduler_tasks_exhausted_total", "Tasks dropped after max attempts", ["task_type"]
)


def schedule_batch(r: redis.Redis) -> int:
    """Push new tasks. Bursty arrivals are what create the I/O pressure."""
    batch = random.choices([1, 1, 1, 2, 3, 6], k=1)[0]
    for _ in range(batch):
        task_type = random_task_type()
        task = {
            "id": str(uuid.uuid4()),
            "type": task_type,
            "attempt": 1,
            "max_attempts": 3,
            "created_at": time.time(),
        }
        r.rpush(QUEUE_KEY, json.dumps(task))
        TASKS_SCHEDULED.labels(task_type=task_type).inc()
    return batch


def drain_retries(r: redis.Redis, now: float) -> None:
    """Re-queue failed tasks whose backoff has elapsed."""
    for _ in range(r.llen(RETRY_KEY)):
        failed = r.lpop(RETRY_KEY)
        if failed is None:
            break
        task = json.loads(failed)
        if task["attempt"] >= task["max_attempts"]:
            TASKS_EXHAUSTED.labels(task_type=task["type"]).inc()
            continue
        if "retry_at" not in task:
            # First time seeing this failure: schedule it for later
            task["retry_at"] = now + RETRY_BASE_DELAY * 2 ** (task["attempt"] - 1)
        if now >= task["retry_at"]:
            task["attempt"] += 1
            del task["retry_at"]
            r.rpush(QUEUE_KEY, json.dumps(task))
            RETRIES_SCHEDULED.labels(task_type=task["type"]).inc()
        else:
            # Not due yet - put it back and check again next cycle
            r.rpush(RETRY_KEY, json.dumps(task))


def run_cycle(r: redis.Redis) -> None:
    schedule_batch(r)
    drain_retries(r, time.time())
    QUEUE_DEPTH.set(r.llen(QUEUE_KEY))


def main() -> None:
    start_http_server(METRICS_PORT)
    r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)

    print(f"[scheduler] started, one cycle every {TICK_SECONDS}s", flush=True)
    while True:
        run_cycle(r)
        time.sleep(TICK_SECONDS)


if __name__ == "__main__":
    main()
