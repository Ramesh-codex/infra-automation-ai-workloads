"""
Scheduler: generates AI-pipeline tasks and pushes them onto a Redis queue.

Exposes Prometheus metrics on :9000 (queue depth, tasks scheduled).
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
QUEUE_KEY = "ai_tasks"

TASKS_SCHEDULED = Counter(
    "scheduler_tasks_scheduled_total", "Tasks pushed to the queue", ["task_type"]
)
QUEUE_DEPTH = Gauge("scheduler_queue_depth", "Current number of pending tasks")
RETRIES_SCHEDULED = Counter(
    "scheduler_retries_total", "Tasks re-queued after failure", ["task_type"]
)


def main() -> None:
    start_http_server(9000)
    r = redis.Redis(host=REDIS_HOST, port=6379, decode_responses=True)

    print("[scheduler] started, pushing tasks to Redis...", flush=True)
    while True:
        # Burst-y arrival pattern: sometimes a batch lands at once,
        # which is what creates the I/O pressure workers report.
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

        # Drain the retry queue with exponential backoff
        now = time.time()
        for _ in range(r.llen("ai_tasks_retry")):
            failed = r.lpop("ai_tasks_retry")
            if failed is None:
                break
            task = json.loads(failed)
            retry_at = task.get("retry_at")
            if retry_at is None:
                # First time seeing this failure: schedule it for later
                delay = 5 * (2 ** (task["attempt"] - 1))   # 5s, 10s, 20s
                task["retry_at"] = now + delay
                r.rpush("ai_tasks_retry", json.dumps(task))
            elif now >= retry_at:
                if task["attempt"] < task["max_attempts"]:
                    task["attempt"] += 1
                    task.pop("retry_at", None)
                    r.rpush(QUEUE_KEY, json.dumps(task))
                    RETRIES_SCHEDULED.labels(task_type=task["type"]).inc()
            else:
                # Not due yet - put it back and check again next cycle
                r.rpush("ai_tasks_retry", json.dumps(task))


if __name__ == "__main__":
    main()
