"""Measure the two reliability fixes: I/O cap and retry backoff.

Runs the real scheduler and workers as processes against a real Redis, one
isolated redis-server per run, and reads their Prometheus counters.

    python bench/measure.py --minutes 15 --repeats 3 --out bench/results.json

Needs redis-server on PATH (Linux, macOS or WSL).
"""
import argparse
import json
import os
import re
import statistics
import subprocess
import sys
import time
import urllib.request
from pathlib import Path

ORCH = Path(__file__).resolve().parent.parent / "orchestrator"
NODES = {"worker-1": 4, "worker-2": 4, "worker-3": 2}  # same as docker-compose.yml
CONFIGS = {
    "baseline": {"cap": False, "backoff": "0"},
    "io_cap": {"cap": True, "backoff": "0"},
    "io_cap+backoff": {"cap": True, "backoff": "5"},
}


def scrape(port, name):
    text = urllib.request.urlopen(f"http://localhost:{port}/metrics", timeout=10).read().decode()
    return sum(float(v) for v in re.findall(rf"^{name}(?:{{.*}})? (\S+)$", text, re.M))


class Run:
    def __init__(self, config, repeat, base_port, tick):
        self.config, self.repeat, self.base = config, repeat, base_port
        c = CONFIGS[config]
        quiet = {"stdout": subprocess.DEVNULL, "stderr": subprocess.DEVNULL}
        self.procs = [subprocess.Popen(
            ["redis-server", "--port", str(base_port), "--save", "", "--bind", "127.0.0.1"], **quiet)]
        time.sleep(0.5)
        env = {**os.environ, "REDIS_HOST": "127.0.0.1", "REDIS_PORT": str(base_port)}
        self.procs.append(subprocess.Popen([sys.executable, "scheduler.py"], cwd=ORCH, env={
            **env, "METRICS_PORT": str(base_port + 1), "TICK_SECONDS": str(tick),
            "RETRY_BASE_DELAY": c["backoff"]}, **quiet))
        for i, (node, slots) in enumerate(NODES.items()):
            self.procs.append(subprocess.Popen([sys.executable, "worker.py"], cwd=ORCH, env={
                **env, "METRICS_PORT": str(base_port + 2 + i), "NODE_NAME": node,
                "CONCURRENCY": str(slots),
                "IO_CONCURRENCY": str(slots // 2 if c["cap"] else slots)}, **quiet))

    def snapshot(self):
        workers = range(self.base + 2, self.base + 2 + len(NODES))
        return {
            "ok": sum(scrape(p, "worker_tasks_completed_total") for p in workers),
            "failed": sum(scrape(p, "worker_tasks_failed_total") for p in workers),
            "scheduled": scrape(self.base + 1, "scheduler_tasks_scheduled_total"),
            "dropped": scrape(self.base + 1, "scheduler_tasks_exhausted_total"),
            "queue": scrape(self.base + 1, "scheduler_queue_depth"),
        }

    def stop(self):
        for p in reversed(self.procs):
            p.terminate()
        for p in self.procs:
            p.wait(10)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--minutes", type=float, default=15)
    ap.add_argument("--warmup", type=float, default=2, help="minutes excluded before the window")
    ap.add_argument("--repeats", type=int, default=3)
    ap.add_argument("--tick", type=float, default=1.0)
    ap.add_argument("--out", default="bench/results.json")
    a = ap.parse_args()
    jobs = [(c, r) for r in range(a.repeats) for c in CONFIGS]
    runs = [Run(c, r, 17000 + 10 * i, a.tick) for i, (c, r) in enumerate(jobs)]
    try:
        time.sleep(a.warmup * 60)
        start = [x.snapshot() for x in runs]
        time.sleep(a.minutes * 60)
        end = [x.snapshot() for x in runs]
        assert all(p.poll() is None for x in runs for p in x.procs), "a process died mid-run"
    finally:
        for x in runs:
            x.stop()
    rows = []
    for x, s, e in zip(runs, start, end):
        d = {k: e[k] - s[k] for k in ("ok", "failed", "scheduled", "dropped")}
        rows.append({"config": x.config, "repeat": x.repeat, **d,
                     "attempt_failure_pct": round(100 * d["failed"] / (d["ok"] + d["failed"]), 2),
                     "queue_start": s["queue"], "queue_end": e["queue"]})
    summary = {}
    for c in CONFIGS:
        sel = [r for r in rows if r["config"] == c]
        pct = [r["attempt_failure_pct"] for r in sel]
        summary[c] = {
            "attempt_failure_pct_mean": round(statistics.mean(pct), 2),
            "attempt_failure_pct_range": [min(pct), max(pct)],
            "dropped_tasks_mean": round(statistics.mean(r["dropped"] for r in sel), 1),
            "attempts_mean": round(statistics.mean(r["ok"] + r["failed"] for r in sel)),
            "queue_end_mean": round(statistics.mean(r["queue_end"] for r in sel)),
        }
    out = {"settings": vars(a), "summary": summary, "runs": rows}
    Path(a.out).write_text(json.dumps(out, indent=2) + "\n")
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
