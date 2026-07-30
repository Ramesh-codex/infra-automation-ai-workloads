# Infrastructure Automation for AI Workloads

A simulated distributed AI training pipeline with full observability — and a
documented, measured reliability investigation that reduced task failures by
~52%.  ![Cluster health dashboard](docs/dashboard.png)

A Python scheduler dispatches ML-pipeline tasks (`data_load`, `preprocess`,
`train_step`, `checkpoint`, `evaluate`) to worker nodes through Redis.
Prometheus scrapes metrics from every service; Grafana renders a
pre-provisioned cluster-health dashboard (throughput, failure rate, p95
latency, queue depth, I/O pressure).

## Architecture

```
                 ┌────────────┐
                 │ scheduler  │  pushes tasks, retries with backoff
                 └─────┬──────┘  metrics :9000
                       │ rpush
                 ┌─────▼──────┐
                 │   Redis    │  ai_tasks / ai_tasks_retry queues
                 └─────┬──────┘
        blpop ┌────────┼─────────┐
        ┌─────▼───┐ ┌──▼──────┐ ┌▼────────┐
        │worker-1 │ │worker-2 │ │worker-3 │   metrics :9100 each
        └─────────┘ └─────────┘ └─────────┘
                       │ scraped by
                 ┌─────▼──────┐     ┌─────────┐
                 │ Prometheus │────▶│ Grafana │
                 └────────────┘     └─────────┘
```

I/O-bound tasks (`data_load`, `checkpoint`) degrade under concurrency: when
many run at once on a node, durations stretch up to 3x and failure rates climb
up to 5x. Failed tasks are re-queued by the scheduler with a max of 3 attempts.

## Quick start

```bash
docker compose up --build
```

| Service    | URL                   | Login         |
|------------|-----------------------|---------------|
| Grafana    | http://localhost:3000 | admin / admin |
| Prometheus | http://localhost:9090 | —             |

The "AI Workloads - Cluster Health" dashboard is auto-provisioned. Give it a
couple of minutes to populate.

## The reliability investigation

I used the dashboards to diagnose and fix the system's failure modes, changing
one thing at a time and measuring each change over a clean 15-minute window.

**Baseline: 75.3% task success.** The dashboard showed I/O pressure pinned at
1.0 on all nodes, failures concentrated in `data_load` and `checkpoint`, 167+
retries accumulating steeply, and queue depth climbing — a retry storm: failed
tasks re-queued instantly into the same overloaded cluster, making the
overload worse.

**Fix 1 — cap concurrent I/O work (75.3% → ~85%).** Added a semaphore in
`worker.py` limiting I/O-bound tasks to half of each node's slots, so
disk/network-heavy tasks queue briefly instead of degrading each other.

Along the way I found an instrumentation bug: my first version counted tasks
*waiting* for the semaphore as active I/O, so the pressure gauge still read
1.0 — and that inflated value fed back into the failure model. Measured
improvement was smaller than expected until I moved the counter inside the
semaphore. Lesson: a fix is only as good as the metric that judges it.

**Fix 2 — exponential retry backoff (~85% → 87.0%).** Failed tasks now wait
5s / 10s / 20s before re-queuing instead of retrying instantly. Retry
accumulation slowed and the storm dynamic disappeared.

**Why 87% is the floor.** With I/O pressure stabilized around 0.45, the
per-attempt failure rates of the task mix work out to ~13% — matching the
measured 87% almost exactly. The remaining failures are near-independent
per-attempt rolls, which is also why backoff helped only modestly once the
semaphore removed the time-correlated failure bursts. Pushing higher would
mean trading throughput (tighter I/O cap) or fixing the simulated storage
layer's intrinsic flakiness.

**Net result: task failures reduced ~52% (24.7% → 13.0%), verified on
uninterrupted 15-minute measurement windows.**

Debugging detours that taught me things: a worker outage I spotted from the
dashboard alone (queue climbing + all worker metrics silent), a fix that
"didn't work" because `docker compose up` without `--build` had silently kept
the old image running (verified with `docker compose exec ... grep`), and a
recurring metrics gap I initially suspected was OOM kills but ruled out with
`docker compose ps -a` — it was Windows putting the laptop to sleep
mid-experiment.

## Useful PromQL queries

```promql
# Throughput per node
sum by (node) (rate(worker_tasks_completed_total[1m]))

# p95 latency per task type
histogram_quantile(0.95, sum by (le, task_type) (rate(worker_task_duration_seconds_bucket[2m])))

# Failure ratio
sum(rate(worker_tasks_failed_total[5m])) / sum(rate(worker_tasks_completed_total[5m]))
```

## Extension roadmap

- [ ] Alerting: Alertmanager + a rule for failure ratio > 10% over 5m
- [ ] PyTest unit tests for scheduler retry/backoff logic
- [ ] GitHub Actions: lint + tests + `docker compose config` validation
- [ ] Replace simulated tasks with real work (small PyTorch training steps)

## Known issues / notes

- Metrics are in-memory and reset on container restart (fine for a demo)
- Redis has no persistence configured; pending tasks are lost on restart
- Grafana anonymous viewing is enabled for convenience — disable if public
