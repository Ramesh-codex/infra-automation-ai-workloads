# Infrastructure Automation for AI Workloads

A simulated distributed AI training pipeline with full observability — and a
documented, reproducible reliability investigation that reduced failed task
attempts by ~35%.  ![Cluster health dashboard](docs/dashboard.png)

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

I used the dashboards to find two suspected failure modes, then measured each
fix on its own: too much concurrent I/O on a node, and failed tasks re-queued
instantly into an overloaded cluster.

| Setup | Failed attempts, mean (range) | Tasks dropped after 3 attempts |
|---|---|---|
| Baseline | 22.2% (20.1-23.9) | 47 |
| + I/O cap | 14.5% (14.1-15.1) | 14 |
| + I/O cap + backoff | 14.3% (13.1-15.8) | 16 |

Three runs per setup, 15-minute windows after a 2-minute warm-up, about 2,500
attempts per run. Raw data: [`bench/results.json`](bench/results.json). Workers
and failures are simulated. Reproduce with `python bench/measure.py` (needs
`redis-server` on PATH; use WSL on Windows).

**The I/O cap did the work.** A semaphore in `worker.py` limits I/O-bound tasks
to half of each node's slots. Failed attempts fell ~35% relative to baseline.

**Backoff made no measurable difference here.** Failed tasks wait 5s then 10s
before re-queuing, but the ranges with and without it overlap. It stays in as
protection against overload, not as a measured win.

**Correction.** This README used to claim a ~52% reduction (24.7% to 13.0%),
with part of it credited to backoff. That final measurement ran with a broken
scheduler: the loop had no sleep, so the backlog grew without limit, and
`scheduler_queue_depth` was never set, so the dashboard showed 0 pending while
all 10 slots were busy. `docs/dashboard.png` is from that run. Both bugs are
fixed and covered by `tests/test_scheduler.py`; the table above replaces the
old numbers.

I also found an instrumentation bug: my first version counted tasks *waiting*
for the semaphore as active I/O, so the pressure gauge still read 1.0, and that
inflated value fed back into the failure model. Lesson: a fix is only as good
as the metric that judges it.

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
- [x] PyTest unit tests for scheduler retry/backoff logic
- [ ] GitHub Actions: lint + tests + `docker compose config` validation
- [ ] Replace simulated tasks with real work (small PyTorch training steps)

## Known issues / notes

- Metrics are in-memory and reset on container restart (fine for a demo)
- Redis has no persistence configured; pending tasks are lost on restart
- Grafana anonymous viewing is enabled for convenience — disable if public
