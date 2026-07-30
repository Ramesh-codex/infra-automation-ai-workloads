"""
Simulated AI workload tasks.

Each task type mimics a real phase of an ML pipeline with different
resource profiles and failure modes, so the dashboards have something
interesting to show.
"""
import random
import time

# task_type -> (base_duration_s, duration_jitter_s, base_failure_rate)
TASK_PROFILES = {
    "data_load":  (2.0, 1.5, 0.10),   # I/O heavy, flaky (network/disk)
    "preprocess": (1.0, 0.5, 0.03),
    "train_step": (3.0, 2.0, 0.05),   # CPU/GPU heavy
    "checkpoint": (1.5, 1.0, 0.08),   # I/O heavy (writes)
    "evaluate":   (1.0, 0.8, 0.02),
}


class TaskFailure(Exception):
    pass


def run_task(task_type: str, io_pressure: float = 0.0) -> float:
    """
    Execute a simulated task. Returns duration in seconds.

    io_pressure (0.0 - 1.0) models an I/O bottleneck: when many I/O-bound
    tasks run concurrently, durations stretch and failure rates climb.
    This is the knob you'll "diagnose" on the Grafana dashboard.
    """
    base, jitter, fail_rate = TASK_PROFILES[task_type]

    io_bound = task_type in ("data_load", "checkpoint")
    if io_bound:
        base *= 1 + 2.0 * io_pressure          # up to 3x slower under pressure
        fail_rate *= 1 + 4.0 * io_pressure     # up to 5x flakier under pressure

    duration = max(0.1, random.gauss(base, jitter / 2))
    time.sleep(duration)

    if random.random() < fail_rate:
        raise TaskFailure(f"{task_type} failed (simulated I/O or compute error)")

    return duration


def random_task_type() -> str:
    # Weighted mix roughly resembling a training pipeline
    return random.choices(
        population=list(TASK_PROFILES.keys()),
        weights=[3, 2, 4, 2, 1],
    )[0]
