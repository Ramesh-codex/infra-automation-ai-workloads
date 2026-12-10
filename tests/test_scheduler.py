"""Scheduler tests. Run: pip install pytest fakeredis && pytest"""
import json
import sys
from pathlib import Path

import fakeredis
import pytest

sys.path.insert(0, str(Path(__file__).parent.parent / "orchestrator"))
import scheduler as s


@pytest.fixture
def r():
    return fakeredis.FakeRedis(decode_responses=True)


def fail(r, attempt):
    r.rpush(s.RETRY_KEY, json.dumps(
        {"id": "t", "type": "data_load", "attempt": attempt, "max_attempts": 3}))


def test_main_sleeps_once_per_cycle(monkeypatch, r):
    """Regression: the loop had no sleep and flooded Redis."""
    class Stop(Exception):
        pass
    sleeps = []

    def fake_sleep(seconds):
        sleeps.append(seconds)
        if len(sleeps) == 5:
            raise Stop

    monkeypatch.setattr(s.redis, "Redis", lambda **k: r)
    monkeypatch.setattr(s, "start_http_server", lambda port: None)
    monkeypatch.setattr(s, "run_cycle", lambda r: None)
    monkeypatch.setattr(s.time, "sleep", fake_sleep)
    with pytest.raises(Stop):
        s.main()
    assert sleeps == [s.TICK_SECONDS] * 5 and s.TICK_SECONDS > 0


def test_queue_depth_gauge_matches_redis(r):
    """Regression: the gauge was declared but never set."""
    for _ in range(10):
        s.run_cycle(r)
    assert r.llen(s.QUEUE_KEY) >= 10
    assert s.QUEUE_DEPTH._value.get() == r.llen(s.QUEUE_KEY)


@pytest.mark.parametrize("attempt,delay", [(1, 5), (2, 10)])
def test_backoff_doubles(r, attempt, delay):
    fail(r, attempt)
    s.drain_retries(r, now=100)
    s.drain_retries(r, now=100 + delay - 0.1)
    assert r.llen(s.QUEUE_KEY) == 0
    s.drain_retries(r, now=100 + delay)
    assert json.loads(r.lpop(s.QUEUE_KEY))["attempt"] == attempt + 1
    assert r.llen(s.RETRY_KEY) == 0


def test_task_is_dropped_and_counted_after_max_attempts(r):
    c = s.TASKS_EXHAUSTED.labels(task_type="data_load")
    before = c._value.get()
    fail(r, 3)
    s.drain_retries(r, now=100)
    assert r.llen(s.QUEUE_KEY) == r.llen(s.RETRY_KEY) == 0
    assert c._value.get() == before + 1
