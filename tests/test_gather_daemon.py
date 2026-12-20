"""Unit tests for non-blocking Gather Daemon, lock release, and stalled-job reconciler (#7)."""

import json
import os
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from unittest.mock import MagicMock, patch

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

import src.gather.daemon as daemon_mod


class FakeRedisDaemon:
    """Minimal in-memory Redis double supporting hashes, locks, scan_iter, and pub/sub."""

    def __init__(self, messages=None):
        self.hashes = {}
        self.strings = {}
        self.published = []
        self.messages = list(messages or [])

    def hset(self, key, field=None, value=None, mapping=None):
        bucket = self.hashes.setdefault(key, {})
        if mapping:
            bucket.update(mapping)
        elif field is not None:
            bucket[field] = value

    def hget(self, key, field):
        return self.hashes.get(key, {}).get(field)

    def set(self, key, value, nx=False, ex=None):
        if nx and key in self.strings:
            return False
        self.strings[key] = value
        return True

    def exists(self, key):
        return 1 if (key in self.strings or key in self.hashes) else 0

    def delete(self, key):
        self.strings.pop(key, None)
        return 1

    def publish(self, channel, data):
        self.published.append((channel, json.loads(data)))

    def scan_iter(self, match="*"):
        prefix = match.rstrip("*")
        return [k for k in list(self.hashes.keys()) if k.startswith(prefix)]

    def pubsub(self):
        return self

    def psubscribe(self, pattern):
        pass

    def get_message(self, ignore_subscribe_messages=True, timeout=1.0):
        if self.messages:
            return self.messages.pop(0)
        return None


def test_run_reduce_with_lock_releases_lock_and_marks_failed_on_exception():
    r = FakeRedisDaemon()
    lock_key = "gather_lock:job_err"
    r.set(lock_key, "locked", nx=True, ex=600)

    mock_conn = MagicMock()
    mock_cur = MagicMock()
    mock_conn.cursor.return_value.__enter__.return_value = mock_cur

    with patch.object(daemon_mod, "reduce_job", side_effect=RuntimeError("stitch boom")), \
         patch.object(daemon_mod, "get_db_connection", return_value=mock_conn):
        ok = daemon_mod._run_reduce_with_lock("job_err", r, lock_key)

    assert ok is False
    assert lock_key not in r.strings
    assert r.hget("job:job_err", "status") == "failed"
    assert "stitch boom" in r.hget("job:job_err", "error")
    assert r.published[-1][1]["event"] == "job_failed"
    mock_cur.execute.assert_called_once()
    mock_conn.commit.assert_called_once()


def test_run_reduce_with_lock_releases_lock_and_marks_failed_when_false():
    r = FakeRedisDaemon()
    lock_key = "gather_lock:job_false"
    r.set(lock_key, "locked", nx=True, ex=600)

    with patch.object(daemon_mod, "reduce_job", return_value=False), \
         patch.object(daemon_mod, "get_db_connection", return_value=None):
        ok = daemon_mod._run_reduce_with_lock("job_false", r, lock_key)

    assert ok is False
    assert lock_key not in r.strings
    assert r.hget("job:job_false", "status") == "failed"


def test_reconcile_stalled_jobs_dispatches_only_unlocked_gathering_jobs():
    r = FakeRedisDaemon()
    r.hset("job:stalled_1", mapping={"status": "gathering"})
    r.hset("job:locked_2", mapping={"status": "gathering"})
    r.set("gather_lock:locked_2", "locked", nx=True, ex=600)
    r.hset("job:done_3", mapping={"status": "completed"})
    r.hset("job:stalled_1:timing", mapping={"status": "gathering"})

    with patch.object(daemon_mod, "reduce_job", return_value=True) as mock_reduce:
        with ThreadPoolExecutor(max_workers=2) as executor:
            dispatched = daemon_mod.reconcile_stalled_jobs(r, executor)

    assert dispatched == ["stalled_1"]
    mock_reduce.assert_called_once_with("stalled_1", bucket=daemon_mod.DEFAULT_BUCKET)
    assert "gather_lock:stalled_1" not in r.strings


def test_start_daemon_dispatches_jobs_concurrently_without_blocking():
    started = []
    release = threading.Event()
    both_started = threading.Event()
    lock = threading.Lock()
    stop_event = threading.Event()

    def slow_reduce(job_id, bucket=daemon_mod.DEFAULT_BUCKET):
        with lock:
            started.append(job_id)
            if len(started) == 2:
                both_started.set()
        release.wait(timeout=5.0)
        stop_event.set()
        return True

    messages = [
        {"type": "pmessage", "data": json.dumps({"job_id": "job_a", "is_complete": True})},
        {"type": "pmessage", "data": json.dumps({"job_id": "job_b", "is_complete": True})},
    ]
    r = FakeRedisDaemon(messages=messages)

    def releaser():
        assert both_started.wait(timeout=3.0), "Both jobs should run concurrently"
        release.set()

    t = threading.Thread(target=releaser)
    t.start()
    try:
        with patch.object(daemon_mod, "get_redis_client", return_value=r), \
             patch.object(daemon_mod, "reduce_job", side_effect=slow_reduce):
            daemon_mod.start_daemon(max_workers=2, reconcile_interval_sec=60.0, stop_event=stop_event)
    finally:
        release.set()
        stop_event.set()
        t.join(timeout=2.0)

    assert set(started) == {"job_a", "job_b"}
    assert "gather_lock:job_a" not in r.strings
    assert "gather_lock:job_b" not in r.strings
