"""Unit tests for idempotent Redis chunk tracking and gathering->completed state transitions."""

import json
import os
import sys
from unittest.mock import patch

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from src.core.redis_state import init_job, record_chunk_complete, mark_job_completed, get_job_progress
from src.api.routes.jobs import get_job_status
from src.gather.daemon import reduce_job


def _run_coro(coro):
    try:
        coro.send(None)
    except StopIteration as done:
        return done.value
    raise RuntimeError("Coroutine unexpectedly yielded")


class FakeRedis:
    """Minimal in-memory Redis double supporting hashes, sets, and pub/sub."""

    def __init__(self):
        self.hashes, self.sets, self.published = {}, {}, []
        self.ttls, self.expire_calls = {}, []

    def hset(self, key, field=None, value=None, mapping=None):
        bucket = self.hashes.setdefault(key, {})
        if mapping:
            bucket.update({str(k): str(v) for k, v in mapping.items()})
        elif field is not None:
            bucket[str(field)] = str(value)

    def hget(self, key, field):
        return self.hashes.get(key, {}).get(str(field))

    def hgetall(self, key):
        return dict(self.hashes.get(key, {}))

    def hdel(self, key, *fields):
        for f in fields:
            self.hashes.get(key, {}).pop(str(f), None)

    def hsetnx(self, key, field, value):
        bucket = self.hashes.setdefault(key, {})
        if str(field) in bucket:
            return 0
        bucket[str(field)] = str(value)
        return 1

    def sadd(self, key, *members):
        s = self.sets.setdefault(key, set())
        before = len(s)
        s.update(str(m) for m in members)
        return len(s) - before

    def scard(self, key):
        return len(self.sets.get(key, set()))

    def delete(self, *keys):
        for k in keys:
            self.hashes.pop(k, None)
            self.sets.pop(k, None)
            self.ttls.pop(k, None)

    def expire(self, key, ttl):
        existed = key in self.hashes or key in self.sets
        self.expire_calls.append((key, ttl, existed))
        if existed:
            self.ttls[key] = ttl
        return int(existed)

    def publish(self, channel, message):
        self.published.append((channel, json.loads(message)))
        return 1


def test_duplicate_chunk_does_not_inflate_progress_or_complete_early():
    r = FakeRedis()
    init_job("job_dup", total_chunks=3, client=r)

    assert record_chunk_complete("job_dup", 0, "spot-1", 1.2, client=r) == (1, False)
    assert record_chunk_complete("job_dup", 0, "spot-2", 1.1, client=r) == (1, False)
    assert get_job_progress("job_dup", client=r)["status"] == "processing"

    assert record_chunk_complete("job_dup", 1, "spot-1", 1.0, client=r) == (2, False)
    assert record_chunk_complete("job_dup", 2, "spot-1", 1.3, client=r) == (3, True)

    progress = get_job_progress("job_dup", client=r)
    assert progress["completed_chunks"] == 3
    assert progress["progress_percent"] == 100.0
    assert progress["status"] == "gathering"


def test_completion_fires_once_and_late_duplicate_preserves_completed_status():
    r = FakeRedis()
    init_job("job_once", total_chunks=2, client=r)

    assert record_chunk_complete("job_once", 0, "w1", 0.9, client=r) == (1, False)
    assert record_chunk_complete("job_once", 1, "w2", 1.0, client=r) == (2, True)
    assert record_chunk_complete("job_once", 1, "w3", 1.1, client=r) == (2, False)

    mark_job_completed("job_once", client=r)
    assert record_chunk_complete("job_once", 0, "w4", 1.2, client=r) == (2, False)
    assert get_job_progress("job_once", client=r)["status"] == "completed"
    complete_events = [e for _, e in r.published if e.get("is_complete")]
    assert len(complete_events) == 1


def test_missing_or_zero_total_chunks_never_triggers_complete():
    r = FakeRedis()
    completed, is_complete = record_chunk_complete("expired_job", 0, "w1", 0.5, client=r)
    assert (completed, is_complete) == (1, False)
    assert r.published[-1][1]["progress_percent"] == 0.0


def test_status_hides_hls_while_gathering_and_exposes_after_reduce():
    r = FakeRedis()
    init_job("job_race", total_chunks=1, client=r)
    record_chunk_complete("job_race", 0, "w1", 1.0, client=r)

    with patch("src.api.routes.jobs.get_redis_client", return_value=r), \
         patch("src.api.routes.jobs.get_job_summary", return_value={"status": "processing", "chunks_count": 1}), \
         patch("src.api.routes.jobs.object_exists", return_value=False):
        gathering = _run_coro(get_job_status("job_race"))
        assert gathering["status"] == "gathering"
        assert gathering["hls_master_url"] is None
        assert gathering["final_renditions"] == []

    with patch("src.gather.daemon.stitch_all_renditions", return_value=(1, {"720p": ["out_000.ts"]})), \
         patch("src.gather.daemon.build_and_upload_hls_package", return_value={"master_url": "s3://hls/master.m3u8"}), \
         patch("src.gather.daemon.get_all_chunk_timings", return_value={}), \
         patch("src.gather.daemon.get_job_summary", return_value={}), \
         patch("src.gather.daemon.record_job_profile"), \
         patch("src.gather.daemon.complete_job_rollup"), \
         patch("src.gather.daemon.get_redis_client", return_value=r):
        assert reduce_job("job_race") is True

    assert get_job_progress("job_race", client=r)["status"] == "completed"
    with patch("src.api.routes.jobs.get_redis_client", return_value=r), \
         patch("src.api.routes.jobs.get_job_summary", return_value={"status": "completed", "chunks_count": 1}), \
         patch("src.api.routes.jobs.object_exists", return_value=False):
        done = _run_coro(get_job_status("job_race"))
        assert done["status"] == "completed"
        assert done["hls_master_url"] == "/api/v1/jobs/job_race/hls/master.m3u8"


def test_ttl_applied_after_key_creation_for_job_timing_and_completed_set():
    r = FakeRedis()
    init_job("job_ttl", total_chunks=2, client=r)

    assert r.expire_calls == [("job:job_ttl", 86400, True)]
    assert r.ttls == {"job:job_ttl": 86400}

    record_chunk_complete("job_ttl", 0, "w1", 1.25, client=r)

    assert r.ttls == {
        "job:job_ttl": 86400,
        "job:job_ttl:completed_set": 86400,
        "job:job_ttl:timing": 86400,
    }
    assert r.expire_calls == [
        ("job:job_ttl", 86400, True),
        ("job:job_ttl:completed_set", 86400, True),
        ("job:job_ttl:timing", 86400, True),
    ]
