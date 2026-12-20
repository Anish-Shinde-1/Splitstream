"""Unit tests for worker DLQ job_failed events, DB pool semaphore, and video_metadata idempotency (#56)."""

import json
import os
import sys
import threading
import time
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest
from botocore.exceptions import ClientError
from psycopg2 import pool as pg_pool

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

import src.core.database as db_mod
import src.worker.worker as worker_mod


class _FakeRedis:
    def __init__(self):
        self.hashes, self.published = {}, []

    def hset(self, key, field=None, value=None, mapping=None):
        bucket = self.hashes.setdefault(key, {})
        if mapping:
            bucket.update({str(k): str(v) for k, v in mapping.items()})
        elif field is not None:
            bucket[str(field)] = str(value)

    def publish(self, channel, message):
        self.published.append((channel, json.loads(message)))
        return 1


def _delivery(job_id: str, chunk_index: int = 0, tag: int = 10):
    ch = MagicMock()
    method = SimpleNamespace(delivery_tag=tag, routing_key="transcode.free", redelivered=False)
    body = json.dumps({"job_id": job_id, "chunk_index": chunk_index, "total_chunks": 3, "s3_input_key": f"raw/{job_id}/c{chunk_index}.mp4"}).encode()
    return ch, method, SimpleNamespace(), body


def test_permanent_transcode_failure_emits_job_failed_in_redis():
    r = _FakeRedis()
    ch, method, props, body = _delivery("job_dlq_fail", chunk_index=2, tag=11)
    with patch.object(worker_mod, "should_trigger_preemption", return_value=False), \
         patch.object(worker_mod, "download_file"), \
         patch.object(worker_mod, "transcode_chunk_to_abr", return_value=(False, {})):
        worker_mod.create_callback(redis_client=r)(ch, method, props, body)

    ch.basic_nack.assert_called_once_with(delivery_tag=11, requeue=False)
    assert r.hashes["job:job_dlq_fail"]["status"] == "failed" and r.hashes["job:job_dlq_fail"]["error"]
    failed = [e for c, e in r.published if c == "job_events:job_dlq_fail" and e["event"] == "job_failed"]
    assert len(failed) == 1 and failed[0]["chunk_index"] == 2


def test_permanent_s3_missing_key_emits_job_failed_but_transient_does_not():
    r_perm, (ch1, m1, p1, b1) = _FakeRedis(), _delivery("job_missing", chunk_index=1, tag=12)
    not_found = ClientError({"Error": {"Code": "NoSuchKey", "Message": "Not Found"}}, "GetObject")
    with patch.object(worker_mod, "should_trigger_preemption", return_value=False), \
         patch.object(worker_mod, "download_file", side_effect=not_found):
        worker_mod.create_callback(redis_client=r_perm)(ch1, m1, p1, b1)
    ch1.basic_nack.assert_called_once_with(delivery_tag=12, requeue=False)
    assert r_perm.hashes["job:job_missing"]["status"] == "failed"
    assert any(e["event"] == "job_failed" for _, e in r_perm.published)

    r_trans, (ch2, m2, p2, b2) = _FakeRedis(), _delivery("job_transient", chunk_index=1, tag=13)
    with patch.object(worker_mod, "should_trigger_preemption", return_value=False), \
         patch.object(worker_mod, "download_file", side_effect=ConnectionError("timeout")):
        worker_mod.create_callback(redis_client=r_trans)(ch2, m2, p2, b2)
    ch2.basic_nack.assert_called_once_with(delivery_tag=13, requeue=True)
    assert "job:job_transient" not in r_trans.hashes and not any(e["event"] == "job_failed" for _, e in r_trans.published)


def test_dlq_redis_error_does_not_prevent_nack():
    bad_redis = MagicMock()
    bad_redis.hset.side_effect = RuntimeError("redis unreachable")
    ch, method, props, body = _delivery("job_redis_err", chunk_index=0, tag=14)
    with patch.object(worker_mod, "should_trigger_preemption", return_value=False), \
         patch.object(worker_mod, "download_file"), \
         patch.object(worker_mod, "transcode_chunk_to_abr", side_effect=RuntimeError("ffmpeg crash")):
        worker_mod.create_callback(redis_client=bad_redis)(ch, method, props, body)
    ch.basic_nack.assert_called_once_with(delivery_tag=14, requeue=False)


class _StrictPool:
    def __init__(self, maxconn: int):
        self.maxconn, self._lock, self.in_use, self.peak_in_use = maxconn, threading.Lock(), 0, 0

    def getconn(self):
        with self._lock:
            if self.in_use >= self.maxconn:
                raise pg_pool.PoolError("connection pool exhausted")
            self.in_use += 1
            self.peak_in_use = max(self.peak_in_use, self.in_use)
            return MagicMock(closed=0)

    def putconn(self, conn, close=False):
        with self._lock:
            self.in_use -= 1


def _reset_db_pool_state():
    db_mod._DB_POOL = db_mod._DB_POOL_SEMAPHORE = db_mod._DB_POOL_SEMAPHORE_OWNER = None
    db_mod._CHECKED_OUT_SEMAPHORES.clear()


def test_db_pool_bounded_semaphore_waits_for_free_connection_under_concurrency():
    _reset_db_pool_state()
    strict_pool, errors, completed = _StrictPool(maxconn=2), [], []

    def worker():
        try:
            with db_mod.db_connection(timeout=2.0) as conn:
                assert conn is not None
                time.sleep(0.04)
                completed.append(threading.get_ident())
        except Exception as err:
            errors.append(err)

    try:
        with patch.object(db_mod.pg_pool, "ThreadedConnectionPool", return_value=strict_pool):
            db_mod.get_db_pool(minconn=1, maxconn=2)
            threads = [threading.Thread(target=worker) for _ in range(5)]
            [t.start() for t in threads]
            [t.join(timeout=5.0) for t in threads]
        assert errors == [] and len(completed) == 5 and strict_pool.peak_in_use == 2 and strict_pool.in_use == 0
    finally:
        _reset_db_pool_state()


def test_db_connection_releases_semaphore_on_getconn_error_and_times_out_when_full():
    _reset_db_pool_state()
    strict_pool = _StrictPool(maxconn=1)
    try:
        db_mod._DB_POOL = strict_pool
        with patch.object(strict_pool, "getconn", side_effect=RuntimeError("transient error")):
            with pytest.raises(RuntimeError, match="transient error"):
                db_mod.get_db_connection(timeout=0.1)
        with db_mod.db_connection(timeout=0.1) as held:
            assert held is not None
            with pytest.raises(pg_pool.PoolError):
                db_mod.get_db_connection(timeout=0.05)
        assert strict_pool.in_use == 0
    finally:
        _reset_db_pool_state()


def test_video_metadata_upsert_unique_constraint_and_summary_selects_fps():
    mock_cur = MagicMock()
    mock_cur.fetchone.return_value = {"job_id": "job_meta", "fps": 60.0}
    mock_conn = MagicMock()
    mock_conn.cursor.return_value.__enter__.return_value = mock_cur
    meta = {
        "duration": 10.0, "bitrate": 5000000, "codec": "h264", "resolution": "1920x1080",
        "width": 1920, "height": 1080, "fps": 60.0, "file_size": 1024000, "bits_per_pixel_frame": 0.08,
    }
    with patch.object(db_mod, "get_db_connection", return_value=mock_conn):
        db_mod.log_metadata("job_meta", meta, compute_score=7.5, recommended_chunk_sec=2)
        summary = db_mod.get_job_summary("job_meta")

    assert "ON CONFLICT (job_id) DO UPDATE" in mock_cur.execute.call_args_list[0].args[0]
    assert "m.fps" in mock_cur.execute.call_args_list[2].args[0] and summary["fps"] == 60.0
    schema = (Path(__file__).resolve().parent.parent / "src" / "deploy" / "init.sql").read_text(encoding="utf-8")
    assert "job_id VARCHAR(100) UNIQUE NOT NULL REFERENCES video_jobs(job_id)" in schema
