"""Unit tests for singleton S3 client, pooled PostgreSQL connections, and idempotent writes (#10)."""

import os
import sys
from pathlib import Path
from unittest.mock import MagicMock, patch

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

import src.core.database as db_mod
import src.core.storage as storage_mod


def test_get_s3_client_reuses_singleton_instance():
    storage_mod._S3_CLIENTS.clear()
    sentinel = MagicMock()
    with patch.object(storage_mod.boto3, "client", return_value=sentinel) as mock_client:
        c1 = storage_mod.get_s3_client(endpoint_url="http://s3.test:8333")
        c2 = storage_mod.get_s3_client(endpoint_url="http://s3.test:8333")
    assert c1 is sentinel and c2 is sentinel
    mock_client.assert_called_once()
    storage_mod._S3_CLIENTS.clear()


def test_db_pool_is_reused_and_connection_is_returned_via_putconn():
    fake_conn = MagicMock()
    fake_pool = MagicMock()
    fake_pool.getconn.return_value = fake_conn
    db_mod._DB_POOL = None
    try:
        with patch.object(db_mod.pg_pool, "ThreadedConnectionPool", return_value=fake_pool) as mock_pool:
            with db_mod.db_connection() as conn1:
                assert conn1 is fake_conn
            with db_mod.db_connection() as conn2:
                assert conn2 is fake_conn
        mock_pool.assert_called_once()
        assert fake_pool.putconn.call_count == 2
        fake_conn.close.assert_not_called()
    finally:
        db_mod._DB_POOL = None


def test_get_user_by_email_uses_on_conflict_do_nothing():
    mock_cur = MagicMock()
    mock_cur.fetchone.side_effect = [None, {"user_id": "u1", "email": "race@example.com", "subscription_tier": "free"}]
    mock_conn = MagicMock()
    mock_conn.cursor.return_value.__enter__.return_value = mock_cur

    with patch.object(db_mod, "get_db_connection", return_value=mock_conn):
        user = db_mod.get_user_by_email("race@example.com")

    assert user["email"] == "race@example.com"
    executed_sql = [call.args[0] for call in mock_cur.execute.call_args_list]
    assert any("ON CONFLICT (email) DO NOTHING" in sql for sql in executed_sql)
    mock_conn.commit.assert_called_once()


def test_complete_job_rollup_upserts_chunks_and_init_sql_has_unique_constraint():
    mock_cur = MagicMock()
    mock_conn = MagicMock()
    mock_conn.cursor.return_value.__enter__.return_value = mock_cur

    with patch.object(db_mod, "get_db_connection", return_value=mock_conn), \
         patch.object(db_mod, "execute_values") as mock_exec_values:
        db_mod.complete_job_rollup(
            job_id="job_1",
            total_processing_time=12.5,
            output_s3_prefix="final/job_1/",
            chunk_timings={"chunk_0": {"worker": "w1", "duration": 2.0}},
        )

    sql = mock_exec_values.call_args.args[1]
    assert "ON CONFLICT (job_id, chunk_number) DO UPDATE" in sql
    schema = (Path(__file__).resolve().parent.parent / "src" / "deploy" / "init.sql").read_text(encoding="utf-8")
    assert "UNIQUE (job_id, chunk_number)" in schema


class _BoundedFakePool:
    """Minimal bounded pool double that raises RuntimeError if connections leak instead of putconn()."""

    def __init__(self, maxconn=2):
        self.available = []
        self.in_use = set()
        self.maxconn = maxconn
        self.created = 0
        self.put_calls = 0

    def getconn(self):
        if self.available:
            conn = self.available.pop()
        elif self.created < self.maxconn:
            conn = MagicMock()
            conn.closed = 0
            cur = MagicMock()
            cur.fetchone.return_value = {"avg_processing_time": 9.5, "transcoding_time_factor": 1.2}
            conn.cursor.return_value.__enter__.return_value = cur
            self.created += 1
        else:
            raise RuntimeError("connection pool exhausted")
        self.in_use.add(id(conn))
        return conn

    def putconn(self, conn, close=False):
        self.put_calls += 1
        self.in_use.discard(id(conn))
        if not close:
            self.available.append(conn)


def test_db_connection_rolls_back_on_error_and_evicts_closed_connection():
    fake_conn = MagicMock()
    fake_conn.closed = 0
    fake_pool = MagicMock()
    fake_pool.getconn.return_value = fake_conn
    db_mod._DB_POOL = fake_pool
    try:
        try:
            with db_mod.db_connection():
                raise ValueError("sql error")
        except ValueError:
            pass
        fake_conn.rollback.assert_called_once()
        fake_pool.putconn.assert_called_once_with(fake_conn)

        fake_pool.putconn.reset_mock()
        fake_conn.closed = 1
        with db_mod.db_connection():
            pass
        fake_pool.putconn.assert_called_once_with(fake_conn, close=True)
    finally:
        db_mod._DB_POOL = None


def test_profiler_and_daemon_return_pooled_connections_without_exhaustion():
    import src.gather.profiler as profiler_mod
    import src.gather.daemon as daemon_mod

    bounded_pool = _BoundedFakePool(maxconn=2)
    db_mod._DB_POOL = bounded_pool
    fake_redis = MagicMock()
    try:
        for _ in range(5):
            assert profiler_mod.get_expected_chunk_duration("1920x1080", "h264", 0.08) == 9.5
        profiler_mod.record_job_profile(
            "job_pool",
            {"resolution": "1920x1080", "codec": "h264", "bits_per_pixel_frame": 0.08, "recommended_chunk_sec": 2},
            {"chunk_0": {"duration": 3.0}},
        )
        daemon_mod.mark_job_failed("job_pool", "boom", redis_client=fake_redis)
        assert bounded_pool.in_use == set()
        assert bounded_pool.put_calls == 8
    finally:
        db_mod._DB_POOL = None
