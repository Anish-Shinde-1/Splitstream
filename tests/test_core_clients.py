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
