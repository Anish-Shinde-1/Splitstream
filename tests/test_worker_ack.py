"""Unit tests for RabbitMQ ack/nack semantics and default queue names in worker.py."""

import json
import os
import sys
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

import src.worker.worker as worker_mod


def _make_delivery(payload: dict, delivery_tag: int = 42):
    ch = MagicMock()
    method = SimpleNamespace(delivery_tag=delivery_tag, routing_key="transcode.premium", redelivered=False)
    properties = SimpleNamespace()
    body = json.dumps(payload).encode("utf-8")
    return ch, method, properties, body


def test_default_queue_names_excludes_undeclared_transcode_queue():
    assert "transcode_queue" not in worker_mod.QUEUE_NAMES
    assert "premium_queue" in worker_mod.QUEUE_NAMES
    assert "free_queue" in worker_mod.QUEUE_NAMES


def test_ack_called_after_redis_commit_succeeds():
    ch, method, props, body = _make_delivery(
        {"job_id": "job_1", "chunk_index": 0, "total_chunks": 2, "s3_input_key": "raw/job_1/c0.mp4"}
    )
    callback = worker_mod.create_callback(redis_client=MagicMock())

    with patch.object(worker_mod, "should_trigger_preemption", return_value=False), \
         patch.object(worker_mod, "download_file"), \
         patch.object(worker_mod, "transcode_chunk_to_abr", return_value=(True, {})), \
         patch.object(worker_mod, "record_chunk_complete", return_value=(1, False)) as mock_record:
        callback(ch, method, props, body)

    mock_record.assert_called_once()
    ch.basic_ack.assert_called_once_with(delivery_tag=42)
    ch.basic_nack.assert_not_called()


def test_nack_requeue_when_redis_commit_fails():
    ch, method, props, body = _make_delivery(
        {"job_id": "job_1", "chunk_index": 1, "total_chunks": 2, "s3_input_key": "raw/job_1/c1.mp4"},
        delivery_tag=77,
    )
    callback = worker_mod.create_callback(redis_client=MagicMock())

    with patch.object(worker_mod, "should_trigger_preemption", return_value=False), \
         patch.object(worker_mod, "download_file"), \
         patch.object(worker_mod, "transcode_chunk_to_abr", return_value=(True, {})), \
         patch.object(worker_mod, "record_chunk_complete", side_effect=RuntimeError("redis down")):
        callback(ch, method, props, body)

    ch.basic_ack.assert_not_called()
    ch.basic_nack.assert_called_once_with(delivery_tag=77, requeue=True)


def test_nack_requeue_on_transient_s3_download_error():
    ch, method, props, body = _make_delivery(
        {"job_id": "job_1", "chunk_index": 0, "total_chunks": 2, "s3_input_key": "raw/job_1/c0.mp4"},
        delivery_tag=99,
    )
    callback = worker_mod.create_callback(redis_client=MagicMock())

    with patch.object(worker_mod, "should_trigger_preemption", return_value=False), \
         patch.object(worker_mod, "download_file", side_effect=ConnectionError("s3 timeout")):
        callback(ch, method, props, body)

    ch.basic_ack.assert_not_called()
    ch.basic_nack.assert_called_once_with(delivery_tag=99, requeue=True)


def test_nack_no_requeue_on_permanent_s3_missing_key():
    from botocore.exceptions import ClientError

    ch, method, props, body = _make_delivery(
        {"job_id": "job_1", "chunk_index": 0, "total_chunks": 2, "s3_input_key": "raw/job_1/missing.mp4"},
        delivery_tag=101,
    )
    callback = worker_mod.create_callback(redis_client=MagicMock())
    not_found = ClientError({"Error": {"Code": "NoSuchKey", "Message": "Not Found"}}, "GetObject")

    with patch.object(worker_mod, "should_trigger_preemption", return_value=False), \
         patch.object(worker_mod, "download_file", side_effect=not_found):
        callback(ch, method, props, body)

    ch.basic_ack.assert_not_called()
    ch.basic_nack.assert_called_once_with(delivery_tag=101, requeue=False)


def test_ack_error_not_misclassified_as_redis_failure_or_nacked():
    import pytest

    ch, method, props, body = _make_delivery(
        {"job_id": "job_1", "chunk_index": 0, "total_chunks": 2, "s3_input_key": "raw/job_1/c0.mp4"},
        delivery_tag=105,
    )
    ch.basic_ack.side_effect = ConnectionError("amqp channel closed")
    callback = worker_mod.create_callback(redis_client=MagicMock())

    with patch.object(worker_mod, "should_trigger_preemption", return_value=False), \
         patch.object(worker_mod, "download_file"), \
         patch.object(worker_mod, "transcode_chunk_to_abr", return_value=(True, {})), \
         patch.object(worker_mod, "record_chunk_complete", return_value=(1, False)):
        with pytest.raises(ConnectionError):
            callback(ch, method, props, body)

    ch.basic_ack.assert_called_once_with(delivery_tag=105)
    ch.basic_nack.assert_not_called()
