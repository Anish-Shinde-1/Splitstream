"""Unit tests verifying RabbitMQ heartbeat pumping during slow transcodes (#6)."""

import json
import os
import sys
import time
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

import src.worker.worker as worker_mod


def test_heartbeat_pumped_during_slow_transcode_and_acked():
    ch = MagicMock()
    ch.connection = MagicMock()
    method = SimpleNamespace(delivery_tag=123, routing_key="transcode.premium", redelivered=False)
    body = json.dumps({
        "job_id": "job_hb",
        "chunk_index": 0,
        "total_chunks": 1,
        "s3_input_key": "raw/job_hb/chunk_000.mp4",
    }).encode("utf-8")

    def slow_transcode(**kwargs):
        time.sleep(0.15)
        return True, {}

    callback = worker_mod.create_callback(redis_client=MagicMock(), heartbeat_interval=0.02)
    with patch.object(worker_mod, "should_trigger_preemption", return_value=False), \
         patch.object(worker_mod, "download_file"), \
         patch.object(worker_mod, "transcode_chunk_to_abr", side_effect=slow_transcode), \
         patch.object(worker_mod, "record_chunk_complete", return_value=(1, True)):
        callback(ch, method, SimpleNamespace(), body)

    assert ch.connection.process_data_events.call_count >= 2
    ch.basic_ack.assert_called_once_with(delivery_tag=123)
    ch.basic_nack.assert_not_called()


def test_unexpected_transcode_exception_nacks_to_dlq_cleanly():
    ch = MagicMock()
    ch.connection = MagicMock()
    method = SimpleNamespace(delivery_tag=124, routing_key="transcode.premium", redelivered=False)
    body = json.dumps({
        "job_id": "job_hb_err",
        "chunk_index": 0,
        "total_chunks": 1,
        "s3_input_key": "raw/job_hb_err/chunk_000.mp4",
    }).encode("utf-8")

    callback = worker_mod.create_callback(redis_client=MagicMock(), heartbeat_interval=0.02)
    with patch.object(worker_mod, "should_trigger_preemption", return_value=False), \
         patch.object(worker_mod, "download_file"), \
         patch.object(worker_mod, "transcode_chunk_to_abr", side_effect=RuntimeError("ffmpeg crashed")):
        callback(ch, method, SimpleNamespace(), body)

    ch.basic_ack.assert_not_called()
    ch.basic_nack.assert_called_once_with(delivery_tag=124, requeue=False)


def test_heartbeat_error_stops_pumping_dead_connection():
    ch = MagicMock()
    ch.connection = MagicMock()
    ch.connection.process_data_events.side_effect = ConnectionError("broker closed")
    method = SimpleNamespace(delivery_tag=125, routing_key="transcode.premium", redelivered=False)
    body = json.dumps({
        "job_id": "job_hb_dead",
        "chunk_index": 0,
        "total_chunks": 1,
        "s3_input_key": "raw/job_hb_dead/chunk_000.mp4",
    }).encode("utf-8")

    def slow_transcode(**kwargs):
        time.sleep(0.10)
        return True, {}

    callback = worker_mod.create_callback(redis_client=MagicMock(), heartbeat_interval=0.02)
    with patch.object(worker_mod, "should_trigger_preemption", return_value=False), \
         patch.object(worker_mod, "download_file"), \
         patch.object(worker_mod, "transcode_chunk_to_abr", side_effect=slow_transcode), \
         patch.object(worker_mod, "record_chunk_complete", return_value=(1, True)):
        callback(ch, method, SimpleNamespace(), body)

    assert ch.connection.process_data_events.call_count == 1
