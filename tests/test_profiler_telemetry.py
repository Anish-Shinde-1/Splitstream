"""Unit tests for real metadata propagation into COVT profiler and honest cost savings (#14)."""

import inspect
import os
import sys
from unittest.mock import MagicMock, patch

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

import src.gather.daemon as daemon_mod
from src.api.routes.telemetry import compute_cost_savings_percent, get_system_telemetry
from src.core.redis_state import init_job, record_chunk_complete
from tests.test_redis_state import FakeRedis


def test_compute_cost_savings_zero_when_no_compute_recorded():
    assert compute_cost_savings_percent(0.0, 0.0) == 0.0


def test_compute_cost_savings_from_recorded_compute_seconds():
    assert compute_cost_savings_percent(100.0, 0.0, spot_rate=0.051, ondemand_rate=0.170) == 70.0
    assert compute_cost_savings_percent(50.0, 50.0, spot_rate=0.051, ondemand_rate=0.170) == 35.0
    assert compute_cost_savings_percent(0.0, 100.0, spot_rate=0.051, ondemand_rate=0.170) == 0.0


def test_record_chunk_complete_tracks_spot_and_ondemand_compute_seconds():
    r = FakeRedis()
    init_job("job_cost", total_chunks=2, client=r)

    record_chunk_complete("job_cost", 0, "SPOT-w1", 4.5, client=r)
    # Duplicate redelivery of chunk 0 must not double-count compute seconds
    record_chunk_complete("job_cost", 0, "SPOT-w2", 4.5, client=r)
    record_chunk_complete("job_cost", 1, "ONDEMAND-w1", 5.5, client=r)

    assert float(r.hget("system:stats", "spot_compute_sec")) == 4.5
    assert float(r.hget("system:stats", "ondemand_compute_sec")) == 5.5


def test_reduce_job_propagates_flat_job_summary_metadata_to_profiler():
    fake_summary = {
        "chunks_count": 1,
        "recommended_chunk_sec": 4,
        "resolution": "3840x2160",
        "codec": "hevc",
        "bits_per_pixel_frame": 0.145,
    }
    fake_redis = MagicMock()
    with patch.object(daemon_mod, "get_redis_client", return_value=fake_redis), \
         patch.object(daemon_mod, "get_job_progress", return_value={"total_chunks": 1}), \
         patch.object(daemon_mod, "get_job_summary", return_value=fake_summary), \
         patch.object(daemon_mod, "stitch_all_renditions", return_value=(1, {"720p": ["out_chunk_000.ts"]})), \
         patch.object(daemon_mod, "build_and_upload_hls_package", return_value={"master_url": "s3://hls/master.m3u8"}), \
         patch.object(daemon_mod, "get_all_chunk_timings", return_value={"0": {"duration": 2.5}}), \
         patch.object(daemon_mod, "record_job_profile") as mock_profile, \
         patch.object(daemon_mod, "complete_job_rollup"), \
         patch.object(daemon_mod, "mark_job_completed"):
        assert daemon_mod.reduce_job("job_meta") is True

    mock_profile.assert_called_once()
    _, meta_arg, _ = mock_profile.call_args.args
    assert meta_arg["resolution"] == "3840x2160"
    assert meta_arg["codec"] == "hevc"
    assert meta_arg["bits_per_pixel_frame"] == 0.145
    assert meta_arg["recommended_chunk_sec"] == 4


def test_reduce_job_handles_none_bits_per_pixel_frame_without_crashing():
    fake_summary = {
        "resolution": None,
        "codec": None,
        "bits_per_pixel_frame": None,
        "recommended_chunk_sec": None,
    }
    fake_redis = MagicMock()
    with patch.object(daemon_mod, "get_redis_client", return_value=fake_redis), \
         patch.object(daemon_mod, "get_job_progress", return_value={"total_chunks": 1}), \
         patch.object(daemon_mod, "get_job_summary", return_value=fake_summary), \
         patch.object(daemon_mod, "stitch_all_renditions", return_value=(1, {"720p": ["out_chunk_000.ts"]})), \
         patch.object(daemon_mod, "build_and_upload_hls_package", return_value={"master_url": "s3://hls/master.m3u8"}), \
         patch.object(daemon_mod, "get_all_chunk_timings", return_value={"0": {"duration": 2.5}}), \
         patch.object(daemon_mod, "record_job_profile") as mock_profile, \
         patch.object(daemon_mod, "complete_job_rollup"), \
         patch.object(daemon_mod, "mark_job_completed"):
        assert daemon_mod.reduce_job("job_none_meta") is True

    _, meta_arg, _ = mock_profile.call_args.args
    assert meta_arg["resolution"] == "1920x1080"
    assert meta_arg["codec"] == "h264"
    assert meta_arg["bits_per_pixel_frame"] == 0.08
    assert meta_arg["recommended_chunk_sec"] == 2


def test_get_system_telemetry_is_sync_def():
    assert not inspect.iscoroutinefunction(get_system_telemetry)


def test_telemetry_caches_snapshot_and_uses_spot_only_preemption_rate():
    import src.api.routes.telemetry as telemetry_mod

    telemetry_mod.invalidate_telemetry_cache()
    try:
        fake_r = FakeRedis()
        fake_r.ping = lambda: True
        fake_r.info = lambda section=None: {"used_memory_human": "1M", "connected_clients": 2}
        fake_r.hset("system:chaos", "total_preemptions", 4)
        fake_r.hset("system:stats", "spot_processed_chunks", 8)
        fake_r.hset("system:stats", "total_processed_chunks", 1000)

        with patch.object(telemetry_mod, "get_rabbitmq_connection", return_value=MagicMock()) as mock_rmq, \
             patch.object(telemetry_mod, "get_queue_depth", return_value=0), \
             patch.object(telemetry_mod, "get_redis_client", return_value=fake_r), \
             patch.object(telemetry_mod, "get_expected_chunk_duration", return_value=10.0), \
             patch("subprocess.run", return_value=MagicMock(returncode=0, stdout="")) as mock_docker:
            first = telemetry_mod.get_system_telemetry()
            second = telemetry_mod.get_system_telemetry()

        assert first == second
        assert first["provisioning"]["empirical_preemption_rate"] == 0.5
        assert first["provisioning"]["active_spot_workers"] == 0
        assert first["provisioning"]["active_ondemand_workers"] == 0
        mock_rmq.assert_called_once()
        mock_docker.assert_called_once()
    finally:
        telemetry_mod.invalidate_telemetry_cache()
