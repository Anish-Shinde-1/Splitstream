"""Unit tests for monolithic_direct bypass and unified {2, 4, 6}s chunk durations (#12)."""

import os
import sys
from unittest.mock import MagicMock, patch

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from src.intelligence.classifier import ALLOWED_CHUNK_SECS, normalize_chunk_sec
from src.scatter.splitter import run_scatter_pipeline
from src.api.routes.media import analyze_video_and_generate_recommendations


def _fake_meta():
    return {
        "width": 1280,
        "height": 720,
        "resolution": "1280x720",
        "pixel_count": 921600,
        "fps": 30.0,
        "duration": 12.0,
        "bitrate": 2000000,
        "bitrate_kbps": 2000.0,
        "file_size": 3000000,
        "file_size_mb": 2.86,
        "codec": "h264",
        "bits_per_pixel_frame": 0.08,
    }


def test_normalize_chunk_sec_unifies_to_2_4_6():
    assert ALLOWED_CHUNK_SECS == (2, 4, 6)
    assert normalize_chunk_sec(1) == 2
    assert normalize_chunk_sec(2) == 2
    assert normalize_chunk_sec(4) == 4
    assert normalize_chunk_sec(5) == 4
    assert normalize_chunk_sec(6) == 6
    assert normalize_chunk_sec(10) == 6


def test_monolithic_direct_bypasses_slice_video_and_dispatches_single_chunk(tmp_path):
    video = tmp_path / "short.mp4"
    video.write_bytes(b"fake-video-data")

    fake_engine = MagicMock()
    fake_engine.evaluate_video.return_value = {
        "processing_mode": "monolithic_direct",
        "mode_confidence": 0.98,
        "recommended_chunk_sec": 5,
        "compute_score": 2.0,
        "target_queue": "free_queue",
        "routing_key": "transcode.free",
    }

    with patch("src.scatter.splitter.ensure_bucket_exists"), \
         patch("src.scatter.splitter.upload_file"), \
         patch("src.scatter.splitter.extract_video_metadata", return_value=_fake_meta()), \
         patch("src.scatter.splitter.get_user_by_email", return_value={"subscription_tier": "free"}), \
         patch("src.scatter.splitter.DecisionEngine", return_value=fake_engine), \
         patch("src.scatter.splitter.create_job"), \
         patch("src.scatter.splitter.log_metadata") as mock_log_meta, \
         patch("src.scatter.splitter.slice_video") as mock_slice, \
         patch("src.scatter.splitter.init_job") as mock_init_job, \
         patch("src.scatter.splitter.upload_chunks_to_s3") as mock_upload_chunks, \
         patch("src.scatter.splitter.dispatch_transcode_tasks") as mock_dispatch:
        run_scatter_pipeline(video_path=str(video), job_id="job_mono")

    mock_slice.assert_not_called()
    assert mock_log_meta.call_args.kwargs["recommended_chunk_sec"] == 4
    assert mock_init_job.call_args.kwargs["total_chunks"] == 1
    assert mock_init_job.call_args.kwargs["recommended_chunk_sec"] == 4
    assert mock_upload_chunks.call_args.args[0] == ["chunk_000.mp4"]
    assert mock_dispatch.call_args.kwargs["chunk_files"] == ["chunk_000.mp4"]
    assert mock_dispatch.call_args.kwargs["total_chunks"] == 1


def test_micro_chunk_scatter_invokes_slice_video(tmp_path):
    video = tmp_path / "long.mp4"
    video.write_bytes(b"fake-video-data")

    fake_engine = MagicMock()
    fake_engine.evaluate_video.return_value = {
        "processing_mode": "micro_chunk_scatter",
        "mode_confidence": 0.95,
        "recommended_chunk_sec": 10,
        "compute_score": 7.5,
        "target_queue": "free_queue",
        "routing_key": "transcode.free",
    }

    with patch("src.scatter.splitter.ensure_bucket_exists"), \
         patch("src.scatter.splitter.upload_file"), \
         patch("src.scatter.splitter.extract_video_metadata", return_value=_fake_meta()), \
         patch("src.scatter.splitter.get_user_by_email", return_value={"subscription_tier": "free"}), \
         patch("src.scatter.splitter.DecisionEngine", return_value=fake_engine), \
         patch("src.scatter.splitter.create_job"), \
         patch("src.scatter.splitter.log_metadata"), \
         patch("src.scatter.splitter.slice_video", return_value=["chunk_000.mp4", "chunk_001.mp4"]) as mock_slice, \
         patch("src.scatter.splitter.init_job") as mock_init_job, \
         patch("src.scatter.splitter.upload_chunks_to_s3"), \
         patch("src.scatter.splitter.dispatch_transcode_tasks") as mock_dispatch:
        run_scatter_pipeline(video_path=str(video), job_id="job_scatter")

    mock_slice.assert_called_once()
    assert mock_slice.call_args.args[1] == 6
    assert mock_init_job.call_args.kwargs["total_chunks"] == 2
    assert mock_dispatch.call_args.kwargs["total_chunks"] == 2


def test_media_probe_recommendations_normalize_chunk_sec(tmp_path):
    video = tmp_path / "sample.mp4"
    video.write_bytes(b"")

    fake_engine = MagicMock()
    fake_engine.evaluate_video.return_value = {
        "processing_mode": "micro_chunk_scatter",
        "recommended_chunk_sec": 10,
        "compute_score": 6.0,
        "mode_confidence": 0.9,
    }

    with patch("src.api.routes.media.extract_video_metadata", return_value=_fake_meta()), \
         patch("src.api.routes.media.get_user_by_email", return_value={"subscription_tier": "free"}), \
         patch("src.api.routes.media.DecisionEngine", return_value=fake_engine):
        result = analyze_video_and_generate_recommendations(str(video))

    assert result["recommendations"]["recommended_chunk_sec"] in ALLOWED_CHUNK_SECS
    assert result["recommendations"]["recommended_chunk_sec"] == 6
