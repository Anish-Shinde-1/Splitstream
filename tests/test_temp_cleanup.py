"""Unit tests for sync FastAPI route handlers and temporary directory cleanup (#11)."""

import inspect
import os
import sys
from unittest.mock import MagicMock, patch
from fastapi.testclient import TestClient

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from src.api.main import app
from src.api.routes import auth as auth_routes
from src.api.routes import jobs as jobs_routes
from src.api.routes import media as media_routes
from src.scatter.splitter import run_scatter_pipeline

client = TestClient(app, raise_server_exceptions=False)


def test_blocking_route_handlers_are_sync_def():
    for fn in (
        auth_routes.list_registered_users,
        auth_routes.login_user,
        auth_routes.update_subscription_tier,
        jobs_routes.request_s3_upload,
        jobs_routes.trigger_s3_job,
        jobs_routes.upload_direct,
        jobs_routes.trigger_sample_benchmark,
        jobs_routes.get_job_status,
        jobs_routes.stream_hls_resource,
        jobs_routes.download_final_mp4,
        media_routes.probe_media,
        media_routes.probe_uploaded_file,
    ):
        assert not inspect.iscoroutinefunction(fn), f"{fn.__name__} must be sync def"


def test_scatter_pipeline_cleans_temp_ingest_dir_on_success(tmp_path):
    temp_dir = tmp_path / "splitstream_s3_ingest_success"
    temp_dir.mkdir()

    fake_engine = MagicMock()
    fake_engine.evaluate_video.return_value = {
        "processing_mode": "micro_chunk_scatter",
        "mode_confidence": 0.9,
        "recommended_chunk_sec": 4,
        "compute_score": 5.0,
        "target_queue": "free_queue",
        "routing_key": "video.free",
    }
    fake_meta = {
        "width": 1280,
        "height": 720,
        "resolution": "1280x720",
        "fps": 30.0,
        "duration": 60.0,
        "bitrate_kbps": 2000.0,
        "bits_per_pixel_frame": 0.08,
    }

    with patch("src.scatter.splitter.ensure_bucket_exists"), \
         patch("src.scatter.splitter.tempfile.mkdtemp", return_value=str(temp_dir)), \
         patch("src.scatter.splitter.download_file"), \
         patch("src.scatter.splitter.extract_video_metadata", return_value=fake_meta), \
         patch("src.scatter.splitter.get_user_by_email", return_value={"subscription_tier": "free"}), \
         patch("src.scatter.splitter.DecisionEngine", return_value=fake_engine), \
         patch("src.scatter.splitter.create_job"), \
         patch("src.scatter.splitter.log_metadata"), \
         patch("src.scatter.splitter.slice_video", return_value=["chunk_000.mp4"]), \
         patch("src.scatter.splitter.init_job"), \
         patch("src.scatter.splitter.upload_chunks_to_s3"), \
         patch("src.scatter.splitter.dispatch_transcode_tasks"):
        run_scatter_pipeline(s3_key="raw/job_1/input.mp4", job_id="job_1")

    assert not temp_dir.exists()


def test_scatter_pipeline_cleans_temp_ingest_dir_on_exception(tmp_path):
    temp_dir = tmp_path / "splitstream_s3_ingest_error"
    temp_dir.mkdir()

    with patch("src.scatter.splitter.ensure_bucket_exists"), \
         patch("src.scatter.splitter.tempfile.mkdtemp", return_value=str(temp_dir)), \
         patch("src.scatter.splitter.download_file", side_effect=RuntimeError("S3 boom")):
        try:
            run_scatter_pipeline(s3_key="raw/job_2/input.mp4", job_id="job_2")
            assert False, "Expected RuntimeError"
        except RuntimeError as exc:
            assert "S3 boom" in str(exc)

    assert not temp_dir.exists()


def test_run_scatter_background_cleans_upload_dir_on_success_and_error(tmp_path):
    ok_dir = tmp_path / "upload_ok"
    ok_dir.mkdir()
    with patch("src.api.routes.jobs.run_scatter_pipeline"):
        jobs_routes._run_scatter_background(video_path="a.mp4", job_id="job_ok", cleanup_dir=str(ok_dir))
    assert not ok_dir.exists()

    err_dir = tmp_path / "upload_err"
    err_dir.mkdir()
    with patch("src.api.routes.jobs.run_scatter_pipeline", side_effect=RuntimeError("fail")), \
         patch("src.api.routes.jobs.get_redis_client", side_effect=RuntimeError("no redis")):
        jobs_routes._run_scatter_background(video_path="b.mp4", job_id="job_err", cleanup_dir=str(err_dir))
    assert not err_dir.exists()


def test_upload_direct_cleans_temp_dir_if_copy_fails(tmp_path):
    temp_dir = tmp_path / "upload_copy_fail"
    temp_dir.mkdir()

    with patch("src.api.routes.jobs.get_user_by_email", return_value={"subscription_tier": "free"}), \
         patch("src.api.routes.jobs.tempfile.mkdtemp", return_value=str(temp_dir)), \
         patch("src.api.routes.jobs.shutil.copyfileobj", side_effect=OSError("disk full")):
        resp = client.post(
            "/api/v1/jobs/upload",
            data={"user_email": "bob@example.com"},
            files={"file": ("clip.mp4", b"fake-bytes", "video/mp4")},
        )

    assert resp.status_code == 500
    assert not temp_dir.exists()


def test_upload_direct_passes_cleanup_dir_to_background_task(tmp_path):
    temp_dir = tmp_path / "upload_bg_cleanup"
    temp_dir.mkdir()
    captured = {}

    def fake_bg(**kwargs):
        captured.update(kwargs)

    with patch("src.api.routes.jobs.get_user_by_email", return_value={"subscription_tier": "free"}), \
         patch("src.api.routes.jobs.tempfile.mkdtemp", return_value=str(temp_dir)), \
         patch("src.api.routes.jobs._run_scatter_background", side_effect=fake_bg):
        resp = client.post(
            "/api/v1/jobs/upload",
            data={"user_email": "bob@example.com"},
            files={"file": ("clip.mp4", b"fake-bytes", "video/mp4")},
        )

    assert resp.status_code == 200
    assert captured["cleanup_dir"] == str(temp_dir)
