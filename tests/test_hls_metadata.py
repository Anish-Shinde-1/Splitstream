"""Unit tests for real HLS chunk_sec/fps metadata propagation and streaming MP4 fallback (#54)."""

import os
import sys
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

import src.core.database as db_mod
import src.gather.daemon as daemon_mod
import src.gather.hls as hls_mod


def test_get_job_summary_selects_fps():
    mock_cur = MagicMock()
    mock_cur.fetchone.return_value = {"job_id": "job_fps", "fps": 23.976, "recommended_chunk_sec": 4}
    mock_conn = MagicMock()
    mock_conn.cursor.return_value.__enter__.return_value = mock_cur

    with patch.object(db_mod, "get_db_connection", return_value=mock_conn):
        row = db_mod.get_job_summary("job_fps")

    assert row["fps"] == 23.976
    sql = mock_cur.execute.call_args.args[0]
    assert "m.fps" in sql


def test_reduce_job_passes_real_chunk_sec_and_fps_to_hls():
    fake_redis = MagicMock()
    fake_progress = {"total_chunks": 4, "recommended_chunk_sec": 6}
    fake_summary = {"recommended_chunk_sec": 6, "fps": 24.0, "codec": "h264", "resolution": "1920x1080"}

    with patch.object(daemon_mod, "get_redis_client", return_value=fake_redis), \
         patch.object(daemon_mod, "get_job_progress", return_value=fake_progress), \
         patch.object(daemon_mod, "get_job_summary", return_value=fake_summary), \
         patch.object(daemon_mod, "stitch_all_renditions", return_value=(1, {"720p": ["out_chunk_000.ts"]})), \
         patch.object(daemon_mod, "build_and_upload_hls_package", return_value={"master_url": "s3://hls/master.m3u8"}) as mock_hls, \
         patch.object(daemon_mod, "get_all_chunk_timings", return_value={}), \
         patch.object(daemon_mod, "record_job_profile"), \
         patch.object(daemon_mod, "complete_job_rollup"), \
         patch.object(daemon_mod, "mark_job_completed"):
        assert daemon_mod.reduce_job("job_real_hls") is True

    assert mock_hls.call_args.kwargs["chunk_sec"] == 6.0
    assert mock_hls.call_args.kwargs["fps"] == 24.0


def test_reduce_job_falls_back_to_progress_chunk_sec_and_default_fps():
    fake_redis = MagicMock()
    fake_progress = {"total_chunks": 2, "recommended_chunk_sec": 4}

    with patch.object(daemon_mod, "get_redis_client", return_value=fake_redis), \
         patch.object(daemon_mod, "get_job_progress", return_value=fake_progress), \
         patch.object(daemon_mod, "get_job_summary", return_value={}), \
         patch.object(daemon_mod, "stitch_all_renditions", return_value=(1, {"720p": ["out_chunk_000.ts"]})), \
         patch.object(daemon_mod, "build_and_upload_hls_package", return_value={"master_url": "s3://hls/master.m3u8"}) as mock_hls, \
         patch.object(daemon_mod, "get_all_chunk_timings", return_value={}), \
         patch.object(daemon_mod, "record_job_profile"), \
         patch.object(daemon_mod, "complete_job_rollup"), \
         patch.object(daemon_mod, "mark_job_completed"):
        assert daemon_mod.reduce_job("job_fallback_hls") is True

    assert mock_hls.call_args.kwargs["chunk_sec"] == 4.0
    assert mock_hls.call_args.kwargs["fps"] == 30.0


def test_hls_package_streams_mp4_via_download_file_and_writes_real_fps_and_chunk_sec(tmp_path):
    final_dir = tmp_path / "final"
    hls_dir = final_dir / "hls"
    captured_cmds = []

    def fake_download(s3_key, local_path, bucket_name=None):
        os.makedirs(os.path.dirname(local_path), exist_ok=True)
        with open(local_path, "wb") as f:
            f.write(b"streamed-mp4")

    def fake_run(cmd, **kwargs):
        captured_cmds.append(cmd)
        playlist_path = cmd[-1]
        with open(playlist_path, "w", encoding="utf-8") as f:
            f.write("#EXTM3U\n#EXT-X-ENDLIST\n")
        return SimpleNamespace(returncode=0, stderr="")

    with patch.object(hls_mod, "download_file", side_effect=fake_download) as mock_dl, \
         patch.object(hls_mod, "upload_file"), \
         patch("src.core.storage.get_object_bytes", side_effect=AssertionError("must not buffer MP4 in RAM")), \
         patch("subprocess.run", side_effect=fake_run):
        result = hls_mod.build_and_upload_hls_package(
            job_id="job_stream_hls",
            segments_by_res={"720p": ["out_chunk_000.ts"]},
            chunk_sec=6.0,
            fps=59.94,
            local_output_dir=str(hls_dir),
            local_final_dir=str(final_dir),
            bucket_name="splitstream",
        )

    mock_dl.assert_called_once_with(
        "final/job_stream_hls/final_output_720p.mp4",
        os.path.join(str(final_dir), "final_output_720p.mp4"),
        bucket_name="splitstream",
    )
    assert len(captured_cmds) == 1
    cmd = captured_cmds[0]
    assert cmd[cmd.index("-hls_time") + 1] == "6.0"

    master_content = (hls_dir / "master.m3u8").read_text(encoding="utf-8")
    assert "FRAME-RATE=59.940" in master_content
    assert result["master_key"] == "hls/job_stream_hls/master.m3u8"
