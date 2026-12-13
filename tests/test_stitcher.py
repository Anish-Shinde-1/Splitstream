"""Unit tests for Gather Stitcher chunk completeness verification (#5)."""

import os
import sys
from types import SimpleNamespace
from unittest.mock import patch

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

import src.gather.stitcher as stitcher_mod
import src.gather.daemon as daemon_mod


def test_stitch_rendition_rejects_missing_or_noncontiguous_chunks(tmp_path):
    # Gap: chunk 0 and chunk 2 present, chunk 1 missing (expected 3)
    s3_keys = [
        "processed/job_1/720p/out_chunk_000.ts",
        "processed/job_1/720p/out_chunk_002.ts",
    ]
    with patch.object(stitcher_mod, "list_objects", return_value=s3_keys), \
         patch.object(stitcher_mod, "download_file") as mock_dl, \
         patch.object(stitcher_mod.subprocess, "run") as mock_run:
        ok, segs = stitcher_mod.stitch_rendition(
            job_id="job_1",
            resolution="720p",
            tmp_parent_dir=str(tmp_path / "tmp"),
            local_final_dir=str(tmp_path / "final"),
            expected_chunks=3,
        )

    assert ok is False
    assert segs == []
    mock_dl.assert_not_called()
    mock_run.assert_not_called()


def test_stitch_rendition_accepts_contiguous_chunks(tmp_path):
    s3_keys = [
        "processed/job_1/720p/out_chunk_001.ts",
        "processed/job_1/720p/out_chunk_000.ts",
    ]

    def fake_download(key, local_path, bucket_name=None):
        os.makedirs(os.path.dirname(local_path), exist_ok=True)
        with open(local_path, "wb") as f:
            f.write(b"ts-data")

    def fake_run(cmd, **kwargs):
        out_mp4 = cmd[-1]
        with open(out_mp4, "wb") as f:
            f.write(b"mp4-data")
        return SimpleNamespace(returncode=0)

    final_dir = tmp_path / "final"
    final_dir.mkdir()
    with patch.object(stitcher_mod, "list_objects", return_value=s3_keys), \
         patch.object(stitcher_mod, "download_file", side_effect=fake_download), \
         patch.object(stitcher_mod, "upload_file") as mock_upload, \
         patch.object(stitcher_mod.subprocess, "run", side_effect=fake_run):
        ok, segs = stitcher_mod.stitch_rendition(
            job_id="job_1",
            resolution="720p",
            tmp_parent_dir=str(tmp_path / "tmp"),
            local_final_dir=str(final_dir),
            expected_chunks=2,
        )

    assert ok is True
    assert segs == ["out_chunk_000.ts", "out_chunk_001.ts"]
    mock_upload.assert_called_once()


def test_reduce_job_returns_false_without_marking_complete_when_incomplete():
    with patch.object(daemon_mod, "get_redis_client"), \
         patch.object(daemon_mod, "get_job_progress", return_value={"total_chunks": 3}), \
         patch.object(daemon_mod, "get_job_summary", return_value={"total_chunks": 3}), \
         patch.object(daemon_mod, "stitch_all_renditions", return_value=(0, {})) as mock_stitch, \
         patch.object(daemon_mod, "complete_job_rollup") as mock_rollup, \
         patch.object(daemon_mod, "mark_job_completed") as mock_mark:
        result = daemon_mod.reduce_job("job_incomplete")

    assert result is False
    mock_stitch.assert_called_once()
    assert mock_stitch.call_args.kwargs["expected_chunks"] == 3
    mock_rollup.assert_not_called()
    mock_mark.assert_not_called()


def test_stitch_all_renditions_rejects_when_any_present_rendition_is_incomplete(tmp_path):
    # 720p is complete (2/2), 1080p is incomplete (1/2), 480p was not requested (0)
    def fake_list(prefix="", bucket_name=None):
        if "/1080p/" in prefix:
            return ["processed/job_mix/1080p/out_chunk_000.ts"]
        if "/720p/" in prefix:
            return [
                "processed/job_mix/720p/out_chunk_000.ts",
                "processed/job_mix/720p/out_chunk_001.ts",
            ]
        return []

    def fake_download(key, local_path, bucket_name=None):
        os.makedirs(os.path.dirname(local_path), exist_ok=True)
        with open(local_path, "wb") as f:
            f.write(b"ts-data")

    def fake_run(cmd, **kwargs):
        with open(cmd[-1], "wb") as f:
            f.write(b"mp4-data")
        return SimpleNamespace(returncode=0)

    with patch.object(stitcher_mod, "list_objects", side_effect=fake_list), \
         patch.object(stitcher_mod, "download_file", side_effect=fake_download), \
         patch.object(stitcher_mod, "upload_file"), \
         patch.object(stitcher_mod.subprocess, "run", side_effect=fake_run):
        merged_count, segments = stitcher_mod.stitch_all_renditions(
            job_id="job_mix",
            local_final_dir=str(tmp_path / "final"),
            resolutions=["1080p", "720p", "480p"],
            expected_chunks=2,
        )

    assert merged_count == 0
    assert segments == {}


def test_stitch_rendition_streams_copy_with_shutil(tmp_path):
    s3_keys = ["processed/job_2/720p/out_chunk_000.ts"]

    def fake_download(key, local_path, bucket_name=None):
        os.makedirs(os.path.dirname(local_path), exist_ok=True)
        with open(local_path, "wb") as f:
            f.write(b"ts-data")

    def fake_run(cmd, **kwargs):
        with open(cmd[-1], "wb") as f:
            f.write(b"streamed-mp4")
        return SimpleNamespace(returncode=0)

    final_dir = tmp_path / "final"
    with patch.object(stitcher_mod, "list_objects", return_value=s3_keys), \
         patch.object(stitcher_mod, "download_file", side_effect=fake_download), \
         patch.object(stitcher_mod, "upload_file"), \
         patch.object(stitcher_mod.subprocess, "run", side_effect=fake_run), \
         patch.object(stitcher_mod.shutil, "copyfile", wraps=stitcher_mod.shutil.copyfile) as mock_copy:
        ok, segs = stitcher_mod.stitch_rendition(
            job_id="job_2",
            resolution="720p",
            tmp_parent_dir=str(tmp_path / "tmp"),
            local_final_dir=str(final_dir),
            expected_chunks=1,
        )

    assert ok is True
    assert segs == ["out_chunk_000.ts"]
    mock_copy.assert_called_once()
    assert (final_dir / "final_output_720p.mp4").read_bytes() == b"streamed-mp4"
