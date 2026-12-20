"""Unit tests for FFmpeg command correctness across transcoder, slicer, and stitcher (#54)."""

import os
import subprocess
import sys
from types import SimpleNamespace
from unittest.mock import patch

import pytest

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

import src.gather.stitcher as stitcher_mod
import src.scatter.slicer as slicer_mod
from src.worker.transcoder import build_abr_ffmpeg_command


def test_transcoder_sets_yuv420p_and_omits_mp4_only_timescale():
    cmd = build_abr_ffmpeg_command(
        "/tmp/in.mp4",
        [
            ("1080p", {"res": "1920x1080", "crf": "21"}, "/tmp/out_1080p.ts"),
            ("720p", {"res": "1280x720", "crf": "23"}, "/tmp/out_720p.ts"),
        ],
        gop_frames=48,
    )
    pix_fmt_indices = [i for i, tok in enumerate(cmd) if tok == "-pix_fmt"]
    assert len(pix_fmt_indices) == 2
    assert all(cmd[i + 1] == "yuv420p" for i in pix_fmt_indices)
    assert "-video_track_timescale" not in cmd


def test_slicer_maps_primary_video_and_optional_audio_and_sorts_numerically(tmp_path):
    captured = {}

    def fake_run(cmd, **kwargs):
        captured["cmd"] = cmd
        captured["kwargs"] = kwargs
        # Create chunks including >=1000 where lexicographical sort would misorder
        for name in ("chunk_1000.mp4", "chunk_002.mp4", "chunk_999.mp4", "chunk_000.mp4", "chunk_1001.mp4"):
            (tmp_path / name).write_bytes(b"mp4")
        return SimpleNamespace(returncode=0, stderr="")

    with patch.object(slicer_mod.subprocess, "run", side_effect=fake_run):
        chunks = slicer_mod.slice_video("input.mov", 4, str(tmp_path))

    cmd = captured["cmd"]
    map_pairs = [(cmd[i], cmd[i + 1]) for i in range(len(cmd) - 1) if cmd[i] == "-map"]
    assert map_pairs == [("-map", "0:v:0"), ("-map", "0:a:0?")]
    assert captured["kwargs"]["stderr"] == subprocess.PIPE
    assert captured["kwargs"]["text"] is True
    assert chunks == [
        "chunk_000.mp4",
        "chunk_002.mp4",
        "chunk_999.mp4",
        "chunk_1000.mp4",
        "chunk_1001.mp4",
    ]


def test_slicer_includes_stderr_tail_on_ffmpeg_failure(tmp_path):
    fake_res = SimpleNamespace(returncode=1, stderr="Unsupported codec for output stream tmcd")
    with patch.object(slicer_mod.subprocess, "run", return_value=fake_res):
        with pytest.raises(RuntimeError, match="Unsupported codec for output stream tmcd"):
            slicer_mod.slice_video("bad.mov", 2, str(tmp_path))


def test_stitcher_uses_faststart_and_logs_stderr_on_failure(tmp_path, capsys):
    s3_keys = ["processed/job_fs/720p/out_chunk_000.ts"]
    captured = {}

    def fake_download(key, local_path, bucket_name=None):
        os.makedirs(os.path.dirname(local_path), exist_ok=True)
        with open(local_path, "wb") as f:
            f.write(b"ts")

    def fake_run_ok(cmd, **kwargs):
        captured["cmd"] = cmd
        captured["kwargs"] = kwargs
        with open(cmd[-1], "wb") as f:
            f.write(b"mp4")
        return SimpleNamespace(returncode=0, stderr="")

    with patch.object(stitcher_mod, "list_objects", return_value=s3_keys), \
         patch.object(stitcher_mod, "download_file", side_effect=fake_download), \
         patch.object(stitcher_mod, "upload_file"), \
         patch.object(stitcher_mod.subprocess, "run", side_effect=fake_run_ok):
        ok, _ = stitcher_mod.stitch_rendition(
            job_id="job_fs",
            resolution="720p",
            tmp_parent_dir=str(tmp_path / "work"),
            local_final_dir=str(tmp_path / "final"),
            expected_chunks=1,
        )

    assert ok is True
    cmd = captured["cmd"]
    mf_idx = cmd.index("-movflags")
    assert cmd[mf_idx + 1] == "+faststart"
    assert captured["kwargs"]["stderr"] == subprocess.PIPE
    assert captured["kwargs"]["text"] is True

    # Verify stderr tail is logged on failure
    fake_fail = SimpleNamespace(returncode=1, stderr="moov atom cannot be moved: disk full")
    with patch.object(stitcher_mod, "list_objects", return_value=s3_keys), \
         patch.object(stitcher_mod, "download_file", side_effect=fake_download), \
         patch.object(stitcher_mod.subprocess, "run", return_value=fake_fail):
        ok_fail, _ = stitcher_mod.stitch_rendition(
            job_id="job_fs",
            resolution="720p",
            tmp_parent_dir=str(tmp_path / "work2"),
            local_final_dir=str(tmp_path / "final2"),
            expected_chunks=1,
        )

    assert ok_fail is False
    assert "moov atom cannot be moved: disk full" in capsys.readouterr().out
