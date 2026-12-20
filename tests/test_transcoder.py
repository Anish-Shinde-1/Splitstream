"""Unit tests for single-decode ABR FFmpeg transcoder (#13)."""

import os
import sys
from unittest.mock import MagicMock, patch

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from src.worker.transcoder import build_abr_ffmpeg_command, transcode_chunk_to_abr


def test_build_abr_command_single_rendition_preserves_aspect_and_fps():
    cmd = build_abr_ffmpeg_command(
        "/tmp/in.mp4",
        [("720p", {"res": "1280x720", "crf": "23"}, "/tmp/out_720p.ts")],
        gop_frames=48,
    )
    assert cmd[cmd.index("-protocol_whitelist") + 1] == "file,pipe"
    fc = cmd[cmd.index("-filter_complex") + 1]
    assert fc == "[0:v]scale=-2:720[v0]"
    assert "fps=" not in fc
    assert cmd[cmd.index("-g") + 1] == "48"
    assert cmd[cmd.index("-keyint_min") + 1] == "48"
    assert cmd[cmd.index("-sc_threshold") + 1] == "0"
    assert cmd[cmd.index("-maxrate") + 1] == "2800k"
    assert cmd[cmd.index("-bufsize") + 1] == "5600k"
    assert cmd[-1] == "/tmp/out_720p.ts"


def test_build_abr_command_multi_rendition_uses_single_decode_split():
    cmd = build_abr_ffmpeg_command(
        "/tmp/in.mp4",
        [
            ("1080p", {"res": "1920x1080", "crf": "21"}, "/tmp/out_1080p.ts"),
            ("720p", {"res": "1280x720", "crf": "23"}, "/tmp/out_720p.ts"),
            ("480p", {"res": "856x480", "crf": "25"}, "/tmp/out_480p.ts"),
        ],
        gop_frames=60,
    )
    fc = cmd[cmd.index("-filter_complex") + 1]
    assert "[0:v]split=3[s0][s1][s2]" in fc
    assert "[s0]scale=-2:1080[v0]" in fc
    assert "[s1]scale=-2:720[v1]" in fc
    assert "[s2]scale=-2:480[v2]" in fc
    assert cmd.count("-i") == 1
    assert cmd.count("-sc_threshold") == 3
    assert cmd.count("-maxrate") == 3


def test_transcode_chunk_to_abr_invokes_ffmpeg_once_and_uploads_all(tmp_path):
    targets = {
        "720p": {"res": "1280x720", "crf": "23", "s3_out_key": "processed/j1/720p/out_chunk_000.ts"},
        "480p": {"res": "856x480", "crf": "25", "s3_out_key": "processed/j1/480p/out_chunk_000.ts"},
    }
    for label in targets:
        (tmp_path / f"out_{label}.ts").write_bytes(b"ts")

    fake_res = MagicMock(returncode=0, stderr="")
    with patch("src.worker.transcoder.subprocess.run", return_value=fake_res) as mock_run, \
         patch("src.worker.transcoder.upload_file") as mock_upload:
        ok, metrics = transcode_chunk_to_abr("in.mp4", str(tmp_path), targets, bucket_name="splitstream")

    assert ok is True
    mock_run.assert_called_once()
    assert mock_run.call_args.kwargs["stderr"] == -1  # subprocess.PIPE
    assert mock_upload.call_count == 2
    assert [m["s3_key"] for m in metrics] == [
        "processed/j1/720p/out_chunk_000.ts",
        "processed/j1/480p/out_chunk_000.ts",
    ]


def test_transcode_chunk_to_abr_logs_stderr_on_failure(tmp_path, capsys):
    targets = {"720p": {"res": "1280x720", "crf": "23", "s3_out_key": "processed/j1/720p/out_chunk_000.ts"}}
    fake_res = MagicMock(returncode=1, stderr="Invalid data found when processing input")
    with patch("src.worker.transcoder.subprocess.run", return_value=fake_res):
        ok, metrics = transcode_chunk_to_abr("bad.mp4", str(tmp_path), targets, bucket_name="splitstream")

    assert ok is False and metrics == []
    assert "Invalid data found when processing input" in capsys.readouterr().out


def test_dispatcher_publishes_source_fps_and_worker_forwards_to_transcoder():
    import json
    from types import SimpleNamespace
    import src.scatter.dispatcher as disp_mod
    import src.worker.worker as worker_mod

    published = []
    mock_ch = MagicMock()
    mock_ch.basic_publish.side_effect = lambda **kw: published.append(json.loads(kw["body"]))
    mock_conn = MagicMock()
    mock_conn.channel.return_value = mock_ch

    with patch.object(disp_mod, "get_rabbitmq_connection", return_value=mock_conn), \
         patch.object(disp_mod, "setup_queue_topology"):
        disp_mod.dispatch_transcode_tasks(
            job_id="job_fps",
            chunk_files=["chunk_000.mp4"],
            total_chunks=1,
            sla_tier="premium",
            routing_key="transcode.premium",
            target_resolutions=["720p"],
            source_fps=24.0,
        )

    assert len(published) == 1
    assert published[0]["fps"] == 24.0

    ch = MagicMock()
    method = SimpleNamespace(delivery_tag=9, routing_key="transcode.premium", redelivered=False)
    captured_fps = []

    def fake_transcode(**kwargs):
        captured_fps.append(kwargs["fps"])
        return True, []

    cb = worker_mod.create_callback(redis_client=MagicMock(), heartbeat_interval=0.05)
    with patch.object(worker_mod, "should_trigger_preemption", return_value=False), \
         patch.object(worker_mod, "download_file"), \
         patch.object(worker_mod, "transcode_chunk_to_abr", side_effect=fake_transcode), \
         patch.object(worker_mod, "record_chunk_complete", return_value=(1, True)):
        cb(ch, method, SimpleNamespace(), json.dumps(published[0]).encode("utf-8"))

    assert captured_fps == [24.0]
    ch.basic_ack.assert_called_once_with(delivery_tag=9)
