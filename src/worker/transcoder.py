"""
SplitStream Worker Transcoder.
Executes single-decode multi-resolution FFmpeg ABR ladder transcoding (H.264 / AAC / MPEG-TS)
with aspect-ratio/FPS preservation, aligned GOPs, VBV caps, and S3 upload.
"""

import os
import time
import subprocess
from src.core.config import ABR_TARGETS, DEFAULT_GOP_SEC, FALLBACK_FPS
from src.core.storage import upload_file


def _parse_target_height(resolution: str) -> int:
    """Extracts height from 'WxH' string (e.g. '1280x720' -> 720)."""
    text = str(resolution).strip().lower()
    if "x" in text:
        return int(text.split("x", 1)[1])
    if ":" in text:
        return int(text.split(":", 1)[1])
    return int(text.rstrip("p"))


def _vbv_caps(label: str, config: dict) -> tuple[str, str]:
    """Resolves VBV maxrate/bufsize from target config or ABR_TARGETS defaults."""
    defaults = ABR_TARGETS.get(label, {})
    maxrate = config.get("maxrate") or defaults.get("maxrate", "2800k")
    bufsize = config.get("bufsize") or defaults.get("bufsize", "5600k")
    return str(maxrate), str(bufsize)


def build_abr_ffmpeg_command(
    local_input: str,
    target_outputs: list[tuple[str, dict, str]],
    gop_frames: int = DEFAULT_GOP_SEC * FALLBACK_FPS,
) -> list[str]:
    """
    Builds a single-decode FFmpeg command producing 1 or more ABR MPEG-TS renditions
    with preserved aspect ratio (scale=-2:H), preserved source FPS, aligned GOPs, and VBV caps.
    """
    if not target_outputs:
        raise ValueError("target_outputs must contain at least one rendition")

    if len(target_outputs) == 1:
        _, cfg, _ = target_outputs[0]
        height = _parse_target_height(cfg["res"])
        filter_complex = f"[0:v]scale=-2:{height}[v0]"
    else:
        split_labels = "".join(f"[s{i}]" for i in range(len(target_outputs)))
        chains = [f"[0:v]split={len(target_outputs)}{split_labels}"]
        for i, (_, cfg, _) in enumerate(target_outputs):
            height = _parse_target_height(cfg["res"])
            chains.append(f"[s{i}]scale=-2:{height}[v{i}]")
        filter_complex = ";".join(chains)

    cmd = [
        "ffmpeg", "-y", "-protocol_whitelist", "file,pipe", "-fflags", "+genpts",
        "-i", local_input,
        "-filter_complex", filter_complex,
    ]
    gop = str(max(1, int(gop_frames)))
    for i, (label, cfg, local_out) in enumerate(target_outputs):
        maxrate, bufsize = _vbv_caps(label, cfg)
        cmd.extend([
            "-map", f"[v{i}]", "-map", "0:a?",
            "-c:v", "libx264", "-preset", "fast", "-crf", str(cfg["crf"]),
            "-g", gop, "-keyint_min", gop, "-sc_threshold", "0",
            "-maxrate", maxrate, "-bufsize", bufsize,
            "-video_track_timescale", "90000",
            "-c:a", "aac", "-ar", "48000",
            "-avoid_negative_ts", "make_zero",
            local_out,
        ])
    return cmd


def transcode_rendition(
    local_input: str,
    local_output: str,
    resolution: str,
    crf: str,
    fps: int = FALLBACK_FPS,
    label: str = "720p",
) -> bool:
    """Executes single-rendition FFmpeg ABR transcode into MPEG-TS (.ts) with diagnostics."""
    cmd = build_abr_ffmpeg_command(
        local_input=local_input,
        target_outputs=[(label, {"res": resolution, "crf": crf}, local_output)],
        gop_frames=max(1, int(round(float(fps) * DEFAULT_GOP_SEC))),
    )
    res = subprocess.run(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True)
    if res.returncode != 0:
        err_tail = (res.stderr or "").strip()[-500:]
        print(f" [TRANSCODER] [X] FFmpeg failed (rc={res.returncode}): {err_tail}", flush=True)
        return False
    return os.path.exists(local_output)


def transcode_chunk_to_abr(
    local_input: str,
    tmpdir: str,
    targets: dict,
    bucket_name: str,
    worker_name: str = "worker",
    fps: float = FALLBACK_FPS,
) -> tuple[bool, list]:
    """
    Transcodes a single chunk across all target ABR resolutions in one FFmpeg decode pass,
    uploading each rendered .ts segment directly to S3.
    """
    if not targets:
        return True, []

    target_outputs = [
        (label, config, os.path.join(tmpdir, f"out_{label}.ts"))
        for label, config in targets.items()
    ]
    gop_frames = max(1, int(round(float(fps) * DEFAULT_GOP_SEC)))
    cmd = build_abr_ffmpeg_command(local_input, target_outputs, gop_frames=gop_frames)

    encode_start = time.time()
    res = subprocess.run(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True)
    encode_elapsed = round(time.time() - encode_start, 2)

    if res.returncode != 0:
        err_tail = (res.stderr or "").strip()[-500:]
        print(f"   [{worker_name}] [X] FFmpeg ABR transcode failed (rc={res.returncode}): {err_tail}", flush=True)
        return False, []

    metrics = []
    per_rendition_encode = round(encode_elapsed / len(target_outputs), 2)
    for label, config, local_out in target_outputs:
        s3_out_key = config["s3_out_key"]
        if not os.path.exists(local_out):
            print(f"   [{worker_name}] [X] Expected FFmpeg output missing: {local_out}", flush=True)
            return False, metrics
        up_start = time.time()
        try:
            upload_file(local_out, s3_out_key, bucket_name=bucket_name)
            up_elapsed = round(time.time() - up_start, 2)
            print(f"   [{worker_name}] -> {label} ({config['res']}) done in {per_rendition_encode}s | S3 upload {up_elapsed}s", flush=True)
            metrics.append({
                "label": label,
                "resolution": config["res"],
                "encode_time": per_rendition_encode,
                "upload_time": up_elapsed,
                "s3_key": s3_out_key,
            })
        except Exception as up_err:
            print(f"   [{worker_name}] [X] S3 upload error for {s3_out_key}: {up_err}", flush=True)
            return False, metrics

    return True, metrics
