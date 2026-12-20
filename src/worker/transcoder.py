"""
SplitStream Worker Transcoder.
Executes multi-resolution FFmpeg ABR ladder transcoding (H.264 / AAC / MPEG-TS)
and uploads resulting segments to S3.
"""

import os
import time
import subprocess
from src.core.storage import upload_file


def transcode_rendition(
    local_input: str,
    local_output: str,
    resolution: str,
    crf: str,
    fps: int = 30,
) -> bool:
    """
    Executes FFmpeg single-rendition transcode for an ABR ladder tier into MPEG-TS (.ts).
    """
    cmd = [
        "ffmpeg", "-y", "-protocol_whitelist", "file,pipe", "-fflags", "+genpts", "-i", local_input,
        "-vf", f"scale={resolution},fps={fps}",
        "-c:v", "libx264", "-preset", "fast", "-crf", str(crf),
        "-video_track_timescale", "90000",
        "-c:a", "aac", "-ar", "48000",
        "-avoid_negative_ts", "make_zero",
        local_output,
    ]
    res_code = subprocess.run(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    return res_code.returncode == 0 and os.path.exists(local_output)


def transcode_chunk_to_abr(
    local_input: str,
    tmpdir: str,
    targets: dict,
    bucket_name: str,
    worker_name: str = "worker",
) -> tuple[bool, list]:
    """
    Transcodes a single chunk across all specified target resolutions in the ABR ladder,
    uploading each rendered .ts segment directly to S3.

    Returns:
        (all_successful, list_of_rendition_metrics)
    """
    metrics = []
    all_successful = True

    for label, config in targets.items():
        res_start_t = time.time()
        s3_out_key = config["s3_out_key"]
        res = config["res"]
        crf = config["crf"]
        local_out = os.path.join(tmpdir, f"out_{label}.ts")

        ok = transcode_rendition(local_input, local_out, res, crf)
        res_elapsed = round(time.time() - res_start_t, 2)

        if ok:
            up_start = time.time()
            try:
                upload_file(local_out, s3_out_key, bucket_name=bucket_name)
                up_elapsed = round(time.time() - up_start, 2)
                print(f"   [{worker_name}] -> {label} ({res}) done in {res_elapsed}s | S3 upload {up_elapsed}s", flush=True)
                metrics.append({
                    "label": label,
                    "resolution": res,
                    "encode_time": res_elapsed,
                    "upload_time": up_elapsed,
                    "s3_key": s3_out_key,
                })
            except Exception as up_err:
                print(f"   [{worker_name}] [X] S3 upload error for {s3_out_key}: {up_err}", flush=True)
                all_successful = False
                break
        else:
            print(f"   [{worker_name}] [X] FFmpeg transcoding failed on {label} ({res})!", flush=True)
            all_successful = False
            break

    return all_successful, metrics
