"""
SplitStream Video Stitcher & Assembler.
Downloads distributed MPEG-TS chunks from S3 and concatenates them into MP4 renditions via FFmpeg.
"""

import os
import re
import shutil
import time
import subprocess
import tempfile

from src.core.config import DEFAULT_BUCKET, RESOLUTIONS
from src.core.storage import list_objects, download_file, upload_file


def get_chunk_index(filename: str) -> int:
    """Extracts the numerical chunk index from a segment filename."""
    numbers = re.findall(r"\d+", filename)
    return int(numbers[-1]) if numbers else 0


def stitch_rendition(
    job_id: str,
    resolution: str,
    tmp_parent_dir: str,
    local_final_dir: str,
    bucket_name: str = DEFAULT_BUCKET,
    expected_chunks: int = None,
    incomplete_out: list = None,
    require_present: bool = False,
) -> tuple[bool, list]:
    """
    Stitches all available .ts chunks for a specific resolution into an MP4 rendition.
    Returns (success, list_of_segment_filenames).
    """
    prefix = f"processed/{job_id}/{resolution}/"
    s3_keys = list_objects(prefix=prefix, bucket_name=bucket_name)
    ts_keys = [k for k in s3_keys if k.endswith(".ts")]
    if not ts_keys:
        if require_present:
            print(
                f" [X] [{job_id}] {resolution} missing: expected {expected_chunks or '?'} chunks but found 0",
                flush=True,
            )
            if incomplete_out is not None:
                incomplete_out.append(resolution)
        return False, []

    ts_keys.sort(key=lambda k: get_chunk_index(os.path.basename(k)))
    if expected_chunks is not None and expected_chunks > 0:
        indices = [get_chunk_index(os.path.basename(k)) for k in ts_keys]
        if len(ts_keys) != expected_chunks or indices != list(range(expected_chunks)):
            print(
                f" [X] [{job_id}] {resolution} incomplete: found {len(ts_keys)}/{expected_chunks} contiguous chunks {indices}",
                flush=True,
            )
            if incomplete_out is not None:
                incomplete_out.append(resolution)
            return False, []
    segment_names = [os.path.basename(k) for k in ts_keys]

    print(f" [*] Stitching {len(ts_keys)} segments for {resolution}...", flush=True)
    res_tmp_dir = os.path.join(tmp_parent_dir, resolution)
    os.makedirs(res_tmp_dir, exist_ok=True)
    local_chunk_paths = []

    for k in ts_keys:
        fname = os.path.basename(k)
        local_path = os.path.join(res_tmp_dir, fname)
        download_file(k, local_path, bucket_name=bucket_name)
        local_chunk_paths.append(local_path)

    list_file_path = os.path.join(res_tmp_dir, "concat_list.txt")
    with open(list_file_path, "w", encoding="utf-8") as f:
        for c_path in local_chunk_paths:
            clean_path = os.path.normpath(c_path).replace("\\", "/")
            f.write(f"file '{clean_path}'\n")

    tmp_output_mp4 = os.path.join(res_tmp_dir, f"final_output_{resolution}.mp4")
    cmd = [
        "ffmpeg", "-y", "-protocol_whitelist", "file,pipe", "-f", "concat", "-safe", "0",
        "-i", list_file_path, "-c", "copy",
        "-bsf:a", "aac_adtstoasc", "-movflags", "+faststart", tmp_output_mp4,
    ]
    res_code = subprocess.run(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True)

    if res_code.returncode == 0 and os.path.exists(tmp_output_mp4):
        s3_final_key = f"final/{job_id}/final_output_{resolution}.mp4"
        upload_file(tmp_output_mp4, s3_final_key, bucket_name=bucket_name)

        os.makedirs(local_final_dir, exist_ok=True)
        local_copy = os.path.join(local_final_dir, f"final_output_{resolution}.mp4")
        shutil.copyfile(tmp_output_mp4, local_copy)

        print(f" [OK] {resolution} rendition assembled -> s3://{bucket_name}/{s3_final_key}", flush=True)
        return True, segment_names

    if res_code.returncode != 0:
        err_tail = (getattr(res_code, "stderr", "") or "").strip()[-500:]
        print(
            f" [X] [{job_id}] FFmpeg stitch failed for {resolution} (rc={res_code.returncode}): {err_tail}",
            flush=True,
        )

    if incomplete_out is not None:
        incomplete_out.append(resolution)
    return False, segment_names


def stitch_all_renditions(
    job_id: str,
    local_final_dir: str,
    resolutions: list = None,
    bucket_name: str = DEFAULT_BUCKET,
    expected_chunks: int = None,
    require_all_resolutions: bool = False,
) -> tuple[int, dict]:
    """
    Iterates over target resolutions, stitching MP4 renditions in an ephemeral scratch space.
    When require_all_resolutions=True, every resolution in res_list must be complete.
    Returns (merged_count, segments_by_res_dict).
    """
    res_list = resolutions or RESOLUTIONS
    os.makedirs(local_final_dir, exist_ok=True)
    segments_by_res = {}
    merged_count = 0
    incomplete_resolutions = []

    with tempfile.TemporaryDirectory() as tmp_gather_dir:
        for res in res_list:
            success, seg_names = stitch_rendition(
                job_id=job_id,
                resolution=res,
                tmp_parent_dir=tmp_gather_dir,
                local_final_dir=local_final_dir,
                bucket_name=bucket_name,
                expected_chunks=expected_chunks,
                incomplete_out=incomplete_resolutions,
                require_present=require_all_resolutions,
            )
            if success:
                merged_count += 1
                segments_by_res[res] = seg_names

    if incomplete_resolutions:
        print(
            f" [X] [{job_id}] Refusing partial completion: incomplete renditions {incomplete_resolutions}",
            flush=True,
        )
        return 0, {}

    return merged_count, segments_by_res
