"""
SplitStream Video Slicer.
Performs keyframe-aligned GOP slicing into micro-chunks using FFmpeg segment muxer.
"""

import os
import re
import subprocess


def _chunk_index(filename: str) -> int:
    """Extracts the numerical chunk index from a segment filename (ignoring extension digits like .mp4)."""
    stem = os.path.splitext(os.path.basename(filename))[0]
    numbers = re.findall(r"\d+", stem)
    return int(numbers[-1]) if numbers else 0


def slice_video(video_path: str, chunk_sec: int, output_dir: str) -> list[str]:
    """
    Slices a video into keyframe-aligned MP4 chunks in the specified output directory.
    Returns a numerically sorted list of generated chunk filenames.
    """
    os.makedirs(output_dir, exist_ok=True)
    chunk_pattern = os.path.join(output_dir, "chunk_%03d.mp4")

    cmd = [
        "ffmpeg", "-y", "-protocol_whitelist", "file,pipe", "-i", video_path,
        "-map", "0:v:0", "-map", "0:a:0?",
        "-f", "segment", "-segment_time", str(chunk_sec),
        "-c", "copy", "-reset_timestamps", "1",
        chunk_pattern,
    ]

    res = subprocess.run(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True)
    if res.returncode != 0:
        err_tail = (getattr(res, "stderr", "") or "").strip()[-500:]
        detail = f": {err_tail}" if err_tail else ""
        raise RuntimeError(f"FFmpeg segment command failed during slicing (rc={res.returncode}){detail}")

    chunk_files = sorted(
        [f for f in os.listdir(output_dir) if f.endswith(".mp4")],
        key=_chunk_index,
    )
    return chunk_files
