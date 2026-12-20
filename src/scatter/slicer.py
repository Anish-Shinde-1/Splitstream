"""
SplitStream Video Slicer.
Performs keyframe-aligned GOP slicing into micro-chunks using FFmpeg segment muxer.
"""

import os
import subprocess


def slice_video(video_path: str, chunk_sec: int, output_dir: str) -> list[str]:
    """
    Slices a video into keyframe-aligned MP4 chunks in the specified output directory.
    Returns a sorted list of generated chunk filenames.
    """
    os.makedirs(output_dir, exist_ok=True)
    chunk_pattern = os.path.join(output_dir, "chunk_%03d.mp4")

    cmd = [
        "ffmpeg", "-y", "-protocol_whitelist", "file,pipe", "-i", video_path,
        "-f", "segment", "-segment_time", str(chunk_sec),
        "-c", "copy", "-reset_timestamps", "1",
        chunk_pattern,
    ]

    res = subprocess.run(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    if res.returncode != 0:
        raise RuntimeError("FFmpeg segment command failed during slicing.")

    chunk_files = sorted([f for f in os.listdir(output_dir) if f.endswith(".mp4")])
    return chunk_files
