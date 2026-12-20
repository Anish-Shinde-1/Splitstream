"""
SplitStream Video Feature Extractor.
Invokes ffprobe non-interactively to extract stream metrics, geometry, and calculate BPPF.
"""

import os
import json
import subprocess
import sys


def parse_fps(fps_str: str) -> float:
    """Parses fractional frame rate string (e.g., '30/1' or '24000/1001') into a float."""
    try:
        if "/" in fps_str:
            num, den = fps_str.split("/")
            return round(float(num) / float(den), 3) if float(den) != 0 else 30.0
        return round(float(fps_str), 3)
    except Exception:
        return 30.0


def extract_video_metadata(video_path: str) -> dict:
    """
    Executes ffprobe non-interactively and extracts normalized metadata
    along with calculated feature metrics (BPPF, pixel volume).
    """
    if not os.path.exists(video_path):
        raise FileNotFoundError(f"Input video file not found at: {video_path}")

    cmd = [
        "ffprobe",
        "-protocol_whitelist", "file,pipe",
        "-v", "quiet",
        "-print_format", "json",
        "-show_format",
        "-show_streams",
        video_path,
    ]

    result = subprocess.run(cmd, capture_output=True, text=True)
    if result.returncode != 0:
        raise RuntimeError(f"FFprobe execution failed: {result.stderr}")

    probe_data = json.loads(result.stdout)
    format_info = probe_data.get("format", {})
    streams = probe_data.get("streams", [])

    # Find the primary video stream
    video_stream = next((s for s in streams if s.get("codec_type") == "video"), None)
    if not video_stream:
        raise ValueError(f"No video stream detected in media file: {video_path}")

    width = int(video_stream.get("width", 1920))
    height = int(video_stream.get("height", 1080))
    fps = parse_fps(video_stream.get("r_frame_rate", "30/1"))
    codec = video_stream.get("codec_name", "h264").lower()

    duration = float(format_info.get("duration", 0.0) or video_stream.get("duration", 0.0))
    file_size = int(format_info.get("size", os.path.getsize(video_path)))

    # Determine bitrate
    bitrate = int(format_info.get("bit_rate", 0) or video_stream.get("bit_rate", 0))
    if bitrate == 0 and duration > 0:
        bitrate = int((file_size * 8) / duration)

    pixel_count = width * height
    # Compute Bits Per Pixel Frame (proxy for visual motion and spatial complexity)
    if pixel_count > 0 and fps > 0:
        bppf = round(bitrate / (pixel_count * fps), 4)
    else:
        bppf = 0.1

    metadata = {
        "duration": round(duration, 2),
        "width": width,
        "height": height,
        "resolution": f"{width}x{height}",
        "pixel_count": pixel_count,
        "fps": fps,
        "bitrate": bitrate,
        "bitrate_kbps": round(bitrate / 1000, 1),
        "file_size": file_size,
        "file_size_mb": round(file_size / (1024 * 1024), 2),
        "codec": codec,
        "bits_per_pixel_frame": bppf,
    }

    return metadata


if __name__ == "__main__":
    target = sys.argv[1] if len(sys.argv) > 1 else "./storage/raw/input.mp4"
    if os.path.exists(target):
        print("=== FFPROBE METADATA EXTRACTION ===")
        meta = extract_video_metadata(target)
        for k, v in meta.items():
            print(f" {k:22}: {v}")
    else:
        print(f"Target video not found: {target}")
