#!/usr/bin/env python3
"""
hls_generator.py
RFC 8216 Compliant HTTP Live Streaming (HLS) Multi-Variant Playlist Generator for SplitStream.

Generates:
1. Media Variant Playlists: {res}/index.m3u8 referencing .ts segments
2. Master Multi-Variant Playlist: master.m3u8 linking all ABR stream variants
Uploads all playlists to S3 under hls/{job_id}/.
"""

import os
import sys
import re

from s3_storage import upload_file, DEFAULT_BUCKET

BANDWIDTH_MAP = {
    "1080p": {"bw": 5000000, "res": "1920x1080", "codecs": "avc1.640028,mp4a.40.2"},
    "720p":  {"bw": 2800000, "res": "1280x720",  "codecs": "avc1.64001f,mp4a.40.2"},
    "480p":  {"bw": 1400000, "res": "856x480",   "codecs": "avc1.64001f,mp4a.40.2"},
    "240p":  {"bw": 800000,  "res": "432x240",   "codecs": "avc1.640015,mp4a.40.2"},
    "180p":  {"bw": 400000,  "res": "320x180",   "codecs": "avc1.64000c,mp4a.40.2"},
}


def get_chunk_index(filename):
    numbers = re.findall(r"\d+", filename)
    return int(numbers[-1]) if numbers else 0


def generate_variant_playlist(ts_filenames, chunk_sec=2.0, out_filepath=None):
    """
    Generates a media playlist (index.m3u8) referencing ordered .ts segments.
    """
    sorted_ts = sorted(ts_filenames, key=get_chunk_index)
    target_duration = max(1, int(round(chunk_sec + 1)))

    lines = [
        "#EXTM3U",
        "#EXT-X-VERSION:3",
        f"#EXT-X-TARGETDURATION:{target_duration}",
        "#EXT-X-MEDIA-SEQUENCE:0",
        "#EXT-X-PLAYLIST-TYPE:VOD",
    ]

    for fname in sorted_ts:
        clean_name = os.path.basename(fname)
        lines.append(f"#EXTINF:{chunk_sec:.6f},")
        lines.append(clean_name)

    lines.append("#EXT-X-ENDLIST\n")
    content = "\n".join(lines)

    if out_filepath:
        os.makedirs(os.path.dirname(out_filepath), exist_ok=True)
        with open(out_filepath, "w", encoding="utf-8") as f:
            f.write(content)

    return content


def generate_master_playlist(available_resolutions, out_filepath=None, fps=30.0):
    """
    Generates a master multivariant playlist (master.m3u8).
    """
    lines = [
        "#EXTM3U",
        "#EXT-X-VERSION:3",
    ]

    for res in available_resolutions:
        info = BANDWIDTH_MAP.get(res, {"bw": 1000000, "res": "1280x720", "codecs": "avc1.64001f,mp4a.40.2"})
        bw = info["bw"]
        resolution_str = info["res"]
        codecs = info["codecs"]
        lines.append(f'#EXT-X-STREAM-INF:BANDWIDTH={bw},RESOLUTION={resolution_str},FRAME-RATE={fps:.3f},CODECS="{codecs}"')
        lines.append(f"{res}/index.m3u8")

    content = "\n".join(lines) + "\n"

    if out_filepath:
        os.makedirs(os.path.dirname(out_filepath), exist_ok=True)
        with open(out_filepath, "w", encoding="utf-8") as f:
            f.write(content)

    return content


def build_and_upload_hls_package(job_id, segments_by_res, chunk_sec=2.0, local_output_dir=None, bucket_name=DEFAULT_BUCKET):
    """
    Generates all variant playlists and master playlist, saves locally,
    and uploads to S3 under s3://{bucket}/hls/{job_id}/.
    """
    local_dir = local_output_dir or os.path.abspath(f"./storage/final/{job_id}/hls")
    os.makedirs(local_dir, exist_ok=True)

    available_res = []
    uploaded_keys = []

    for res, ts_files in segments_by_res.items():
        if not ts_files:
            continue
        available_res.append(res)
        res_dir = os.path.join(local_dir, res)
        playlist_path = os.path.join(res_dir, "index.m3u8")
        generate_variant_playlist(ts_files, chunk_sec=chunk_sec, out_filepath=playlist_path)

        # Upload variant playlist to S3
        s3_key = f"hls/{job_id}/{res}/index.m3u8"
        upload_file(playlist_path, s3_key, bucket_name=bucket_name)
        uploaded_keys.append(s3_key)

    # Master Playlist
    master_path = os.path.join(local_dir, "master.m3u8")
    generate_master_playlist(available_res, out_filepath=master_path)
    s3_master_key = f"hls/{job_id}/master.m3u8"
    upload_file(master_path, s3_master_key, bucket_name=bucket_name)
    uploaded_keys.append(s3_master_key)

    return {
        "master_key": s3_master_key,
        "master_url": f"s3://{bucket_name}/{s3_master_key}",
        "local_path": master_path,
        "uploaded_keys": uploaded_keys,
    }
