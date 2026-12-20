"""
SplitStream RFC 8216 HLS Multi-Variant Playlist Generator.

Generates:
1. Media Variant Playlists: {res}/index.m3u8 referencing .ts segments
2. Master Multi-Variant Playlist: master.m3u8 linking all ABR stream variants
Uploads all playlists to S3 under hls/{job_id}/.
"""

import os
import re

from src.core.config import DEFAULT_BUCKET, FALLBACK_FPS, HLS_BANDWIDTH_MAP
from src.core.storage import download_file, upload_file


def get_chunk_index(filename: str) -> int:
    """Extracts numerical chunk index from a segment filename."""
    numbers = re.findall(r"\d+", filename)
    return int(numbers[-1]) if numbers else 0


def generate_variant_playlist(ts_filenames: list, chunk_sec: float = 2.0, out_filepath: str = None) -> str:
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


def generate_master_playlist(
    available_resolutions: list,
    out_filepath: str = None,
    fps: float = float(FALLBACK_FPS),
) -> str:
    """
    Generates a master multivariant playlist (master.m3u8).
    """
    lines = [
        "#EXTM3U",
        "#EXT-X-VERSION:3",
    ]

    for res in available_resolutions:
        info = HLS_BANDWIDTH_MAP.get(res, {"bw": 1000000, "res": "1280x720", "codecs": "avc1.64001f,mp4a.40.2"})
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


def build_and_upload_hls_package(
    job_id: str,
    segments_by_res: dict,
    chunk_sec: float = 2.0,
    local_output_dir: str = None,
    local_final_dir: str = None,
    bucket_name: str = DEFAULT_BUCKET,
    fps: float = float(FALLBACK_FPS),
) -> dict:
    """
    Generates continuous RFC 8216 HLS packages from stitched monolithic MP4 renditions
    using FFmpeg copy muxing. Ensures monotonic PTS timestamps and exact segment durations.
    Uploads all manifests and .ts segments to S3 under hls/{job_id}/.
    """
    import subprocess

    local_dir = local_output_dir or os.path.abspath(f"./storage/final/{job_id}/hls")
    os.makedirs(local_dir, exist_ok=True)
    parent_final_dir = local_final_dir or os.path.dirname(local_dir)

    available_res = []
    uploaded_keys = []

    for res, ts_files in segments_by_res.items():
        if not ts_files and not os.path.exists(os.path.join(parent_final_dir, f"final_output_{res}.mp4")):
            continue

        available_res.append(res)
        res_dir = os.path.join(local_dir, res)
        os.makedirs(res_dir, exist_ok=True)
        playlist_path = os.path.join(res_dir, "index.m3u8")

        # 1. Locate stitched monolithic MP4 (local or stream-download from S3)
        local_mp4 = os.path.join(parent_final_dir, f"final_output_{res}.mp4")
        if not os.path.exists(local_mp4):
            try:
                os.makedirs(parent_final_dir, exist_ok=True)
                download_file(
                    f"final/{job_id}/final_output_{res}.mp4",
                    local_mp4,
                    bucket_name=bucket_name,
                )
            except Exception as e:
                print(f" [HLS] Notice: Could not retrieve final_output_{res}.mp4: {e}", flush=True)

        hls_success = False
        if os.path.exists(local_mp4):
            # Segment continuous MP4 into monotonic, sample-accurate HLS
            segment_pattern = os.path.join(res_dir, "segment_%03d.ts")
            cmd = [
                "ffmpeg", "-y", "-protocol_whitelist", "file,pipe", "-i", local_mp4,
                "-c", "copy",
                "-hls_time", str(chunk_sec),
                "-hls_list_size", "0",
                "-hls_segment_filename", segment_pattern,
                playlist_path,
            ]
            res_code = subprocess.run(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True)
            if res_code.returncode == 0 and os.path.exists(playlist_path):
                hls_success = True
                # Upload all generated .ts segments and index.m3u8
                for item in os.listdir(res_dir):
                    item_path = os.path.join(res_dir, item)
                    if os.path.isfile(item_path):
                        s3_key = f"hls/{job_id}/{res}/{item}"
                        upload_file(item_path, s3_key, bucket_name=bucket_name)
                        uploaded_keys.append(s3_key)
                print(f" [OK] Continuous HLS package uploaded for {res} -> s3://{bucket_name}/hls/{job_id}/{res}/index.m3u8", flush=True)
            elif res_code.returncode != 0:
                err_tail = (getattr(res_code, "stderr", "") or "").strip()[-500:]
                print(
                    f" [HLS] [!] FFmpeg HLS segmentation failed for {res} (rc={res_code.returncode}): {err_tail}",
                    flush=True,
                )

        if not hls_success:
            # Fallback: Generate variant playlist referencing chunk files with discontinuity tags
            sorted_ts = sorted(ts_files or [], key=get_chunk_index)
            target_dur = max(1, int(round(chunk_sec + 1)))
            lines = [
                "#EXTM3U",
                "#EXT-X-VERSION:3",
                f"#EXT-X-TARGETDURATION:{target_dur}",
                "#EXT-X-MEDIA-SEQUENCE:0",
                "#EXT-X-PLAYLIST-TYPE:VOD",
            ]
            for idx, fname in enumerate(sorted_ts):
                if idx > 0:
                    lines.append("#EXT-X-DISCONTINUITY")
                lines.append(f"#EXTINF:{chunk_sec:.6f},")
                lines.append(os.path.basename(fname))
            lines.append("#EXT-X-ENDLIST\n")

            with open(playlist_path, "w", encoding="utf-8") as f:
                f.write("\n".join(lines))
            s3_key = f"hls/{job_id}/{res}/index.m3u8"
            upload_file(playlist_path, s3_key, bucket_name=bucket_name)
            uploaded_keys.append(s3_key)

    # Master Playlist
    master_path = os.path.join(local_dir, "master.m3u8")
    generate_master_playlist(available_res, out_filepath=master_path, fps=fps)
    s3_master_key = f"hls/{job_id}/master.m3u8"
    upload_file(master_path, s3_master_key, bucket_name=bucket_name)
    uploaded_keys.append(s3_master_key)

    return {
        "master_key": s3_master_key,
        "master_url": f"s3://{bucket_name}/{s3_master_key}",
        "local_path": master_path,
        "uploaded_keys": uploaded_keys,
    }
