"""
SplitStream Dataset Generator.
Generates an empirical synthetic video transcoding dataset of 5,000 records
for training the SplitStream Decision Engine models.
"""

import os
import sys
import numpy as np
import pandas as pd

if sys.platform == "win32":
    try:
        sys.stdout.reconfigure(encoding="utf-8")
    except Exception:
        pass

np.random.seed(42)

RESOLUTIONS = [
    {"name": "480p", "width": 854, "height": 480, "prob": 0.10, "bitrate_range": (600, 2200)},
    {"name": "720p", "width": 1280, "height": 720, "prob": 0.25, "bitrate_range": (1800, 5500)},
    {"name": "1080p", "width": 1920, "height": 1080, "prob": 0.50, "bitrate_range": (4000, 16000)},
    {"name": "4K", "width": 3840, "height": 2160, "prob": 0.15, "bitrate_range": (15000, 65000)},
]

FPS_CHOICES = [24.0, 25.0, 30.0, 50.0, 60.0]
FPS_PROBS = [0.25, 0.10, 0.45, 0.05, 0.15]

CODECS = ["h264", "hevc", "vp9", "av1"]
CODEC_PROBS = [0.70, 0.15, 0.10, 0.05]
CODEC_MULTIPLIERS = {"h264": 1.0, "hevc": 2.2, "vp9": 2.0, "av1": 3.8}

USER_TIERS = ["free", "premium"]
USER_TIER_PROBS = [0.70, 0.30]


def sample_duration() -> float:
    """Sample video duration across short, medium, and long categories."""
    cat = np.random.choice(["short", "medium", "long"], p=[0.30, 0.50, 0.20])
    if cat == "short":
        return round(float(np.random.uniform(5.0, 60.0)), 2)
    elif cat == "medium":
        return round(float(np.random.uniform(60.0, 900.0)), 2)
    else:
        return round(float(np.random.uniform(900.0, 7200.0)), 2)


def generate_records(num_records: int = 5000) -> pd.DataFrame:
    records = []
    res_indices = np.random.choice(len(RESOLUTIONS), size=num_records, p=[r["prob"] for r in RESOLUTIONS])
    fps_samples = np.random.choice(FPS_CHOICES, size=num_records, p=FPS_PROBS)
    codec_samples = np.random.choice(CODECS, size=num_records, p=CODEC_PROBS)
    tier_samples = np.random.choice(USER_TIERS, size=num_records, p=USER_TIER_PROBS)

    for i in range(num_records):
        res = RESOLUTIONS[res_indices[i]]
        w, h = res["width"], res["height"]
        pixel_count = w * h
        fps = float(fps_samples[i])
        codec = codec_samples[i]
        tier = tier_samples[i]
        duration_sec = sample_duration()

        b_low, b_high = res["bitrate_range"]
        mean_log = np.log((b_low + b_high) / 2.0)
        bitrate_kbps = float(np.clip(np.random.lognormal(mean_log, 0.35), b_low * 0.7, b_high * 1.5))
        bitrate_bps = bitrate_kbps * 1000.0

        bppf = bitrate_bps / (pixel_count * fps)
        file_size_mb = (bitrate_kbps * duration_sec) / (8.0 * 1024.0)

        codec_mult = CODEC_MULTIPLIERS.get(codec, 1.0)
        norm_pixels = pixel_count / (1920.0 * 1080.0)
        norm_fps = fps / 30.0
        complexity_factor = (norm_pixels ** 1.15) * norm_fps * (1.0 + 2.0 * bppf) * codec_mult

        raw_score = 1.0 + (complexity_factor / 10.0) * 8.0
        compute_score = float(np.clip(raw_score + np.random.normal(0, 0.15), 1.0, 10.0))

        estimated_chunks = max(1, int(duration_sec / 5.0))
        t_split = 1.2 + 0.12 * estimated_chunks
        t_stitch = 2.5 + 0.08 * estimated_chunks
        t_s3_overhead = 0.4 * np.log1p(estimated_chunks)
        total_overhead = t_split + t_stitch + t_s3_overhead

        t_direct = duration_sec * complexity_factor * 1.25

        if t_direct < total_overhead or (duration_sec <= 25.0 and pixel_count <= 1920 * 1080):
            processing_mode = "monolithic_direct"
        else:
            processing_mode = "micro_chunk_scatter"

        if pixel_count >= 3840 * 2160 or bppf > 0.16 or (fps >= 50.0 and bppf > 0.10):
            target_chunk_sec = 2
        elif (pixel_count <= 1280 * 720 and bppf < 0.07) or (duration_sec > 1800.0 and bppf < 0.09):
            target_chunk_sec = 10
        else:
            target_chunk_sec = 5

        if np.random.rand() < 0.04:
            target_chunk_sec = int(np.random.choice([2, 5, 10]))

        parallel_chunk_time = (target_chunk_sec * complexity_factor * 1.25)
        estimated_transcode_sec = round(float(total_overhead + parallel_chunk_time * (1 + 0.05 * np.log1p(estimated_chunks))), 2)

        records.append({
            "duration_sec": duration_sec,
            "width": w,
            "height": h,
            "pixel_count": pixel_count,
            "fps": fps,
            "bitrate_kbps": round(bitrate_kbps, 2),
            "file_size_mb": round(file_size_mb, 2),
            "codec": codec,
            "bits_per_pixel_frame": round(bppf, 5),
            "user_tier": tier,
            "processing_mode": processing_mode,
            "optimal_chunk_sec": target_chunk_sec,
            "compute_score": round(compute_score, 2),
            "estimated_transcode_sec": estimated_transcode_sec,
        })

    df = pd.DataFrame(records)
    return df


if __name__ == "__main__":
    out_dir = os.path.join(os.path.dirname(__file__), "data")
    os.makedirs(out_dir, exist_ok=True)
    out_path = os.path.join(out_dir, "video_transcode_dataset.csv")

    print("[*] Generating 5,000 synthetic video profiles matching empirical distributions...")
    df = generate_records(5000)
    df.to_csv(out_path, index=False)
    print(f"[OK] Successfully saved {len(df)} records to: {out_path}")
