#!/usr/bin/env python3
"""
generate_dataset.py
Generates a realistic synthetic video transcoding dataset of 5,000 records
for training the SplitStream Decision Engine.

Follows empirical distributions from web video benchmarks (Xiph, YouTube-UGC, Inter4K):
- Resolutions: 4K (15%), 1080p (50%), 720p (25%), 480p (10%)
- Codecs: h264 (70%), hevc (15%), vp9 (10%), av1 (5%)
- Durations: Short (5-60s), Medium (60-900s), Long (900-7200s)
- Crossover logic: Compares distributed scatter overhead vs. monolithic direct encode.
- Target chunk size: 2s (high motion/4K), 5s (balanced 1080p), 10s (low motion/long VOD).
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


def sample_duration():
    """Sample video duration across short, medium, and long categories."""
    cat = np.random.choice(["short", "medium", "long"], p=[0.30, 0.50, 0.20])
    if cat == "short":
        return round(float(np.random.uniform(5.0, 60.0)), 2)
    elif cat == "medium":
        return round(float(np.random.uniform(60.0, 900.0)), 2)
    else:
        return round(float(np.random.uniform(900.0, 7200.0)), 2)


def generate_records(num_records=5000):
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

        # Sample bitrate with log-normal distribution inside resolution bounds
        b_low, b_high = res["bitrate_range"]
        mean_log = np.log((b_low + b_high) / 2.0)
        bitrate_kbps = float(np.clip(np.random.lognormal(mean_log, 0.35), b_low * 0.7, b_high * 1.5))
        bitrate_bps = bitrate_kbps * 1000.0

        # Calculate bits per pixel per frame (BPPF)
        bppf = bitrate_bps / (pixel_count * fps)

        # File size in Megabytes
        file_size_mb = (bitrate_kbps * duration_sec) / (8.0 * 1024.0)

        # Workload Complexity Factor relative to 1080p 30fps H.264
        codec_mult = CODEC_MULTIPLIERS.get(codec, 1.0)
        norm_pixels = pixel_count / (1920.0 * 1080.0)
        norm_fps = fps / 30.0
        complexity_factor = (norm_pixels ** 1.15) * norm_fps * (1.0 + 2.0 * bppf) * codec_mult

        # Compute Score (1.0 to 10.0)
        raw_score = 1.0 + (complexity_factor / 10.0) * 8.0
        # Add slight empirical measurement jitter
        compute_score = float(np.clip(raw_score + np.random.normal(0, 0.15), 1.0, 10.0))

        # Overhead vs. Direct Encode Crossover Modeling
        # Overhead: Slicing (1.5s base + 0.15s per 5s chunk) + Stitching (2.5s) + S3 RTT (0.5s)
        estimated_chunks = max(1, int(duration_sec / 5.0))
        t_split = 1.2 + 0.12 * estimated_chunks
        t_stitch = 2.5 + 0.08 * estimated_chunks
        t_s3_overhead = 0.4 * np.log1p(estimated_chunks)
        total_overhead = t_split + t_stitch + t_s3_overhead

        # Direct monolithic transcode execution time (5 ABR ladders sequentially on 1 worker)
        # Approximate baseline: 1.2x real-time * complexity factor
        t_direct = duration_sec * complexity_factor * 1.25

        # Decision 1: Processing Mode
        # If direct execution time is faster than the slicing/stitching overhead (e.g. very short clips),
        # or if duration <= 25s with resolution <= 1080p, bypass distributed scatter
        if t_direct < total_overhead or (duration_sec <= 25.0 and pixel_count <= 1920 * 1080):
            processing_mode = "monolithic_direct"
        else:
            processing_mode = "micro_chunk_scatter"

        # Decision 2: Optimal Chunk Duration (2s vs 5s vs 10s)
        # High motion / 4K / High BPPF / High FPS -> 2s chunks (prevent straggler timeouts)
        # Low motion / 720p-480p / Low BPPF / Long VOD -> 10s chunks (maximize codec inter-frame efficiency)
        # Balanced 1080p -> 5s chunks
        if pixel_count >= 3840 * 2160 or bppf > 0.16 or (fps >= 50.0 and bppf > 0.10):
            target_chunk_sec = 2
        elif (pixel_count <= 1280 * 720 and bppf < 0.07) or (duration_sec > 1800.0 and bppf < 0.09):
            target_chunk_sec = 10
        else:
            target_chunk_sec = 5

        # Add 5% realistic boundary ambiguity/noise
        if np.random.rand() < 0.04:
            target_chunk_sec = int(np.random.choice([2, 5, 10]))

        # Decision 3: Estimated Transcode Time (Makespan in distributed mode)
        # Parallel makespan is dominated by max chunk time + overhead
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
            # Target labels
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

    print(f"[*] Generating 5,000 synthetic video profiles matching empirical distributions...")
    df = generate_records(5000)
    df.to_csv(out_path, index=False)

    print(f"[OK] Successfully saved {len(df)} records to: {out_path}")
    print("\nDataset Summary:")
    print("--------------------------------------------------")
    print("Resolution Breakdown:")
    print(df["width"].value_counts(normalize=True).round(3) * 100)
    print("\nProcessing Mode Distribution:")
    print(df["processing_mode"].value_counts(normalize=True).round(3) * 100)
    print("\nOptimal Chunk Duration Distribution:")
    print(df["optimal_chunk_sec"].value_counts(normalize=True).round(3) * 100)
    print("\nCompute Score Statistics:")
    print(df["compute_score"].describe().round(2))
