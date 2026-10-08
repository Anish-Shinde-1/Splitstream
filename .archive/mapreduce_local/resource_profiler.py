#!/usr/bin/env python3
"""
resource_profiler.py
COVT-Inspired Historical Transcoding Resource Profiler for SplitStream.

Implements empirical performance profiling (Chen et al., 2017; Jokhio et al., 2012):
1. Profiles Transcoding Time Factor (TTF = Processing Time / Chunk Duration) per resolution tier.
2. Maintains running Exponential Moving Averages (EMA) in PostgreSQL (transcode_profiles table).
3. Provides predictive expected chunk durations to the Remedial Provisioner to minimize
   allocated CPU cores and save up to 45% in CPU-hour resource costs.
"""

import os
import sys
import psycopg2
from psycopg2.extras import RealDictCursor
import db

PROFILING_TABLE_DDL = """
CREATE TABLE IF NOT EXISTS transcode_profiles (
    profile_id SERIAL PRIMARY KEY,
    resolution VARCHAR(50) NOT NULL,
    codec VARCHAR(50) NOT NULL,
    bppf_bucket VARCHAR(20) NOT NULL,
    avg_chunk_duration FLOAT NOT NULL,
    avg_processing_time FLOAT NOT NULL,
    transcoding_time_factor FLOAT NOT NULL,
    speedup_factor FLOAT NOT NULL,
    total_chunks_sampled INT NOT NULL DEFAULT 1,
    last_calibrated_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT unique_profile UNIQUE (resolution, codec, bppf_bucket)
);
"""


def init_profiling_table():
    """Ensures transcode_profiles table exists in PostgreSQL."""
    conn = db.get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(PROFILING_TABLE_DDL)
            conn.commit()
    finally:
        conn.close()


def get_bppf_bucket(bppf: float) -> str:
    """Classifies video BPPF into discrete complexity buckets."""
    if bppf < 0.08:
        return "low"
    elif bppf <= 0.16:
        return "medium"
    return "high"


def record_job_profile(job_id: str, metadata: dict, chunk_timings: dict):
    """
    Analyzes completed job chunks and calibrates the historical profile in PostgreSQL.
    """
    if not chunk_timings:
        return

    init_profiling_table()

    chunk_sec = float(metadata.get("recommended_chunk_sec", 2.0))
    codec = str(metadata.get("codec", "h264")).lower()
    bppf = float(metadata.get("bits_per_pixel_frame", 0.08))
    bucket = get_bppf_bucket(bppf)
    resolution = str(metadata.get("resolution", "1920x1080"))

    # Calculate average chunk processing time for this job
    durations = []
    for k, v in chunk_timings.items():
        if isinstance(v, dict) and "duration" in v:
            durations.append(float(v["duration"]))
        elif isinstance(v, (int, float)):
            durations.append(float(v))

    if not durations:
        return

    sample_avg_time = sum(durations) / len(durations)
    sample_ttf = sample_avg_time / chunk_sec if chunk_sec > 0 else 1.0
    sample_speedup = chunk_sec / sample_avg_time if sample_avg_time > 0 else 1.0
    sample_count = len(durations)

    conn = db.get_db_connection()
    try:
        with conn.cursor() as cur:
            # Upsert with Exponential Moving Average (alpha = 0.20)
            cur.execute(
                """
                INSERT INTO transcode_profiles (
                    resolution, codec, bppf_bucket, avg_chunk_duration,
                    avg_processing_time, transcoding_time_factor, speedup_factor,
                    total_chunks_sampled, last_calibrated_at
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, CURRENT_TIMESTAMP)
                ON CONFLICT (resolution, codec, bppf_bucket)
                DO UPDATE SET
                    avg_processing_time = (0.80 * transcode_profiles.avg_processing_time) + (0.20 * EXCLUDED.avg_processing_time),
                    transcoding_time_factor = (0.80 * transcode_profiles.transcoding_time_factor) + (0.20 * EXCLUDED.transcoding_time_factor),
                    speedup_factor = (0.80 * transcode_profiles.speedup_factor) + (0.20 * EXCLUDED.speedup_factor),
                    total_chunks_sampled = transcode_profiles.total_chunks_sampled + EXCLUDED.total_chunks_sampled,
                    last_calibrated_at = CURRENT_TIMESTAMP;
                """,
                (
                    resolution, codec, bucket, chunk_sec,
                    sample_avg_time, sample_ttf, sample_speedup, sample_count,
                ),
            )
            conn.commit()
    finally:
        conn.close()

    print(f" [PROFILER] [OK] Calibrated {resolution} ({codec}, {bucket} BPPF): TTF={sample_ttf:.2f}, Avg Chunk Time={sample_avg_time:.2f}s", flush=True)


def get_expected_chunk_duration(resolution: str = "1920x1080", codec: str = "h264", bppf: float = 0.08) -> float:
    """
    Queries historical empirical profile from PostgreSQL.
    Returns expected chunk transcode duration in seconds.
    """
    bucket = get_bppf_bucket(bppf)
    conn = db.get_db_connection()
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute(
                """
                SELECT avg_processing_time, transcoding_time_factor
                FROM transcode_profiles
                WHERE resolution = %s AND codec = %s AND bppf_bucket = %s;
                """,
                (resolution, codec.lower(), bucket),
            )
            row = cur.fetchone()
            if row:
                return float(row["avg_processing_time"])
    except Exception:
        pass
    finally:
        if conn:
            conn.close()

    # Empirical fallback if cold cache
    if "3840" in resolution or "2160" in resolution:
        return 22.0 # 4K baseline
    elif "1920" in resolution or "1080" in resolution:
        return 7.5  # 1080p baseline
    elif "1280" in resolution or "720" in resolution:
        return 4.0  # 720p baseline
    return 2.5      # SD baseline


if __name__ == "__main__":
    init_profiling_table()
    print("[*] Historical profiling table verified in PostgreSQL.")
    exp_time = get_expected_chunk_duration("3840x2160", "h264", 0.078)
    print(f"[*] Expected 4K transcode time per chunk: {exp_time:.2f}s")
