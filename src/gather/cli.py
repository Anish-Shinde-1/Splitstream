"""
SplitStream Manual Gather CLI (Reducer Service).
CLI interface to assemble distributed ABR chunks from S3 for a specific job ID
and persist consolidated batch rollups to PostgreSQL.
"""

import os
import sys
import time

from src.core.config import DEFAULT_BUCKET, RESOLUTIONS
from src.core.storage import list_objects
from src.core.redis_state import get_job_progress, get_all_chunk_timings
from src.core.database import complete_job_rollup, get_job_summary
from src.gather.stitcher import stitch_all_renditions

if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8")


def main():
    bucket = DEFAULT_BUCKET

    if len(sys.argv) > 1:
        job_id = sys.argv[1]
    else:
        print(" [*] No job_id provided via CLI. Discovering latest job in S3...")
        all_keys = list_objects(prefix="processed/", bucket_name=bucket)
        job_ids = set()
        for k in all_keys:
            parts = k.split("/")
            if len(parts) >= 2 and parts[1].startswith("job_"):
                job_ids.add(parts[1])
        if not job_ids:
            print(" [!] No processed jobs found in S3 storage!")
            sys.exit(1)
        job_id = sorted(list(job_ids))[-1]

    print("==================================================")
    print(f"      SPLITSTREAM GATHER SERVICE (REDUCE)        ")
    print(f"  Target Job ID: {job_id}                        ")
    print(f"  S3 Bucket:     {bucket}                        ")
    print("==================================================")

    # 1. Inspect In-Memory Progress in Redis
    try:
        progress = get_job_progress(job_id)
        if progress:
            print(f" [*] Redis State: {progress['completed_chunks']}/{progress['total_chunks']} chunks completed ({progress['progress_percent']}%)")
    except Exception as r_err:
        print(f" [!] Notice: Could not read Redis progress: {r_err}")

    total_start_t = time.time()
    local_final_dir = os.path.abspath(f"./storage/final/{job_id}")

    # 2. Concat & Stitch Renditions from S3 in Ephemeral Scratch Space
    merged_count, _ = stitch_all_renditions(
        job_id=job_id,
        local_final_dir=local_final_dir,
        resolutions=RESOLUTIONS,
        bucket_name=bucket,
    )
    total_elapsed = round(time.time() - total_start_t, 2)

    # 3. Pull Chunk Performance Timings from Redis & Perform Batch Write to PostgreSQL
    print("\n--------------------------------------------------")
    print(" [*] Performing Single-Batch State Rollup to PostgreSQL...")
    try:
        chunk_timings = get_all_chunk_timings(job_id)
        output_prefix = f"final/{job_id}/"

        complete_job_rollup(
            job_id=job_id,
            total_processing_time=total_elapsed,
            output_s3_prefix=output_prefix,
            chunk_timings=chunk_timings,
        )
        print(f" [OK] Successfully persisted {len(chunk_timings)} chunk records & job completion to PostgreSQL!")

        summary = get_job_summary(job_id)
        if summary:
            print("\n================ PostgreSQL Job Summary ================")
            print(f" Job ID:          {summary['job_id']}")
            print(f" User:            {summary['user_email']} (Tier: {str(summary['sla_tier']).upper()})")
            print(f" Status:          {summary['status']}")
            print(f" Mode:            {summary['processing_mode']}")
            print(f" Resolution:      {summary['resolution']}")
            print(f" Compute Score:   {summary['compute_score']} / 10.0")
            print(f" Recommended GOP: {summary['recommended_chunk_sec']}s")
            print(f" Output Prefix:   {summary['output_s3_prefix']}")
            print(f" Processing Time: {summary['total_processing_time']}s")
            print("========================================================")
    except Exception as db_err:
        print(f" [!] PostgreSQL batch rollup warning: {db_err}")

    print("\n==================================================")
    print(f" [SUCCESS] GATHER COMPLETE: Merged {merged_count} renditions in {total_elapsed}s!")
    print(f" [*] Ephemeral scratch space cleanly wiped.")
    print("==================================================")


if __name__ == "__main__":
    main()
