#!/usr/bin/env python3
"""
merger.py
Gatherer / Reducer Service for SplitStream.

Stitches distributed ABR chunks from S3 into complete MP4 renditions.
Upon completion, retrieves in-memory chunk performance metrics from Redis
and persists a single consolidated batch rollup to PostgreSQL, completely
eliminating database lock contention during parallel execution.
"""

import os
import sys
import re
import time
import subprocess
import tempfile

from s3_storage import list_objects, download_file, upload_file, DEFAULT_BUCKET
import redis_state
import db

if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8")

bucket = DEFAULT_BUCKET


def get_chunk_index(filename):
    numbers = re.findall(r"\d+", filename)
    return int(numbers[-1]) if numbers else 0


def main():
    if len(sys.argv) > 1:
        job_id = sys.argv[1]
    else:
        print(" [*] No job_id provided via CLI. Discovering latest job in S3...")
        all_keys = list_objects(prefix="processed/")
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
        progress = redis_state.get_job_progress(job_id)
        if progress:
            print(f" [*] Redis State: {progress['completed_chunks']}/{progress['total_chunks']} chunks completed ({progress['progress_percent']}%)")
    except Exception as r_err:
        print(f" [!] Notice: Could not read Redis progress: {r_err}")

    resolutions = ["1080p", "720p", "480p", "240p", "180p"]
    total_start_t = time.time()
    merged_count = 0

    local_final_dir = os.path.abspath(f"./storage/final/{job_id}")
    os.makedirs(local_final_dir, exist_ok=True)

    # 2. Concat & Stitch Renditions from S3 in Ephemeral Scratch Space
    with tempfile.TemporaryDirectory() as tmp_gather_dir:
        for res in resolutions:
            res_start_t = time.time()
            prefix = f"processed/{job_id}/{res}/"
            s3_keys = list_objects(prefix=prefix, bucket_name=bucket)

            ts_keys = [k for k in s3_keys if k.endswith(".ts")]
            if not ts_keys:
                print(f" [-] No processed chunks found for {res} (Skipping).")
                continue

            ts_keys.sort(key=get_chunk_index)
            print(f"\n--- [{res.upper()}] Stitching {len(ts_keys)} chunks from S3 ---")

            res_tmp_dir = os.path.join(tmp_gather_dir, res)
            os.makedirs(res_tmp_dir, exist_ok=True)
            local_chunk_paths = []

            for k in ts_keys:
                fname = os.path.basename(k)
                local_path = os.path.join(res_tmp_dir, fname)
                download_file(k, local_path, bucket_name=bucket)
                local_chunk_paths.append(local_path)

            list_file_path = os.path.join(res_tmp_dir, "concat_list.txt")
            with open(list_file_path, "w") as f:
                for c_path in local_chunk_paths:
                    clean_path = os.path.normpath(c_path).replace("\\", "/")
                    f.write(f"file '{clean_path}'\n")

            tmp_output_mp4 = os.path.join(res_tmp_dir, f"final_output_{res}.mp4")
            cmd = [
                "ffmpeg", "-y", "-f", "concat", "-safe", "0",
                "-i", list_file_path, "-c", "copy",
                "-bsf:a", "aac_adtstoasc", tmp_output_mp4,
            ]
            result = subprocess.run(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            res_elapsed = round(time.time() - res_start_t, 2)

            if result.returncode == 0 and os.path.exists(tmp_output_mp4):
                s3_final_key = f"final/{job_id}/final_output_{res}.mp4"
                upload_file(tmp_output_mp4, s3_final_key, bucket_name=bucket)

                local_copy = os.path.join(local_final_dir, f"final_output_{res}.mp4")
                with open(tmp_output_mp4, "rb") as src_f, open(local_copy, "wb") as dst_f:
                    dst_f.write(src_f.read())

                print(f" [OK] {res} merged in {res_elapsed}s!")
                print(f"     -> S3:    s3://{bucket}/{s3_final_key}")
                print(f"     -> Local: {local_copy}")
                merged_count += 1
            else:
                print(f" [!] Error stitching {res}!")

    total_elapsed = round(time.time() - total_start_t, 2)

    # 3. Pull Chunk Performance Timings from Redis & Perform Batch Write to PostgreSQL
    print("\n--------------------------------------------------")
    print(" [*] Performing Single-Batch State Rollup to PostgreSQL...")
    try:
        chunk_timings = redis_state.get_all_chunk_timings(job_id)
        output_prefix = f"final/{job_id}/"

        db.complete_job_rollup(
            job_id=job_id,
            total_processing_time=total_elapsed,
            output_s3_prefix=output_prefix,
            chunk_timings=chunk_timings,
        )
        print(f" [OK] Successfully persisted {len(chunk_timings)} chunk records & job completion to PostgreSQL!")

        # Query full summary from PostgreSQL
        summary = db.get_job_summary(job_id)
        if summary:
            print("\n================ PostgreSQL Job Summary ================")
            print(f" Job ID:          {summary['job_id']}")
            print(f" User:            {summary['user_email']} (Tier: {summary['sla_tier'].upper()})")
            print(f" Status:          {summary['status']}")
            print(f" Mode:            {summary['processing_mode']}")
            print(f" Resolution:      {summary['resolution']} @ {summary['fps']} fps")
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