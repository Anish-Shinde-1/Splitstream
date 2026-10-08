#!/usr/bin/env python3
"""
gather_daemon.py
Autonomous Event-Driven Gather (Reduce) Service for SplitStream.

Continuously listens to Redis Pub/Sub channel events (job_events:*).
The instant a job reaches 100% chunk completion, it automatically triggers:
1. Concat and stitching of all 5 ABR MP4 renditions in ephemeral scratch space.
2. Generation and S3 upload of RFC 8216 Adaptive Bitrate (ABR) HLS playlists.
3. Historical resource profiling calibration (COVT core minimization) via resource_profiler.py.
4. Single-batch state rollup to PostgreSQL (zero database lock contention).
5. Redis pub/sub completion broadcast for real-time frontend notifications.
"""

import os
import sys
import json
import time
import re
import tempfile
import subprocess

import redis
from s3_storage import list_objects, download_file, upload_file, DEFAULT_BUCKET
import redis_state
import db
import hls_generator
import resource_profiler

if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8")

REDIS_HOST = os.getenv("REDIS_HOST", "localhost")
REDIS_PORT = int(os.getenv("REDIS_PORT", 6379))
DEFAULT_BUCKET_NAME = DEFAULT_BUCKET

RESOLUTIONS = ["1080p", "720p", "480p", "240p", "180p"]


def get_chunk_index(filename):
    numbers = re.findall(r"\d+", filename)
    return int(numbers[-1]) if numbers else 0


def reduce_job(job_id, bucket=DEFAULT_BUCKET_NAME):
    """
    Executes the complete autonomous Reduce workflow for a finished job.
    """
    print(f"\n==================================================", flush=True)
    print(f"   [GATHER-DAEMON] REDUCING JOB: {job_id}         ", flush=True)
    print(f"==================================================", flush=True)
    start_time = time.time()

    local_final_dir = os.path.abspath(f"./storage/final/{job_id}")
    os.makedirs(local_final_dir, exist_ok=True)

    segments_by_res = {}
    merged_count = 0

    with tempfile.TemporaryDirectory() as tmp_gather_dir:
        for res in RESOLUTIONS:
            prefix = f"processed/{job_id}/{res}/"
            s3_keys = list_objects(prefix=prefix, bucket_name=bucket)
            ts_keys = [k for k in s3_keys if k.endswith(".ts")]
            if not ts_keys:
                continue

            ts_keys.sort(key=get_chunk_index)
            segments_by_res[res] = [os.path.basename(k) for k in ts_keys]

            print(f" [*] Stitching {len(ts_keys)} segments for {res}...", flush=True)
            res_tmp_dir = os.path.join(tmp_gather_dir, res)
            os.makedirs(res_tmp_dir, exist_ok=True)
            local_chunk_paths = []

            for k in ts_keys:
                fname = os.path.basename(k)
                local_path = os.path.join(res_tmp_dir, fname)
                download_file(k, local_path, bucket_name=bucket)
                local_chunk_paths.append(local_path)

            list_file_path = os.path.join(res_tmp_dir, "concat_list.txt")
            with open(list_file_path, "w", encoding="utf-8") as f:
                for c_path in local_chunk_paths:
                    clean_path = os.path.normpath(c_path).replace("\\", "/")
                    f.write(f"file '{clean_path}'\n")

            tmp_output_mp4 = os.path.join(res_tmp_dir, f"final_output_{res}.mp4")
            cmd = [
                "ffmpeg", "-y", "-f", "concat", "-safe", "0",
                "-i", list_file_path, "-c", "copy",
                "-bsf:a", "aac_adtstoasc", tmp_output_mp4,
            ]
            res_code = subprocess.run(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

            if res_code.returncode == 0 and os.path.exists(tmp_output_mp4):
                s3_final_key = f"final/{job_id}/final_output_{res}.mp4"
                upload_file(tmp_output_mp4, s3_final_key, bucket_name=bucket)

                local_copy = os.path.join(local_final_dir, f"final_output_{res}.mp4")
                with open(tmp_output_mp4, "rb") as src_f, open(local_copy, "wb") as dst_f:
                    dst_f.write(src_f.read())

                merged_count += 1
                print(f" [OK] {res} rendition assembled -> s3://{bucket}/{s3_final_key}", flush=True)

        # 2. Generate RFC 8216 HLS Playlists
        print(f"\n[GATHER-DAEMON] Generating Multi-Variant ABR HLS package...", flush=True)
        hls_result = hls_generator.build_and_upload_hls_package(
            job_id=job_id,
            segments_by_res=segments_by_res,
            chunk_sec=2.0,
            local_output_dir=os.path.join(local_final_dir, "hls"),
            bucket_name=bucket,
        )
        print(f" [OK] HLS Master Playlist -> {hls_result['master_url']}", flush=True)

    total_processing_time = round(time.time() - start_time, 2)

    # 3. Pull Redis Timings & Execute COVT Profiling
    chunk_timings = redis_state.get_all_chunk_timings(job_id)
    summary = db.get_job_summary(job_id) or {}
    meta_info = {
        "recommended_chunk_sec": summary.get("recommended_chunk_sec", 2),
        "codec": "h264",
        "bits_per_pixel_frame": 0.08,
        "resolution": summary.get("resolution", "1920x1080"),
    }
    try:
        resource_profiler.record_job_profile(job_id, meta_info, chunk_timings)
    except Exception as prof_err:
        print(f" [!] Notice: Profiler update error: {prof_err}", flush=True)

    # 4. Single Batch Rollup to PostgreSQL
    output_prefix = f"final/{job_id}/"
    db.complete_job_rollup(
        job_id=job_id,
        total_processing_time=total_processing_time,
        output_s3_prefix=output_prefix,
        chunk_timings=chunk_timings,
    )
    print(f" [OK] Persisted final state & {len(chunk_timings)} chunk telemetry records to PostgreSQL.", flush=True)

    # 5. Broadcast Completion Event via Redis
    r = redis_state.get_redis_client()
    event_payload = json.dumps({
        "event": "job_completed",
        "job_id": job_id,
        "processing_time": total_processing_time,
        "hls_master_url": hls_result["master_url"],
        "merged_renditions": merged_count,
    })
    r.publish(f"job_events:{job_id}", event_payload)

    print(f"==================================================", flush=True)
    print(f" [SUCCESS] JOB {job_id} FULLY REDUCED IN {total_processing_time}s", flush=True)
    print(f"==================================================\n", flush=True)
    return True


def start_daemon():
    """
    Background event loop subscribing to Redis Pub/Sub channels for job completion.
    """
    print(f"==================================================", flush=True)
    print(f"  SPLITSTREAM EVENT-DRIVEN GATHER DAEMON ONLINE   ", flush=True)
    print(f"  Connecting to Redis at {REDIS_HOST}:{REDIS_PORT}...", flush=True)
    print(f"==================================================", flush=True)

    r = redis_state.get_redis_client()
    pubsub = r.pubsub()
    pubsub.psubscribe("job_events:*")

    print(f" [*] Subscribed to 'job_events:*'. Listening for 100% completion events...\n", flush=True)

    for message in pubsub.listen():
        if message["type"] != "pmessage":
            continue

        try:
            payload = json.loads(message["data"])
        except Exception:
            continue

        job_id = payload.get("job_id")
        is_complete = payload.get("is_complete", False)
        progress = payload.get("progress_percent", 0.0)

        if not job_id:
            continue

        if is_complete or progress >= 100.0:
            # Distributed lock using Redis SETNX with 10-minute expiry
            lock_key = f"gather_lock:{job_id}"
            acquired = r.set(lock_key, "locked", nx=True, ex=600)
            if acquired:
                print(f"\n [EVENT] Received 100% completion event for job '{job_id}'! Triggering Gather...", flush=True)
                try:
                    reduce_job(job_id)
                except Exception as err:
                    print(f" [!] Error during reduce of {job_id}: {err}", flush=True)
            else:
                # Another worker/gatherer has already acquired the lock
                pass


if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1] != "--daemon":
        # Direct CLI invocation for a specific job_id
        reduce_job(sys.argv[1])
    else:
        start_daemon()
