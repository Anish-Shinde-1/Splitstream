#!/usr/bin/env python3
"""
splitter.py
Intelligent MapReduce Scatter Service for SplitStream.

Workflow:
1. Feature Extraction: Calls FFprobe to compute video geometry, bitrate, and BPPF.
2. ML Decision Engine: Evaluates video profile with trained Random Forest models
   to determine processing mode (direct vs scatter), optimal chunk duration (2s, 5s, 10s),
   and queue routing according to user SLA tier.
3. Durable State Logging: Logs initial job and extracted metadata in PostgreSQL.
4. In-Memory Atomic Tracking: Initializes progress counters in Redis (zero disk I/O).
5. Dynamic Keyframe Slicing: Slices media into recommended chunk sizes in ephemeral scratch.
6. S3 Decoupled Upload & RabbitMQ Dispatch: Uploads chunks to S3 and enqueues worker tasks.
"""

import os
import sys
import json
import time
import subprocess
import tempfile
import pika

from s3_storage import ensure_bucket_exists, upload_file, generate_job_id, DEFAULT_BUCKET
from extractor import extract_video_metadata as extract_metadata
from classifier import DecisionEngine
from queue_topology import setup_queue_topology, EXCHANGE_NAME, PREMIUM_QUEUE, FREE_QUEUE, PREMIUM_ROUTING_KEY, FREE_ROUTING_KEY
import db
import redis_state

if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8")

RAW_VIDEO = os.path.abspath("./storage/raw/input.mp4")
USER_EMAIL = os.getenv("USER_EMAIL", "alice@example.com") # Defaults to seeded Premium user


def main():
    video_path = sys.argv[1] if len(sys.argv) > 1 else RAW_VIDEO

    if not os.path.exists(video_path):
        alt_path = os.path.abspath("../no-tool/raw/input.mp4")
        if os.path.exists(alt_path):
            video_path = alt_path
        else:
            print(f" [!] Error: Video file not found at '{video_path}'!")
            sys.exit(1)

    print("==================================================")
    print("      SPLITSTREAM INTELLIGENT SCATTER SERVICE     ")
    print("==================================================")
    print(f" [*] Input Video:  {video_path}")
    print(f" [*] User Account: {USER_EMAIL}")

    # 1. Ensure S3 Bucket & Generate Unique Job ID
    bucket = DEFAULT_BUCKET
    ensure_bucket_exists(bucket)
    job_id = generate_job_id()
    print(f" [*] Job ID:       {job_id}")
    print(f" [*] S3 Bucket:    {bucket}")

    # 2. Extract Video Features via FFprobe
    print("\n[Step 1/5] Extracting video metadata and BPPF density...")
    start_ext = time.time()
    try:
        metadata = extract_metadata(video_path)
    except Exception as ext_err:
        print(f" [!] Feature extraction failed: {ext_err}")
        sys.exit(1)

    ext_duration = round(time.time() - start_ext, 2)
    print(f" [OK] Extracted in {ext_duration}s:")
    print(f"      - Resolution: {metadata['resolution']} ({metadata['width']}x{metadata['height']})")
    print(f"      - FPS:        {metadata['fps']}")
    print(f"      - Duration:   {metadata['duration']}s")
    print(f"      - Bitrate:    {metadata['bitrate_kbps']:.1f} kbps")
    print(f"      - BPPF:       {metadata['bits_per_pixel_frame']:.5f}")

    # 3. Query User SLA & Run ML Decision Engine
    print("\n[Step 2/5] Evaluating workload via Random Forest Decision Engine...")
    user_record = db.get_user_by_email(USER_EMAIL)
    sla_tier = user_record.get("subscription_tier", "free")
    print(f" [*] SLA Subscription Tier: {sla_tier.upper()}")

    engine = DecisionEngine()
    decision = engine.evaluate_video(metadata, user_tier=sla_tier)

    print(" [OK] Decision Engine Policy:")
    print(f"      - Processing Mode:       {decision['processing_mode']} (Confidence: {decision['mode_confidence']*100:.1f}%)")
    print(f"      - Recommended Chunk Sec: {decision['recommended_chunk_sec']}s")
    print(f"      - Workload Compute Score:{decision['compute_score']} / 10.0")
    print(f"      - Target Workload Queue: {decision['target_queue']}")

    chunk_sec = decision["recommended_chunk_sec"]
    processing_mode = decision["processing_mode"]
    compute_score = decision["compute_score"]
    target_queue = decision.get("target_queue", PREMIUM_QUEUE)
    routing_key = decision.get("routing_key", PREMIUM_ROUTING_KEY)

    # 4. Upload Original Video to S3 & Persist Metadata to PostgreSQL
    print("\n[Step 3/5] Persisting initial job & metadata to PostgreSQL...")
    original_s3_key = f"raw/{job_id}/original_{os.path.basename(video_path)}"
    upload_file(video_path, original_s3_key, bucket_name=bucket)

    db.create_job(
        job_id=job_id,
        user_email=USER_EMAIL,
        processing_mode=processing_mode,
        sla_tier=sla_tier,
        original_s3_key=original_s3_key,
    )
    db.log_metadata(
        job_id=job_id,
        metadata=metadata,
        compute_score=compute_score,
        recommended_chunk_sec=chunk_sec,
    )
    print(f" [OK] Logged Job '{job_id}' and feature vector to PostgreSQL.")

    # 5. Dynamic Slicing into S3-Decoupled Micro-Chunks
    print(f"\n[Step 4/5] Dynamically slicing video into {chunk_sec}-second GOP chunks...")
    start_split = time.time()

    with tempfile.TemporaryDirectory() as tmp_chunks_dir:
        chunk_pattern = os.path.join(tmp_chunks_dir, "chunk_%03d.mp4")
        cmd = [
            "ffmpeg", "-y", "-i", video_path,
            "-f", "segment", "-segment_time", str(chunk_sec),
            "-c", "copy", "-reset_timestamps", "1",
            chunk_pattern,
        ]
        res = subprocess.run(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        if res.returncode != 0:
            print(" [!] Error executing FFmpeg segment command!")
            sys.exit(1)

        chunk_files = sorted([f for f in os.listdir(tmp_chunks_dir) if f.endswith(".mp4")])
        split_duration = round(time.time() - start_split, 2)
        total_chunks = len(chunk_files)
        print(f" [OK] Sliced into {total_chunks} micro-chunks in {split_duration}s.")

        # Initialize In-Memory Redis Atomic Tracker (zero SQL disk I/O during execution)
        redis_state.init_job(job_id=job_id, total_chunks=total_chunks, recommended_chunk_sec=chunk_sec)
        print(f" [OK] Initialized Redis atomic progress hash for job '{job_id}'.")

        # Upload raw chunks to S3
        print(f"\n[Step 5/5] Uploading {total_chunks} micro-chunks to S3 & enqueuing tasks...")
        start_upload = time.time()
        for idx, chunk_name in enumerate(chunk_files):
            local_chunk_path = os.path.join(tmp_chunks_dir, chunk_name)
            s3_key = f"raw/{job_id}/{chunk_name}"
            upload_file(local_chunk_path, s3_key, bucket_name=bucket)
            if idx % 10 == 0 or idx == total_chunks - 1:
                print(f"   -> Uploaded {idx + 1}/{total_chunks}: s3://{bucket}/{s3_key}")
        upload_duration = round(time.time() - start_upload, 2)
        print(f" [OK] Uploaded all raw chunks in {upload_duration}s.")

        # Dispatch Tasks via RabbitMQ Dual-Tier Exchange
        credentials = pika.PlainCredentials(os.getenv("RABBITMQ_USER", "myuser"), os.getenv("RABBITMQ_PASS", "mypass"))
        rmq_host = os.getenv("RABBITMQ_HOST", "localhost")
        conn = pika.BlockingConnection(pika.ConnectionParameters(rmq_host, 5672, "/", credentials))
        channel = conn.channel()

        # Initialize Exchange & Queue Topology
        setup_queue_topology(channel)

        for idx, chunk_name in enumerate(chunk_files):
            base_name = chunk_name.replace(".mp4", ".ts")
            payload = {
                "job_id": job_id,
                "chunk_index": idx,
                "chunk_name": chunk_name,
                "total_chunks": total_chunks,
                "bucket": bucket,
                "s3_input_key": f"raw/{job_id}/{chunk_name}",
                "sla_tier": sla_tier,
                "routing_key": routing_key,
                "targets": {
                    "1080p": {"res": "1920x1080", "crf": "21", "s3_out_key": f"processed/{job_id}/1080p/out_{base_name}"},
                    "720p":  {"res": "1280x720",  "crf": "23", "s3_out_key": f"processed/{job_id}/720p/out_{base_name}"},
                    "480p":  {"res": "856x480",   "crf": "25", "s3_out_key": f"processed/{job_id}/480p/out_{base_name}"},
                    "240p":  {"res": "432x240",   "crf": "28", "s3_out_key": f"processed/{job_id}/240p/out_{base_name}"},
                    "180p":  {"res": "320x180",   "crf": "30", "s3_out_key": f"processed/{job_id}/180p/out_{base_name}"},
                }
            }
            channel.basic_publish(
                exchange=EXCHANGE_NAME,
                routing_key=routing_key,
                body=json.dumps(payload),
                properties=pika.BasicProperties(
                    delivery_mode=pika.DeliveryMode.Persistent,
                    headers={"sla_tier": sla_tier, "job_id": job_id}
                ),
            )

        conn.close()

    print("\n==================================================")
    print(f" [SUCCESS] Scatter Complete for Job: {job_id}")
    print(f" [*] Exchange: {EXCHANGE_NAME} -> Routing Key: {routing_key} (Queue: {target_queue})")
    print(f" [*] Dispatched {total_chunks} tasks to queue '{target_queue}'.")
    print(f" [*] Automated Gather Daemon will reduce job upon completion, or run:")
    print(f"       python merger.py {job_id}")
    print("==================================================")
    return job_id


if __name__ == "__main__":
    main()