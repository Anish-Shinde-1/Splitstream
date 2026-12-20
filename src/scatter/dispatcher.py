"""
SplitStream Task Dispatcher.
Uploads raw micro-chunks to S3 and publishes persistent transcode tasks to RabbitMQ dual-tier exchanges.
"""

import os
import json
import time
import pika

from src.core.config import DEFAULT_BUCKET, EXCHANGE_NAME
from src.core.storage import upload_file
from src.messaging.topology import get_rabbitmq_connection, setup_queue_topology


def upload_chunks_to_s3(chunk_files: list, tmp_chunks_dir: str, job_id: str, bucket_name: str = DEFAULT_BUCKET):
    """Uploads micro-chunks to S3 raw prefix."""
    total_chunks = len(chunk_files)
    start_upload = time.time()

    for idx, chunk_name in enumerate(chunk_files):
        local_chunk_path = os.path.join(tmp_chunks_dir, chunk_name)
        s3_key = f"raw/{job_id}/{chunk_name}"
        upload_file(local_chunk_path, s3_key, bucket_name=bucket_name)
        if idx % 10 == 0 or idx == total_chunks - 1:
            print(f"   -> Uploaded {idx + 1}/{total_chunks}: s3://{bucket_name}/{s3_key}", flush=True)

    upload_duration = round(time.time() - start_upload, 2)
    print(f" [OK] Uploaded all raw chunks in {upload_duration}s.", flush=True)


ALL_TARGET_CONFIGS = {
    "1080p": {"res": "1920x1080", "height": 1080, "base_crf": 21},
    "720p":  {"res": "1280x720",  "height": 720,  "base_crf": 23},
    "480p":  {"res": "856x480",   "height": 480,  "base_crf": 25},
    "240p":  {"res": "432x240",   "height": 240,  "base_crf": 28},
    "180p":  {"res": "320x180",   "height": 180,  "base_crf": 30},
}


def dispatch_transcode_tasks(
    job_id: str,
    chunk_files: list,
    total_chunks: int,
    sla_tier: str,
    routing_key: str,
    bucket_name: str = DEFAULT_BUCKET,
    target_resolutions: list = None,
    quality_preset: str = "balanced",
    source_height: int = None,
    source_fps: float = None,
):
    """
    Publishes persistent transcode tasks to RabbitMQ direct exchange with headers.
    Customizes output target resolutions and CRF encoding presets based on user specifications.
    Strictly filters out any resolutions exceeding source_height to prevent invalid upscaling.
    """
    conn = get_rabbitmq_connection()
    channel = conn.channel()

    # Ensure queue topology
    setup_queue_topology(channel)

    # Resolve target resolutions ladder
    candidates = target_resolutions or list(ALL_TARGET_CONFIGS.keys())
    selected_resolutions = []
    for r in candidates:
        if r in ALL_TARGET_CONFIGS:
            cfg = ALL_TARGET_CONFIGS[r]
            if source_height and cfg["height"] > source_height:
                print(f" [!] Upscaling prevention: Dropping {r} (target {cfg['height']}px > source {source_height}px)", flush=True)
                continue
            selected_resolutions.append(r)

    if not selected_resolutions:
        # Fallback to smallest valid rendition
        selected_resolutions = ["180p"]

    # Adjust CRF based on quality preset
    crf_offset = -3 if quality_preset == "high" else (+4 if quality_preset == "compact" else 0)

    for idx, chunk_name in enumerate(chunk_files):
        base_name = chunk_name.replace(".mp4", ".ts")
        targets_payload = {}
        for res_label in selected_resolutions:
            cfg = ALL_TARGET_CONFIGS[res_label]
            adjusted_crf = str(max(14, min(40, cfg["base_crf"] + crf_offset)))
            targets_payload[res_label] = {
                "res": cfg["res"],
                "crf": adjusted_crf,
                "s3_out_key": f"processed/{job_id}/{res_label}/out_{base_name}",
            }

        payload = {
            "job_id": job_id,
            "chunk_index": idx,
            "chunk_name": chunk_name,
            "total_chunks": total_chunks,
            "bucket": bucket_name,
            "s3_input_key": f"raw/{job_id}/{chunk_name}",
            "sla_tier": sla_tier,
            "routing_key": routing_key,
            "targets": targets_payload,
        }
        if source_fps is not None and float(source_fps) > 0:
            payload["fps"] = float(source_fps)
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
