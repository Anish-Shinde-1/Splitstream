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


def dispatch_transcode_tasks(
    job_id: str,
    chunk_files: list,
    total_chunks: int,
    sla_tier: str,
    routing_key: str,
    bucket_name: str = DEFAULT_BUCKET,
):
    """
    Publishes persistent transcode tasks to RabbitMQ direct exchange with headers.
    """
    conn = get_rabbitmq_connection()
    channel = conn.channel()

    # Ensure queue topology
    setup_queue_topology(channel)

    for idx, chunk_name in enumerate(chunk_files):
        base_name = chunk_name.replace(".mp4", ".ts")
        payload = {
            "job_id": job_id,
            "chunk_index": idx,
            "chunk_name": chunk_name,
            "total_chunks": total_chunks,
            "bucket": bucket_name,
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
