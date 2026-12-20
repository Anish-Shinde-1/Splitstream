"""
SplitStream Distributed Transcode Worker.
Subscribes to RabbitMQ queues, downloads raw micro-chunks from S3,
transcodes them into ABR tiers, uploads results, and updates Redis atomic state.
"""

import os
import json
import time
import threading
import tempfile
import sys
import pika

from src.core.config import (
    DEFAULT_BUCKET,
    FALLBACK_FPS,
    RABBITMQ_HOST,
    RABBITMQ_PORT,
    RABBITMQ_USER,
    RABBITMQ_PASS,
)
from src.core.storage import download_file
from src.core.redis_state import record_chunk_complete, get_redis_client
from src.messaging.topology import setup_queue_topology
from src.worker.chaos import should_trigger_preemption, inject_preemption
from src.worker.transcoder import transcode_chunk_to_abr

WORKER_POOL = os.getenv("WORKER_POOL", "spot").upper()
WORKER_NAME = f"{WORKER_POOL}-{os.getenv('HOSTNAME', 'stateless_worker')}"
QUEUE_NAMES = os.getenv("QUEUE_NAMES", "premium_queue,free_queue").split(",")
HEARTBEAT_POLL_INTERVAL_SEC = float(os.getenv("HEARTBEAT_POLL_INTERVAL_SEC", "1.0"))


def _notify_job_failed(redis_client, job_id: str, chunk_index, error: str):
    """Marks a job failed in Redis and publishes job_failed before permanent DLQ rejection."""
    if not job_id:
        return
    try:
        client = redis_client or get_redis_client(retries=1, delay=0.1)
        if not client:
            return
        client.hset(f"job:{job_id}", mapping={"status": "failed", "error": str(error)})
        client.publish(
            f"job_events:{job_id}",
            json.dumps({
                "event": "job_failed",
                "job_id": job_id,
                "chunk_index": chunk_index,
                "worker_id": WORKER_NAME,
                "error": str(error),
            }),
        )
    except Exception as notify_err:
        print(f"   [{WORKER_NAME}] [!] Failed to emit job_failed for '{job_id}': {notify_err}", flush=True)


def create_callback(redis_client, heartbeat_interval: float = None):
    """Factory to create a message callback with the initialized redis client."""
    poll_interval = max(0.01, HEARTBEAT_POLL_INTERVAL_SEC if heartbeat_interval is None else heartbeat_interval)

    def callback(ch, method, properties, body):
        try:
            task = json.loads(body.decode())
        except Exception as parse_err:
            print(f" [{WORKER_NAME}] [X] Invalid JSON payload: {parse_err}", flush=True)
            ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)
            return

        job_id = task.get("job_id", "unknown_job")
        idx = task.get("chunk_index", 0)
        total_chunks = task.get("total_chunks", "?")
        bucket = task.get("bucket", DEFAULT_BUCKET)
        s3_input_key = task.get("s3_input_key")
        targets = task.get("targets", {})
        raw_fps = task.get("fps")
        try:
            task_fps = float(raw_fps) if raw_fps is not None and float(raw_fps) > 0 else FALLBACK_FPS
        except (TypeError, ValueError):
            task_fps = FALLBACK_FPS

        is_redelivered = getattr(method, "redelivered", False)
        if is_redelivered:
            print(f" [{WORKER_NAME}] [FAILOVER-RECOVERY] Recovered Chunk #{idx} previously orphaned by preemption!", flush=True)

        # Spot Preemption Chaos Simulation
        if should_trigger_preemption():
            inject_preemption(
                ch=ch,
                delivery_tag=method.delivery_tag,
                job_id=job_id,
                chunk_index=idx,
                worker_id=WORKER_NAME,
                redis_client=redis_client,
            )
            return

        print(f"\n [{WORKER_NAME}] [*] [{job_id}] Chunk #{idx}/{total_chunks} received from '{method.routing_key}'! Transcoding...", flush=True)
        chunk_start_t = time.time()

        if redis_client:
            try:
                redis_client.publish(
                    f"job_events:{job_id}",
                    json.dumps({
                        "event": "chunk_started",
                        "job_id": job_id,
                        "chunk_index": idx,
                        "total_chunks": total_chunks,
                        "worker_id": WORKER_NAME,
                    }),
                )
            except Exception:
                pass

        # Ephemeral Isolation: Run download/encode in a background thread so AMQP heartbeats stay alive
        outcome = {"dl_err": None, "transcode_err": None, "all_successful": False, "metrics": {}}

        def _run_chunk_work():
            with tempfile.TemporaryDirectory() as tmpdir:
                local_input = os.path.join(tmpdir, "input.mp4")

                dl_start = time.time()
                try:
                    download_file(s3_input_key, local_input, bucket_name=bucket)
                    dl_elapsed = round(time.time() - dl_start, 2)
                    print(f"   [{WORKER_NAME}] -> Pulled s3://{bucket}/{s3_input_key} in {dl_elapsed}s", flush=True)
                except Exception as dl_err:
                    outcome["dl_err"] = dl_err
                    return

                try:
                    all_ok, metrics = transcode_chunk_to_abr(
                        local_input=local_input,
                        tmpdir=tmpdir,
                        targets=targets,
                        bucket_name=bucket,
                        worker_name=WORKER_NAME,
                        fps=task_fps,
                    )
                    outcome["all_successful"] = all_ok
                    outcome["metrics"] = metrics
                except Exception as transcode_err:
                    outcome["transcode_err"] = transcode_err

        work_thread = threading.Thread(target=_run_chunk_work, daemon=True)
        work_thread.start()
        conn = getattr(ch, "connection", None)
        heartbeat_failed = False
        while work_thread.is_alive():
            work_thread.join(timeout=poll_interval)
            if not heartbeat_failed and conn is not None and hasattr(conn, "process_data_events"):
                try:
                    conn.process_data_events()
                except Exception as hb_err:
                    heartbeat_failed = True
                    print(f"   [{WORKER_NAME}] [!] RabbitMQ heartbeat pump error: {hb_err}", flush=True)

        if outcome["dl_err"] is not None:
            dl_err = outcome["dl_err"]
            error_code = str(getattr(dl_err, "response", {}).get("Error", {}).get("Code", ""))
            is_permanent_missing = error_code in ("NoSuchKey", "404")
            print(f"   [{WORKER_NAME}] [X] Error downloading S3 object {s3_input_key}: {dl_err}", flush=True)
            if is_permanent_missing:
                _notify_job_failed(
                    redis_client,
                    job_id,
                    idx,
                    f"Permanent S3 download failure ({error_code}) for chunk #{idx}: {dl_err}",
                )
            ch.basic_nack(delivery_tag=method.delivery_tag, requeue=not is_permanent_missing)
            return

        if outcome["transcode_err"] is not None:
            print(f"   [{WORKER_NAME}] [X] Unexpected transcode error on Chunk #{idx}: {outcome['transcode_err']}", flush=True)

        all_successful = outcome["all_successful"]

        # In-Memory Atomic State Update & Message Acknowledgment
        total_elapsed = round(time.time() - chunk_start_t, 2)
        if all_successful:
            try:
                completed_count, is_complete = record_chunk_complete(
                    job_id=job_id,
                    chunk_index=idx,
                    worker_id=WORKER_NAME,
                    duration=total_elapsed,
                    client=redis_client,
                )
            except Exception as redis_err:
                print(f"   [{WORKER_NAME}] [!] Redis state update failed, requeuing chunk #{idx}: {redis_err}", flush=True)
                ch.basic_nack(delivery_tag=method.delivery_tag, requeue=True)
            else:
                print(f" [{WORKER_NAME}] [OK] Chunk #{idx} Complete! Total Time: {total_elapsed}s", flush=True)
                print(f"   [{WORKER_NAME}] [REDIS] In-Memory Progress: {completed_count}/{total_chunks} (Job Complete: {is_complete})", flush=True)
                ch.basic_ack(delivery_tag=method.delivery_tag)
        else:
            print(f" [{WORKER_NAME}] [X] Rejecting Chunk #{idx} to DLQ...", flush=True)
            reason = (
                f"Transcode exception on chunk #{idx}: {outcome['transcode_err']}"
                if outcome["transcode_err"] is not None
                else f"Chunk #{idx} failed transcoding or upload and was rejected to transcode_dlq"
            )
            _notify_job_failed(redis_client, job_id, idx, reason)
            ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)

    return callback


def start_worker():
    """Initializes connections and begins message consumption loop."""
    redis_client = None
    try:
        redis_client = get_redis_client()
    except Exception as r_err:
        print(f" [{WORKER_NAME}] Notice: Redis client init deferred: {r_err}", flush=True)

    print(f"==================================================", flush=True)
    print(f"  SPLITSTREAM WORKER: {WORKER_NAME} INITIALIZING  ", flush=True)
    print(f"==================================================", flush=True)

    credentials = pika.PlainCredentials(RABBITMQ_USER, RABBITMQ_PASS)
    parameters = pika.ConnectionParameters(RABBITMQ_HOST, RABBITMQ_PORT, "/", credentials)

    conn = None
    while not conn:
        try:
            print(f" [{WORKER_NAME}] Connecting to RabbitMQ at {RABBITMQ_HOST}:{RABBITMQ_PORT}...", flush=True)
            conn = pika.BlockingConnection(parameters)
        except pika.exceptions.AMQPConnectionError:
            print(f" [{WORKER_NAME}] RabbitMQ not ready yet. Retrying in 3s...", flush=True)
            time.sleep(3)

    channel = conn.channel()
    channel.basic_qos(prefetch_count=1)

    setup_queue_topology(channel)

    active_queues = [q.strip() for q in QUEUE_NAMES if q.strip()]
    callback_fn = create_callback(redis_client)

    print(f" [*] {WORKER_NAME} online. Listening to {active_queues}...", flush=True)
    for q_name in active_queues:
        channel.basic_consume(queue=q_name, on_message_callback=callback_fn)

    channel.start_consuming()


if __name__ == "__main__":
    start_worker()
