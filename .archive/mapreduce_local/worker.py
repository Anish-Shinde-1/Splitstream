import os
import json
import time
import subprocess
import tempfile
import sys
import pika
from s3_storage import download_file, upload_file, ensure_bucket_exists, DEFAULT_BUCKET
from redis_state import record_chunk_complete, get_redis_client
from chaos_worker import should_trigger_preemption, inject_preemption

HOST = os.getenv("RABBITMQ_HOST", "localhost")
USER = os.getenv("RABBITMQ_USER", "myuser")
PASS = os.getenv("RABBITMQ_PASS", "mypass")
WORKER_POOL = os.getenv("WORKER_POOL", "spot").upper()
WORKER_NAME = f"{WORKER_POOL}-{os.getenv('HOSTNAME', 'stateless_worker')}"
QUEUE_NAMES = os.getenv("QUEUE_NAMES", "transcode_queue,premium_queue,free_queue").split(",")

redis_client = None
try:
    redis_client = get_redis_client()
except Exception as r_err:
    print(f" [{WORKER_NAME}] Notice: Redis client init deferred: {r_err}", flush=True)

print(f"==================================================", flush=True)
print(f"  SPLITSTREAM WORKER: {WORKER_NAME} INITIALIZING  ", flush=True)
print(f"==================================================", flush=True)

# 1. Connect to RabbitMQ with retry loop
credentials = pika.PlainCredentials(USER, PASS)
parameters = pika.ConnectionParameters(HOST, 5672, "/", credentials)

conn = None
while not conn:
    try:
        print(f" [{WORKER_NAME}] Connecting to RabbitMQ at {HOST}:5672...", flush=True)
        conn = pika.BlockingConnection(parameters)
    except pika.exceptions.AMQPConnectionError:
        print(f" [{WORKER_NAME}] RabbitMQ not ready yet. Retrying in 3s...", flush=True)
        time.sleep(3)

channel = conn.channel()
channel.basic_qos(prefetch_count=1)

from queue_topology import setup_queue_topology

# Initialize primary exchange, queues with DLX, and bindings
setup_queue_topology(channel)

active_queues = [q.strip() for q in QUEUE_NAMES if q.strip()]
print(f" [{WORKER_NAME}] Connected to RabbitMQ. Subscribing to: {active_queues}", flush=True)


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

    is_redelivered = getattr(method, "redelivered", False)
    if is_redelivered:
        print(f" [{WORKER_NAME}] [FAILOVER-RECOVERY] Recovered Chunk #{idx} previously orphaned by preemption!", flush=True)

    # Spot Preemption Chaos Simulation (evaluates probability if CHAOS_MODE is enabled)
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
    all_successful = True

    # 2. Ephemeral Isolation: Scratch space in container /tmp, auto-wiped on exit
    with tempfile.TemporaryDirectory() as tmpdir:
        local_input = os.path.join(tmpdir, "input.mp4")

        # Download raw chunk from S3
        dl_start = time.time()
        try:
            download_file(s3_input_key, local_input, bucket_name=bucket)
            dl_elapsed = round(time.time() - dl_start, 2)
            print(f"   [{WORKER_NAME}] -> Pulled s3://{bucket}/{s3_input_key} in {dl_elapsed}s", flush=True)
        except Exception as dl_err:
            print(f"   [{WORKER_NAME}] [X] Error downloading S3 object {s3_input_key}: {dl_err}", flush=True)
            ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)
            return

        # 3. Transcode across each resolution in the ABR ladder
        for label, config in targets.items():
            res_start_t = time.time()
            s3_out_key = config["s3_out_key"]
            res = config["res"]
            crf = config["crf"]
            local_out = os.path.join(tmpdir, f"out_{label}.ts")

            cmd = [
                "ffmpeg", "-y", "-fflags", "+genpts", "-i", local_input,
                "-vf", f"scale={res},fps=30",
                "-c:v", "libx264", "-preset", "fast", "-crf", crf,
                "-video_track_timescale", "90000",
                "-c:a", "aac", "-ar", "48000",
                "-avoid_negative_ts", "make_zero",
                local_out,
            ]

            res_code = subprocess.run(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            res_elapsed = round(time.time() - res_start_t, 2)

            if res_code.returncode == 0 and os.path.exists(local_out):
                # Upload transcoded .ts segment to S3
                up_start = time.time()
                try:
                    upload_file(local_out, s3_out_key, bucket_name=bucket)
                    up_elapsed = round(time.time() - up_start, 2)
                    print(f"   [{WORKER_NAME}] -> {label} ({res}) done in {res_elapsed}s | S3 upload {up_elapsed}s", flush=True)
                except Exception as up_err:
                    print(f"   [{WORKER_NAME}] [X] S3 upload error for {s3_out_key}: {up_err}", flush=True)
                    all_successful = False
                    break
            else:
                print(f"   [{WORKER_NAME}] [X] FFmpeg transcoding failed on {label} ({res})!", flush=True)
                all_successful = False
                break

    # 4. In-Memory Atomic State Update & Message Acknowledgment
    total_elapsed = round(time.time() - chunk_start_t, 2)
    if all_successful:
        try:
            completed_count, is_complete = record_chunk_complete(
                job_id=job_id,
                chunk_index=idx,
                worker_id=WORKER_NAME,
                duration=total_elapsed,
            )
            print(f" [{WORKER_NAME}] [OK] Chunk #{idx} Complete! Total Time: {total_elapsed}s", flush=True)
            print(f"   [{WORKER_NAME}] [REDIS] In-Memory Progress: {completed_count}/{total_chunks} (Job Complete: {is_complete})", flush=True)
        except Exception as redis_err:
            print(f"   [{WORKER_NAME}] [!] Redis state update warning: {redis_err}", flush=True)

        ch.basic_ack(delivery_tag=method.delivery_tag)
    else:
        print(f" [{WORKER_NAME}] [X] Rejecting Chunk #{idx} to DLQ...", flush=True)
        ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)


print(f" [*] {WORKER_NAME} online. Listening to {active_queues}...", flush=True)
for q_name in active_queues:
    channel.basic_consume(queue=q_name, on_message_callback=callback)

channel.start_consuming()