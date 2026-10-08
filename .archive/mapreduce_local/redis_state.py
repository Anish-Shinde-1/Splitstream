import os
import json
import time
import redis

REDIS_HOST = os.getenv("REDIS_HOST", "localhost")
REDIS_PORT = int(os.getenv("REDIS_PORT", 6379))


def get_redis_client(retries=5, delay=2):
    """Establishes connection to Redis with automatic retry."""
    for attempt in range(1, retries + 1):
        try:
            client = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)
            if client.ping():
                return client
        except (redis.ConnectionError, redis.TimeoutError) as err:
            if attempt == retries:
                raise RuntimeError(f"Could not connect to Redis at {REDIS_HOST}:{REDIS_PORT}: {err}")
            time.sleep(delay)
    return redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)


def init_job(job_id, total_chunks, recommended_chunk_sec=2, client=None):
    """Initializes ephemeral atomic progress hash in Redis."""
    r = client or get_redis_client()
    key = f"job:{job_id}"
    r.hset(key, mapping={
        "total_chunks": int(total_chunks),
        "completed_chunks": 0,
        "status": "processing",
        "recommended_chunk_sec": int(recommended_chunk_sec),
        "start_time": time.time(),
    })
    # Set 24-hour expiration so Redis stays clean
    r.expire(key, 86400)
    r.expire(f"job:{job_id}:timing", 86400)


def record_chunk_complete(job_id, chunk_index, worker_id, duration, client=None):
    """
    Atomically records a chunk completion in memory.
    Returns (completed_count, is_job_complete).
    """
    r = client or get_redis_client()
    job_key = f"job:{job_id}"
    timing_key = f"job:{job_id}:timing"

    # 1. Atomic In-Memory Increment (Sub-millisecond, zero disk I/O)
    completed_count = r.hincrby(job_key, "completed_chunks", 1)

    # 2. Record chunk duration in timing hash
    r.hset(timing_key, f"chunk_{chunk_index}", json.dumps({
        "worker": worker_id,
        "duration": round(duration, 2),
        "timestamp": time.time(),
    }))

    # 3. Check if all chunks completed
    total = int(r.hget(job_key, "total_chunks") or 0)
    is_complete = completed_count >= total

    if is_complete:
        r.hset(job_key, "status", "completed")

    # 4. Broadcast live event via Redis Pub/Sub for WebSockets
    event_payload = json.dumps({
        "job_id": job_id,
        "chunk_index": chunk_index,
        "completed_chunks": completed_count,
        "total_chunks": total,
        "progress_percent": round((completed_count / total) * 100, 1) if total > 0 else 100,
        "worker_id": worker_id,
        "is_complete": is_complete,
    })
    r.publish(f"job_events:{job_id}", event_payload)

    return completed_count, is_complete


def get_job_progress(job_id, client=None):
    """Fetches real-time in-memory progress for a given job."""
    r = client or get_redis_client()
    data = r.hgetall(f"job:{job_id}")
    if not data:
        return None
    total = int(data.get("total_chunks", 0))
    completed = int(data.get("completed_chunks", 0))
    return {
        "job_id": job_id,
        "status": data.get("status", "unknown"),
        "total_chunks": total,
        "completed_chunks": completed,
        "progress_percent": round((completed / total) * 100, 1) if total > 0 else 0,
        "recommended_chunk_sec": int(data.get("recommended_chunk_sec", 2)),
    }


def get_all_chunk_timings(job_id, client=None):
    """Retrieves all chunk timings for batch-flushing to PostgreSQL upon job completion."""
    r = client or get_redis_client()
    raw = r.hgetall(f"job:{job_id}:timing")
    timings = {}
    for k, v in raw.items():
        try:
            timings[k] = json.loads(v)
        except Exception:
            timings[k] = v
    return timings
