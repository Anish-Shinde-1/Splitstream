"""
SplitStream In-Memory Atomic State & Event Tracking.
Leverages Redis Sets (SADD/SCARD) and Pub/Sub for idempotent coordination with zero SQL disk I/O.
"""

import json
import time
import redis

from src.core.config import REDIS_HOST, REDIS_PORT

JOB_TTL_SECONDS = 86400


def get_redis_client(host=None, port=None, retries=5, delay=2) -> redis.Redis:
    """Establishes connection to Redis with automatic retry logic."""
    r_host = host or REDIS_HOST
    r_port = port or REDIS_PORT

    for attempt in range(1, retries + 1):
        try:
            client = redis.Redis(host=r_host, port=r_port, decode_responses=True)
            if client.ping():
                return client
        except (redis.ConnectionError, redis.TimeoutError) as err:
            if attempt == retries:
                raise RuntimeError(f"Could not connect to Redis at {r_host}:{r_port}: {err}")
            time.sleep(delay)
    return redis.Redis(host=r_host, port=r_port, decode_responses=True)


def init_job(job_id: str, total_chunks: int, recommended_chunk_sec: int = 2, client: redis.Redis = None):
    """Initializes ephemeral atomic progress hash in Redis."""
    r = client or get_redis_client()
    key = f"job:{job_id}"
    r.delete(f"job:{job_id}:completed_set")
    r.hdel(key, "completion_published")
    r.hset(key, mapping={
        "total_chunks": int(total_chunks),
        "completed_chunks": 0,
        "status": "processing",
        "recommended_chunk_sec": int(recommended_chunk_sec),
        "start_time": time.time(),
    })
    # Set 24-hour expiration so Redis memory stays clean
    r.expire(key, JOB_TTL_SECONDS)


def record_chunk_complete(job_id: str, chunk_index: int, worker_id: str, duration: float, client: redis.Redis = None) -> tuple:
    """
    Idempotently records a chunk completion in memory using a Redis Set.
    Returns (completed_count, is_job_complete), where is_job_complete is True
    at most once when all unique chunks finish (transitioning status to 'gathering').
    """
    r = client or get_redis_client()
    job_key = f"job:{job_id}"
    completed_set_key = f"job:{job_id}:completed_set"
    timing_key = f"job:{job_id}:timing"

    # 1. Idempotent chunk tracking via Redis Set (prevents duplicate redelivery inflation)
    added = r.sadd(completed_set_key, str(chunk_index))
    r.expire(completed_set_key, JOB_TTL_SECONDS)
    if added:
        if hasattr(r, "hincrby"):
            r.hincrby("system:stats", "total_processed_chunks", 1)
        else:
            prev_chunks = int(r.hget("system:stats", "total_processed_chunks") or 0)
            r.hset("system:stats", "total_processed_chunks", prev_chunks + 1)
        if duration is not None:
            stat_field = "ondemand_compute_sec" if str(worker_id).upper().startswith("ONDEMAND") else "spot_compute_sec"
            if hasattr(r, "hincrbyfloat"):
                r.hincrbyfloat("system:stats", stat_field, float(duration))
            else:
                prev = float(r.hget("system:stats", stat_field) or 0.0)
                r.hset("system:stats", stat_field, round(prev + float(duration), 4))
    completed_count = int(r.scard(completed_set_key))
    r.hset(job_key, "completed_chunks", completed_count)

    # 2. Record chunk duration in timing hash
    r.hset(timing_key, f"chunk_{chunk_index}", json.dumps({
        "worker": worker_id,
        "duration": round(duration, 2),
        "timestamp": time.time(),
    }))
    r.expire(timing_key, JOB_TTL_SECONDS)

    # 3. Trigger gathering at most once when all expected unique chunks complete
    total = int(r.hget(job_key, "total_chunks") or 0)
    all_chunks_done = total > 0 and completed_count >= total
    is_complete = False

    if all_chunks_done and r.hsetnx(job_key, "completion_published", 1):
        is_complete = True
        r.hset(job_key, "status", "gathering")

    # 4. Broadcast live event via Redis Pub/Sub for WebSockets and Gather Daemon
    event_payload = json.dumps({
        "event": "chunk_completed",
        "job_id": job_id,
        "chunk_index": chunk_index,
        "completed_chunks": completed_count,
        "total_chunks": total,
        "progress_percent": round((completed_count / total) * 100, 1) if total > 0 else 0.0,
        "worker_id": worker_id,
        "is_complete": is_complete,
        "duration": round(duration, 2),
    })
    r.publish(f"job_events:{job_id}", event_payload)

    return completed_count, is_complete


def mark_job_completed(job_id: str, client: redis.Redis = None):
    """Marks a job as completed in Redis after Gather finishes stitching and packaging."""
    r = client or get_redis_client()
    r.hset(f"job:{job_id}", "status", "completed")


def get_job_progress(job_id: str, client: redis.Redis = None) -> dict:
    """Fetches real-time in-memory progress for a given job."""
    r = client or get_redis_client()
    data = r.hgetall(f"job:{job_id}")
    if not data:
        return None
    total = int(data.get("total_chunks", 0))
    set_count = int(r.scard(f"job:{job_id}:completed_set"))
    completed = set_count if set_count > 0 else int(data.get("completed_chunks", 0))
    return {
        "job_id": job_id,
        "status": data.get("status", "unknown"),
        "total_chunks": total,
        "completed_chunks": completed,
        "progress_percent": round((completed / total) * 100, 1) if total > 0 else 0.0,
        "recommended_chunk_sec": int(data.get("recommended_chunk_sec", 2)),
    }


def get_all_chunk_timings(job_id: str, client: redis.Redis = None) -> dict:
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
