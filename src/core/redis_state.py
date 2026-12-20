"""
SplitStream In-Memory Atomic State & Event Tracking.
Leverages Redis Sets (SADD/SCARD) and Pub/Sub for idempotent coordination with zero SQL disk I/O.
"""

import json
import time
import redis

from src.core.config import REDIS_HOST, REDIS_PORT

JOB_TTL_SECONDS = 86400

_RECORD_CHUNK_LUA = """
local job_key = KEYS[1]
local set_key = KEYS[2]
local timing_key = KEYS[3]
local stats_key = KEYS[4]

local chunk_idx = ARGV[1]
local timing_json = ARGV[2]
local ttl = tonumber(ARGV[3])
local chunk_stat_field = ARGV[4]
local compute_stat_field = ARGV[5]
local duration_str = ARGV[6]

local added = redis.call('SADD', set_key, chunk_idx)
redis.call('EXPIRE', set_key, ttl)
redis.call('HSET', timing_key, 'chunk_' .. chunk_idx, timing_json)
redis.call('EXPIRE', timing_key, ttl)

if added == 1 then
    redis.call('HINCRBY', stats_key, 'total_processed_chunks', 1)
    redis.call('HINCRBY', stats_key, chunk_stat_field, 1)
    if duration_str ~= '' then
        redis.call('HINCRBYFLOAT', stats_key, compute_stat_field, tonumber(duration_str))
    end
end

local completed = tonumber(redis.call('SCARD', set_key)) or 0
redis.call('HSET', job_key, 'completed_chunks', completed)
if redis.call('TTL', job_key) < 0 then
    redis.call('EXPIRE', job_key, ttl)
end

local total = tonumber(redis.call('HGET', job_key, 'total_chunks') or '0') or 0
local is_complete = 0
if total > 0 and completed >= total then
    if redis.call('HSETNX', job_key, 'completion_published', 1) == 1 then
        is_complete = 1
        redis.call('HSET', job_key, 'status', 'gathering')
    end
end

return {completed, total, is_complete, added}
"""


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


def init_job(
    job_id: str,
    total_chunks: int,
    recommended_chunk_sec: int = 2,
    target_resolutions: list = None,
    client: redis.Redis = None,
):
    """Initializes ephemeral atomic progress hash in Redis and clears stale per-job keys."""
    r = client or get_redis_client()
    key = f"job:{job_id}"
    r.delete(f"job:{job_id}:completed_set")
    r.delete(f"job:{job_id}:timing")
    r.hdel(key, "completion_published", "error")
    mapping = {
        "total_chunks": int(total_chunks),
        "completed_chunks": 0,
        "status": "processing",
        "recommended_chunk_sec": int(recommended_chunk_sec),
        "start_time": time.time(),
    }
    if target_resolutions:
        mapping["target_resolutions"] = json.dumps(list(target_resolutions))
    else:
        r.hdel(key, "target_resolutions")
    r.hset(key, mapping=mapping)
    # Set 24-hour expiration so Redis memory stays clean
    r.expire(key, JOB_TTL_SECONDS)


def _hincrby_compat(r, key: str, field: str, amount: int = 1):
    if hasattr(r, "hincrby"):
        r.hincrby(key, field, amount)
    else:
        prev = int(r.hget(key, field) or 0)
        r.hset(key, field, prev + amount)


def _hincrbyfloat_compat(r, key: str, field: str, amount: float):
    if hasattr(r, "hincrbyfloat"):
        r.hincrbyfloat(key, field, amount)
    else:
        prev = float(r.hget(key, field) or 0.0)
        r.hset(key, field, round(prev + amount, 4))


def record_chunk_complete(job_id: str, chunk_index: int, worker_id: str, duration: float, client: redis.Redis = None) -> tuple:
    """
    Atomically and idempotently records a chunk completion using a Redis Lua script.
    Tracks Spot vs. On-Demand chunk/compute counters separately and returns
    (completed_count, is_job_complete), where is_job_complete is True at most once.
    """
    r = client or get_redis_client()
    job_key = f"job:{job_id}"
    completed_set_key = f"job:{job_id}:completed_set"
    timing_key = f"job:{job_id}:timing"
    stats_key = "system:stats"

    is_ondemand = str(worker_id).upper().startswith("ONDEMAND")
    chunk_stat_field = "ondemand_processed_chunks" if is_ondemand else "spot_processed_chunks"
    compute_stat_field = "ondemand_compute_sec" if is_ondemand else "spot_compute_sec"
    rounded_duration = round(float(duration), 2) if duration is not None else 0.0
    duration_arg = str(float(duration)) if duration is not None else ""

    timing_payload = json.dumps({
        "worker": worker_id,
        "duration": rounded_duration,
        "timestamp": time.time(),
    })

    if callable(getattr(r, "eval", None)):
        res = r.eval(
            _RECORD_CHUNK_LUA,
            4,
            job_key,
            completed_set_key,
            timing_key,
            stats_key,
            str(chunk_index),
            timing_payload,
            str(JOB_TTL_SECONDS),
            chunk_stat_field,
            compute_stat_field,
            duration_arg,
        )
        completed_count = int(res[0])
        total = int(res[1])
        is_complete = bool(int(res[2]))
    else:
        # Fallback for lightweight in-memory test doubles without a Lua interpreter
        added = r.sadd(completed_set_key, str(chunk_index))
        r.expire(completed_set_key, JOB_TTL_SECONDS)
        r.hset(timing_key, f"chunk_{chunk_index}", timing_payload)
        r.expire(timing_key, JOB_TTL_SECONDS)
        if added:
            _hincrby_compat(r, stats_key, "total_processed_chunks", 1)
            _hincrby_compat(r, stats_key, chunk_stat_field, 1)
            if duration is not None:
                _hincrbyfloat_compat(r, stats_key, compute_stat_field, float(duration))
        completed_count = int(r.scard(completed_set_key))
        r.hset(job_key, "completed_chunks", completed_count)

        total = int(r.hget(job_key, "total_chunks") or 0)
        all_chunks_done = total > 0 and completed_count >= total
        is_complete = False
        if all_chunks_done and r.hsetnx(job_key, "completion_published", 1):
            is_complete = True
            r.hset(job_key, "status", "gathering")

    # Broadcast live event via Redis Pub/Sub for WebSockets and Gather Daemon
    event_payload = json.dumps({
        "event": "chunk_completed",
        "job_id": job_id,
        "chunk_index": chunk_index,
        "completed_chunks": completed_count,
        "total_chunks": total,
        "progress_percent": round((completed_count / total) * 100, 1) if total > 0 else 0.0,
        "worker_id": worker_id,
        "is_complete": is_complete,
        "duration": rounded_duration,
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
    raw_start = data.get("start_time")
    try:
        start_time = float(raw_start) if raw_start is not None else None
    except (TypeError, ValueError):
        start_time = None
    target_resolutions = None
    raw_targets = data.get("target_resolutions")
    if raw_targets:
        try:
            parsed = json.loads(raw_targets)
            if isinstance(parsed, list):
                target_resolutions = parsed
        except Exception:
            pass
    return {
        "job_id": job_id,
        "status": data.get("status", "unknown"),
        "total_chunks": total,
        "completed_chunks": completed,
        "progress_percent": round((completed / total) * 100, 1) if total > 0 else 0.0,
        "recommended_chunk_sec": int(data.get("recommended_chunk_sec", 2)),
        "start_time": start_time,
        "target_resolutions": target_resolutions,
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
