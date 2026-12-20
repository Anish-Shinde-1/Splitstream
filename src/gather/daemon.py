"""
SplitStream Autonomous Event-Driven Gather Daemon.
Listens to Redis Pub/Sub events (job_events:*) for 100% completion,
then automatically invokes stitching, HLS playlist creation, profiler calibration,
and PostgreSQL single-batch rollup.
"""

import os
import sys
import json
import time
import uuid
from concurrent.futures import ThreadPoolExecutor

from src.core.config import REDIS_HOST, REDIS_PORT, DEFAULT_BUCKET, FALLBACK_FPS
from src.core.redis_state import get_redis_client, get_all_chunk_timings, get_job_progress, mark_job_completed
from src.core.database import complete_job_rollup, get_db_connection, get_job_summary, release_db_connection
from src.gather.stitcher import stitch_all_renditions
from src.gather.hls import build_and_upload_hls_package
from src.gather.profiler import record_job_profile

_RELEASE_LOCK_LUA = (
    "if redis.call('GET', KEYS[1]) == ARGV[1] then "
    "return redis.call('DEL', KEYS[1]) else return 0 end"
)

if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8")


def _positive_float(value, default: float) -> float:
    """Parses value as a positive float, returning default if missing or invalid."""
    try:
        parsed = float(value)
        return parsed if parsed > 0 else default
    except (TypeError, ValueError):
        return default


def reduce_job(job_id: str, bucket: str = DEFAULT_BUCKET) -> bool:
    """
    Executes the complete autonomous Reduce workflow for a finished job.
    """
    print(f"\n==================================================", flush=True)
    print(f"   [GATHER-DAEMON] REDUCING JOB: {job_id}         ", flush=True)
    print(f"==================================================", flush=True)
    gather_start_time = time.time()

    local_final_dir = os.path.abspath(f"./storage/final/{job_id}")
    r = get_redis_client()
    progress = get_job_progress(job_id, client=r) or {}
    summary = get_job_summary(job_id) or {}
    expected_chunks = int(progress.get("total_chunks") or summary.get("chunks_count") or summary.get("total_chunks") or 0) or None
    target_resolutions = progress.get("target_resolutions")

    # 1. Stitch all ABR MP4 renditions from S3 chunks
    stitch_kwargs = {
        "job_id": job_id,
        "local_final_dir": local_final_dir,
        "bucket_name": bucket,
        "expected_chunks": expected_chunks,
    }
    if target_resolutions:
        stitch_kwargs["resolutions"] = target_resolutions
        stitch_kwargs["require_all_resolutions"] = True
    merged_count, segments_by_res = stitch_all_renditions(**stitch_kwargs)
    if merged_count == 0:
        print(f" [X] [GATHER-DAEMON] Refusing to mark {job_id} completed: no complete renditions stitched.", flush=True)
        return False

    hls_chunk_sec = _positive_float(
        summary.get("recommended_chunk_sec") or progress.get("recommended_chunk_sec"),
        2.0,
    )
    hls_fps = _positive_float(
        summary.get("fps") or progress.get("fps"),
        float(FALLBACK_FPS),
    )

    # 2. Generate RFC 8216 HLS Playlists
    print(f"\n[GATHER-DAEMON] Generating Multi-Variant ABR HLS package...", flush=True)
    hls_result = build_and_upload_hls_package(
        job_id=job_id,
        segments_by_res=segments_by_res,
        chunk_sec=hls_chunk_sec,
        fps=hls_fps,
        local_output_dir=os.path.join(local_final_dir, "hls"),
        local_final_dir=local_final_dir,
        bucket_name=bucket,
    )
    print(f" [OK] HLS Master Playlist -> {hls_result['master_url']}", flush=True)

    raw_job_start = progress.get("start_time")
    try:
        job_start_time = float(raw_job_start) if raw_job_start is not None else gather_start_time
    except (TypeError, ValueError):
        job_start_time = gather_start_time
    total_processing_time = round(max(0.0, time.time() - job_start_time), 2)

    # 3. Pull Redis Timings & Execute COVT Profiling
    chunk_timings = get_all_chunk_timings(job_id)
    raw_bppf = summary.get("bits_per_pixel_frame")
    bppf = float(raw_bppf) if raw_bppf is not None else 0.08
    meta_info = {
        "recommended_chunk_sec": summary.get("recommended_chunk_sec") or 2,
        "codec": summary.get("codec") or "h264",
        "bits_per_pixel_frame": bppf,
        "resolution": summary.get("resolution") or "1920x1080",
    }
    try:
        record_job_profile(job_id, meta_info, chunk_timings)
    except Exception as prof_err:
        print(f" [!] Notice: Profiler update error: {prof_err}", flush=True)

    # 4. Single Batch Rollup to PostgreSQL
    output_prefix = f"final/{job_id}/"
    complete_job_rollup(
        job_id=job_id,
        total_processing_time=total_processing_time,
        output_s3_prefix=output_prefix,
        chunk_timings=chunk_timings,
    )
    print(f" [OK] Persisted final state & {len(chunk_timings)} chunk telemetry records to PostgreSQL.", flush=True)

    # 5. Mark Completed & Broadcast Completion Event via Redis
    r = get_redis_client()
    mark_job_completed(job_id, client=r)
    final_renditions = [
        {
            "resolution": res,
            "url": f"/api/v1/jobs/{job_id}/final/final_output_{res}.mp4",
            "s3_key": f"final/{job_id}/final_output_{res}.mp4",
        }
        for res in segments_by_res.keys()
    ]
    event_payload = json.dumps({
        "event": "job_completed",
        "job_id": job_id,
        "processing_time": total_processing_time,
        "hls_master_url": f"/api/v1/jobs/{job_id}/hls/master.m3u8",
        "hls_master_s3_url": hls_result["master_url"],
        "merged_renditions": merged_count,
        "final_renditions": final_renditions,
    })
    r.publish(f"job_events:{job_id}", event_payload)

    print(f"==================================================", flush=True)
    print(f" [SUCCESS] JOB {job_id} FULLY REDUCED IN {total_processing_time}s", flush=True)
    print(f"==================================================\n", flush=True)
    return True


def mark_job_failed(job_id: str, error: str, redis_client=None):
    """Marks a failed reduction in Redis and PostgreSQL."""
    r = redis_client or get_redis_client()
    r.hset(f"job:{job_id}", mapping={"status": "failed", "error": str(error)})
    r.publish(
        f"job_events:{job_id}",
        json.dumps({"event": "job_failed", "job_id": job_id, "error": str(error)}),
    )
    conn = None
    try:
        conn = get_db_connection(retries=1, delay=0.1)
        if conn:
            with conn.cursor() as cur:
                cur.execute("UPDATE video_jobs SET status = 'failed' WHERE job_id = %s;", (job_id,))
                conn.commit()
    except Exception as db_err:
        if conn is not None:
            try:
                conn.rollback()
            except Exception:
                pass
        print(f" [!] Error marking job '{job_id}' failed in PostgreSQL: {db_err}", flush=True)
    finally:
        try:
            release_db_connection(conn)
        except Exception:
            pass


def _release_gather_lock(r, lock_key: str, lock_token: str = None):
    """Releases lock_key only if it is still owned by lock_token (or unconditionally if no token)."""
    if lock_token is not None:
        if callable(getattr(r, "eval", None)):
            r.eval(_RELEASE_LOCK_LUA, 1, lock_key, lock_token)
            return
        if callable(getattr(r, "get", None)):
            if r.get(lock_key) == lock_token:
                r.delete(lock_key)
            return
    r.delete(lock_key)


def _run_reduce_with_lock(
    job_id: str,
    r,
    lock_key: str,
    bucket: str = DEFAULT_BUCKET,
    lock_token: str = None,
) -> bool:
    """Runs reduce_job(), marks failure when unsuccessful, and safely releases the gather lock."""
    try:
        ok = reduce_job(job_id, bucket=bucket)
        if not ok:
            mark_job_failed(job_id, "Reduction incomplete: no complete renditions stitched.", redis_client=r)
        return ok
    except Exception as err:
        print(f" [!] Error during reduce of {job_id}: {err}", flush=True)
        try:
            mark_job_failed(job_id, str(err), redis_client=r)
        except Exception as mark_err:
            print(f" [!] Error marking failed state for {job_id}: {mark_err}", flush=True)
        return False
    finally:
        try:
            _release_gather_lock(r, lock_key, lock_token=lock_token)
        except Exception as unlock_err:
            print(f" [!] Error releasing lock '{lock_key}': {unlock_err}", flush=True)


def reconcile_stalled_jobs(r, executor, bucket: str = DEFAULT_BUCKET) -> list[str]:
    """Scans Redis for jobs stuck in 'gathering' without an active lock and submits them for reduction."""
    dispatched = []
    for raw_key in r.scan_iter(match="job:*"):
        key = raw_key.decode("utf-8") if isinstance(raw_key, bytes) else str(raw_key)
        if key.count(":") != 1:
            continue
        raw_status = r.hget(key, "status")
        status = raw_status.decode("utf-8") if isinstance(raw_status, bytes) else raw_status
        if status != "gathering":
            continue
        job_id = key.split(":", 1)[1]
        lock_key = f"gather_lock:{job_id}"
        if r.exists(lock_key):
            continue
        lock_token = uuid.uuid4().hex
        if r.set(lock_key, lock_token, nx=True, ex=600):
            print(f" [RECONCILER] Picked up stalled gathering job '{job_id}'.", flush=True)
            executor.submit(_run_reduce_with_lock, job_id, r, lock_key, bucket, lock_token)
            dispatched.append(job_id)
    return dispatched


def start_daemon(max_workers: int = 4, reconcile_interval_sec: float = 15.0, stop_event=None):
    """
    Background event loop subscribing to Redis Pub/Sub channels for job completion.
    Dispatches reductions onto a bounded ThreadPoolExecutor and periodically reconciles stalled jobs.
    """
    print(f"==================================================", flush=True)
    print(f"  SPLITSTREAM EVENT-DRIVEN GATHER DAEMON ONLINE   ", flush=True)
    print(f"  Connecting to Redis at {REDIS_HOST}:{REDIS_PORT}...", flush=True)
    print(f"==================================================", flush=True)

    r = get_redis_client()
    pubsub = r.pubsub()
    pubsub.psubscribe("job_events:*")
    last_reconcile = time.monotonic()

    print(f" [*] Subscribed to 'job_events:*'. Listening for 100% completion events...\n", flush=True)

    with ThreadPoolExecutor(max_workers=max_workers) as executor:
        while stop_event is None or not stop_event.is_set():
            message = pubsub.get_message(ignore_subscribe_messages=True, timeout=1.0)
            if message and message.get("type") == "pmessage":
                try:
                    payload = json.loads(message["data"])
                except Exception:
                    payload = {}

                job_id = payload.get("job_id")
                is_complete = payload.get("is_complete", False)

                if job_id and is_complete:
                    lock_key = f"gather_lock:{job_id}"
                    lock_token = uuid.uuid4().hex
                    acquired = r.set(lock_key, lock_token, nx=True, ex=600)
                    if acquired:
                        print(f"\n [EVENT] Received 100% completion event for job '{job_id}'! Triggering Gather...", flush=True)
                        executor.submit(_run_reduce_with_lock, job_id, r, lock_key, DEFAULT_BUCKET, lock_token)

            if (time.monotonic() - last_reconcile) >= reconcile_interval_sec:
                try:
                    reconcile_stalled_jobs(r, executor)
                except Exception as rec_err:
                    print(f" [!] Error during stalled-job reconciliation: {rec_err}", flush=True)
                last_reconcile = time.monotonic()


if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1] != "--daemon":
        reduce_job(sys.argv[1])
    else:
        start_daemon()
