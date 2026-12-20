"""
SplitStream PostgreSQL Relational State Engine.
Manages durable relational records with single-batch rollup writes to prevent OLTP lock contention.
"""

import time
import threading
from contextlib import contextmanager
import psycopg2
from psycopg2 import pool as pg_pool
from psycopg2.extras import RealDictCursor, execute_values

from src.core.config import (
    POSTGRES_HOST,
    POSTGRES_PORT,
    POSTGRES_USER,
    POSTGRES_PASSWORD,
    POSTGRES_DB,
)


_DB_POOL = None
_DB_POOL_SEMAPHORE = None
_DB_POOL_SEMAPHORE_OWNER = None
_DB_POOL_LOCK = threading.Lock()
_CHECKED_OUT_SEMAPHORES = {}
DB_POOL_ACQUIRE_TIMEOUT = 30.0


def _get_pool_semaphore(pool, default_maxconn: int = 10) -> threading.BoundedSemaphore:
    """Returns a BoundedSemaphore bound to the active connection pool."""
    global _DB_POOL_SEMAPHORE, _DB_POOL_SEMAPHORE_OWNER
    with _DB_POOL_LOCK:
        if _DB_POOL_SEMAPHORE is None or _DB_POOL_SEMAPHORE_OWNER is not pool:
            raw_max = getattr(pool, "maxconn", default_maxconn)
            capacity = raw_max if isinstance(raw_max, int) and raw_max > 0 else default_maxconn
            _DB_POOL_SEMAPHORE = threading.BoundedSemaphore(capacity)
            _DB_POOL_SEMAPHORE_OWNER = pool
        return _DB_POOL_SEMAPHORE


def get_db_pool(minconn: int = 1, maxconn: int = 10, retries: int = 5, delay: float = 2.0):
    """Lazily initializes and returns a thread-safe PostgreSQL connection pool."""
    global _DB_POOL, _DB_POOL_SEMAPHORE, _DB_POOL_SEMAPHORE_OWNER
    if _DB_POOL is not None:
        return _DB_POOL
    with _DB_POOL_LOCK:
        if _DB_POOL is not None:
            return _DB_POOL
        for attempt in range(1, retries + 1):
            try:
                _DB_POOL = pg_pool.ThreadedConnectionPool(
                    minconn=minconn,
                    maxconn=maxconn,
                    host=POSTGRES_HOST,
                    port=POSTGRES_PORT,
                    user=POSTGRES_USER,
                    password=POSTGRES_PASSWORD,
                    dbname=POSTGRES_DB,
                )
                _DB_POOL_SEMAPHORE = threading.BoundedSemaphore(maxconn)
                _DB_POOL_SEMAPHORE_OWNER = _DB_POOL
                return _DB_POOL
            except psycopg2.OperationalError as err:
                if attempt == retries:
                    raise RuntimeError(f"Could not connect to PostgreSQL at {POSTGRES_HOST}:{POSTGRES_PORT}: {err}")
                time.sleep(delay)
    return None


def get_db_connection(retries=5, delay=2, timeout: float = DB_POOL_ACQUIRE_TIMEOUT):
    """Borrows a connection from the shared ThreadedConnectionPool, waiting on a BoundedSemaphore."""
    pool = get_db_pool(retries=retries, delay=delay)
    if not pool:
        return None
    sem = _get_pool_semaphore(pool)
    acquired = sem.acquire(timeout=timeout) if timeout is not None else sem.acquire()
    if not acquired:
        raise pg_pool.PoolError("Timed out waiting for a PostgreSQL connection from the pool")
    try:
        conn = pool.getconn()
    except Exception:
        sem.release()
        raise
    if conn is None:
        sem.release()
        return None
    with _DB_POOL_LOCK:
        _CHECKED_OUT_SEMAPHORES.setdefault(id(conn), []).append(sem)
    return conn


def release_db_connection(conn):
    """Returns a borrowed PostgreSQL connection to the pool (evicting closed sockets) and releases its semaphore."""
    if conn is None:
        return
    sem = None
    with _DB_POOL_LOCK:
        sems = _CHECKED_OUT_SEMAPHORES.get(id(conn))
        if sems:
            sem = sems.pop()
            if not sems:
                _CHECKED_OUT_SEMAPHORES.pop(id(conn), None)
    try:
        if _DB_POOL is not None:
            is_closed = isinstance(getattr(conn, "closed", 0), int) and conn.closed != 0
            if is_closed:
                _DB_POOL.putconn(conn, close=True)
            else:
                _DB_POOL.putconn(conn)
        else:
            conn.close()
    finally:
        if sem is not None:
            sem.release()


_release_db_connection = release_db_connection


@contextmanager
def db_connection(retries=5, delay=2, timeout: float = DB_POOL_ACQUIRE_TIMEOUT):
    """Context manager borrowing a pooled PostgreSQL connection and returning it safely."""
    conn = get_db_connection(retries=retries, delay=delay, timeout=timeout)
    try:
        yield conn
    except Exception:
        if conn is not None:
            is_closed = isinstance(getattr(conn, "closed", 0), int) and conn.closed != 0
            if not is_closed:
                try:
                    conn.rollback()
                except Exception:
                    pass
        raise
    finally:
        release_db_connection(conn)


def get_user_by_email(email: str) -> dict:
    """Fetches user information and SLA subscription tier. Auto-seeds safely if missing."""
    with db_connection() as conn:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute("SELECT user_id, email, subscription_tier FROM users WHERE email = %s;", (email,))
            user = cur.fetchone()
            if not user:
                cur.execute(
                    "INSERT INTO users (email, subscription_tier) VALUES (%s, 'free') ON CONFLICT (email) DO NOTHING;",
                    (email,),
                )
                cur.execute("SELECT user_id, email, subscription_tier FROM users WHERE email = %s;", (email,))
                user = cur.fetchone()
                conn.commit()
            return dict(user) if user else None


def get_all_users() -> list[dict]:
    """Fetches all registered users and their SLA subscription tiers."""
    with db_connection() as conn:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute("SELECT user_id, email, subscription_tier, created_at FROM users ORDER BY email ASC;")
            return [dict(r) for r in cur.fetchall()]


def upsert_user(email: str, subscription_tier: str = "free") -> dict:
    """Inserts or updates a user's subscription tier in PostgreSQL."""
    tier = str(subscription_tier).lower()
    if tier not in ("free", "premium"):
        tier = "free"
    with db_connection() as conn:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute(
                """
                INSERT INTO users (email, subscription_tier)
                VALUES (%s, %s)
                ON CONFLICT (email) DO UPDATE SET subscription_tier = EXCLUDED.subscription_tier
                RETURNING user_id, email, subscription_tier, created_at;
                """,
                (email, tier),
            )
            user = cur.fetchone()
            conn.commit()
            return dict(user) if user else None


def create_job(job_id: str, user_email: str, processing_mode: str, sla_tier: str, original_s3_key: str):
    """Inserts an initial job record into video_jobs."""
    user = get_user_by_email(user_email)
    user_id = user["user_id"] if user else None

    with db_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO video_jobs (job_id, user_id, status, processing_mode, sla_tier, original_s3_key)
                VALUES (%s, %s, 'queued', %s, %s, %s)
                ON CONFLICT (job_id) DO NOTHING;
                """,
                (job_id, user_id, processing_mode, sla_tier, original_s3_key),
            )
            conn.commit()


def log_metadata(job_id: str, metadata: dict, compute_score: float, recommended_chunk_sec: int):
    """Persists extracted video metadata and Decision Engine outputs into video_metadata idempotently."""
    with db_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO video_metadata (
                    job_id, duration, bitrate, codec, resolution, width, height, 
                    fps, file_size, bits_per_pixel_frame, compute_score, recommended_chunk_sec
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (job_id) DO UPDATE SET
                    duration = EXCLUDED.duration,
                    bitrate = EXCLUDED.bitrate,
                    codec = EXCLUDED.codec,
                    resolution = EXCLUDED.resolution,
                    width = EXCLUDED.width,
                    height = EXCLUDED.height,
                    fps = EXCLUDED.fps,
                    file_size = EXCLUDED.file_size,
                    bits_per_pixel_frame = EXCLUDED.bits_per_pixel_frame,
                    compute_score = EXCLUDED.compute_score,
                    recommended_chunk_sec = EXCLUDED.recommended_chunk_sec;
                """,
                (
                    job_id,
                    metadata["duration"],
                    metadata["bitrate"],
                    metadata["codec"],
                    metadata["resolution"],
                    metadata["width"],
                    metadata["height"],
                    metadata["fps"],
                    metadata["file_size"],
                    metadata["bits_per_pixel_frame"],
                    compute_score,
                    recommended_chunk_sec,
                ),
            )
            cur.execute("UPDATE video_jobs SET status = 'processing' WHERE job_id = %s;", (job_id,))
            conn.commit()


def complete_job_rollup(job_id: str, total_processing_time: float, output_s3_prefix: str, chunk_timings: dict = None):
    """
    Performs a single, consolidated batch write upon job completion.
    Updates video_jobs and upserts chunk metrics idempotently.
    """
    with db_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                UPDATE video_jobs
                SET status = 'completed',
                    total_processing_time = %s,
                    output_s3_prefix = %s,
                    finished_at = CURRENT_TIMESTAMP
                WHERE job_id = %s;
                """,
                (total_processing_time, output_s3_prefix, job_id),
            )

            if chunk_timings:
                records = []
                for chunk_key, timing_info in chunk_timings.items():
                    chunk_num = int(chunk_key.replace("chunk_", "")) if "chunk_" in chunk_key else 0
                    worker_id = timing_info.get("worker", "unknown") if isinstance(timing_info, dict) else "unknown"
                    duration = timing_info.get("duration", 0.0) if isinstance(timing_info, dict) else 0.0
                    records.append((job_id, chunk_num, "completed", worker_id, duration))

                if records:
                    execute_values(
                        cur,
                        """
                        INSERT INTO chunks (job_id, chunk_number, status, worker_id, processing_time)
                        VALUES %s
                        ON CONFLICT (job_id, chunk_number) DO UPDATE
                        SET status = EXCLUDED.status,
                            worker_id = EXCLUDED.worker_id,
                            processing_time = EXCLUDED.processing_time;
                        """,
                        records,
                    )

            conn.commit()


def get_job_summary(job_id: str, retries: int = 5, delay: float = 2.0) -> dict:
    """Retrieves full job details and metadata from PostgreSQL."""
    with db_connection(retries=retries, delay=delay) as conn:
        if not conn:
            return None
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute(
                """
                SELECT j.job_id, j.status, j.processing_mode, j.sla_tier, j.total_processing_time,
                       j.output_s3_prefix, u.email as user_email,
                       m.duration, m.resolution, m.codec, m.fps, m.bits_per_pixel_frame,
                       m.bitrate, m.compute_score, m.recommended_chunk_sec
                FROM video_jobs j
                LEFT JOIN users u ON j.user_id = u.user_id
                LEFT JOIN video_metadata m ON j.job_id = m.job_id
                WHERE j.job_id = %s;
                """,
                (job_id,),
            )
            return cur.fetchone()

