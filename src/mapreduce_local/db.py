import os
import time
import psycopg2
from psycopg2.extras import RealDictCursor, execute_values

DB_HOST = os.getenv("POSTGRES_HOST", "localhost")
DB_PORT = int(os.getenv("POSTGRES_PORT", 5432))
DB_USER = os.getenv("POSTGRES_USER", "postgres")
DB_PASS = os.getenv("POSTGRES_PASSWORD", "postgrespassword")
DB_NAME = os.getenv("POSTGRES_DB", "splitstream_db")


def get_db_connection(retries=5, delay=2):
    """Establishes a connection to PostgreSQL with retry logic."""
    for attempt in range(1, retries + 1):
        try:
            conn = psycopg2.connect(
                host=DB_HOST,
                port=DB_PORT,
                user=DB_USER,
                password=DB_PASS,
                dbname=DB_NAME,
            )
            return conn
        except psycopg2.OperationalError as err:
            if attempt == retries:
                raise RuntimeError(f"Could not connect to PostgreSQL at {DB_HOST}:{DB_PORT}: {err}")
            time.sleep(delay)
    return None


def get_user_by_email(email):
    """Fetches user information and SLA subscription tier."""
    conn = get_db_connection()
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute("SELECT user_id, email, subscription_tier FROM users WHERE email = %s;", (email,))
            user = cur.fetchone()
            if not user:
                # Auto-create if new
                cur.execute(
                    "INSERT INTO users (email, subscription_tier) VALUES (%s, 'free') RETURNING user_id, email, subscription_tier;",
                    (email,)
                )
                user = cur.fetchone()
                conn.commit()
            return user
    finally:
        conn.close()


def create_job(job_id, user_email, processing_mode, sla_tier, original_s3_key):
    """Inserts an initial job record into video_jobs."""
    user = get_user_by_email(user_email)
    user_id = user["user_id"] if user else None

    conn = get_db_connection()
    try:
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
    finally:
        conn.close()


def log_metadata(job_id, metadata, compute_score, recommended_chunk_sec):
    """Persists extracted video metadata and Decision Engine outputs into video_metadata."""
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO video_metadata (
                    job_id, duration, bitrate, codec, resolution, width, height, 
                    fps, file_size, bits_per_pixel_frame, compute_score, recommended_chunk_sec
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s);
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
            # Update job status from queued to processing
            cur.execute("UPDATE video_jobs SET status = 'processing' WHERE job_id = %s;", (job_id,))
            conn.commit()
    finally:
        conn.close()


def complete_job_rollup(job_id, total_processing_time, output_s3_prefix, chunk_timings=None):
    """
    Performs a single, consolidated batch write upon job completion.
    Updates video_jobs and batch-inserts chunk metrics, preventing OLTP lock contention.
    """
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            # 1. Update Video Job summary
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

            # 2. Batch-insert chunk records in a single query (if chunk timings provided)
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
                        VALUES %s;
                        """,
                        records,
                    )

            conn.commit()
    finally:
        conn.close()


def get_job_summary(job_id):
    """Retrieves full job details and metadata from PostgreSQL."""
    conn = get_db_connection()
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute(
                """
                SELECT j.job_id, j.status, j.processing_mode, j.sla_tier, j.total_processing_time,
                       j.output_s3_prefix, u.email as user_email,
                       m.duration, m.resolution, m.bitrate, m.compute_score, m.recommended_chunk_sec
                FROM video_jobs j
                LEFT JOIN users u ON j.user_id = u.user_id
                LEFT JOIN video_metadata m ON j.job_id = m.job_id
                WHERE j.job_id = %s;
                """,
                (job_id,),
            )
            return cur.fetchone()
    finally:
        conn.close()
