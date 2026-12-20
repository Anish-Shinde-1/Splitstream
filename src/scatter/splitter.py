"""
SplitStream Scatter Service Orchestrator (Map Phase).

Coordinates:
1. Feature Extraction via FFprobe
2. ML Decision Engine workload evaluation & SLA routing
3. Initial state persistence to PostgreSQL
4. In-Memory Redis atomic tracking initialization
5. Keyframe GOP slicing in ephemeral scratch space
6. S3 chunk upload & RabbitMQ task dispatching
"""

import os
import sys
import time
import shutil
import tempfile

from src.core.config import DEFAULT_BUCKET, PREMIUM_QUEUE, FREE_QUEUE, PREMIUM_ROUTING_KEY, FREE_ROUTING_KEY
from src.core.storage import ensure_bucket_exists, upload_file, download_file, generate_job_id
from src.core.database import get_user_by_email, create_job, log_metadata
from src.core.redis_state import init_job
from src.intelligence.extractor import extract_video_metadata
from src.intelligence.classifier import DecisionEngine, normalize_chunk_sec
from src.scatter.slicer import slice_video
from src.scatter.dispatcher import ALL_TARGET_CONFIGS, upload_chunks_to_s3, dispatch_transcode_tasks


def _resolve_target_resolutions(target_resolutions: list = None, source_height: int = None) -> list[str]:
    """Computes the exact non-upscaled ABR resolution ladder that will be dispatched."""
    candidates = target_resolutions or list(ALL_TARGET_CONFIGS.keys())
    selected = []
    for res_label in candidates:
        cfg = ALL_TARGET_CONFIGS.get(res_label)
        if not cfg:
            continue
        if source_height and cfg["height"] > source_height:
            continue
        selected.append(res_label)
    return selected or ["180p"]

if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8")

RAW_VIDEO = os.path.abspath("./storage/raw/input.mp4")
DEFAULT_USER_EMAIL = os.getenv("USER_EMAIL", "alice@example.com")


def run_scatter_pipeline(
    video_path: str = None,
    s3_key: str = None,
    user_email: str = DEFAULT_USER_EMAIL,
    bucket_name: str = DEFAULT_BUCKET,
    job_id: str = None,
    target_resolutions: list = None,
    quality_preset: str = "balanced",
    custom_chunk_sec: int = None,
) -> str:
    """
    Executes the end-to-end Map (Scatter) phase pipeline.
    Validates user SLA entitlements strictly from PostgreSQL.
    Customizes target resolutions, CRF presets, and GOP chunk durations.
    Returns the generated job_id.
    """
    ensure_bucket_exists(bucket_name)

    temp_ingest_dir = None
    if s3_key and not video_path:
        job_id = job_id or generate_job_id()
        temp_ingest_dir = tempfile.mkdtemp(prefix="splitstream_s3_ingest_")
    try:
        return _execute_scatter_pipeline(
            video_path=video_path,
            s3_key=s3_key,
            user_email=user_email,
            bucket_name=bucket_name,
            job_id=job_id,
            target_resolutions=target_resolutions,
            quality_preset=quality_preset,
            custom_chunk_sec=custom_chunk_sec,
            temp_ingest_dir=temp_ingest_dir,
        )
    finally:
        if temp_ingest_dir:
            shutil.rmtree(temp_ingest_dir, ignore_errors=True)


def _execute_scatter_pipeline(
    video_path: str = None,
    s3_key: str = None,
    user_email: str = DEFAULT_USER_EMAIL,
    bucket_name: str = DEFAULT_BUCKET,
    job_id: str = None,
    target_resolutions: list = None,
    quality_preset: str = "balanced",
    custom_chunk_sec: int = None,
    temp_ingest_dir: str = None,
) -> str:
    temp_s3_download = None
    if s3_key and not video_path:
        job_id = job_id or generate_job_id()
        temp_dir = temp_ingest_dir or tempfile.mkdtemp(prefix="splitstream_s3_ingest_")
        ext = os.path.splitext(s3_key)[1] or ".mp4"
        temp_s3_download = os.path.join(temp_dir, f"source{ext}")
        print(f" [*] Downloading source media from S3 key: '{s3_key}'...")
        download_file(s3_key, temp_s3_download, bucket_name=bucket_name)
        video_path = temp_s3_download
        original_s3_key = s3_key
    else:
        video_path = video_path or RAW_VIDEO
        if not os.path.exists(video_path):
            raise FileNotFoundError(f"Source video file not found at root storage '{video_path}'")
        job_id = job_id or generate_job_id()
        original_s3_key = f"raw/{job_id}/original_{os.path.basename(video_path)}"
        # Upload Original Video to S3
        upload_file(video_path, original_s3_key, bucket_name=bucket_name)

    print("==================================================")
    print("      SPLITSTREAM INTELLIGENT SCATTER SERVICE     ")
    print("==================================================")
    print(f" [*] Input Video:       {video_path}")
    print(f" [*] S3 Key:            {original_s3_key}")
    print(f" [*] User Account:      {user_email}")
    print(f" [*] Job ID:            {job_id}")
    print(f" [*] S3 Bucket:         {bucket_name}")
    print(f" [*] Target Renditions: {target_resolutions or 'All 5 ABR Tiers'}")
    print(f" [*] Quality Preset:    {quality_preset}")

    # 1. Extract Video Features via FFprobe
    print("\n[Step 1/5] Extracting video metadata and BPPF density...")
    start_ext = time.time()
    metadata = extract_video_metadata(video_path)
    ext_duration = round(time.time() - start_ext, 2)
    print(f" [OK] Extracted in {ext_duration}s:")
    print(f"      - Resolution: {metadata['resolution']} ({metadata['width']}x{metadata['height']})")
    print(f"      - FPS:        {metadata['fps']}")
    print(f"      - Duration:   {metadata['duration']}s")
    print(f"      - Bitrate:    {metadata['bitrate_kbps']:.1f} kbps")
    print(f"      - BPPF:       {metadata['bits_per_pixel_frame']:.5f}")

    # 2. Query User SLA strictly from PostgreSQL & Run ML Decision Engine
    print("\n[Step 2/5] Validating user SLA subscription in PostgreSQL...")
    user_record = get_user_by_email(user_email)
    if not user_record:
        raise ValueError(f"User '{user_email}' not found in PostgreSQL. Please log in.")
    sla_tier = str(user_record.get("subscription_tier", "free")).lower()
    print(f" [*] PostgreSQL-Verified SLA Tier: {sla_tier.upper()}")

    engine = DecisionEngine()
    decision = engine.evaluate_video(metadata, user_tier=sla_tier)

    print(" [OK] Decision Engine Policy:")
    print(f"      - Processing Mode:       {decision['processing_mode']} (Confidence: {decision['mode_confidence']*100:.1f}%)")
    print(f"      - Recommended Chunk Sec: {decision['recommended_chunk_sec']}s")
    print(f"      - Workload Compute Score:{decision['compute_score']} / 10.0")
    print(f"      - Target Workload Queue: {decision['target_queue']}")

    chunk_sec = normalize_chunk_sec(int(custom_chunk_sec) if custom_chunk_sec else decision["recommended_chunk_sec"])
    processing_mode = decision["processing_mode"]
    compute_score = decision["compute_score"]
    target_queue = decision.get("target_queue", PREMIUM_QUEUE if sla_tier == "premium" else FREE_QUEUE)
    routing_key = decision.get("routing_key", PREMIUM_ROUTING_KEY if sla_tier == "premium" else FREE_ROUTING_KEY)

    # 3. Persist Metadata to PostgreSQL
    print("\n[Step 3/5] Persisting initial job & metadata to PostgreSQL...")
    create_job(
        job_id=job_id,
        user_email=user_email,
        processing_mode=processing_mode,
        sla_tier=sla_tier,
        original_s3_key=original_s3_key,
    )
    log_metadata(
        job_id=job_id,
        metadata=metadata,
        compute_score=compute_score,
        recommended_chunk_sec=chunk_sec,
    )
    print(f" [OK] Logged Job '{job_id}' and feature vector to PostgreSQL.")


    # 4. Dynamic Slicing (or monolithic_direct bypass) & Task Dispatch
    if processing_mode == "monolithic_direct":
        print("\n[Step 4/5] monolithic_direct mode: bypassing slicing and dispatching 1 full chunk...")
    else:
        print(f"\n[Step 4/5] Dynamically slicing video into {chunk_sec}-second GOP chunks...")
    start_split = time.time()

    with tempfile.TemporaryDirectory() as tmp_chunks_dir:
        if processing_mode == "monolithic_direct":
            single_chunk_name = "chunk_000.mp4"
            shutil.copyfile(video_path, os.path.join(tmp_chunks_dir, single_chunk_name))
            chunk_files = [single_chunk_name]
            split_duration = round(time.time() - start_split, 2)
            total_chunks = 1
            print(f" [OK] Prepared 1 monolithic chunk in {split_duration}s (slicing skipped).")
        else:
            chunk_files = slice_video(video_path, chunk_sec, tmp_chunks_dir)
            split_duration = round(time.time() - start_split, 2)
            total_chunks = len(chunk_files)
            print(f" [OK] Sliced into {total_chunks} micro-chunks in {split_duration}s.")

        resolved_resolutions = _resolve_target_resolutions(
            target_resolutions=target_resolutions,
            source_height=metadata.get("height"),
        )

        # Initialize In-Memory Redis Atomic Tracker
        init_job(
            job_id=job_id,
            total_chunks=total_chunks,
            recommended_chunk_sec=chunk_sec,
            target_resolutions=resolved_resolutions,
        )
        print(f" [OK] Initialized Redis atomic progress hash for job '{job_id}'.")

        # Upload raw chunks to S3
        print(f"\n[Step 5/5] Uploading {total_chunks} micro-chunks to S3 & enqueuing tasks...")
        upload_chunks_to_s3(chunk_files, tmp_chunks_dir, job_id, bucket_name=bucket_name)

        # Dispatch Tasks via RabbitMQ Dual-Tier Exchange
        dispatch_transcode_tasks(
            job_id=job_id,
            chunk_files=chunk_files,
            total_chunks=total_chunks,
            sla_tier=sla_tier,
            routing_key=routing_key,
            bucket_name=bucket_name,
            target_resolutions=resolved_resolutions,
            quality_preset=quality_preset,
            source_height=metadata.get("height"),
            source_fps=metadata.get("fps"),
        )

    print("\n==================================================")
    print(f" [SUCCESS] Scatter Complete for Job: {job_id}")
    print(f" [*] Routing Key: {routing_key} (Queue: {target_queue})")
    print(f" [*] Dispatched {total_chunks} tasks to queue '{target_queue}'.")
    print(f" [*] Automated Gather Daemon will reduce job upon completion, or run:")
    print(f"       python -m src.gather.cli {job_id}")
    print("==================================================")
    return job_id


def main():
    video_path = sys.argv[1] if len(sys.argv) > 1 else RAW_VIDEO
    user_email = os.getenv("USER_EMAIL", DEFAULT_USER_EMAIL)
    return run_scatter_pipeline(video_path=video_path, user_email=user_email)


if __name__ == "__main__":
    main()
