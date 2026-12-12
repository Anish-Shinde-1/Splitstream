"""
SplitStream Job Management & Ingestion Routes.
Provides:
1. S3 Pre-signed URL generation for direct browser-to-SeaweedFS uploads
2. Direct multipart upload endpoint
3. One-click sample benchmark job triggering
4. Live job status inspection
5. Reverse proxy streaming for RFC 8216 HLS manifests and video segments
"""

import os
import re
import asyncio
import tempfile
import shutil
from typing import Optional
from fastapi import APIRouter, UploadFile, File, Form, HTTPException, Response, Request, BackgroundTasks
from pydantic import BaseModel

from src.core.config import DEFAULT_BUCKET, S3_ENDPOINT
from src.core.storage import (
    generate_job_id,
    generate_presigned_upload_url,
    get_object_bytes,
    object_exists,
)
from src.core.redis_state import get_redis_client, get_job_progress, get_all_chunk_timings
from src.core.database import get_job_summary, get_user_by_email
from src.scatter.splitter import run_scatter_pipeline, RAW_VIDEO

router = APIRouter(prefix="/api/v1/jobs", tags=["Jobs"])


class RequestUploadPayload(BaseModel):
    filename: str
    content_type: Optional[str] = "video/mp4"
    user_email: Optional[str] = "alice@example.com"
    target_resolutions: Optional[list[str]] = None
    quality_preset: Optional[str] = "balanced"
    custom_chunk_sec: Optional[int] = None


class TriggerS3Payload(BaseModel):
    job_id: str
    s3_key: str
    user_email: Optional[str] = "alice@example.com"
    target_resolutions: Optional[list[str]] = None
    quality_preset: Optional[str] = "balanced"
    custom_chunk_sec: Optional[int] = None


class SampleTriggerPayload(BaseModel):
    user_email: Optional[str] = "alice@example.com"
    target_resolutions: Optional[list[str]] = None
    quality_preset: Optional[str] = "balanced"
    custom_chunk_sec: Optional[int] = None


def _run_scatter_background(
    video_path: str = None,
    s3_key: str = None,
    user_email: str = "alice@example.com",
    job_id: str = None,
    target_resolutions: list = None,
    quality_preset: str = "balanced",
    custom_chunk_sec: int = None,
):
    """Executes the scatter pipeline in a separate background thread with error handling and real-time failure notification."""
    import json
    try:
        run_scatter_pipeline(
            video_path=video_path,
            s3_key=s3_key,
            user_email=user_email,
            job_id=job_id,
            target_resolutions=target_resolutions,
            quality_preset=quality_preset,
            custom_chunk_sec=custom_chunk_sec,
        )
    except Exception as err:
        print(f" [API ERROR] Scatter background task error for {job_id}: {err}", flush=True)
        # Notify WebSocket and update status so client is NEVER stuck!
        try:
            r = get_redis_client(retries=1, delay=0.1)
            r.hset(f"job:{job_id}", mapping={"status": "failed", "error": str(err)})
            r.publish(
                f"job_events:{job_id}",
                json.dumps({
                    "event": "job_failed",
                    "job_id": job_id,
                    "error": str(err),
                }),
            )
        except Exception as r_err:
            print(f" [API ERROR] Could not broadcast job_failed to Redis: {r_err}", flush=True)


@router.post("/request-upload")
async def request_s3_upload(payload: RequestUploadPayload):
    """
    Generates a pre-signed S3 PUT URL for SeaweedFS / S3, enabling the browser
    to upload large media files directly to object storage.
    Validates user entitlement strictly against PostgreSQL.
    """
    user_record = get_user_by_email(payload.user_email)
    if not user_record:
        raise HTTPException(status_code=400, detail=f"User '{payload.user_email}' not found in database. Please log in.")
    verified_tier = user_record["subscription_tier"].lower()

    if not re.fullmatch(r"job_\d+_[a-f0-9]+", payload.job_id or ""):
        raise HTTPException(status_code=400, detail="Invalid job_id format.")
    expected_prefix = f"raw/{payload.job_id}/"
    normalized_key = payload.s3_key.replace("\\", "/")
    if not normalized_key.startswith(expected_prefix) or ".." in normalized_key.split("/"):
        raise HTTPException(status_code=400, detail=f"Invalid s3_key: must be confined to '{expected_prefix}'.")

    job_id = generate_job_id()
    clean_name = os.path.basename(payload.filename).replace(" ", "_")
    s3_key = f"raw/{job_id}/original_{clean_name}"

    try:
        presigned_url = generate_presigned_upload_url(s3_key=s3_key, bucket_name=DEFAULT_BUCKET)
    except Exception:
        presigned_url = f"{S3_ENDPOINT}/{DEFAULT_BUCKET}/{s3_key}"

    return {
        "job_id": job_id,
        "s3_key": s3_key,
        "s3_upload_url": presigned_url,
        "bucket": DEFAULT_BUCKET,
        "filename": clean_name,
        "user_email": payload.user_email,
        "sla_tier": verified_tier,
        "target_resolutions": payload.target_resolutions,
        "quality_preset": payload.quality_preset,
    }


@router.post("/trigger-s3")
async def trigger_s3_job(payload: TriggerS3Payload, background_tasks: BackgroundTasks):
    """
    Notifies the gateway that a video has been uploaded to S3, triggering
    the scatter, slicing, and distributed task dispatch asynchronously.
    Enforces PostgreSQL SLA subscription validation.
    """
    user_record = get_user_by_email(payload.user_email)
    if not user_record:
        raise HTTPException(status_code=400, detail=f"User '{payload.user_email}' not found in database. Please log in.")
    verified_tier = user_record["subscription_tier"].lower()

    if not re.fullmatch(r"job_\d+_[a-f0-9]+", payload.job_id or ""):
        raise HTTPException(status_code=400, detail="Invalid job_id format.")
    expected_prefix = f"raw/{payload.job_id}/"
    normalized_key = payload.s3_key.replace("\\", "/")
    if not normalized_key.startswith(expected_prefix) or ".." in normalized_key.split("/"):
        raise HTTPException(status_code=400, detail=f"Invalid s3_key: must be confined to '{expected_prefix}'.")

    background_tasks.add_task(
        _run_scatter_background,
        s3_key=payload.s3_key,
        user_email=payload.user_email,
        job_id=payload.job_id,
        target_resolutions=payload.target_resolutions,
        quality_preset=payload.quality_preset,
        custom_chunk_sec=payload.custom_chunk_sec,
    )
    return {
        "status": "processing",
        "job_id": payload.job_id,
        "s3_key": payload.s3_key,
        "sla_tier": verified_tier,
        "message": f"Scatter pipeline launched with PostgreSQL-verified {verified_tier.upper()} tier.",
    }


@router.post("/upload")
async def upload_direct(
    background_tasks: BackgroundTasks,
    file: UploadFile = File(...),
    user_email: str = Form("alice@example.com"),
    job_id: Optional[str] = Form(None),
    target_resolutions: Optional[str] = Form(None),
    quality_preset: Optional[str] = Form("balanced"),
    custom_chunk_sec: Optional[int] = Form(None),
):
    """
    Direct multipart/form-data upload fallback. Validates user in PostgreSQL
    and asynchronously initiates the Scatter pipeline.
    """
    user_record = get_user_by_email(user_email)
    if not user_record:
        raise HTTPException(status_code=400, detail=f"User '{user_email}' not found in database. Please log in.")
    verified_tier = user_record["subscription_tier"].lower()

    actual_job_id = generate_job_id()
    clean_name = os.path.basename(file.filename or "uploaded_video.mp4").replace(" ", "_")
    temp_dir = tempfile.mkdtemp(prefix=f"splitstream_upload_{actual_job_id}_")
    temp_path = os.path.join(temp_dir, clean_name)

    with open(temp_path, "wb") as buffer:
        shutil.copyfileobj(file.file, buffer)

    resolved_res = [r.strip() for r in target_resolutions.split(",") if r.strip()] if target_resolutions else None

    background_tasks.add_task(
        _run_scatter_background,
        video_path=temp_path,
        user_email=user_email,
        job_id=actual_job_id,
        target_resolutions=resolved_res,
        quality_preset=quality_preset,
        custom_chunk_sec=custom_chunk_sec,
    )

    return {
        "status": "processing",
        "job_id": actual_job_id,
        "filename": clean_name,
        "user_email": user_email,
        "sla_tier": verified_tier,
        "message": "File received and scatter pipeline launched.",
    }


@router.post("/sample")
async def trigger_sample_benchmark(payload: SampleTriggerPayload, background_tasks: BackgroundTasks):
    """
    Triggers an instant pipeline run using the repository's 4K benchmark test media in root storage.
    Enforces user SLA tier validation directly from PostgreSQL.
    """
    user_record = get_user_by_email(payload.user_email)
    if not user_record:
        raise HTTPException(status_code=400, detail=f"User '{payload.user_email}' not found in database. Please log in.")
    verified_tier = user_record["subscription_tier"].lower()

    if not re.fullmatch(r"job_\d+_[a-f0-9]+", payload.job_id or ""):
        raise HTTPException(status_code=400, detail="Invalid job_id format.")
    expected_prefix = f"raw/{payload.job_id}/"
    normalized_key = payload.s3_key.replace("\\", "/")
    if not normalized_key.startswith(expected_prefix) or ".." in normalized_key.split("/"):
        raise HTTPException(status_code=400, detail=f"Invalid s3_key: must be confined to '{expected_prefix}'.")

    if not os.path.exists(RAW_VIDEO):
        raise HTTPException(status_code=404, detail=f"Benchmark sample video not found in root storage: '{RAW_VIDEO}'.")
    target_video = RAW_VIDEO

    job_id = generate_job_id()
    background_tasks.add_task(
        _run_scatter_background,
        video_path=target_video,
        user_email=payload.user_email,
        job_id=job_id,
        target_resolutions=payload.target_resolutions,
        quality_preset=payload.quality_preset,
        custom_chunk_sec=payload.custom_chunk_sec,
    )

    return {
        "status": "processing",
        "job_id": job_id,
        "filename": os.path.basename(target_video),
        "user_email": payload.user_email,
        "sla_tier": verified_tier,
        "target_resolutions": payload.target_resolutions,
        "message": f"Benchmark 4K transcode launched with PostgreSQL-verified {verified_tier.upper()} tier.",
    }


@router.get("/{job_id}/status")
async def get_job_status(job_id: str):
    """
    Returns consolidated real-time execution status combining Redis in-memory
    tracking counters and PostgreSQL durable metadata.
    """
    progress = {}
    summary = {}
    timings = {}

    try:
        r = get_redis_client(retries=1, delay=0.1)
        progress = get_job_progress(job_id, client=r) or {}
        timings = get_all_chunk_timings(job_id, client=r) or {}
    except Exception:
        pass

    try:
        summary = get_job_summary(job_id, retries=1, delay=0.1) or {}
    except Exception:
        pass


    redis_status = progress.get("status")
    db_status = summary.get("status")
    if db_status == "completed" or redis_status == "completed":
        status = "completed"
    else:
        status = redis_status or db_status or "unknown"

    total_chunks = int(progress.get("total_chunks") or summary.get("chunks_count") or 0)
    completed_chunks = int(progress.get("completed_chunks") or 0)
    progress_pct = float(progress.get("progress_percent") or 0.0)

    hls_master_url = f"/api/v1/jobs/{job_id}/hls/master.m3u8" if status == "completed" else None
    final_mp4s = []
    if status == "completed":
        for res in ["1080p", "720p", "480p", "240p", "180p"]:
            s3_k = f"final/{job_id}/final_output_{res}.mp4"
            if object_exists(s3_k, bucket_name=DEFAULT_BUCKET):
                final_mp4s.append({
                    "resolution": res,
                    "url": f"/api/v1/jobs/{job_id}/final/final_output_{res}.mp4",
                    "s3_key": s3_k,
                })

    return {
        "job_id": job_id,
        "status": status,
        "completed_chunks": completed_chunks,
        "total_chunks": total_chunks,
        "progress_percent": progress_pct,
        "sla_tier": summary.get("sla_tier") or "free",
        "processing_mode": summary.get("processing_mode") or "micro_chunk_scatter",
        "recommended_chunk_sec": summary.get("recommended_chunk_sec") or 2,
        "compute_score": summary.get("compute_score") or 5.0,
        "total_processing_time": summary.get("total_processing_time"),
        "hls_master_url": hls_master_url,
        "final_renditions": final_mp4s,
        "chunks_telemetry_count": len(timings),
    }


def _parse_range_header(range_header: str, file_size: int):
    """Parses standard HTTP byte range header (e.g. bytes=0-1024 or bytes=1024-)."""
    import re
    match = re.match(r"^bytes=(\d+)-(\d*)$", range_header.strip())
    if not match:
        return None
    start = int(match.group(1))
    end = int(match.group(2)) if match.group(2) else file_size - 1
    if start >= file_size:
        return None
    end = min(end, file_size - 1)
    return start, end


@router.get("/{job_id}/hls/{file_path:path}")
@router.head("/{job_id}/hls/{file_path:path}")
async def stream_hls_resource(job_id: str, file_path: str, request: Request):
    """
    Reverse proxies HLS master manifests, variant playlists, and .ts video chunks
    directly from S3 with appropriate MIME types, CORS headers, and byte-range support.
    """
    # Worker segments are stored under processed/{job_id}/{res}/{segment.ts}
    # Manifests and playlists are stored under hls/{job_id}/{manifest.m3u8}
    clean_path = file_path.lstrip("/")
    data = None
    if clean_path.endswith(".ts"):
        # 1. Try direct processed key e.g. processed/{job_id}/1080p/out_chunk_000.ts
        candidate_keys = [
            f"hls/{job_id}/{clean_path}",
            f"processed/{job_id}/{clean_path}",
        ]
        # If no resolution directory was in clean_path, also probe common resolution prefixes
        if "/" not in clean_path:
            for r in ["1080p", "720p", "480p", "240p", "180p"]:
                candidate_keys.append(f"hls/{job_id}/{r}/{clean_path}")
                candidate_keys.append(f"processed/{job_id}/{r}/{clean_path}")

        for k in candidate_keys:
            try:
                data = get_object_bytes(k, bucket_name=DEFAULT_BUCKET)
                break
            except Exception:
                continue

        if data is None:
            raise HTTPException(status_code=404, detail=f"S3 chunk '{clean_path}' not found in job {job_id}")
    else:
        # Manifests and playlists
        candidate_keys = [
            f"hls/{job_id}/{clean_path}",
            f"processed/{job_id}/{clean_path}",
        ]
        for k in candidate_keys:
            try:
                data = get_object_bytes(k, bucket_name=DEFAULT_BUCKET)
                break
            except Exception:
                continue

        if data is None:
            raise HTTPException(status_code=404, detail=f"S3 resource '{clean_path}' not found in job {job_id}")

    # Determine MIME type
    if clean_path.endswith(".m3u8"):
        media_type = "application/vnd.apple.mpegurl"
    elif clean_path.endswith(".ts"):
        media_type = "video/mp2t"
    elif clean_path.endswith(".mp4"):
        media_type = "video/mp4"
    else:
        media_type = "application/octet-stream"

    total_len = len(data)
    range_header = request.headers.get("range")
    if range_header:
        parsed = _parse_range_header(range_header, total_len)
        if parsed:
            start, end = parsed
            sliced = data[start:end + 1] if request.method != "HEAD" else b""
            headers = {
                "Access-Control-Allow-Origin": "*",
                "Access-Control-Allow-Methods": "GET, HEAD, OPTIONS",
                "Access-Control-Allow-Headers": "Range, Accept, Origin, Content-Type",
                "Access-Control-Expose-Headers": "Content-Length, Content-Range, Accept-Ranges",
                "Accept-Ranges": "bytes",
                "Content-Range": f"bytes {start}-{end}/{total_len}",
                "Content-Length": str(len(sliced) if request.method != "HEAD" else (end - start + 1)),
                "Cache-Control": "public, max-age=3600" if clean_path.endswith(".ts") else "no-cache",
            }
            return Response(content=sliced, status_code=206, media_type=media_type, headers=headers)

    body = data if request.method != "HEAD" else b""
    headers = {
        "Access-Control-Allow-Origin": "*",
        "Access-Control-Allow-Methods": "GET, HEAD, OPTIONS",
        "Access-Control-Allow-Headers": "Range, Accept, Origin, Content-Type",
        "Access-Control-Expose-Headers": "Content-Length, Content-Range, Accept-Ranges",
        "Accept-Ranges": "bytes",
        "Content-Length": str(total_len),
        "Cache-Control": "public, max-age=3600" if clean_path.endswith(".ts") else "no-cache",
    }
    return Response(content=body, media_type=media_type, headers=headers)


@router.get("/{job_id}/final/{filename}")
@router.head("/{job_id}/final/{filename}")
async def download_final_mp4(job_id: str, filename: str, request: Request):
    """
    Downloads or streams assembled monolithic MP4 renditions from S3 with Byte-Range seeking support.
    """
    s3_key = f"final/{job_id}/{filename}"
    try:
        data = get_object_bytes(s3_key, bucket_name=DEFAULT_BUCKET)
    except Exception as e:
        raise HTTPException(status_code=404, detail=f"S3 output '{s3_key}' not found: {e}")

    total_len = len(data)
    range_header = request.headers.get("range")
    if range_header:
        parsed = _parse_range_header(range_header, total_len)
        if parsed:
            start, end = parsed
            sliced = data[start:end + 1] if request.method != "HEAD" else b""
            headers = {
                "Access-Control-Allow-Origin": "*",
                "Access-Control-Allow-Methods": "GET, HEAD, OPTIONS",
                "Access-Control-Allow-Headers": "Range, Accept, Origin, Content-Type",
                "Access-Control-Expose-Headers": "Content-Length, Content-Range, Accept-Ranges",
                "Accept-Ranges": "bytes",
                "Content-Range": f"bytes {start}-{end}/{total_len}",
                "Content-Length": str(len(sliced) if request.method != "HEAD" else (end - start + 1)),
                "Content-Disposition": f'inline; filename="{filename}"',
            }
            return Response(content=sliced, status_code=206, media_type="video/mp4", headers=headers)

    body = data if request.method != "HEAD" else b""
    headers = {
        "Access-Control-Allow-Origin": "*",
        "Access-Control-Allow-Methods": "GET, HEAD, OPTIONS",
        "Access-Control-Allow-Headers": "Range, Accept, Origin, Content-Type",
        "Access-Control-Expose-Headers": "Content-Length, Content-Range, Accept-Ranges",
        "Accept-Ranges": "bytes",
        "Content-Length": str(total_len),
        "Content-Disposition": f'inline; filename="{filename}"',
    }
    return Response(content=body, media_type="video/mp4", headers=headers)
