"""
SplitStream Media Probing & Intelligent Workload Analysis Routes.

Provides non-destructive pre-transcode inspection of media files:
1. Extracts exact video geometry, framerate, duration, bitrate, codec, and BPPF density via ffprobe.
2. Filters out ineligible ABR ladder resolutions (strict prevention of wasteful/invalid upscaling).
3. Executes the Random Forest DecisionEngine to recommend optimal processing mode,
   GOP chunk duration, quality preset, and compute intensity.
4. Returns actionable recommendations while preserving full user customization freedom.
"""

import os
import tempfile
import math
from typing import Optional, List
from fastapi import APIRouter, HTTPException, UploadFile, File, Form
from pydantic import BaseModel

from src.core.config import DEFAULT_BUCKET
from src.core.storage import download_file
from src.core.database import get_user_by_email
from src.intelligence.extractor import extract_video_metadata
from src.intelligence.classifier import DecisionEngine, normalize_chunk_sec

router = APIRouter(prefix="/api/v1/media", tags=["Media Probing & Analysis"])

RAW_BENCHMARK_PATH = os.path.abspath("./storage/raw/input.mp4")

# Standard ABR ladder resolutions with nominal height and width
STANDARD_RESOLUTIONS = [
    {"id": "1080p", "name": "1080p FHD", "height": 1080, "width": 1920, "base_bitrate_kbps": 4500},
    {"id": "720p",  "name": "720p HD",   "height": 720,  "width": 1280, "base_bitrate_kbps": 2800},
    {"id": "480p",  "name": "480p SD",   "height": 480,  "width": 856,  "base_bitrate_kbps": 1400},
    {"id": "240p",  "name": "240p Low",  "height": 240,  "width": 432,  "base_bitrate_kbps": 600},
    {"id": "180p",  "name": "180p Tiny", "height": 180,  "width": 320,  "base_bitrate_kbps": 350},
]


class ProbeRequest(BaseModel):
    s3_key: Optional[str] = None
    sample: bool = False
    local_path: Optional[str] = None
    user_email: str = "alice@example.com"


def analyze_video_and_generate_recommendations(video_path: str, user_email: str = "alice@example.com") -> dict:
    """
    Probes video file with ffprobe, evaluates against DecisionEngine,
    and returns metadata, upscaling constraints, and recommended transcode profile.
    """
    if not os.path.exists(video_path):
        raise FileNotFoundError(f"Media file not found at: {video_path}")

    # 1. Probe source metadata
    metadata = extract_video_metadata(video_path)
    source_height = metadata.get("height", 1080)
    source_width = metadata.get("width", 1920)
    duration = metadata.get("duration", 0.0)
    bppf = metadata.get("bits_per_pixel_frame", 0.08)

    # 2. Determine Resolution Ladder Eligibility (Strict Upscaling Prevention)
    # Upscaling low-resolution source to higher resolutions introduces interpolation artifacts
    # and wastes cluster compute, bandwidth, and storage.
    eligible_resolutions = []
    ineligible_resolutions = []

    for res in STANDARD_RESOLUTIONS:
        if source_height >= res["height"]:
            eligible_resolutions.append(res["id"])
        else:
            ineligible_resolutions.append({
                "id": res["id"],
                "name": res["name"],
                "target_height": res["height"],
                "reason": f"Upscaling disabled: source height ({source_height}px) is below target {res['id']} ({res['height']}px)",
            })

    # If source is even smaller than 180p, allow at least the smallest standard resolution
    if not eligible_resolutions:
        eligible_resolutions = ["180p"]

    # 3. Retrieve User SLA tier from PostgreSQL
    user_tier = "premium"
    try:
        user_record = get_user_by_email(user_email)
        if user_record:
            user_tier = str(user_record.get("subscription_tier", "premium")).lower()
    except Exception:
        pass

    # 4. Run Machine Learning Decision Engine
    try:
        engine = DecisionEngine()
        decision = engine.evaluate_video(metadata, user_tier=user_tier)
    except Exception as err:
        # Fallback decision heuristics if model bundle not yet loaded
        is_scatter = duration > 15.0 or (source_width * source_height) >= (1280 * 720)
        chunk_sec = 2 if (source_width * source_height) >= (3840 * 2160) else (4 if duration > 30 else 6)
        decision = {
            "processing_mode": "micro_chunk_scatter" if is_scatter else "monolithic_direct",
            "recommended_chunk_sec": chunk_sec,
            "compute_score": round(min(10.0, max(1.0, (source_width * source_height * duration) / 10000000.0)), 2),
            "estimated_chunks": max(1, math.ceil(duration / chunk_sec)),
            "mode_confidence": 0.95,
        }

    # 5. Determine Recommended Quality Preset based on BPPF density
    # BPPF < 0.05 indicates high spatial motion or already compressed video -> preserve quality with high preset
    # BPPF > 0.12 indicates high bitrate redundancy -> compact preset yields substantial savings without perceptual loss
    if bppf < 0.05:
        recommended_quality = "high"
        quality_rationale = f"Dense motion or low BPPF ({bppf:.4f}) detected; using High Quality preset (CRF 18-27) to prevent compression artifacts."
    elif bppf > 0.12:
        recommended_quality = "compact"
        quality_rationale = f"High bitrate redundancy ({bppf:.4f} BPPF); using Compact preset (CRF 25-34) for maximum bandwidth efficiency."
    else:
        recommended_quality = "balanced"
        quality_rationale = f"Optimal complexity density ({bppf:.4f} BPPF); using Balanced preset (CRF 21-30) for broadcast standard fidelity."

    # 6. Rationale synthesis
    proc_mode = decision["processing_mode"]
    chunk_sec = normalize_chunk_sec(decision["recommended_chunk_sec"])
    compute_score = decision["compute_score"]
    estimated_chunks = math.ceil(duration / chunk_sec) if chunk_sec > 0 else 1

    if proc_mode == "micro_chunk_scatter":
        rationale = (
            f"Asset compute intensity ({compute_score:.2f}/10.0, {metadata['resolution']}, {duration:.1f}s) "
            f"benefits from distributed micro-chunk MapReduce scatter. Recommended {chunk_sec}s GOP slicing "
            f"yields ~{estimated_chunks} parallel worker tasks with sub-minute turnaround."
        )
    else:
        rationale = (
            f"Short duration ({duration:.1f}s) or compact geometry ({metadata['resolution']}) allows direct "
            f"monolithic transcoding without MapReduce slicing overhead."
        )

    return {
        "status": "probed",
        "metadata": metadata,
        "ladder_analysis": {
            "source_resolution": f"{source_width}x{source_height}",
            "source_height": source_height,
            "max_eligible_rendition": eligible_resolutions[0] if eligible_resolutions else "180p",
            "eligible_resolutions": eligible_resolutions,
            "ineligible_resolutions": ineligible_resolutions,
        },
        "recommendations": {
            "processing_mode": proc_mode,
            "recommended_chunk_sec": chunk_sec,
            "quality_preset": recommended_quality,
            "target_resolutions": eligible_resolutions,
            "compute_score": compute_score,
            "estimated_chunks": estimated_chunks,
            "mode_confidence": decision.get("mode_confidence", 1.0),
            "user_tier": user_tier,
            "rationale": rationale,
            "quality_rationale": quality_rationale,
        },
    }


@router.post("/probe")
async def probe_media(payload: ProbeRequest):
    """
    Probes an existing media asset (S3 object key, sample benchmark, or server path)
    and returns metadata, upscaling constraints, and AI transcode recommendations.
    """
    target_path = None
    temp_dir = None

    try:
        if payload.sample or (not payload.s3_key and not payload.local_path):
            if not os.path.exists(RAW_BENCHMARK_PATH):
                raise HTTPException(status_code=404, detail=f"Benchmark asset not found at {RAW_BENCHMARK_PATH}")
            target_path = RAW_BENCHMARK_PATH
        elif payload.local_path:
            raw_root = os.path.realpath("./storage/raw")
            resolved_path = os.path.realpath(payload.local_path)
            try:
                in_raw_root = os.path.commonpath([raw_root, resolved_path]) == raw_root
            except ValueError:
                in_raw_root = False
            if not in_raw_root or resolved_path == raw_root:
                raise HTTPException(status_code=403, detail="Access denied: local_path must reside inside storage/raw/.")
            if not os.path.exists(resolved_path):
                raise HTTPException(status_code=404, detail=f"Local media file not found at: {payload.local_path}")
            target_path = resolved_path
        elif payload.s3_key:
            # Download temporarily from SeaweedFS S3 to probe
            temp_dir = tempfile.mkdtemp(prefix="splitstream_probe_")
            ext = os.path.splitext(payload.s3_key)[1] or ".mp4"
            target_path = os.path.join(temp_dir, f"probe_target{ext}")
            download_file(payload.s3_key, target_path, bucket_name=DEFAULT_BUCKET)
        else:
            raise HTTPException(status_code=400, detail="Must provide either s3_key, local_path, or sample=true")

        result = analyze_video_and_generate_recommendations(target_path, user_email=payload.user_email)
        return result

    except HTTPException:
        raise
    except FileNotFoundError as fnf:
        raise HTTPException(status_code=404, detail=str(fnf))
    except Exception as err:
        raise HTTPException(status_code=500, detail=f"Media probe failed: {err}")
    finally:
        if temp_dir and os.path.exists(temp_dir):
            try:
                import shutil
                shutil.rmtree(temp_dir, ignore_errors=True)
            except Exception:
                pass


@router.post("/probe-upload")
async def probe_uploaded_file(file: UploadFile = File(...), user_email: str = Form("alice@example.com")):
    """
    Accepts a video upload, writes to a temporary file, inspects stream geometry with ffprobe,
    and returns metadata, upscaling ladder constraints, and AI recommendations.
    """
    suffix = os.path.splitext(file.filename)[1] or ".mp4"
    with tempfile.NamedTemporaryFile(delete=False, suffix=suffix) as tmp:
        tmp_path = tmp.name
        # Stream file in 1MB chunks to disk
        while chunk := await file.read(1024 * 1024):
            tmp.write(chunk)

    try:
        result = analyze_video_and_generate_recommendations(tmp_path, user_email=user_email)
        result["metadata"]["filename"] = file.filename
        return result
    except Exception as err:
        raise HTTPException(status_code=500, detail=f"Failed to probe uploaded file: {err}")
    finally:
        if os.path.exists(tmp_path):
            try:
                os.remove(tmp_path)
            except Exception:
                pass
