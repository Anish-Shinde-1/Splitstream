/**
 * Pure Frontend-Backend Contract Helpers (DOM-free for direct unit testing).
 *
 * Enforces exact contract alignment with:
 * - GET /api/v1/jobs/{job_id}/status & WS job_completed final_renditions
 * - Redis job:{job_id}:timing hash keys ("chunk_0", "chunk_1", ...) on initial_snapshot
 * - POST /api/v1/jobs/trigger-s3 raw/{job_id}/... confinement validation
 */

import { API_PATHS, DEFAULT_RESOLUTIONS } from "./config.js";

const CHUNK_KEY_RE = /^(?:chunk_)?(\d+)$/i;
const S3_RAW_KEY_RE = /^raw\/(job_\d+_[a-f0-9]+)\/(.+)$/;

/**
 * Safely parses a chunk index from either a numeric index ("0", 0)
 * or a Redis timing hash key ("chunk_0", "chunk_41").
 * Returns a non-negative integer, or null if invalid (never NaN).
 */
export function parseChunkIndex(rawKey) {
  if (typeof rawKey === "number") {
    return Number.isInteger(rawKey) && rawKey >= 0 ? rawKey : null;
  }
  if (typeof rawKey !== "string") return null;
  const trimmed = rawKey.trim();
  const match = CHUNK_KEY_RE.exec(trimmed);
  if (!match) return null;
  const parsed = Number.parseInt(match[1], 10);
  return Number.isInteger(parsed) && parsed >= 0 ? parsed : null;
}

/**
 * Extracts a clean download filename from a URL or falls back to final_output_{res}.mp4.
 */
function resolveDownloadFilename(url, resolution) {
  if (typeof url === "string" && url.trim()) {
    const cleanPath = url.split(/[?#]/, 1)[0];
    const lastSegment = cleanPath.split("/").filter(Boolean).pop();
    if (lastSegment) return lastSegment;
  }
  return `final_output_${resolution}.mp4`;
}

/**
 * Normalizes backend final_renditions payloads into consistent objects:
 *   { resolution: string, url: string, filename: string, s3Key: string | null }
 *
 * Accepts:
 * - Status / WS object entries: { resolution: "720p", url: "/api/v1/jobs/.../final_output_720p.mp4", s3_key: "..." }
 * - Legacy string entries: "720p"
 *
 * Ignores malformed entries and never produces "[object Object]".
 */
export function normalizeFinalRenditions(
  rawRenditions,
  jobId,
  fallbackResolutions = DEFAULT_RESOLUTIONS
) {
  const sourceList = Array.isArray(rawRenditions) ? rawRenditions : [];
  const normalized = [];
  const seen = new Set();

  const pushEntry = (entry) => {
    let resolution = "";
    let url = "";
    let s3Key = null;

    if (typeof entry === "string") {
      resolution = entry.trim();
    } else if (entry && typeof entry === "object") {
      if (typeof entry.resolution === "string") {
        resolution = entry.resolution.trim();
      }
      if (typeof entry.url === "string" && entry.url.trim()) {
        url = entry.url.trim();
      }
      if (typeof entry.s3_key === "string" && entry.s3_key.trim()) {
        s3Key = entry.s3_key.trim();
      } else if (typeof entry.s3Key === "string" && entry.s3Key.trim()) {
        s3Key = entry.s3Key.trim();
      }
    }

    if (!resolution || seen.has(resolution)) return;
    seen.add(resolution);

    const resolvedUrl = url || API_PATHS.jobFinalMp4(jobId, resolution);
    normalized.push({
      resolution,
      url: resolvedUrl,
      filename: resolveDownloadFilename(resolvedUrl, resolution),
      s3Key,
    });
  };

  sourceList.forEach(pushEntry);

  if (normalized.length === 0 && Array.isArray(fallbackResolutions)) {
    fallbackResolutions.forEach(pushEntry);
  }

  return normalized;
}

/**
 * Resolves a browser-playable HTTP/root-relative HLS master playlist URL,
 * ignoring internal s3:// URIs.
 */
export function resolveHlsMasterUrl(data, jobId) {
  const candidate = data && typeof data.hls_master_url === "string" ? data.hls_master_url.trim() : "";
  if (candidate.startsWith("/") || candidate.startsWith("http://") || candidate.startsWith("https://")) {
    return candidate;
  }
  return API_PATHS.jobHlsMaster(jobId);
}

/**
 * Validates an S3 key against POST /api/v1/jobs/trigger-s3 rules and extracts its job_id.
 * Contract: raw/{job_id}/{object_path} where job_id matches ^job_\d+_[a-f0-9]+$,
 * no backslashes, and no ".." path traversal segments.
 */
export function parseS3RawKey(rawKey) {
  const s3Key = typeof rawKey === "string" ? rawKey.trim() : "";
  const formatHint =
    "S3 object key must match 'raw/job_<timestamp>_<hex>/<filename>' (e.g. raw/job_1791407859_198ed0d9/original_input.mp4).";

  if (!s3Key) {
    return { valid: false, jobId: null, s3Key: "", objectPath: "", error: `Please enter an S3 object key. ${formatHint}` };
  }
  if (s3Key.includes("\\") || s3Key.split("/").includes("..")) {
    return { valid: false, jobId: null, s3Key, objectPath: "", error: `Invalid S3 object key path. ${formatHint}` };
  }

  const match = S3_RAW_KEY_RE.exec(s3Key);
  if (!match || !match[2].trim()) {
    return { valid: false, jobId: null, s3Key, objectPath: "", error: formatHint };
  }

  return {
    valid: true,
    jobId: match[1],
    s3Key,
    objectPath: match[2],
    error: null,
  };
}
