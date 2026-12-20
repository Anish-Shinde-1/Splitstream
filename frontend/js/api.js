/**
 * SplitStream Gateway HTTP & Upload API Client.
 */

import { API_PATHS } from "./config.js";

/**
 * Extracts a human-readable error message from a failed FastAPI Response.
 */
export async function extractErrorMessage(resp) {
  const raw = await resp.text();
  if (!raw) return `HTTP ${resp.status}`;
  try {
    const parsed = JSON.parse(raw);
    if (typeof parsed.detail === "string") return parsed.detail;
    if (Array.isArray(parsed.detail)) {
      return parsed.detail.map((d) => d.msg || JSON.stringify(d)).join("; ");
    }
  } catch (_) {
    // Non-JSON error body
  }
  return raw;
}

async function fetchJson(url, options = {}) {
  const resp = await fetch(url, options);
  if (!resp.ok) {
    throw new Error(await extractErrorMessage(resp));
  }
  return resp.json();
}

export function loginUser(email) {
  return fetchJson(API_PATHS.authLogin, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ email }),
  });
}

export function updateUserTier(email, tier) {
  return fetchJson(API_PATHS.authTier, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ email, tier }),
  });
}

export function probeMediaAsset({ sample = false, s3_key = null, user_email }) {
  return fetchJson(API_PATHS.mediaProbe, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ sample: !!sample, s3_key: s3_key || null, user_email }),
  });
}

export function probeMediaUpload(file, userEmail) {
  const formData = new FormData();
  formData.append("file", file);
  formData.append("user_email", userEmail);
  return fetchJson(API_PATHS.mediaProbeUpload, {
    method: "POST",
    body: formData,
  });
}

export function triggerSampleJob(payload) {
  return fetchJson(API_PATHS.jobsSample, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(payload),
  });
}

export function triggerS3Job(payload) {
  return fetchJson(API_PATHS.jobsTriggerS3, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(payload),
  });
}

export function requestPresignedUpload(payload) {
  return fetchJson(API_PATHS.jobsRequestUpload, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(payload),
  });
}

export function fetchJobStatus(jobId) {
  return fetchJson(API_PATHS.jobStatus(jobId));
}

export function fetchSystemTelemetry() {
  return fetchJson(API_PATHS.systemTelemetry);
}

/**
 * Streams a File directly to SeaweedFS S3 via a presigned PUT URL.
 */
export function uploadToS3Direct(url, file, onProgress) {
  return new Promise((resolve, reject) => {
    const xhr = new XMLHttpRequest();
    xhr.open("PUT", url, true);
    xhr.setRequestHeader("Content-Type", file.type || "video/mp4");

    xhr.upload.onprogress = (e) => {
      if (e.lengthComputable && onProgress) {
        onProgress(Math.round((e.loaded / e.total) * 100));
      }
    };

    xhr.onload = () => {
      if (xhr.status >= 200 && xhr.status < 300) {
        resolve();
      } else {
        reject(new Error(`S3 responded with status ${xhr.status}`));
      }
    };

    xhr.onerror = () => reject(new Error("Network error during S3 PUT upload"));
    xhr.send(file);
  });
}

/**
 * Multipart upload fallback through the FastAPI gateway.
 */
export function uploadMultipartFallback(file, jobId, customizations, onProgress) {
  return new Promise((resolve, reject) => {
    const formData = new FormData();
    formData.append("file", file);
    formData.append("user_email", customizations.user_email);
    formData.append("target_resolutions", customizations.target_resolutions.join(","));
    formData.append("quality_preset", customizations.quality_preset);
    if (customizations.custom_chunk_sec) {
      formData.append("custom_chunk_sec", String(customizations.custom_chunk_sec));
    }
    if (jobId) {
      formData.append("job_id", jobId);
    }

    const xhr = new XMLHttpRequest();
    xhr.open("POST", API_PATHS.jobsUpload, true);

    xhr.upload.onprogress = (e) => {
      if (e.lengthComputable && onProgress) {
        onProgress(Math.round((e.loaded / e.total) * 100));
      }
    };

    xhr.onload = () => {
      if (xhr.status >= 200 && xhr.status < 300) {
        try {
          resolve(JSON.parse(xhr.responseText));
        } catch (_) {
          reject(new Error("Invalid response format from gateway"));
        }
      } else {
        let message = `Gateway upload returned HTTP ${xhr.status}`;
        try {
          const parsed = JSON.parse(xhr.responseText);
          if (parsed.detail) message = parsed.detail;
        } catch (_) {
          // Ignore non-JSON body
        }
        reject(new Error(message));
      }
    };

    xhr.onerror = () => reject(new Error("Network error during gateway upload"));
    xhr.send(formData);
  });
}
