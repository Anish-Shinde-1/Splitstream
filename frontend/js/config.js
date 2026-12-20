/**
 * SplitStream Frontend Configuration & Shared Constants.
 */

export const DEFAULT_USER_EMAIL = "alice@example.com";
export const DEFAULT_SLA_TIER = "premium";

export const DEFAULT_RESOLUTIONS = ["1080p", "720p", "480p", "240p", "180p"];

export const RESOLUTION_PRESETS = {
  all: ["1080p", "720p", "480p", "240p", "180p"],
  hd: ["1080p", "720p"],
  mobile: ["480p", "240p", "180p"],
};

export const TELEMETRY_POLL_MS = 2500;
export const JOB_STATUS_POLL_MS = 3000;

export const API_PATHS = {
  authLogin: "/api/v1/auth/login",
  authTier: "/api/v1/auth/tier",
  mediaProbe: "/api/v1/media/probe",
  mediaProbeUpload: "/api/v1/media/probe-upload",
  jobsSample: "/api/v1/jobs/sample",
  jobsTriggerS3: "/api/v1/jobs/trigger-s3",
  jobsRequestUpload: "/api/v1/jobs/request-upload",
  jobsUpload: "/api/v1/jobs/upload",
  jobStatus: (jobId) => `/api/v1/jobs/${jobId}/status`,
  jobHlsMaster: (jobId) => `/api/v1/jobs/${jobId}/hls/master.m3u8`,
  jobFinalMp4: (jobId, res) => `/api/v1/jobs/${jobId}/final/final_output_${res}.mp4`,
  systemTelemetry: "/api/v1/system/telemetry",
};

/**
 * Formats backend processing_mode enum values into readable UI labels.
 */
export function formatProcessingMode(mode) {
  if (mode === "monolithic_direct") return "Direct Monolithic";
  if (mode === "micro_chunk_scatter") return "Micro-Chunk Scatter";
  return mode ? String(mode) : "Micro-Chunk Scatter";
}
