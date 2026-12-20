/**
 * Centralized Frontend Application State Store.
 */

import { DEFAULT_RESOLUTIONS, DEFAULT_SLA_TIER, DEFAULT_USER_EMAIL } from "./config.js";

export function createInitialState() {
  return {
    userEmail: DEFAULT_USER_EMAIL,
    slaTier: DEFAULT_SLA_TIER,
    jobId: null,
    completedJobId: null,
    activeTab: "uploadTab",
    selectedFile: null,
    totalChunks: 0,
    completedChunks: 0,
    chunks: {},
    ws: null,
    pollTimerId: null,
    player: null,
    isProcessing: false,
    selectedResolutions: [...DEFAULT_RESOLUTIONS],
    activeJobResolutions: null,
    qualityPreset: "balanced",
    customChunkSec: null,
    lastProbe: null,
  };
}

export function clearActiveJobTimers(state) {
  if (state.pollTimerId !== null) {
    clearTimeout(state.pollTimerId);
    state.pollTimerId = null;
  }
  if (state.ws) {
    try {
      state.ws.close();
    } catch (_) {
      // Ignore close errors on already-closed sockets
    }
    state.ws = null;
  }
}
