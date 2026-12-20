/**
 * Active Job Tracking, WebSocket Event Bus, Chunk Matrix Grid & Status Poller.
 */

import { JOB_STATUS_POLL_MS, formatProcessingMode } from "./config.js";
import { clearActiveJobTimers } from "./state.js";
import { fetchJobStatus } from "./api.js";
import { parseChunkIndex } from "./contracts.js";

function parsePositiveInt(val) {
  const n = Number(val);
  return Number.isInteger(n) && n > 0 ? n : null;
}

function safeParseTiming(timing) {
  if (timing && typeof timing === "object") return timing;
  if (typeof timing === "string") {
    try {
      const parsed = JSON.parse(timing);
      if (parsed && typeof parsed === "object") return parsed;
    } catch (_) {
      return {};
    }
  }
  return {};
}

export function createJobTracker({ el, state, logger, playerController, onLoadingChange }) {
  function updateJobMetaDisplay({ processingMode, chunkSec }) {
    if (processingMode && el.dispProcessingMode) {
      el.dispProcessingMode.textContent = formatProcessingMode(processingMode);
    }
    const parsedChunkSec = parsePositiveInt(chunkSec);
    if (parsedChunkSec && el.dispChunkSec) {
      el.dispChunkSec.textContent = `${parsedChunkSec}s chunks`;
    }
  }

  function renderInitialGrid(count) {
    el.chunkMatrixContainer.innerHTML = "";
    for (let i = 0; i < count; i++) {
      const tile = document.createElement("div");
      tile.className = "chunk-tile state-queued";
      tile.id = `chunkTile_${i}`;
      tile.innerHTML = `
        <div class="chunk-tile-header">
          <span>#${String(i).padStart(3, "0")}</span>
          <span class="chunk-state-pill">QUEUED</span>
        </div>
        <span class="chunk-worker-label">Waiting...</span>
        <span class="chunk-metric-line">RabbitMQ</span>
      `;
      el.chunkMatrixContainer.appendChild(tile);
    }
  }

  function markChunkEncoding(idx, workerId) {
    const tile = document.getElementById(`chunkTile_${idx}`);
    if (!tile) return;
    tile.className = "chunk-tile state-encoding";
    tile.querySelector(".chunk-state-pill").textContent = "ENCODING";
    tile.querySelector(".chunk-worker-label").textContent = workerId || "worker-spot";
    tile.querySelector(".chunk-metric-line").textContent = "Encoding ABR...";
  }

  function markChunkPreempted(idx) {
    const tile = document.getElementById(`chunkTile_${idx}`);
    if (!tile) return;
    tile.className = "chunk-tile state-preempted";
    tile.querySelector(".chunk-state-pill").textContent = "PREEMPTED";
    tile.querySelector(".chunk-worker-label").textContent = "Evicted (143/137)";
    tile.querySelector(".chunk-metric-line").textContent = "Re-queued to RMQ";
  }

  function markChunkComplete(idx, workerId, duration, isRedelivered) {
    const tile = document.getElementById(`chunkTile_${idx}`);
    if (!tile) return;
    tile.className = "chunk-tile state-complete";
    tile.querySelector(".chunk-state-pill").textContent = isRedelivered ? "RECOVERED" : "S3 DONE";
    tile.querySelector(".chunk-worker-label").textContent = workerId || "worker";
    tile.querySelector(".chunk-metric-line").textContent = `${duration}s (ABR .ts)`;
  }

  function updateOverallProgress(pct) {
    const num = Math.min(100, Math.max(0, Math.round(pct)));
    el.jobProgressBar.style.width = `${num}%`;
    el.dispProgressPct.textContent = `${num}%`;
    el.jobChunksText.textContent = `${state.completedChunks} / ${state.totalChunks} chunks completed`;

    if (num >= 100 && state.isProcessing) {
      el.jobStatusText.textContent = "All chunks encoded. Gather Daemon stitching & packaging HLS...";
    } else if (num > 0 && num < 100) {
      el.jobStatusText.textContent = "Stateless workers transcoding requested ABR ladder...";
    }
  }

  function handleJobFailed(errorMessage) {
    if (state.pollTimerId !== null) {
      clearTimeout(state.pollTimerId);
      state.pollTimerId = null;
    }
    state.isProcessing = false;
    onLoadingChange(false);
    el.jobStatusText.textContent = `Job Failed: ${errorMessage || "Execution terminated"}`;
    el.jobStatusText.style.color = "#ff334b";
    logger.logMessage("ERROR", `[!] PIPELINE FAILURE: ${errorMessage || "Unknown error"}`);
  }

  function handleJobCompleted(data) {
    if (state.completedJobId === state.jobId) return;
    state.completedJobId = state.jobId;

    if (state.pollTimerId !== null) {
      clearTimeout(state.pollTimerId);
      state.pollTimerId = null;
    }
    state.isProcessing = false;
    onLoadingChange(false);

    if (state.totalChunks > 0) {
      state.completedChunks = state.totalChunks;
    }
    updateOverallProgress(100);
    el.jobStatusText.style.color = "";
    el.jobStatusText.textContent = "Autonomous Gather Daemon completed stitching & HLS packaging!";
    logger.logMessage(
      "DONE",
      `Job ${state.jobId} 100% COMPLETE. Continuous HLS and MP4 renditions packaged.`
    );

    playerController.showCompletedDeliverables(data);
  }

  function handleIncomingEvent(data) {
    const { event, chunk_index, total_chunks, worker_id, is_complete, progress_percent } = data;

    const parsedTotal = parsePositiveInt(total_chunks);
    if (parsedTotal && state.totalChunks !== parsedTotal) {
      state.totalChunks = parsedTotal;
      el.jobChunksText.textContent = `${state.completedChunks} / ${parsedTotal} chunks completed`;
      renderInitialGrid(parsedTotal);
    }

    if (event === "initial_snapshot") {
      if (data.progress) {
        const p = data.progress;
        updateJobMetaDisplay({
          processingMode: p.processing_mode,
          chunkSec: p.recommended_chunk_sec,
        });
        if (Array.isArray(p.target_resolutions) && p.target_resolutions.length > 0) {
          state.activeJobResolutions = p.target_resolutions;
        }
        const snapTotal = parsePositiveInt(p.total_chunks);
        if (snapTotal && state.totalChunks !== snapTotal) {
          state.totalChunks = snapTotal;
          renderInitialGrid(snapTotal);
        }
        if (p.completed_chunks !== undefined) {
          state.completedChunks = parseInt(p.completed_chunks, 10) || 0;
        }
        updateOverallProgress(p.progress_percent || 0);
        if (p.status === "failed") {
          handleJobFailed(p.error);
          return;
        }
        if (p.status === "gathering") {
          el.jobStatusText.textContent = "Gather Daemon stitching MP4 renditions & HLS playlists...";
        }
      }
      if (data.timings && typeof data.timings === "object") {
        Object.entries(data.timings).forEach(([rawKey, timing]) => {
          const chunkIdx = parseChunkIndex(rawKey);
          if (chunkIdx === null) return;
          const parsedTiming = safeParseTiming(timing);
          markChunkComplete(chunkIdx, parsedTiming.worker || "worker", parsedTiming.duration ?? 0);
        });
      }
    } else if (event === "chunk_started") {
      const idx = parseChunkIndex(chunk_index);
      if (idx !== null) markChunkEncoding(idx, worker_id);
    } else if (
      event === "chunk_completed" ||
      (chunk_index !== undefined && data.completed_chunks !== undefined && event !== "job_completed")
    ) {
      if (data.completed_chunks !== undefined) {
        state.completedChunks = parseInt(data.completed_chunks, 10) || 0;
      } else {
        state.completedChunks++;
      }
      const pct =
        progress_percent !== undefined
          ? progress_percent
          : state.totalChunks > 0
            ? Math.round((state.completedChunks / state.totalChunks) * 100)
            : 0;
      updateOverallProgress(pct);
      const idx = parseChunkIndex(chunk_index);
      if (idx !== null) {
        markChunkComplete(idx, worker_id, data.duration ?? 0, data.is_redelivered);
        logger.logMessage(
          "CHUNK",
          `Chunk #${idx} encoded by ${worker_id || "worker"} (Progress: ${pct}%)`
        );
      }
    } else if (event === "chunk_preempted" || data.status === "preempted") {
      const idx = parseChunkIndex(chunk_index);
      if (idx !== null) {
        markChunkPreempted(idx);
        logger.logMessage(
          "CHAOS",
          `[!] SPOT PREEMPTION: Worker ${worker_id} evicted on Chunk #${idx}! Task returned to pool.`
        );
      }
    } else if (event === "job_failed") {
      handleJobFailed(data.error);
    } else if (event === "job_completed" || is_complete) {
      handleJobCompleted(data);
    }
  }

  function connectWebSocket(jobId) {
    const proto = window.location.protocol === "https:" ? "wss:" : "ws:";
    const wsUrl = `${proto}//${window.location.host}/ws/jobs/${jobId}`;
    const ws = new WebSocket(wsUrl);
    state.ws = ws;

    ws.onopen = () => {
      logger.logMessage("WS", `Connected to event channel job_events:${jobId}`);
    };

    ws.onmessage = (event) => {
      try {
        const msg = JSON.parse(event.data);
        handleIncomingEvent(msg);
      } catch (err) {
        console.error("WS Parse error:", err);
      }
    };

    ws.onclose = () => {
      logger.logMessage("WS", "WebSocket stream closed.");
    };

    ws.onerror = (err) => {
      console.warn("WS error:", err);
    };
  }

  async function pollJobStatusFallback(jobId) {
    if (!state.isProcessing || state.jobId !== jobId) return;

    try {
      const data = await fetchJobStatus(jobId);
      if (state.jobId !== jobId) return;

      updateJobMetaDisplay({
        processingMode: data.processing_mode,
        chunkSec: data.recommended_chunk_sec,
      });

      if (data.status === "failed") {
        handleJobFailed(data.error || "Execution terminated");
        return;
      }

      if (data.status === "completed") {
        handleJobCompleted(data);
        return;
      }

      const polledTotal = parsePositiveInt(data.total_chunks);
      if (polledTotal && !state.totalChunks) {
        state.totalChunks = polledTotal;
        renderInitialGrid(polledTotal);
      }
      if (data.status === "gathering") {
        el.jobStatusText.textContent = "Gather Daemon stitching MP4 renditions & HLS playlists...";
      }
    } catch (_) {
      // Retry on next poll cadence
    }

    if (state.isProcessing && state.jobId === jobId) {
      state.pollTimerId = setTimeout(() => pollJobStatusFallback(jobId), JOB_STATUS_POLL_MS);
    }
  }

  function bindActiveJob(jobId, slaTier, jobMeta = {}) {
    clearActiveJobTimers(state);

    state.jobId = jobId;
    state.completedJobId = null;
    state.slaTier = slaTier || state.slaTier;
    state.isProcessing = true;
    state.chunks = {};
    state.completedChunks = 0;
    state.totalChunks = 0;
    state.activeJobResolutions = jobMeta.targetResolutions || null;

    const probeRec = state.lastProbe?.recommendations || {};
    updateJobMetaDisplay({
      processingMode: jobMeta.processingMode || probeRec.processing_mode || "micro_chunk_scatter",
      chunkSec: jobMeta.chunkSec || probeRec.recommended_chunk_sec || 2,
    });

    el.activeJobIndicator.classList.remove("hidden");
    el.headerJobIdText.textContent = `Job: ${jobId.slice(0, 16)}...`;
    el.jobOverviewCard.classList.remove("hidden");
    el.dispJobId.textContent = jobId;
    el.dispSlaTier.innerHTML =
      state.slaTier === "premium"
        ? '<span class="badge-sla badge-premium">PREMIUM (Dedicated OD)</span>'
        : '<span class="badge-sla badge-free">FREE (Spot Pool)</span>';
    el.jobProgressBar.style.width = "0%";
    el.dispProgressPct.textContent = "0%";
    el.jobStatusText.style.color = "";
    el.jobStatusText.textContent = "Scatter service slicing video into micro-chunks...";
    el.jobChunksText.textContent = "Initializing...";

    el.chunkMatrixContainer.innerHTML = "";
    el.playerCard.classList.add("hidden");

    logger.logMessage(
      "GATEWAY",
      `Connecting WebSocket event bus for job '${jobId}' (${state.slaTier.toUpperCase()} SLA)...`
    );
    connectWebSocket(jobId);
    pollJobStatusFallback(jobId);
  }

  return {
    bindActiveJob,
    handleIncomingEvent,
  };
}
