/**
 * Media Probing, AI Strategy Banner & Workload Customization Controller.
 */

import { DEFAULT_RESOLUTIONS, RESOLUTION_PRESETS } from "./config.js";
import { probeMediaAsset, probeMediaUpload } from "./api.js";
import { parseS3RawKey } from "./contracts.js";
import { escapeHtml } from "./logger.js";

export function createProbeController({ el, state, logger }) {
  function applyAiRecommendations(rec) {
    if (!rec) return;

    const targetList = rec.target_resolutions || DEFAULT_RESOLUTIONS;
    const pills = el.resolutionPillsGroup.querySelectorAll(".pill-check-label");
    pills.forEach((label) => {
      const cb = label.querySelector("input");
      if (!cb.disabled) {
        const isMatch = targetList.includes(cb.value);
        cb.checked = isMatch;
        label.classList.toggle("active", isMatch);
      }
    });

    if (rec.quality_preset && el.qualityPresetSelect) {
      el.qualityPresetSelect.value = rec.quality_preset;
    }

    if (el.chunkDurationSelect) {
      el.chunkDurationSelect.value = rec.recommended_chunk_sec
        ? String(rec.recommended_chunk_sec)
        : "";
    }
  }

  function renderProbeResult(data) {
    const meta = data.metadata || {};
    const ladder = data.ladder_analysis || {};
    const rec = data.recommendations || {};

    el.probeValRes.textContent = meta.resolution || "—";
    el.probeValDuration.textContent = meta.duration ? `${meta.duration}s` : "—";
    el.probeValFps.textContent = meta.fps ? `${meta.fps} fps` : "—";
    el.probeValBitrate.textContent = meta.bitrate_kbps
      ? `${(meta.bitrate_kbps / 1000).toFixed(1)} Mbps`
      : "—";
    el.probeValCodec.textContent = meta.codec ? meta.codec.toUpperCase() : "H.264";
    el.probeValBppf.textContent =
      meta.bits_per_pixel_frame !== undefined && meta.bits_per_pixel_frame !== null
        ? Number(meta.bits_per_pixel_frame).toFixed(4)
        : "—";

    el.badgeRecommendedMode.textContent =
      rec.processing_mode === "micro_chunk_scatter"
        ? "SCATTER (MAPREDUCE)"
        : "DIRECT MONOLITHIC";
    el.badgeComputeScore.textContent = `Workload Intensity: ${rec.compute_score ?? "—"} / 10`;
    el.badgeRecommendedGop.textContent = `Recommended: ${rec.recommended_chunk_sec ?? 2}s GOP`;
    el.badgeRecommendedQuality.textContent = `${(rec.quality_preset || "balanced").toUpperCase()} Quality`;
    el.strategyRationaleText.textContent = rec.rationale || "";

    const ineligibles = (ladder.ineligible_resolutions || []).map((item) => item.id);
    const pills = el.resolutionPillsGroup.querySelectorAll(".pill-check-label");

    let lockedCount = 0;
    pills.forEach((label) => {
      const cb = label.querySelector("input");
      const resVal = label.getAttribute("data-res") || cb.value;
      const lockTag = label.querySelector(".pill-lock-tag");

      if (ineligibles.includes(resVal)) {
        cb.disabled = true;
        cb.checked = false;
        label.classList.add("disabled");
        label.classList.remove("active");
        if (lockTag) {
          lockTag.classList.remove("hidden");
          lockTag.textContent = "UPSCALING LOCKED";
        }
        lockedCount++;
      } else {
        cb.disabled = false;
        label.classList.remove("disabled");
        if (lockTag) lockTag.classList.add("hidden");
      }
    });

    if (lockedCount > 0) {
      el.upscalingNotice.classList.remove("hidden");
      el.upscalingNoticeText.textContent =
        `Source resolution is ${ladder.source_resolution} (${ladder.source_height}px height). ` +
        `${lockedCount} higher-resolution ladder tiers have been locked to prevent wasteful upscaling.`;
    } else {
      el.upscalingNotice.classList.add("hidden");
    }

    applyAiRecommendations(rec);
  }

  async function probeMedia(opts = {}) {
    try {
      logger.logMessage("PROBE", "Probing media geometry, framerate, and BPPF density via ffprobe...");
      let data = null;

      if (opts.file) {
        el.probeSourceLabel.innerHTML = `Analyzing upload: <code>${escapeHtml(opts.file.name)}</code>`;
        data = await probeMediaUpload(opts.file, state.userEmail);
      } else {
        const label = opts.sample
          ? "storage/raw/input.mp4 (4K Benchmark)"
          : opts.s3_key || "Media Asset";
        el.probeSourceLabel.innerHTML = `Active media: <code>${escapeHtml(label)}</code>`;
        data = await probeMediaAsset({
          sample: !!opts.sample,
          s3_key: opts.s3_key || null,
          user_email: state.userEmail,
        });
      }

      state.lastProbe = data;
      renderProbeResult(data);
      logger.logMessage(
        "PROBE",
        `[OK] Probed ${data.metadata.resolution} (${data.metadata.duration}s, ${data.metadata.fps} fps, BPPF: ${data.metadata.bits_per_pixel_frame}). AI Strategy: ${data.recommendations.processing_mode.toUpperCase()}`
      );
    } catch (err) {
      console.warn("Media probe error:", err);
      logger.logMessage("WARN", `Media probe notice: ${err.message}`);
    }
  }

  function setResolutionPreset(resList) {
    const checkboxes = el.resolutionPillsGroup.querySelectorAll("input[type='checkbox']");
    let anyChecked = false;

    checkboxes.forEach((cb) => {
      const parent = cb.closest(".pill-check-label");
      if (cb.disabled) {
        cb.checked = false;
        parent.classList.remove("active");
        return;
      }
      const match = resList.includes(cb.value);
      cb.checked = match;
      parent.classList.toggle("active", match);
      if (match) anyChecked = true;
    });

    if (!anyChecked) {
      const firstEligible = el.resolutionPillsGroup.querySelector(
        "input[type='checkbox']:not(:disabled)"
      );
      if (firstEligible) {
        firstEligible.checked = true;
        firstEligible.closest(".pill-check-label").classList.add("active");
      }
    }
  }

  function getSelectedResolutions() {
    const checked = el.resolutionPillsGroup.querySelectorAll("input[type='checkbox']:checked");
    const list = Array.from(checked).map((cb) => cb.value);
    return list.length > 0 ? list : [...DEFAULT_RESOLUTIONS];
  }

  function getCustomizationPayload() {
    const targetResolutions = getSelectedResolutions();
    const qualityPreset = el.qualityPresetSelect.value || "balanced";
    const chunkVal = el.chunkDurationSelect.value;
    const customChunkSec = chunkVal ? parseInt(chunkVal, 10) : null;

    state.selectedResolutions = targetResolutions;
    state.qualityPreset = qualityPreset;
    state.customChunkSec = customChunkSec;

    return {
      user_email: state.userEmail,
      target_resolutions: targetResolutions,
      quality_preset: qualityPreset,
      custom_chunk_sec: customChunkSec,
    };
  }

  function bindEvents() {
    if (el.btnApplyAiRecommendations) {
      el.btnApplyAiRecommendations.addEventListener("click", () => {
        if (state.lastProbe && state.lastProbe.recommendations) {
          applyAiRecommendations(state.lastProbe.recommendations);
          logger.logMessage("PROBE", "Reverted customizations to AI-recommended profile.");
        }
      });
    }

    if (el.btnProbeS3Key) {
      el.btnProbeS3Key.addEventListener("click", () => {
        const parsed = parseS3RawKey(el.s3KeyInput.value);
        if (parsed.valid) {
          probeMedia({ s3_key: parsed.s3Key });
        } else {
          alert(parsed.error);
        }
      });
    }

    const checkboxes = el.resolutionPillsGroup.querySelectorAll("input[type='checkbox']");
    checkboxes.forEach((cb) => {
      cb.addEventListener("change", () => {
        const parent = cb.closest(".pill-check-label");
        if (cb.disabled) return;

        if (cb.checked) {
          parent.classList.add("active");
        } else {
          const checkedCount = el.resolutionPillsGroup.querySelectorAll(
            "input[type='checkbox']:checked"
          ).length;
          if (checkedCount === 0) {
            cb.checked = true;
            alert("At least one target output resolution must be selected.");
            return;
          }
          parent.classList.remove("active");
        }
      });
    });

    el.btnPresetAllRes.addEventListener("click", () => setResolutionPreset(RESOLUTION_PRESETS.all));
    el.btnPresetHdRes.addEventListener("click", () => setResolutionPreset(RESOLUTION_PRESETS.hd));
    el.btnPresetMobileRes.addEventListener("click", () =>
      setResolutionPreset(RESOLUTION_PRESETS.mobile)
    );
  }

  bindEvents();
  return {
    probeMedia,
    applyAiRecommendations,
    getSelectedResolutions,
    getCustomizationPayload,
  };
}
