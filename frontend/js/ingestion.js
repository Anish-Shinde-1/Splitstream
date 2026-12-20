/**
 * Media Ingestion, Tab Navigation, Dropzone & Pipeline Launch Controller.
 */

import {
  requestPresignedUpload,
  triggerS3Job,
  triggerSampleJob,
  uploadMultipartFallback,
  uploadToS3Direct,
} from "./api.js";
import { parseS3RawKey } from "./contracts.js";

export function createIngestionController({ el, state, logger, probeController, jobTracker }) {
  function setButtonLoading(loading) {
    state.isProcessing = loading;
    el.startTranscodeBtn.disabled = loading;
    if (loading) {
      el.startTranscodeBtn.innerHTML = "<span>⏳</span> <span>Pipeline Processing...</span>";
    } else {
      el.startTranscodeBtn.innerHTML =
        "<span>⚡</span> <span>Launch Intelligent Transcode Pipeline</span>";
    }
  }

  function handleFileSelection(file) {
    state.selectedFile = file;
    el.fileNameLabel.textContent = file.name;
    const mb = (file.size / (1024 * 1024)).toFixed(1);
    el.fileSizeLabel.textContent = `${mb} MB`;
    el.selectedFileInfo.classList.remove("hidden");
    probeController.probeMedia({ file });
  }

  async function launchSampleBenchmark() {
    const customizations = probeController.getCustomizationPayload();
    logger.logMessage(
      "DISPATCH",
      `Submitting 4K Benchmark (${customizations.user_email}, Resolutions: [${customizations.target_resolutions.join(", ")}], Quality: ${customizations.quality_preset})...`
    );

    const data = await triggerSampleJob(customizations);
    jobTracker.bindActiveJob(data.job_id, data.sla_tier || state.slaTier, {
      targetResolutions: customizations.target_resolutions,
      chunkSec: customizations.custom_chunk_sec,
    });
  }

  async function launchS3KeyJob(s3Key) {
    const parsed = parseS3RawKey(s3Key);
    if (!parsed.valid) {
      throw new Error(parsed.error);
    }

    const customizations = probeController.getCustomizationPayload();
    logger.logMessage(
      "DISPATCH",
      `Triggering Scatter on S3 key '${parsed.s3Key}' (job_id: ${parsed.jobId}) for ${customizations.user_email}...`
    );

    const data = await triggerS3Job({
      job_id: parsed.jobId,
      s3_key: parsed.s3Key,
      ...customizations,
    });
    jobTracker.bindActiveJob(data.job_id || parsed.jobId, data.sla_tier || state.slaTier, {
      targetResolutions: customizations.target_resolutions,
      chunkSec: customizations.custom_chunk_sec,
    });
  }

  async function uploadAndLaunchFile(file) {
    const customizations = probeController.getCustomizationPayload();
    logger.logMessage(
      "UPLOAD",
      `Requesting pre-signed S3 upload link for '${file.name}' (${customizations.user_email})...`
    );

    const presignData = await requestPresignedUpload({
      filename: file.name,
      content_type: file.type || "video/mp4",
      ...customizations,
    });
    const { job_id, s3_key, s3_upload_url } = presignData;

    el.uploadProgressBarContainer.classList.remove("hidden");
    el.uploadProgressLabel.textContent = `Streaming ${file.name} to SeaweedFS S3...`;
    el.uploadProgressBar.style.width = "0%";
    el.uploadProgressPercent.textContent = "0%";

    try {
      await uploadToS3Direct(s3_upload_url, file, (progressPct) => {
        el.uploadProgressBar.style.width = `${progressPct}%`;
        el.uploadProgressPercent.textContent = `${progressPct}%`;
      });
      logger.logMessage("UPLOAD", `Direct S3 upload complete: s3://${presignData.bucket}/${s3_key}`);

      const triggerData = await triggerS3Job({
        job_id,
        s3_key,
        ...customizations,
      });
      jobTracker.bindActiveJob(job_id, triggerData.sla_tier || state.slaTier, {
        targetResolutions: customizations.target_resolutions,
        chunkSec: customizations.custom_chunk_sec,
      });
    } catch (s3Err) {
      logger.logMessage(
        "WARN",
        `Direct S3 notice (${s3Err.message}). Falling back to gateway multipart upload...`
      );

      el.uploadProgressLabel.textContent = `Streaming ${file.name} to SplitStream Gateway...`;
      el.uploadProgressBar.style.width = "0%";
      el.uploadProgressPercent.textContent = "0%";

      const data = await uploadMultipartFallback(file, job_id, customizations, (pct) => {
        el.uploadProgressBar.style.width = `${pct}%`;
        el.uploadProgressPercent.textContent = `${pct}%`;
        if (pct >= 100) {
          el.uploadProgressLabel.textContent =
            "Media uploaded. Slicing video into micro-chunks...";
        }
      });

      logger.logMessage("UPLOAD", `Multipart upload verified: ${file.name}`);
      jobTracker.bindActiveJob(data.job_id || job_id, data.sla_tier || state.slaTier, {
        targetResolutions: customizations.target_resolutions,
        chunkSec: customizations.custom_chunk_sec,
      });
    }
  }

  async function handleStartPipeline() {
    if (state.isProcessing) return;

    setButtonLoading(true);
    try {
      if (state.activeTab === "sampleTab") {
        await launchSampleBenchmark();
      } else if (state.activeTab === "s3Tab") {
        const s3Key = el.s3KeyInput.value.trim();
        const parsed = parseS3RawKey(s3Key);
        if (!parsed.valid) {
          alert(parsed.error);
          setButtonLoading(false);
          return;
        }
        await launchS3KeyJob(parsed.s3Key);
      } else {
        if (!state.selectedFile) {
          alert("Please select or drop a video file first.");
          setButtonLoading(false);
          return;
        }
        await uploadAndLaunchFile(state.selectedFile);
      }
    } catch (err) {
      logger.logMessage("ERROR", `Launch failed: ${err.message}`);
      alert(`Launch failed: ${err.message}`);
      setButtonLoading(false);
    }
  }

  function bindTabEvents() {
    const tabs = [
      { btn: el.tabUploadBtn, pane: "uploadTab" },
      { btn: el.tabSampleBtn, pane: "sampleTab" },
      { btn: el.tabS3Btn, pane: "s3Tab" },
    ];

    tabs.forEach(({ btn, pane }) => {
      btn.addEventListener("click", () => {
        tabs.forEach((t) => t.btn.classList.remove("active"));
        el.tabPanes.forEach((p) => p.classList.remove("active"));
        btn.classList.add("active");
        document.getElementById(pane).classList.add("active");
        state.activeTab = pane;

        if (pane === "sampleTab") {
          probeController.probeMedia({ sample: true });
        } else if (pane === "s3Tab") {
          const parsed = parseS3RawKey(el.s3KeyInput.value);
          if (parsed.valid) probeController.probeMedia({ s3_key: parsed.s3Key });
        } else if (pane === "uploadTab" && state.selectedFile) {
          probeController.probeMedia({ file: state.selectedFile });
        }
      });
    });
  }

  function bindDropzoneEvents() {
    const { dropzone, videoFileInput } = el;

    ["dragenter", "dragover"].forEach((eventName) => {
      dropzone.addEventListener(eventName, (e) => {
        e.preventDefault();
        dropzone.classList.add("dragover");
      });
    });

    ["dragleave", "drop"].forEach((eventName) => {
      dropzone.addEventListener(eventName, (e) => {
        e.preventDefault();
        dropzone.classList.remove("dragover");
      });
    });

    dropzone.addEventListener("drop", (e) => {
      if (e.dataTransfer.files.length) {
        handleFileSelection(e.dataTransfer.files[0]);
      }
    });

    videoFileInput.addEventListener("change", (e) => {
      if (e.target.files.length) {
        handleFileSelection(e.target.files[0]);
      }
    });
  }

  bindTabEvents();
  bindDropzoneEvents();
  el.startTranscodeBtn.addEventListener("click", handleStartPipeline);

  return { setButtonLoading };
}
