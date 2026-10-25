/**
 * SplitStream Frontend Client Controller (Vanilla JavaScript)
 * Manages:
 * 1. User Authentication & PostgreSQL-Verified SLA Tier Enforcement
 * 2. Workload Customizations (Target Resolutions, Quality Presets, GOP Duration)
 * 3. S3 Presigned & Gateway Video Ingestion
 * 4. Live WebSocket Stream & Chunk Grid Matrix Rendering
 * 5. Cluster Telemetry Sidebar Polling
 * 6. Video.js Adaptive Bitrate (ABR) Player Integration with Dynamic Renditions
 */

(function () {
  "use strict";

  // Application State
  const state = {
    userEmail: "alice@example.com",
    slaTier: "premium", // Enforced from PostgreSQL
    jobId: null,
    activeTab: "uploadTab",
    selectedFile: null,
    totalChunks: 0,
    completedChunks: 0,
    chunks: {},
    ws: null,
    player: null,
    isProcessing: false,
    selectedResolutions: ["1080p", "720p", "480p", "240p", "180p"],
    qualityPreset: "balanced",
    customChunkSec: null,
    lastProbe: null, // Probed metadata and AI recommendations
  };

  // DOM Elements
  const el = {
    // Header & User Auth
    userAuthBtn: document.getElementById("userAuthBtn"),
    headerUserEmail: document.getElementById("headerUserEmail"),
    headerUserTier: document.getElementById("headerUserTier"),
    clusterStatusPill: document.getElementById("clusterStatusPill"),
    clusterStatusText: document.getElementById("clusterStatusText"),
    activeJobIndicator: document.getElementById("activeJobIndicator"),
    headerJobIdText: document.getElementById("headerJobIdText"),

    // Auth Modal
    loginModal: document.getElementById("loginModal"),
    closeLoginModalBtn: document.getElementById("closeLoginModalBtn"),
    quickUserAlice: document.getElementById("quickUserAlice"),
    quickUserBob: document.getElementById("quickUserBob"),
    customEmailInput: document.getElementById("customEmailInput"),
    btnCustomLogin: document.getElementById("btnCustomLogin"),
    dbVerifiedTierDisplay: document.getElementById("dbVerifiedTierDisplay"),
    btnToggleTier: document.getElementById("btnToggleTier"),

    // Tabs
    tabUploadBtn: document.getElementById("tabUploadBtn"),
    tabSampleBtn: document.getElementById("tabSampleBtn"),
    tabS3Btn: document.getElementById("tabS3Btn"),
    tabPanes: document.querySelectorAll(".tab-pane"),

    // SLA Selector Buttons
    slaFreeBtn: document.getElementById("slaFreeBtn"),
    slaPremiumBtn: document.getElementById("slaPremiumBtn"),

    // Media Probing & AI Strategy Panel
    mediaProbePanel: document.getElementById("mediaProbePanel"),
    probeSourceLabel: document.getElementById("probeSourceLabel"),
    btnApplyAiRecommendations: document.getElementById("btnApplyAiRecommendations"),
    probeValRes: document.getElementById("probeValRes"),
    probeValDuration: document.getElementById("probeValDuration"),
    probeValFps: document.getElementById("probeValFps"),
    probeValBitrate: document.getElementById("probeValBitrate"),
    probeValCodec: document.getElementById("probeValCodec"),
    probeValBppf: document.getElementById("probeValBppf"),
    badgeRecommendedMode: document.getElementById("badgeRecommendedMode"),
    badgeComputeScore: document.getElementById("badgeComputeScore"),
    badgeRecommendedGop: document.getElementById("badgeRecommendedGop"),
    badgeRecommendedQuality: document.getElementById("badgeRecommendedQuality"),
    strategyRationaleText: document.getElementById("strategyRationaleText"),
    upscalingNotice: document.getElementById("upscalingNotice"),
    upscalingNoticeText: document.getElementById("upscalingNoticeText"),

    // Workload Customization Controls
    resolutionPillsGroup: document.getElementById("resolutionPillsGroup"),
    btnPresetAllRes: document.getElementById("btnPresetAllRes"),
    btnPresetHdRes: document.getElementById("btnPresetHdRes"),
    btnPresetMobileRes: document.getElementById("btnPresetMobileRes"),
    qualityPresetSelect: document.getElementById("qualityPresetSelect"),
    chunkDurationSelect: document.getElementById("chunkDurationSelect"),

    // Upload & Ingestion
    dropzone: document.getElementById("dropzone"),
    videoFileInput: document.getElementById("videoFileInput"),
    selectedFileInfo: document.getElementById("selectedFileInfo"),
    fileNameLabel: document.getElementById("fileNameLabel"),
    fileSizeLabel: document.getElementById("fileSizeLabel"),
    uploadProgressBarContainer: document.getElementById("uploadProgressBarContainer"),
    uploadProgressBar: document.getElementById("uploadProgressBar"),
    uploadProgressLabel: document.getElementById("uploadProgressLabel"),
    uploadProgressPercent: document.getElementById("uploadProgressPercent"),
    s3KeyInput: document.getElementById("s3KeyInput"),
    btnProbeS3Key: document.getElementById("btnProbeS3Key"),
    startTranscodeBtn: document.getElementById("startTranscodeBtn"),

    // Job Overview
    jobOverviewCard: document.getElementById("jobOverviewCard"),
    dispJobId: document.getElementById("dispJobId"),
    dispSlaTier: document.getElementById("dispSlaTier"),
    dispProcessingMode: document.getElementById("dispProcessingMode"),
    dispChunkSec: document.getElementById("dispChunkSec"),
    dispProgressPct: document.getElementById("dispProgressPct"),
    jobStatusText: document.getElementById("jobStatusText"),
    jobChunksText: document.getElementById("jobChunksText"),
    jobProgressBar: document.getElementById("jobProgressBar"),

    // Grid Matrix
    chunkMatrixContainer: document.getElementById("chunkMatrixContainer"),
    gridEmptyState: document.getElementById("gridEmptyState"),

    // Telemetry Sidebar
    metricWorkerRatio: document.getElementById("metricWorkerRatio"),
    metricSpotBar: document.getElementById("metricSpotBar"),
    metricDrainLatency: document.getElementById("metricDrainLatency"),
    metricDrainBar: document.getElementById("metricDrainBar"),
    metricPreemptRate: document.getElementById("metricPreemptRate"),
    metricPreemptBar: document.getElementById("metricPreemptBar"),
    metricCostSavings: document.getElementById("metricCostSavings"),
    depthFreeQueue: document.getElementById("depthFreeQueue"),
    depthPremQueue: document.getElementById("depthPremQueue"),
    depthDlq: document.getElementById("depthDlq"),

    // Event Log
    eventStreamBox: document.getElementById("eventStreamBox"),
    clearLogBtn: document.getElementById("clearLogBtn"),

    // Video Player & Renditions
    playerCard: document.getElementById("playerCard"),
    streamSourceGroup: document.getElementById("streamSourceGroup"),
    btnStreamHls: document.getElementById("btnStreamHls"),
    downloadRenditionGroup: document.getElementById("downloadRenditionGroup"),
  };

  // ---------------------------------------------------------------------------
  // 1. Initial Setup & Event Listeners
  // ---------------------------------------------------------------------------
  function init() {
    setupAuthListeners();
    setupProbeListeners();
    setupTabListeners();
    setupSlaListeners();
    setupCustomizationListeners();
    setupDropzoneListeners();
    setupActionButtons();

    // Verify authenticated user against PostgreSQL on boot
    syncUserAuth("alice@example.com");

    // Automatically probe default 4K benchmark asset on boot
    probeMedia({ sample: true });

    // Start Telemetry Polling (Snappy 2.5s cadence)
    fetchTelemetry();
    setInterval(fetchTelemetry, 2500);

    logMessage("SYSTEM", "Client interface initialized. Ready for media workloads.");
  }

  // ---------------------------------------------------------------------------
  // 2. User Authentication & PostgreSQL SLA Tier Synchronization
  // ---------------------------------------------------------------------------
  function setupAuthListeners() {
    // Open / Close modal
    el.userAuthBtn.addEventListener("click", () => {
      el.loginModal.classList.remove("hidden");
    });

    el.closeLoginModalBtn.addEventListener("click", () => {
      el.loginModal.classList.add("hidden");
    });

    // Close on backdrop click
    el.loginModal.addEventListener("click", e => {
      if (e.target === el.loginModal) {
        el.loginModal.classList.add("hidden");
      }
    });

    // Preset user selection
    el.quickUserAlice.addEventListener("click", () => {
      syncUserAuth("alice@example.com");
      el.loginModal.classList.add("hidden");
    });

    el.quickUserBob.addEventListener("click", () => {
      syncUserAuth("bob@example.com");
      el.loginModal.classList.add("hidden");
    });

    // Custom login
    el.btnCustomLogin.addEventListener("click", () => {
      const email = el.customEmailInput.value.trim();
      if (!email || !email.includes("@")) {
        alert("Please enter a valid email address.");
        return;
      }
      syncUserAuth(email);
      el.loginModal.classList.add("hidden");
    });

    // Toggle tier in PostgreSQL for current user
    el.btnToggleTier.addEventListener("click", async () => {
      const newTier = state.slaTier === "premium" ? "free" : "premium";
      try {
        const resp = await fetch("/api/v1/auth/tier", {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ email: state.userEmail, tier: newTier }),
        });
        if (!resp.ok) throw new Error(await resp.text());
        const data = await resp.json();
        applyUserAuthData(data);
        logMessage("AUTH", `PostgreSQL user ${state.userEmail} updated to ${data.subscription_tier.toUpperCase()}`);
      } catch (err) {
        alert(`Failed to update tier: ${err.message}`);
      }
    });
  }

  async function syncUserAuth(email) {
    try {
      const resp = await fetch("/api/v1/auth/login", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ email: email }),
      });
      if (!resp.ok) throw new Error(await resp.text());
      const data = await resp.json();
      applyUserAuthData(data);
      logMessage("AUTH", `Authenticated as ${data.email} (${data.subscription_tier.toUpperCase()} via PostgreSQL)`);
    } catch (err) {
      console.warn("Auth sync warning:", err);
      // Fallback
      state.userEmail = email;
      state.slaTier = email.includes("bob") ? "free" : "premium";
      updateAuthUI();
    }
  }

  function applyUserAuthData(data) {
    state.userEmail = data.email;
    state.slaTier = data.subscription_tier || "premium";
    updateAuthUI();
  }

  function updateAuthUI() {
    // Header UI
    el.headerUserEmail.textContent = state.userEmail;
    if (state.slaTier === "premium") {
      el.headerUserTier.textContent = "PREMIUM SLA";
      el.headerUserTier.className = "user-tier-badge badge-premium";
    } else {
      el.headerUserTier.textContent = "FREE TIER";
      el.headerUserTier.className = "user-tier-badge badge-free";
    }

    // Modal UI
    el.dbVerifiedTierDisplay.textContent = state.slaTier.toUpperCase();
    el.customEmailInput.value = state.userEmail;

    if (state.userEmail === "alice@example.com") {
      el.quickUserAlice.classList.add("active");
      el.quickUserBob.classList.remove("active");
    } else if (state.userEmail === "bob@example.com") {
      el.quickUserBob.classList.add("active");
      el.quickUserAlice.classList.remove("active");
    } else {
      el.quickUserAlice.classList.remove("active");
      el.quickUserBob.classList.remove("active");
    }

    // Synchronize SLA selector pills on main card
    if (state.slaTier === "premium") {
      el.slaPremiumBtn.classList.add("active");
      el.slaFreeBtn.classList.remove("active");
    } else {
      el.slaFreeBtn.classList.add("active");
      el.slaPremiumBtn.classList.remove("active");
    }
  }

  function setupSlaListeners() {
    el.slaFreeBtn.addEventListener("click", () => {
      if (state.slaTier !== "free") {
        syncUserAuth("bob@example.com");
      }
    });

    el.slaPremiumBtn.addEventListener("click", () => {
      if (state.slaTier !== "premium") {
        syncUserAuth("alice@example.com");
      }
    });
  }

  // ---------------------------------------------------------------------------
  // 3. Media Probing, AI Strategy & Strict Upscaling Prevention
  // ---------------------------------------------------------------------------
  function setupProbeListeners() {
    if (el.btnApplyAiRecommendations) {
      el.btnApplyAiRecommendations.addEventListener("click", () => {
        if (state.lastProbe && state.lastProbe.recommendations) {
          applyAiRecommendations(state.lastProbe.recommendations);
          logMessage("PROBE", "Reverted customizations to AI-recommended profile.");
        }
      });
    }

    if (el.btnProbeS3Key) {
      el.btnProbeS3Key.addEventListener("click", () => {
        const key = el.s3KeyInput.value.trim();
        if (key) {
          probeMedia({ s3_key: key });
        } else {
          alert("Please specify an S3 object key to probe.");
        }
      });
    }
  }

  async function probeMedia(opts = {}) {
    try {
      logMessage("PROBE", "Probing media geometry, framerate, and BPPF density via ffprobe...");
      let data = null;

      if (opts.file) {
        // Upload File Probe
        el.probeSourceLabel.innerHTML = `Analyzing upload: <code>${escapeHtml(opts.file.name)}</code>`;
        const formData = new FormData();
        formData.append("file", opts.file);
        formData.append("user_email", state.userEmail);

        const resp = await fetch("/api/v1/media/probe-upload", {
          method: "POST",
          body: formData,
        });
        if (!resp.ok) throw new Error(await resp.text());
        data = await resp.json();
      } else {
        // S3 Key or Sample Probe
        const payload = {
          sample: !!opts.sample,
          s3_key: opts.s3_key || null,
          user_email: state.userEmail,
        };
        const label = opts.sample ? "storage/raw/input.mp4 (4K Benchmark)" : (opts.s3_key || "Media Asset");
        el.probeSourceLabel.innerHTML = `Active media: <code>${escapeHtml(label)}</code>`;

        const resp = await fetch("/api/v1/media/probe", {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify(payload),
        });
        if (!resp.ok) throw new Error(await resp.text());
        data = await resp.json();
      }

      state.lastProbe = data;
      renderProbeResult(data);
      logMessage(
        "PROBE",
        `[OK] Probed ${data.metadata.resolution} (${data.metadata.duration}s, ${data.metadata.fps} fps, BPPF: ${data.metadata.bits_per_pixel_frame}). AI Strategy: ${data.recommendations.processing_mode.toUpperCase()}`
      );
    } catch (err) {
      console.warn("Media probe error:", err);
      logMessage("WARN", `Media probe notice: ${err.message}`);
    }
  }

  function renderProbeResult(data) {
    const meta = data.metadata || {};
    const ladder = data.ladder_analysis || {};
    const rec = data.recommendations || {};

    // 1. Populate Metadata Badges
    el.probeValRes.textContent = meta.resolution || "—";
    el.probeValDuration.textContent = meta.duration ? `${meta.duration}s` : "—";
    el.probeValFps.textContent = meta.fps ? `${meta.fps} fps` : "—";
    el.probeValBitrate.textContent = meta.bitrate_kbps ? `${(meta.bitrate_kbps / 1000).toFixed(1)} Mbps` : "—";
    el.probeValCodec.textContent = meta.codec ? meta.codec.toUpperCase() : "H.264";
    el.probeValBppf.textContent = meta.bits_per_pixel_frame ? meta.bits_per_pixel_frame.toFixed(4) : "—";

    // 2. Populate AI Strategy Card
    el.badgeRecommendedMode.textContent = rec.processing_mode === "micro_chunk_scatter" ? "SCATTER (MAPREDUCE)" : "DIRECT MONOLITHIC";
    el.badgeComputeScore.textContent = `Workload Intensity: ${rec.compute_score} / 10`;
    el.badgeRecommendedGop.textContent = `Recommended: ${rec.recommended_chunk_sec}s GOP`;
    el.badgeRecommendedQuality.textContent = `${rec.quality_preset.toUpperCase()} Quality`;
    el.strategyRationaleText.textContent = rec.rationale || "";

    // 3. Strict Upscaling Prohibition on Resolution Checkboxes
    const ineligibles = (ladder.ineligible_resolutions || []).map(item => item.id);
    const pills = el.resolutionPillsGroup.querySelectorAll(".pill-check-label");

    let lockedCount = 0;
    pills.forEach(label => {
      const resVal = label.getAttribute("data-res") || label.querySelector("input").value;
      const cb = label.querySelector("input");
      const lockTag = label.querySelector(".pill-lock-tag");

      if (ineligibles.includes(resVal)) {
        // Ineligible (exceeds source geometry): lock and disable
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
        // Eligible: enable
        cb.disabled = false;
        label.classList.remove("disabled");
        if (lockTag) lockTag.classList.add("hidden");
      }
    });

    if (lockedCount > 0) {
      el.upscalingNotice.classList.remove("hidden");
      el.upscalingNoticeText.textContent = `Source resolution is ${ladder.source_resolution} (${ladder.source_height}px height). ${lockedCount} higher-resolution ladder tiers have been locked to prevent wasteful upscaling.`;
    } else {
      el.upscalingNotice.classList.add("hidden");
    }

    // 4. Pre-fill Customization Controls with AI Recommendations
    applyAiRecommendations(rec);
  }

  function applyAiRecommendations(rec) {
    if (!rec) return;

    // ABR Target Resolutions: check only eligible recommended renditions
    const targetList = rec.target_resolutions || ["1080p", "720p", "480p", "240p", "180p"];
    const pills = el.resolutionPillsGroup.querySelectorAll(".pill-check-label");
    pills.forEach(label => {
      const cb = label.querySelector("input");
      if (!cb.disabled) {
        const isMatch = targetList.includes(cb.value);
        cb.checked = isMatch;
        if (isMatch) {
          label.classList.add("active");
        } else {
          label.classList.remove("active");
        }
      }
    });

    // Quality Preset
    if (rec.quality_preset && el.qualityPresetSelect) {
      el.qualityPresetSelect.value = rec.quality_preset;
    }

    // GOP Chunk Duration
    if (el.chunkDurationSelect) {
      el.chunkDurationSelect.value = rec.recommended_chunk_sec ? String(rec.recommended_chunk_sec) : "";
    }
  }

  // ---------------------------------------------------------------------------
  // 4. Workload Customizations (Resolutions, CRF Presets, GOP Duration)
  // ---------------------------------------------------------------------------
  function setupCustomizationListeners() {
    // Checkbox pills
    const checkboxes = el.resolutionPillsGroup.querySelectorAll("input[type='checkbox']");
    checkboxes.forEach(cb => {
      cb.addEventListener("change", () => {
        const parent = cb.closest(".pill-check-label");
        if (cb.disabled) return;

        if (cb.checked) {
          parent.classList.add("active");
        } else {
          // Prevent unchecking all eligible resolutions
          const checkedCount = el.resolutionPillsGroup.querySelectorAll("input[type='checkbox']:checked").length;
          if (checkedCount === 0) {
            cb.checked = true;
            alert("At least one target output resolution must be selected.");
            return;
          }
          parent.classList.remove("active");
        }
      });
    });

    // Preset shortcuts: only affect eligible (enabled) resolutions
    el.btnPresetAllRes.addEventListener("click", () => {
      setResolutionPreset(["1080p", "720p", "480p", "240p", "180p"]);
    });

    el.btnPresetHdRes.addEventListener("click", () => {
      setResolutionPreset(["1080p", "720p"]);
    });

    el.btnPresetMobileRes.addEventListener("click", () => {
      setResolutionPreset(["480p", "240p", "180p"]);
    });
  }

  function setResolutionPreset(resList) {
    const checkboxes = el.resolutionPillsGroup.querySelectorAll("input[type='checkbox']");
    let anyChecked = false;

    checkboxes.forEach(cb => {
      const parent = cb.closest(".pill-check-label");
      if (cb.disabled) {
        cb.checked = false;
        parent.classList.remove("active");
        return;
      }
      const match = resList.includes(cb.value);
      cb.checked = match;
      if (match) {
        parent.classList.add("active");
        anyChecked = true;
      } else {
        parent.classList.remove("active");
      }
    });

    // Ensure at least one eligible remains checked
    if (!anyChecked) {
      const firstEligible = el.resolutionPillsGroup.querySelector("input[type='checkbox']:not(:disabled)");
      if (firstEligible) {
        firstEligible.checked = true;
        firstEligible.closest(".pill-check-label").classList.add("active");
      }
    }
  }

  function getSelectedResolutions() {
    const checked = el.resolutionPillsGroup.querySelectorAll("input[type='checkbox']:checked");
    const list = Array.from(checked).map(cb => cb.value);
    return list.length > 0 ? list : ["1080p", "720p", "480p", "240p", "180p"];
  }

  function getCustomizationPayload() {
    const targetResolutions = getSelectedResolutions();
    const qualityPreset = el.qualityPresetSelect.value || "balanced";
    const chunkVal = el.chunkDurationSelect.value;
    const customChunkSec = chunkVal ? parseInt(chunkVal, 10) : null;

    return {
      user_email: state.userEmail,
      target_resolutions: targetResolutions,
      quality_preset: qualityPreset,
      custom_chunk_sec: customChunkSec,
    };
  }

  // ---------------------------------------------------------------------------
  // 5. Tab Navigation & Dropzone
  // ---------------------------------------------------------------------------
  function setupTabListeners() {
    const tabs = [
      { btn: el.tabUploadBtn, pane: "uploadTab" },
      { btn: el.tabSampleBtn, pane: "sampleTab" },
      { btn: el.tabS3Btn, pane: "s3Tab" },
    ];

    tabs.forEach(({ btn, pane }) => {
      btn.addEventListener("click", () => {
        tabs.forEach(t => t.btn.classList.remove("active"));
        el.tabPanes.forEach(p => p.classList.remove("active"));
        btn.classList.add("active");
        document.getElementById(pane).classList.add("active");
        state.activeTab = pane;

        // Auto-probe when switching tabs
        if (pane === "sampleTab") {
          probeMedia({ sample: true });
        } else if (pane === "s3Tab") {
          const s3Key = el.s3KeyInput.value.trim();
          if (s3Key) probeMedia({ s3_key: s3Key });
        } else if (pane === "uploadTab" && state.selectedFile) {
          probeMedia({ file: state.selectedFile });
        }
      });
    });
  }

  function setupDropzoneListeners() {
    const dropzone = el.dropzone;
    const fileInput = el.videoFileInput;

    ["dragenter", "dragover"].forEach(eventName => {
      dropzone.addEventListener(eventName, e => {
        e.preventDefault();
        dropzone.classList.add("dragover");
      });
    });

    ["dragleave", "drop"].forEach(eventName => {
      dropzone.addEventListener(eventName, e => {
        e.preventDefault();
        dropzone.classList.remove("dragover");
      });
    });

    dropzone.addEventListener("drop", e => {
      if (e.dataTransfer.files.length) {
        handleFileSelection(e.dataTransfer.files[0]);
      }
    });

    fileInput.addEventListener("change", e => {
      if (e.target.files.length) {
        handleFileSelection(e.target.files[0]);
      }
    });
  }

  function handleFileSelection(file) {
    state.selectedFile = file;
    el.fileNameLabel.textContent = file.name;
    const mb = (file.size / (1024 * 1024)).toFixed(1);
    el.fileSizeLabel.textContent = `${mb} MB`;
    el.selectedFileInfo.classList.remove("hidden");

    // Automatically probe file to inspect geometry and compute recommendations
    probeMedia({ file: file });
  }

  function setupActionButtons() {
    el.startTranscodeBtn.addEventListener("click", handleStartPipeline);
    el.clearLogBtn.addEventListener("click", () => {
      el.eventStreamBox.innerHTML = "";
    });
  }


  // ---------------------------------------------------------------------------
  // 5. Ingestion & Pipeline Launchers (Strict PostgreSQL Auth & Customizations)
  // ---------------------------------------------------------------------------
  async function handleStartPipeline() {
    if (state.isProcessing) return;

    setButtonLoading(true);

    try {
      if (state.activeTab === "sampleTab") {
        await launchSampleBenchmark();
      } else if (state.activeTab === "s3Tab") {
        const s3Key = el.s3KeyInput.value.trim();
        if (!s3Key) {
          alert("Please enter a valid S3 object key.");
          setButtonLoading(false);
          return;
        }
        await launchS3KeyJob(s3Key);
      } else {
        if (!state.selectedFile) {
          alert("Please select or drop a video file first.");
          setButtonLoading(false);
          return;
        }
        await uploadAndLaunchFile(state.selectedFile);
      }
    } catch (err) {
      logMessage("ERROR", `Launch failed: ${err.message}`);
      alert(`Launch failed: ${err.message}`);
      setButtonLoading(false);
    }
  }

  async function launchSampleBenchmark() {
    const customizations = getCustomizationPayload();
    logMessage(
      "DISPATCH",
      `Submitting 4K Benchmark (${customizations.user_email}, Resolutions: [${customizations.target_resolutions.join(", ")}], Quality: ${customizations.quality_preset})...`
    );

    const resp = await fetch("/api/v1/jobs/sample", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(customizations),
    });

    if (!resp.ok) throw new Error(await resp.text());
    const data = await resp.json();
    bindActiveJob(data.job_id, data.sla_tier || state.slaTier);
  }

  async function launchS3KeyJob(s3Key) {
    const jobId = `job_${Math.floor(Date.now() / 1000)}_${Math.random().toString(16).slice(2, 10)}`;
    const customizations = getCustomizationPayload();
    logMessage("DISPATCH", `Triggering Scatter on S3 key '${s3Key}' for ${customizations.user_email}...`);

    const resp = await fetch("/api/v1/jobs/trigger-s3", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        job_id: jobId,
        s3_key: s3Key,
        ...customizations,
      }),
    });

    if (!resp.ok) throw new Error(await resp.text());
    const data = await resp.json();
    bindActiveJob(jobId, data.sla_tier || state.slaTier);
  }

  async function uploadAndLaunchFile(file) {
    const customizations = getCustomizationPayload();
    logMessage("UPLOAD", `Requesting pre-signed S3 upload link for '${file.name}' (${customizations.user_email})...`);

    const presignResp = await fetch("/api/v1/jobs/request-upload", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        filename: file.name,
        content_type: file.type || "video/mp4",
        ...customizations,
      }),
    });

    if (!presignResp.ok) throw new Error("Could not acquire pre-signed upload URL.");
    const presignData = await presignResp.json();
    const { job_id, s3_key, s3_upload_url } = presignData;

    // Direct PUT to SeaweedFS S3
    el.uploadProgressBarContainer.classList.remove("hidden");
    el.uploadProgressLabel.textContent = `Streaming ${file.name} to SeaweedFS S3...`;

    try {
      await uploadToS3Direct(s3_upload_url, file, progressPct => {
        el.uploadProgressBar.style.width = `${progressPct}%`;
        el.uploadProgressPercent.textContent = `${progressPct}%`;
      });
      logMessage("UPLOAD", `Direct S3 upload complete: s3://${presignData.bucket}/${s3_key}`);

      // Trigger Scatter Pipeline
      const triggerResp = await fetch("/api/v1/jobs/trigger-s3", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          job_id: job_id,
          s3_key: s3_key,
          ...customizations,
        }),
      });
      if (!triggerResp.ok) throw new Error("Trigger scatter failed.");
      const triggerData = await triggerResp.json();
      bindActiveJob(job_id, triggerData.sla_tier || state.slaTier);
    } catch (s3Err) {
      logMessage("WARN", `Direct S3 notice (${s3Err.message}). Falling back to gateway multipart upload...`);
      await uploadViaMultipartFallback(file, job_id, customizations);
    }
  }

  function uploadToS3Direct(url, file, onProgress) {
    return new Promise((resolve, reject) => {
      const xhr = new XMLHttpRequest();
      xhr.open("PUT", url, true);
      xhr.setRequestHeader("Content-Type", file.type || "video/mp4");

      xhr.upload.onprogress = e => {
        if (e.lengthComputable) {
          const pct = Math.round((e.loaded / e.total) * 100);
          onProgress(pct);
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

  function uploadViaMultipartFallback(file, jobId, customizations) {
    return new Promise((resolve, reject) => {
      el.uploadProgressBarContainer.classList.remove("hidden");
      el.uploadProgressLabel.textContent = `Streaming ${file.name} to SplitStream Gateway...`;
      el.uploadProgressBar.style.width = "0%";
      el.uploadProgressPercent.textContent = "0%";

      const formData = new FormData();
      formData.append("file", file);
      formData.append("user_email", customizations.user_email);
      formData.append("target_resolutions", customizations.target_resolutions.join(","));
      formData.append("quality_preset", customizations.quality_preset);
      if (customizations.custom_chunk_sec) {
        formData.append("custom_chunk_sec", customizations.custom_chunk_sec);
      }
      if (jobId) formData.append("job_id", jobId);

      const xhr = new XMLHttpRequest();
      xhr.open("POST", "/api/v1/jobs/upload", true);

      xhr.upload.onprogress = e => {
        if (e.lengthComputable) {
          const pct = Math.round((e.loaded / e.total) * 100);
          el.uploadProgressBar.style.width = `${pct}%`;
          el.uploadProgressPercent.textContent = `${pct}%`;
          if (pct >= 100) {
            el.uploadProgressLabel.textContent = "Media uploaded. Slicing video into micro-chunks...";
          }
        }
      };

      xhr.onload = () => {
        if (xhr.status >= 200 && xhr.status < 300) {
          try {
            const data = JSON.parse(xhr.responseText);
            logMessage("UPLOAD", `Multipart upload verified: ${file.name}`);
            bindActiveJob(data.job_id || jobId, data.sla_tier || state.slaTier);
            resolve(data);
          } catch (e) {
            reject(new Error("Invalid response format from gateway"));
          }
        } else {
          reject(new Error(`Gateway upload returned HTTP ${xhr.status}`));
        }
      };

      xhr.onerror = () => reject(new Error("Network error during gateway upload"));
      xhr.send(formData);
    });
  }

  // ---------------------------------------------------------------------------
  // 6. Active Job Binding & WebSocket Streaming
  // ---------------------------------------------------------------------------
  function bindActiveJob(jobId, slaTier) {
    state.jobId = jobId;
    state.slaTier = slaTier || state.slaTier;
    state.isProcessing = true;
    state.chunks = {};
    state.completedChunks = 0;
    state.totalChunks = 0;

    // Update UI Header & Meta
    el.activeJobIndicator.classList.remove("hidden");
    el.headerJobIdText.textContent = `Job: ${jobId.slice(0, 16)}...`;
    el.jobOverviewCard.classList.remove("hidden");
    el.dispJobId.textContent = jobId;
    el.dispSlaTier.innerHTML = state.slaTier === "premium"
      ? '<span class="badge-sla badge-premium">PREMIUM (Dedicated OD)</span>'
      : '<span class="badge-sla badge-free">FREE (Spot Pool)</span>';
    el.jobProgressBar.style.width = "0%";
    el.dispProgressPct.textContent = "0%";
    el.jobStatusText.style.color = "";
    el.jobStatusText.textContent = "Scatter service slicing video into micro-chunks...";
    el.jobChunksText.textContent = "Initializing...";

    // Reset Chunk Grid & Video Player
    el.chunkMatrixContainer.innerHTML = "";
    el.playerCard.classList.add("hidden");

    logMessage("GATEWAY", `Connecting WebSocket event bus for job '${jobId}' (${state.slaTier.toUpperCase()} SLA)...`);
    connectWebSocket(jobId);
    pollJobStatusFallback(jobId);
  }

  function connectWebSocket(jobId) {
    if (state.ws) {
      try { state.ws.close(); } catch (_) {}
    }

    const proto = window.location.protocol === "https:" ? "wss:" : "ws:";
    const wsUrl = `${proto}//${window.location.host}/ws/jobs/${jobId}`;
    const ws = new WebSocket(wsUrl);
    state.ws = ws;

    ws.onopen = () => {
      logMessage("WS", `Connected to event channel job_events:${jobId}`);
    };

    ws.onmessage = event => {
      try {
        const msg = JSON.parse(event.data);
        handleIncomingEvent(msg);
      } catch (err) {
        console.error("WS Parse error:", err);
      }
    };

    ws.onclose = () => {
      logMessage("WS", "WebSocket stream closed.");
    };

    ws.onerror = err => {
      console.warn("WS error:", err);
    };
  }

  // ---------------------------------------------------------------------------
  // 7. Real-time Event Handler & Grid Tile Renderer
  // ---------------------------------------------------------------------------
  function handleIncomingEvent(data) {
    const { event, chunk_index, total_chunks, worker_id, is_complete, progress_percent } = data;

    // Handle Total Chunks Initialization
    if (total_chunks && (!state.totalChunks || state.totalChunks !== total_chunks)) {
      state.totalChunks = total_chunks;
      el.jobChunksText.textContent = `${state.completedChunks} / ${total_chunks} chunks completed`;
      renderInitialGrid(total_chunks);
    }

    if (event === "initial_snapshot") {
      if (data.progress) {
        const p = data.progress;
        if (p.total_chunks) {
          state.totalChunks = parseInt(p.total_chunks, 10);
          renderInitialGrid(state.totalChunks);
        }
        if (p.completed_chunks) {
          state.completedChunks = parseInt(p.completed_chunks, 10);
        }
        updateOverallProgress(p.progress_percent || 0);
      }
      if (data.timings) {
        Object.entries(data.timings).forEach(([idx, t]) => {
          markChunkComplete(parseInt(idx, 10), t.worker || "worker", t.duration || 0);
        });
      }
    } else if (event === "chunk_started") {
      markChunkEncoding(chunk_index, worker_id);
    } else if (event === "chunk_completed" || (chunk_index !== undefined && data.completed_chunks !== undefined && event !== "job_completed")) {
      if (data.completed_chunks !== undefined) {
        state.completedChunks = parseInt(data.completed_chunks, 10);
      } else {
        state.completedChunks++;
      }
      const pct = progress_percent !== undefined
        ? progress_percent
        : (state.totalChunks > 0 ? Math.round((state.completedChunks / state.totalChunks) * 100) : 0);
      updateOverallProgress(pct);
      markChunkComplete(chunk_index, worker_id, data.duration || 0, data.is_redelivered);
      logMessage("CHUNK", `Chunk #${chunk_index} encoded by ${worker_id || "worker"} (Progress: ${pct}%)`);
    } else if (event === "chunk_preempted" || data.status === "preempted") {
      markChunkPreempted(chunk_index, worker_id);
      logMessage("CHAOS", `[!] SPOT PREEMPTION: Worker ${worker_id} evicted on Chunk #${chunk_index}! Task returned to pool.`);
    } else if (event === "job_failed") {
      state.isProcessing = false;
      setButtonLoading(false);
      el.jobStatusText.textContent = `Job Failed: ${data.error || "Execution terminated"}`;
      el.jobStatusText.style.color = "#ff334b";
      logMessage("ERROR", `[!] PIPELINE FAILURE: ${data.error || "Unknown error"}`);
    } else if (event === "job_completed" || is_complete) {
      updateOverallProgress(100);
      handleJobCompleted(data);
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

  function markChunkPreempted(idx, workerId) {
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

    if (num < 100) {
      el.jobStatusText.textContent = "Stateless workers transcoding requested ABR ladder...";
    }
  }

  // ---------------------------------------------------------------------------
  // 8. Job Completion, Continuous HLS & Video.js Player Setup
  // ---------------------------------------------------------------------------
  function handleJobCompleted(data) {
    state.isProcessing = false;
    setButtonLoading(false);
    el.jobStatusText.textContent = "Autonomous Gather Daemon completed stitching & HLS packaging!";
    logMessage("DONE", `Job ${state.jobId} 100% COMPLETE. Continuous HLS and MP4 renditions packaged.`);

    // Reveal Player Card
    el.playerCard.classList.remove("hidden");

    // Initialize or configure Video.js with robust VHS HLS options
    if (!state.player) {
      try {
        state.player = videojs("splitstreamPlayer", {
          controls: true,
          autoplay: false,
          preload: "auto",
          fluid: true,
          html5: {
            vhs: {
              overrideNative: true,
              handlePartialData: true,
            },
          },
        });

        state.player.on("error", () => {
          const err = state.player.error();
          console.warn("Video.js playback event:", err);
          logMessage("WARN", `Player notice: ${err ? err.message : "Playback alert"}. You can preview direct MP4 renditions via the toolbar.`);
        });
      } catch (vErr) {
        console.error("Video.js init error:", vErr);
      }
    }

    // Determine available renditions (from completion payload or fallback)
    const availableRenditions = (data.final_renditions && data.final_renditions.length > 0)
      ? data.final_renditions
      : ["1080p", "720p", "480p", "240p", "180p"];

    // Dynamically rebuild Stream Source Switcher toolbar
    el.streamSourceGroup.innerHTML = `
      <span class="source-group-label">PREVIEW STREAM:</span>
      <button type="button" class="stream-source-btn active" id="btnStreamHls" data-source="hls">
        <span class="source-indicator-dot"></span> ABR HLS (Auto Adaptive)
      </button>
    `;

    availableRenditions.forEach(res => {
      const btn = document.createElement("button");
      btn.type = "button";
      btn.className = "stream-source-btn";
      btn.setAttribute("data-source", "mp4");
      btn.setAttribute("data-res", res);
      btn.textContent = `${res} MP4`;
      el.streamSourceGroup.appendChild(btn);
    });

    // Wire up source switching listeners
    const streamButtons = el.streamSourceGroup.querySelectorAll(".stream-source-btn");
    streamButtons.forEach(btn => {
      btn.onclick = () => {
        streamButtons.forEach(b => b.classList.remove("active"));
        btn.classList.add("active");
        const srcType = btn.getAttribute("data-source");
        const res = btn.getAttribute("data-res");

        if (srcType === "hls") {
          logMessage("STREAM", "Loading ABR HLS Master Stream (RFC 8216)...");
          state.player.src({
            src: `/api/v1/jobs/${state.jobId}/hls/master.m3u8`,
            type: "application/x-mpegURL",
          });
          state.player.load();
        } else if (srcType === "mp4" && res) {
          logMessage("STREAM", `Loading ${res} Monolithic MP4 Preview...`);
          state.player.src({
            src: `/api/v1/jobs/${state.jobId}/final/final_output_${res}.mp4`,
            type: "video/mp4",
          });
          state.player.load();
          state.player.play().catch(() => {});
        }
      };
    });

    // Default load: Master HLS
    const hlsUrl = `/api/v1/jobs/${state.jobId}/hls/master.m3u8`;
    state.player.src({
      src: hlsUrl,
      type: "application/x-mpegURL",
    });
    state.player.load();

    // Populate Rendition Download Links
    el.downloadRenditionGroup.innerHTML = "";
    availableRenditions.forEach(res => {
      const a = document.createElement("a");
      a.className = "download-btn";
      a.href = `/api/v1/jobs/${state.jobId}/final/final_output_${res}.mp4`;
      a.download = `final_output_${res}.mp4`;
      a.innerHTML = `<span>⬇ Save</span> <span>${res} MP4</span>`;
      el.downloadRenditionGroup.appendChild(a);
    });

    // Scroll to player smoothly
    el.playerCard.scrollIntoView({ behavior: "smooth", block: "start" });
  }

  // ---------------------------------------------------------------------------
  // 9. Status Poller & Telemetry Poller
  // ---------------------------------------------------------------------------
  async function pollJobStatusFallback(jobId) {
    if (!state.isProcessing || state.jobId !== jobId) return;

    try {
      const resp = await fetch(`/api/v1/jobs/${jobId}/status`);
      if (resp.ok) {
        const data = await resp.json();
        if (data.status === "failed") {
          state.isProcessing = false;
          setButtonLoading(false);
          el.jobStatusText.textContent = `Job Failed: ${data.error || "Execution terminated"}`;
          el.jobStatusText.style.color = "#ff334b";
          logMessage("ERROR", `Status Poller: Job marked as failed.`);
          return;
        } else if (data.status === "completed") {
          handleJobCompleted(data);
          return;
        } else if (data.total_chunks && !state.totalChunks) {
          state.totalChunks = data.total_chunks;
          renderInitialGrid(data.total_chunks);
        }
      }
    } catch (_) {}

    if (state.isProcessing) {
      setTimeout(() => pollJobStatusFallback(jobId), 3000);
    }
  }

  async function fetchTelemetry() {
    try {
      const resp = await fetch("/api/v1/system/telemetry");
      if (!resp.ok) return;
      const data = await resp.json();

      // Cluster status pill
      if (data.status === "healthy") {
        el.clusterStatusPill.className = "status-pill pill-connected";
        el.clusterStatusText.textContent = "Gateway & Broker Connected";
      } else {
        el.clusterStatusPill.className = "status-pill pill-connecting";
        el.clusterStatusText.textContent = "Degraded Connection";
      }

      // Sidebar Metrics
      const prov = data.provisioning || {};
      const msg = data.messaging || {};

      const spotW = prov.active_spot_workers ?? 2;
      const odW = prov.active_ondemand_workers ?? 2;
      const drainSec = prov.expected_drain_spot_sec ?? 0;
      const slaSec = prov.free_sla_budget_sec ?? 180;
      const preemptRate = prov.empirical_preemption_rate ?? 0.0;
      const costSav = prov.estimated_cost_savings_percent ?? 50;

      el.metricWorkerRatio.textContent = `${spotW} Spot · ${odW} On-Demand`;
      el.metricDrainLatency.textContent = `${drainSec}s / ${slaSec}s SLA`;
      el.metricPreemptRate.textContent = `${(preemptRate * 100).toFixed(1)}% P(evict)`;
      el.metricCostSavings.textContent = `${costSav.toFixed(1)}% SAVINGS`;

      // Mini bars
      const drainPct = Math.min(100, Math.round((drainSec / Math.max(1, slaSec)) * 100));
      el.metricDrainBar.style.width = `${drainPct}%`;
      el.metricPreemptBar.style.width = `${Math.min(100, preemptRate * 100)}%`;

      // Queue Depths
      el.depthFreeQueue.textContent = msg.free_queue_depth ?? 0;
      el.depthPremQueue.textContent = msg.premium_queue_depth ?? 0;
      el.depthDlq.textContent = msg.dlq_depth ?? 0;
    } catch (_) {}
  }

  // ---------------------------------------------------------------------------
  // 10. Utilities & Logging
  // ---------------------------------------------------------------------------
  function logMessage(tag, message) {
    const timeStr = new Date().toTimeString().split(" ")[0];
    const row = document.createElement("div");
    row.className = "log-entry";

    let tagClass = "tag-sys";
    if (tag === "CHUNK") tagClass = "tag-chunk";
    else if (tag === "CHAOS" || tag === "ERROR") tagClass = "tag-chaos";
    else if (tag === "DONE") tagClass = "tag-done";
    else if (tag === "AUTH") tagClass = "tag-sys";

    row.innerHTML = `
      <span class="log-time">${timeStr}</span>
      <span class="log-tag ${tagClass}">[${tag}]</span>
      <span class="log-msg">${escapeHtml(message)}</span>
    `;
    el.eventStreamBox.appendChild(row);
    el.eventStreamBox.scrollTop = el.eventStreamBox.scrollHeight;
  }

  function escapeHtml(str) {
    return String(str)
      .replace(/&/g, "&amp;")
      .replace(/</g, "&lt;")
      .replace(/>/g, "&gt;");
  }

  function setButtonLoading(loading) {
    state.isProcessing = loading;
    el.startTranscodeBtn.disabled = loading;
    if (loading) {
      el.startTranscodeBtn.innerHTML = `<span>⏳</span> <span>Pipeline Processing...</span>`;
    } else {
      el.startTranscodeBtn.innerHTML = `<span>⚡</span> <span>Launch Intelligent Transcode Pipeline</span>`;
    }
  }

  // Run on DOM ready
  if (document.readyState === "loading") {
    document.addEventListener("DOMContentLoaded", init);
  } else {
    init();
  }
})();

