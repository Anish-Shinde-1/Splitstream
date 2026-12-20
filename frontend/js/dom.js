/**
 * Centralized DOM Element Lookup for SplitStream Dashboard.
 */

export function getElements() {
  return {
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
    s3KeyHint: document.getElementById("s3KeyHint"),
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
}
