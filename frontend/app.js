/**
 * SplitStream Frontend Client Entrypoint (Native ES Modules).
 * Wires modular controllers for Auth, Probing/Customization, Ingestion,
 * Live WebSocket Job Tracking, Video.js ABR Player, and Cluster Telemetry.
 */

import { DEFAULT_USER_EMAIL } from "./js/config.js";
import { createInitialState } from "./js/state.js";
import { getElements } from "./js/dom.js";
import { createLogger } from "./js/logger.js";
import { createAuthController } from "./js/auth.js";
import { createProbeController } from "./js/probe.js";
import { createPlayerController } from "./js/player.js";
import { createJobTracker } from "./js/jobTracker.js";
import { createIngestionController } from "./js/ingestion.js";
import { startTelemetryPolling } from "./js/telemetry.js";

function init() {
  const state = createInitialState();
  const el = getElements();
  const logger = createLogger(el);

  const authController = createAuthController({ el, state, logger });
  const probeController = createProbeController({ el, state, logger });
  const playerController = createPlayerController({ el, state, logger });

  let setButtonLoading = () => {};
  const jobTracker = createJobTracker({
    el,
    state,
    logger,
    playerController,
    onLoadingChange: (loading) => setButtonLoading(loading),
  });

  const ingestionController = createIngestionController({
    el,
    state,
    logger,
    probeController,
    jobTracker,
  });
  setButtonLoading = ingestionController.setButtonLoading;

  authController.syncUserAuth(DEFAULT_USER_EMAIL);
  probeController.probeMedia({ sample: true });
  startTelemetryPolling({ el });

  logger.logMessage("SYSTEM", "Client interface initialized. Ready for media workloads.");
}

if (document.readyState === "loading") {
  document.addEventListener("DOMContentLoaded", init);
} else {
  init();
}
