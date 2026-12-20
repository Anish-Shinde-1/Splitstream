/**
 * Video.js Adaptive Bitrate (ABR) HLS Player & Deliverables Controller.
 */

import { API_PATHS, DEFAULT_RESOLUTIONS } from "./config.js";

export function createPlayerController({ el, state, logger }) {
  function ensurePlayerInitialized() {
    if (state.player || typeof window.videojs !== "function") {
      return state.player;
    }

    try {
      state.player = window.videojs("splitstreamPlayer", {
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
        logger.logMessage(
          "WARN",
          `Player notice: ${err ? err.message : "Playback alert"}. You can preview direct MP4 renditions via the toolbar.`
        );
      });
    } catch (vErr) {
      console.error("Video.js init error:", vErr);
    }

    return state.player;
  }

  function showCompletedDeliverables(data) {
    el.playerCard.classList.remove("hidden");
    const player = ensurePlayerInitialized();

    const availableRenditions =
      data.final_renditions && data.final_renditions.length > 0
        ? data.final_renditions
        : DEFAULT_RESOLUTIONS;

    el.streamSourceGroup.innerHTML = `
      <span class="source-group-label">PREVIEW STREAM:</span>
      <button type="button" class="stream-source-btn active" id="btnStreamHls" data-source="hls">
        <span class="source-indicator-dot"></span> ABR HLS (Auto Adaptive)
      </button>
    `;

    availableRenditions.forEach((res) => {
      const btn = document.createElement("button");
      btn.type = "button";
      btn.className = "stream-source-btn";
      btn.setAttribute("data-source", "mp4");
      btn.setAttribute("data-res", res);
      btn.textContent = `${res} MP4`;
      el.streamSourceGroup.appendChild(btn);
    });

    const hlsUrl = API_PATHS.jobHlsMaster(state.jobId);
    const streamButtons = el.streamSourceGroup.querySelectorAll(".stream-source-btn");
    streamButtons.forEach((btn) => {
      btn.onclick = () => {
        streamButtons.forEach((b) => b.classList.remove("active"));
        btn.classList.add("active");
        const srcType = btn.getAttribute("data-source");
        const res = btn.getAttribute("data-res");

        if (!player) return;

        if (srcType === "hls") {
          logger.logMessage("STREAM", "Loading ABR HLS Master Stream (RFC 8216)...");
          player.src({
            src: hlsUrl,
            type: "application/x-mpegURL",
          });
          player.load();
        } else if (srcType === "mp4" && res) {
          logger.logMessage("STREAM", `Loading ${res} Monolithic MP4 Preview...`);
          player.src({
            src: API_PATHS.jobFinalMp4(state.jobId, res),
            type: "video/mp4",
          });
          player.load();
          player.play().catch(() => {});
        }
      };
    });

    if (player) {
      player.src({
        src: hlsUrl,
        type: "application/x-mpegURL",
      });
      player.load();
    }

    el.downloadRenditionGroup.innerHTML = "";
    availableRenditions.forEach((res) => {
      const a = document.createElement("a");
      a.className = "download-btn";
      a.href = API_PATHS.jobFinalMp4(state.jobId, res);
      a.download = `final_output_${res}.mp4`;
      a.innerHTML = `<span>⬇ Save</span> <span>${res} MP4</span>`;
      el.downloadRenditionGroup.appendChild(a);
    });

    el.playerCard.scrollIntoView({ behavior: "smooth", block: "start" });
  }

  return { showCompletedDeliverables };
}
