/**
 * Video.js Adaptive Bitrate (ABR) HLS Player & Deliverables Controller.
 */

import { normalizeFinalRenditions, resolveHlsMasterUrl } from "./contracts.js";
import { escapeHtml } from "./logger.js";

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

    const availableRenditions = normalizeFinalRenditions(
      data?.final_renditions,
      state.jobId,
      state.activeJobResolutions || undefined
    );

    el.streamSourceGroup.innerHTML = `
      <span class="source-group-label">PREVIEW STREAM:</span>
      <button type="button" class="stream-source-btn active" id="btnStreamHls" data-source="hls">
        <span class="source-indicator-dot"></span> ABR HLS (Auto Adaptive)
      </button>
    `;

    availableRenditions.forEach((rendition) => {
      const btn = document.createElement("button");
      btn.type = "button";
      btn.className = "stream-source-btn";
      btn.setAttribute("data-source", "mp4");
      btn.setAttribute("data-res", rendition.resolution);
      btn.setAttribute("data-url", rendition.url);
      btn.textContent = `${rendition.resolution} MP4`;
      el.streamSourceGroup.appendChild(btn);
    });

    const hlsUrl = resolveHlsMasterUrl(data, state.jobId);
    const streamButtons = el.streamSourceGroup.querySelectorAll(".stream-source-btn");
    streamButtons.forEach((btn) => {
      btn.onclick = () => {
        streamButtons.forEach((b) => b.classList.remove("active"));
        btn.classList.add("active");
        const srcType = btn.getAttribute("data-source");
        const res = btn.getAttribute("data-res");
        const mp4Url = btn.getAttribute("data-url");

        if (!player) return;

        if (srcType === "hls") {
          logger.logMessage("STREAM", "Loading ABR HLS Master Stream (RFC 8216)...");
          player.src({
            src: hlsUrl,
            type: "application/x-mpegURL",
          });
          player.load();
        } else if (srcType === "mp4" && res && mp4Url) {
          logger.logMessage("STREAM", `Loading ${res} Monolithic MP4 Preview...`);
          player.src({
            src: mp4Url,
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
    availableRenditions.forEach((rendition) => {
      const a = document.createElement("a");
      a.className = "download-btn";
      a.href = rendition.url;
      a.download = rendition.filename;
      a.innerHTML = `<span>⬇ Save</span> <span>${escapeHtml(rendition.resolution)} MP4</span>`;
      el.downloadRenditionGroup.appendChild(a);
    });

    el.playerCard.scrollIntoView({ behavior: "smooth", block: "start" });
  }

  return { showCompletedDeliverables };
}
