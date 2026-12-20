/**
 * Live WebSocket Event Log & HTML Escaping Utilities.
 */

export function escapeHtml(str) {
  return String(str)
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;")
    .replace(/'/g, "&#39;");
}

function resolveTagClass(tag) {
  if (tag === "CHUNK") return "tag-chunk";
  if (tag === "CHAOS" || tag === "ERROR") return "tag-chaos";
  if (tag === "DONE") return "tag-done";
  return "tag-sys";
}

export function createLogger(el) {
  function logMessage(tag, message) {
    if (!el.eventStreamBox) return;
    const timeStr = new Date().toTimeString().split(" ")[0];
    const row = document.createElement("div");
    row.className = "log-entry";

    row.innerHTML = `
      <span class="log-time">${timeStr}</span>
      <span class="log-tag ${resolveTagClass(tag)}">[${escapeHtml(tag)}]</span>
      <span class="log-msg">${escapeHtml(message)}</span>
    `;
    el.eventStreamBox.appendChild(row);
    el.eventStreamBox.scrollTop = el.eventStreamBox.scrollHeight;
  }

  function clearLog() {
    if (el.eventStreamBox) {
      el.eventStreamBox.innerHTML = "";
    }
  }

  if (el.clearLogBtn) {
    el.clearLogBtn.addEventListener("click", clearLog);
  }

  return { logMessage, clearLog };
}
