/**
 * Cluster Telemetry Sidebar Polling Controller.
 */

import { TELEMETRY_POLL_MS } from "./config.js";
import { fetchSystemTelemetry } from "./api.js";

export function startTelemetryPolling({ el }) {
  async function refreshTelemetry() {
    try {
      const data = await fetchSystemTelemetry();

      if (data.status === "healthy") {
        el.clusterStatusPill.className = "status-pill pill-connected";
        el.clusterStatusText.textContent = "Gateway & Broker Connected";
      } else {
        el.clusterStatusPill.className = "status-pill pill-connecting";
        el.clusterStatusText.textContent = "Degraded Connection";
      }

      const prov = data.provisioning || {};
      const msg = data.messaging || {};

      const spotW = prov.active_spot_workers ?? 0;
      const odW = prov.active_ondemand_workers ?? 0;
      const totalW = spotW + odW;
      const drainSec = prov.expected_drain_spot_sec ?? 0;
      const slaSec = prov.free_sla_budget_sec ?? 180;
      const preemptRate = prov.empirical_preemption_rate ?? 0.0;
      const costSav = prov.estimated_cost_savings_percent ?? 0.0;

      el.metricWorkerRatio.textContent = `${spotW} Spot · ${odW} On-Demand`;
      el.metricDrainLatency.textContent = `${drainSec}s / ${slaSec}s SLA`;
      el.metricPreemptRate.textContent = `${(preemptRate * 100).toFixed(1)}% P(evict)`;
      el.metricCostSavings.textContent = `${costSav.toFixed(1)}% SAVINGS`;

      const spotPct = totalW > 0 ? Math.round((spotW / totalW) * 100) : 0;
      const drainPct = Math.min(100, Math.round((drainSec / Math.max(1, slaSec)) * 100));
      el.metricSpotBar.style.width = `${spotPct}%`;
      el.metricDrainBar.style.width = `${drainPct}%`;
      el.metricPreemptBar.style.width = `${Math.min(100, preemptRate * 100)}%`;

      el.depthFreeQueue.textContent = msg.free_queue_depth ?? 0;
      el.depthPremQueue.textContent = msg.premium_queue_depth ?? 0;
      el.depthDlq.textContent = msg.dlq_depth ?? 0;
    } catch (_) {
      // Keep last known telemetry state on transient network failure
    }
  }

  refreshTelemetry();
  return setInterval(refreshTelemetry, TELEMETRY_POLL_MS);
}
