#!/usr/bin/env python3
"""
provisioner.py
Predictive Remedial Provisioning Controller for SplitStream.

Monitors RabbitMQ queue depth, calculates expected queue drain latency,
and dynamically scales Spot and On-Demand worker instances BEFORE deadline
miss rates violate QoS thresholds:
- Auto-scales Spot worker pool under burst arrivals.
- Triggers remedial On-Demand failover if Spot preemption exceeds 40%.
- Scales down idle workers to baseline to minimize resource expenditure.
"""

import os
import sys
import time
import subprocess
import pika

from queue_topology import get_rabbitmq_connection, get_queue_depth, PREMIUM_QUEUE, FREE_QUEUE
import resource_profiler
import redis_state

if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8")

CHECK_INTERVAL_SEC = int(os.getenv("CHECK_INTERVAL_SEC", 5))
MIN_SPOT_WORKERS = int(os.getenv("MIN_SPOT_WORKERS", 2))
MAX_SPOT_WORKERS = int(os.getenv("MAX_SPOT_WORKERS", 8))
FREE_SLA_DEADLINE_SEC = float(os.getenv("FREE_SLA_DEADLINE_SEC", 180.0))
PREMIUM_SLA_DEADLINE_SEC = float(os.getenv("PREMIUM_SLA_DEADLINE_SEC", 60.0))


class RemedialProvisioner:
    """Predictive Queue-Depth and QoS Provisioning Engine."""

    def __init__(self):
        self.current_spot_workers = MIN_SPOT_WORKERS
        self.current_od_workers = 2
        self.idle_cycles = 0

    def get_preemption_rate(self, r):
        """Calculates rolling preemption probability from Redis telemetry."""
        try:
            total_preempts = int(r.hget("system:chaos", "total_preemptions") or 0)
            total_chunks = int(r.hget("system:stats", "total_processed_chunks") or 1)
            return min(0.9, total_preempts / max(1, total_chunks))
        except Exception:
            return 0.15

    def scale_containers(self, service_name: str, count: int):
        """
        Invokes Docker Compose to adjust container replicas dynamically.
        """
        print(f" [PROVISIONER] [ACTION] Scaling '{service_name}' -> {count} replicas...", flush=True)
        try:
            cmd = ["docker", "compose", "up", "-d", "--no-recreate", f"--scale", f"{service_name}={count}"]
            subprocess.run(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, check=False)
        except Exception as err:
            print(f" [PROVISIONER] [!] Scale command notice: {err}", flush=True)

    def evaluate_and_scale(self):
        """
        Evaluates queue depths, computes expected latency, and applies provisioning policy.
        """
        conn = None
        try:
            conn = get_rabbitmq_connection()
            ch = conn.channel()
            q_free = get_queue_depth(ch, FREE_QUEUE)
            q_prem = get_queue_depth(ch, PREMIUM_QUEUE)
        except Exception as rmq_err:
            print(f" [PROVISIONER] [!] RabbitMQ connection error: {rmq_err}", flush=True)
            return
        finally:
            if conn:
                try:
                    conn.close()
                except Exception:
                    pass

        r = redis_state.get_redis_client()
        p_preempt = self.get_preemption_rate(r)
        avg_chunk_sec = resource_profiler.get_expected_chunk_duration("3840x2160", "h264", 0.08)

        # 1. Evaluate Free/Batch Queue (Spot Pool)
        effective_spot_throughput = max(1, self.current_spot_workers) * (1.0 - p_preempt)
        expected_drain_spot = (q_free * avg_chunk_sec) / max(0.1, effective_spot_throughput)

        print(f"\n--- [PROVISIONER TICK] ---", flush=True)
        print(f" Queues: free_queue={q_free} msgs | premium_queue={q_prem} msgs", flush=True)
        print(f" Spot Status: Active={self.current_spot_workers} | P(preempt)={p_preempt*100:.1f}% | Est Drain={expected_drain_spot:.1f}s (SLA={FREE_SLA_DEADLINE_SEC}s)", flush=True)

        # Case A: Surging Free Queue approaching SLA threshold (70% budget)
        if q_free > 0 and expected_drain_spot > (FREE_SLA_DEADLINE_SEC * 0.70):
            target_spot = int(min(MAX_SPOT_WORKERS, max(MIN_SPOT_WORKERS, round((q_free * avg_chunk_sec) / (FREE_SLA_DEADLINE_SEC * (1.0 - p_preempt))))))
            if target_spot > self.current_spot_workers:
                print(f" [PROVISIONER] [ALERT] Expected latency ({expected_drain_spot:.1f}s) threatens SLA! Proactively scaling Spot workers: {self.current_spot_workers} -> {target_spot}", flush=True)
                self.scale_containers("worker-spot", target_spot)
                self.current_spot_workers = target_spot
                self.idle_cycles = 0

            # Case B: High Preemption Rate Remedial Failover
            if p_preempt > 0.40 or expected_drain_spot > (FREE_SLA_DEADLINE_SEC * 0.90):
                print(f" [PROVISIONER] [REMEDIAL FAILOVER] Preemption rate ({p_preempt*100:.1f}%) high! Provisioning emergency On-Demand workers...", flush=True)
                emergency_od = min(6, self.current_od_workers + 2)
                self.scale_containers("worker-ondemand", emergency_od)
                self.current_od_workers = emergency_od

        elif q_free == 0 and q_prem == 0:
            self.idle_cycles += 1
            # Scale down after 6 consecutive idle cycles (30s)
            if self.idle_cycles >= 6 and self.current_spot_workers > MIN_SPOT_WORKERS:
                print(f" [PROVISIONER] [SCALE-DOWN] Queues empty for 30s. Consolidating Spot pool to baseline ({MIN_SPOT_WORKERS})...", flush=True)
                self.scale_containers("worker-spot", MIN_SPOT_WORKERS)
                self.current_spot_workers = MIN_SPOT_WORKERS
                self.idle_cycles = 0
        else:
            self.idle_cycles = 0

    def start_loop(self):
        print(f"==================================================", flush=True)
        print(f"   SPLITSTREAM REMEDIAL PROVISIONING CONTROLLER   ", flush=True)
        print(f"   Check Interval: {CHECK_INTERVAL_SEC}s | Baseline Spot: {MIN_SPOT_WORKERS} | Max: {MAX_SPOT_WORKERS}", flush=True)
        print(f"==================================================", flush=True)
        while True:
            try:
                self.evaluate_and_scale()
            except Exception as e:
                print(f" [PROVISIONER] [!] Tick error: {e}", flush=True)
            time.sleep(CHECK_INTERVAL_SEC)


if __name__ == "__main__":
    provisioner = RemedialProvisioner()
    if len(sys.argv) > 1 and sys.argv[1] == "--once":
        provisioner.evaluate_and_scale()
    else:
        provisioner.start_loop()
