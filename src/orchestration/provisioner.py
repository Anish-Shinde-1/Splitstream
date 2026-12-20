"""
SplitStream Predictive Remedial Provisioning Controller.

Monitors RabbitMQ queue depth, calculates expected queue drain latency,
and dynamically scales Spot and On-Demand worker instances BEFORE deadline
miss rates violate QoS thresholds:
- Auto-scales Spot worker pool under burst arrivals.
- Triggers remedial On-Demand failover if Spot preemption exceeds 40%.
- Scales down idle workers to baseline to minimize resource expenditure.
"""

import sys
import time
import subprocess

from src.core.config import (
    CHECK_INTERVAL_SEC,
    MIN_SPOT_WORKERS,
    MAX_SPOT_WORKERS,
    FREE_SLA_DEADLINE_SEC,
    PREMIUM_QUEUE,
    FREE_QUEUE,
)
from src.core.redis_state import get_redis_client
from src.messaging.topology import get_rabbitmq_connection, get_queue_depth
from src.gather.profiler import get_expected_chunk_duration

if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8")


def compute_spot_preemption_rate(r) -> float:
    """
    Calculates Spot preemption rate from Redis telemetry using Spot-only chunk completions
    (falling back to total_processed_chunks only when spot_processed_chunks is absent).
    Returns 0.0 until at least one chunk has been processed.
    """
    try:
        total_preempts = int(r.hget("system:chaos", "total_preemptions") or 0)
        raw_spot_chunks = r.hget("system:stats", "spot_processed_chunks")
        if raw_spot_chunks is not None:
            denominator = int(raw_spot_chunks)
        else:
            denominator = int(r.hget("system:stats", "total_processed_chunks") or 0)
        if denominator <= 0:
            return 0.0
        return round(min(0.9, total_preempts / denominator), 3)
    except Exception:
        return 0.15


def has_active_processing_jobs(r) -> bool:
    """Returns True if any top-level job hash in Redis is still in 'processing' status."""
    if not hasattr(r, "scan_iter"):
        return False
    try:
        for raw_key in r.scan_iter(match="job:*"):
            key = raw_key.decode("utf-8") if isinstance(raw_key, bytes) else str(raw_key)
            if key.count(":") != 1:
                continue
            raw_status = r.hget(key, "status")
            status = raw_status.decode("utf-8") if isinstance(raw_status, bytes) else raw_status
            if status == "processing":
                return True
    except Exception:
        return False
    return False


class RemedialProvisioner:
    """Predictive Queue-Depth and QoS Provisioning Engine."""

    def __init__(self):
        self.current_spot_workers = MIN_SPOT_WORKERS
        self.current_od_workers = 2
        self.current_overflow_workers = 0
        self.idle_cycles = 0

    def get_preemption_rate(self, r):
        """Calculates Spot preemption probability from Redis telemetry."""
        return compute_spot_preemption_rate(r)

    def reconcile_worker_counts(self):
        """Reconciles in-memory worker counts against live running Docker containers."""
        try:
            res = subprocess.run(
                ["docker", "ps", "--filter", "name=worker-", "--format", "{{.Names}}"],
                capture_output=True, text=True, timeout=2.0, check=False,
            )
            if res.returncode != 0:
                return
            names = [line.strip() for line in res.stdout.splitlines() if line.strip()]
            self.current_spot_workers = sum(1 for n in names if "worker-spot" in n)
            self.current_overflow_workers = sum(1 for n in names if "worker-ondemand-overflow" in n)
            self.current_od_workers = sum(
                1 for n in names if "worker-ondemand" in n and "overflow" not in n
            )
        except Exception:
            pass

    def scale_containers(self, service_name: str, count: int) -> bool:
        """Invokes Docker Compose to adjust container replicas. Returns True on success."""
        print(f" [PROVISIONER] [ACTION] Scaling '{service_name}' -> {count} replicas...", flush=True)
        try:
            cmd = ["docker", "compose", "up", "-d", "--no-recreate", "--scale", f"{service_name}={count}"]
            res = subprocess.run(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True, check=False)
            if res.returncode != 0:
                print(f" [PROVISIONER] [!] Scale command failed (rc={res.returncode}): {(res.stderr or '').strip()}", flush=True)
                return False
            return True
        except Exception as err:
            print(f" [PROVISIONER] [!] Scale command notice: {err}", flush=True)
            return False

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

        self.reconcile_worker_counts()
        r = get_redis_client()
        p_preempt = self.get_preemption_rate(r)
        avg_chunk_sec = get_expected_chunk_duration("3840x2160", "h264", 0.08)

        # 1. Evaluate Free/Batch Queue (Spot Pool + optional On-Demand overflow)
        effective_spot_throughput = max(1, self.current_spot_workers) * max(0.1, 1.0 - p_preempt)
        effective_throughput = effective_spot_throughput + self.current_overflow_workers
        expected_drain_spot = (q_free * avg_chunk_sec) / max(0.1, effective_throughput)

        print(f"\n--- [PROVISIONER TICK] ---", flush=True)
        print(f" Queues: free_queue={q_free} msgs | premium_queue={q_prem} msgs", flush=True)
        print(f" Spot Status: Active={self.current_spot_workers} | Overflow OD={self.current_overflow_workers} | P(preempt)={p_preempt*100:.1f}% | Est Drain={expected_drain_spot:.1f}s (SLA={FREE_SLA_DEADLINE_SEC}s)", flush=True)

        # Case A: Surging Free Queue approaching SLA threshold (70% budget)
        if q_free > 0 and expected_drain_spot > (FREE_SLA_DEADLINE_SEC * 0.70):
            target_spot = int(min(MAX_SPOT_WORKERS, max(MIN_SPOT_WORKERS, round((q_free * avg_chunk_sec) / (FREE_SLA_DEADLINE_SEC * max(0.1, 1.0 - p_preempt))))))
            if target_spot > self.current_spot_workers:
                print(f" [PROVISIONER] [ALERT] Expected latency ({expected_drain_spot:.1f}s) threatens SLA! Proactively scaling Spot workers: {self.current_spot_workers} -> {target_spot}", flush=True)
                if self.scale_containers("worker-spot", target_spot):
                    self.current_spot_workers = target_spot
                    self.idle_cycles = 0

            # Case B: High Preemption Rate Remedial Failover (drains free_queue via overflow pool)
            if p_preempt > 0.40 or expected_drain_spot > (FREE_SLA_DEADLINE_SEC * 0.90):
                emergency_overflow = min(4, self.current_overflow_workers + 2)
                if emergency_overflow > self.current_overflow_workers:
                    print(f" [PROVISIONER] [REMEDIAL FAILOVER] Preemption rate ({p_preempt*100:.1f}%) high! Scaling overflow On-Demand pool -> {emergency_overflow}...", flush=True)
                    if self.scale_containers("worker-ondemand-overflow", emergency_overflow):
                        self.current_overflow_workers = emergency_overflow

        elif q_free == 0 and q_prem == 0:
            if has_active_processing_jobs(r):
                self.idle_cycles = 0
                return
            self.idle_cycles += 1
            # Scale down after 6 consecutive idle cycles (30s)
            if self.idle_cycles >= 6:
                scaled_any = False
                if self.current_spot_workers > MIN_SPOT_WORKERS:
                    print(f" [PROVISIONER] [SCALE-DOWN] Queues empty for 30s. Consolidating Spot pool to baseline ({MIN_SPOT_WORKERS})...", flush=True)
                    if self.scale_containers("worker-spot", MIN_SPOT_WORKERS):
                        self.current_spot_workers = MIN_SPOT_WORKERS
                        scaled_any = True
                if self.current_overflow_workers > 0:
                    print(f" [PROVISIONER] [SCALE-DOWN] Queues empty for 30s. Scaling down overflow On-Demand pool to 0...", flush=True)
                    if self.scale_containers("worker-ondemand-overflow", 0):
                        self.current_overflow_workers = 0
                        scaled_any = True
                if scaled_any:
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
