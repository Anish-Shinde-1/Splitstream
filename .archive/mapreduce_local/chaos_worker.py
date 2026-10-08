#!/usr/bin/env python3
"""
chaos_worker.py
Simulated Spot Instance Preemption & Fault-Tolerance Engine for SplitStream.

Simulates two core cloud Spot failure modes:
1. Hard Node Evaporation: Sudden process crash (os._exit(137) / SIGKILL).
   RabbitMQ detects TCP socket closure and redelivers the unacknowledged chunk.
2. Graceful Preemption Notice: Worker receives eviction signal, logs warning,
   and issues basic_nack(requeue=True) before shutting down cleanly.

Configured via environment variables:
- CHAOS_MODE: "true" | "false"
- PREEMPTION_RATE: float (e.g., 0.20 for 20% eviction probability per chunk)
- PREEMPTION_TYPE: "kill" | "nack" | "mixed"
"""

import os
import sys
import random
import time

CHAOS_MODE = os.getenv("CHAOS_MODE", "false").lower() in ("true", "1", "yes")
PREEMPTION_RATE = float(os.getenv("PREEMPTION_RATE", "0.20"))
PREEMPTION_TYPE = os.getenv("PREEMPTION_TYPE", "mixed").lower()


def should_trigger_preemption():
    """Evaluates whether to trigger a simulated Spot preemption on this task."""
    if not CHAOS_MODE:
        return False
    return random.random() < PREEMPTION_RATE


def inject_preemption(ch, delivery_tag, job_id, chunk_index, worker_id, redis_client=None):
    """
    Executes simulated preemption according to configured failure mode.
    """
    if redis_client:
        try:
            redis_client.hincrby(f"job:{job_id}", "simulated_preemptions", 1)
            redis_client.hincrby("system:chaos", "total_preemptions", 1)
        except Exception:
            pass

    # Determine failure mode
    mode = PREEMPTION_TYPE
    if mode == "mixed":
        mode = "nack" if random.random() < 0.5 else "kill"

    if mode == "nack":
        print(f"\n [CHAOS] [!] SPOT PREEMPTION NOTICE received on {worker_id} for Chunk #{chunk_index}!", flush=True)
        print(f" [CHAOS] -> Issuing basic_nack(requeue=True) to immediately return task to pool...", flush=True)
        ch.basic_nack(delivery_tag=delivery_tag, requeue=True)
        print(f" [CHAOS] -> Evicting worker container {worker_id} (simulated 2-minute deadline)...", flush=True)
        time.sleep(0.5)
        sys.exit(143)
    else:
        print(f"\n [CHAOS] [CRASH] SUDDEN HARD SPOT TERMINATION (SIGKILL) on {worker_id} for Chunk #{chunk_index}!", flush=True)
        print(f" [CHAOS] -> Abruptly terminating process without ACK. RabbitMQ channel closure will trigger instant redelivery...", flush=True)
        # Flush buffers before abrupt kill
        sys.stdout.flush()
        sys.stderr.flush()
        os._exit(137)
