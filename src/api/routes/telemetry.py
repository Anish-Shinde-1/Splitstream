"""
SplitStream Cluster Telemetry & Monitoring Routes.
Exposes real-time queue depths, worker pool metrics, preemption telemetry,
and system health for the dashboard sidebar and monitoring hooks.
"""

import threading
import time
from fastapi import APIRouter
from src.core.config import (
    FREE_QUEUE,
    PREMIUM_QUEUE,
    DLQ_QUEUE,
    FREE_SLA_DEADLINE_SEC,
    PREMIUM_SLA_DEADLINE_SEC,
)
from src.core.redis_state import get_redis_client
from src.messaging.topology import get_rabbitmq_connection, get_queue_depth
from src.gather.profiler import get_expected_chunk_duration
from src.orchestration.provisioner import compute_spot_preemption_rate
from src.orchestration.supervisor import get_supervisor

router = APIRouter(prefix="/api/v1/system", tags=["Telemetry"])

SPOT_HOURLY_RATE_USD = 0.051
ONDEMAND_HOURLY_RATE_USD = 0.170
TELEMETRY_CACHE_TTL_SEC = 3.0

_TELEMETRY_CACHE_LOCK = threading.Lock()
_TELEMETRY_CACHE = {"ts": 0.0, "data": None}


def invalidate_telemetry_cache():
    """Clears the cached telemetry snapshot (useful in tests or forced refreshes)."""
    with _TELEMETRY_CACHE_LOCK:
        _TELEMETRY_CACHE["ts"] = 0.0
        _TELEMETRY_CACHE["data"] = None


def compute_cost_savings_percent(
    spot_seconds: float,
    ondemand_seconds: float,
    spot_rate: float = SPOT_HOURLY_RATE_USD,
    ondemand_rate: float = ONDEMAND_HOURLY_RATE_USD,
) -> float:
    """Computes Spot vs. all-On-Demand cost savings % from recorded compute-seconds."""
    total_seconds = max(0.0, spot_seconds) + max(0.0, ondemand_seconds)
    if total_seconds <= 0.0 or ondemand_rate <= 0.0:
        return 0.0
    actual_cost = (max(0.0, spot_seconds) * spot_rate) + (max(0.0, ondemand_seconds) * ondemand_rate)
    counterfactual_cost = total_seconds * ondemand_rate
    return round(max(0.0, ((counterfactual_cost - actual_cost) / counterfactual_cost) * 100.0), 1)


def _collect_system_telemetry() -> dict:
    """Collects live cluster telemetry across RabbitMQ, Redis, Docker, and the profiler."""
    # 1. RabbitMQ Queue Depths
    q_free = 0
    q_prem = 0
    q_dlq = 0
    rmq_ok = False
    conn = None
    try:
        conn = get_rabbitmq_connection()
        ch = conn.channel()
        q_free = get_queue_depth(ch, FREE_QUEUE)
        q_prem = get_queue_depth(ch, PREMIUM_QUEUE)
        q_dlq = get_queue_depth(ch, DLQ_QUEUE)
        rmq_ok = True
    except Exception:
        pass
    finally:
        if conn:
            try:
                conn.close()
            except Exception:
                pass

    # 2. Redis Telemetry & Preemption Rate
    redis_ok = False
    p_preempt = 0.0
    total_preemptions = 0
    spot_compute_sec = 0.0
    ondemand_compute_sec = 0.0
    redis_info = {}
    try:
        r = get_redis_client(retries=1, delay=0.1)
        if r.ping():
            redis_ok = True
            total_preemptions = int(r.hget("system:chaos", "total_preemptions") or 0)
            spot_compute_sec = float(r.hget("system:stats", "spot_compute_sec") or 0.0)
            ondemand_compute_sec = float(r.hget("system:stats", "ondemand_compute_sec") or 0.0)
            p_preempt = compute_spot_preemption_rate(r)
            info = r.info("memory")
            redis_info = {
                "used_memory_human": info.get("used_memory_human", "N/A"),
                "connected_clients": r.info("clients").get("connected_clients", 1),
            }
    except Exception:
        pass

    # 3. Provisioner Instance Metrics & Live Container Detection
    active_spot_workers = 0
    active_od_workers = 0
    try:
        import subprocess
        res = subprocess.run(
            ["docker", "ps", "--filter", "name=worker-", "--format", "{{.Names}}"],
            capture_output=True,
            text=True,
            timeout=1.5,
        )
        if res.returncode == 0:
            lines = [l.strip() for l in res.stdout.strip().split("\n") if l.strip()]
            active_spot_workers = sum(1 for l in lines if "worker-spot" in l)
            active_od_workers = sum(1 for l in lines if "worker-ondemand" in l)
        else:
            supervisor = get_supervisor()
            prov = supervisor._provisioner_instance
            if prov:
                active_spot_workers = prov.current_spot_workers
                active_od_workers = prov.current_od_workers + prov.current_overflow_workers
    except Exception:
        try:
            supervisor = get_supervisor()
            prov = supervisor._provisioner_instance
            if prov:
                active_spot_workers = prov.current_spot_workers
                active_od_workers = prov.current_od_workers + prov.current_overflow_workers
        except Exception:
            pass

    try:
        avg_chunk_sec = get_expected_chunk_duration("3840x2160", "h264", 0.08)
    except Exception:
        avg_chunk_sec = 22.0

    effective_spot_throughput = max(1, active_spot_workers) * max(0.1, 1.0 - p_preempt)
    est_drain_spot = round((q_free * avg_chunk_sec) / max(0.1, effective_spot_throughput), 2)
    est_drain_prem = round((q_prem * avg_chunk_sec) / max(1, active_od_workers), 2)

    # 4. Realized Cost Savings vs 100% On-Demand Counterfactual
    # Derived strictly from recorded Spot vs On-Demand compute-seconds (0.0 when no chunks have run).
    total_workers = active_spot_workers + active_od_workers
    cost_savings_pct = compute_cost_savings_percent(spot_compute_sec, ondemand_compute_sec)

    return {
        "status": "healthy" if (rmq_ok and redis_ok) else "degraded",
        "messaging": {
            "rabbitmq_connected": rmq_ok,
            "free_queue_depth": q_free,
            "premium_queue_depth": q_prem,
            "dlq_depth": q_dlq,
        },
        "provisioning": {
            "active_spot_workers": active_spot_workers,
            "active_ondemand_workers": active_od_workers,
            "total_workers": total_workers,
            "empirical_preemption_rate": p_preempt,
            "total_preemptions_logged": total_preemptions,
            "expected_drain_spot_sec": est_drain_spot,
            "expected_drain_premium_sec": est_drain_prem,
            "free_sla_budget_sec": FREE_SLA_DEADLINE_SEC,
            "premium_sla_budget_sec": PREMIUM_SLA_DEADLINE_SEC,
            "estimated_cost_savings_percent": cost_savings_pct,
        },
        "redis": {
            "connected": redis_ok,
            "metrics": redis_info,
        },
    }


@router.get("/telemetry")
def get_system_telemetry():
    """
    Returns cached real-time cluster metrics (refreshed at most every TELEMETRY_CACHE_TTL_SEC)
    including AMQP backlog depths, predictive drain latencies, and empirical Spot preemption rates.
    """
    now = time.monotonic()
    with _TELEMETRY_CACHE_LOCK:
        cached = _TELEMETRY_CACHE["data"]
        if cached is not None and (now - _TELEMETRY_CACHE["ts"]) < TELEMETRY_CACHE_TTL_SEC:
            return cached
        fresh = _collect_system_telemetry()
        _TELEMETRY_CACHE["ts"] = time.monotonic()
        _TELEMETRY_CACHE["data"] = fresh
        return fresh
