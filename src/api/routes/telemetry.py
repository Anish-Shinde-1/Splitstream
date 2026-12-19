"""
SplitStream Cluster Telemetry & Monitoring Routes.
Exposes real-time queue depths, worker pool metrics, preemption telemetry,
and system health for the dashboard sidebar and monitoring hooks.
"""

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
from src.orchestration.supervisor import get_supervisor

router = APIRouter(prefix="/api/v1/system", tags=["Telemetry"])

SPOT_HOURLY_RATE_USD = 0.051
ONDEMAND_HOURLY_RATE_USD = 0.170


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


@router.get("/telemetry")
async def get_system_telemetry():
    """
    Returns real-time cluster metrics including AMQP backlog depths,
    predictive drain latencies, and empirical Spot preemption rates.
    """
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
    p_preempt = 0.15
    total_preemptions = 0
    spot_compute_sec = 0.0
    ondemand_compute_sec = 0.0
    redis_info = {}
    try:
        r = get_redis_client(retries=1, delay=0.1)
        if r.ping():
            redis_ok = True
            total_preemptions = int(r.hget("system:chaos", "total_preemptions") or 0)
            total_chunks = int(r.hget("system:stats", "total_processed_chunks") or 1)
            spot_compute_sec = float(r.hget("system:stats", "spot_compute_sec") or 0.0)
            ondemand_compute_sec = float(r.hget("system:stats", "ondemand_compute_sec") or 0.0)
            p_preempt = round(min(0.9, total_preemptions / max(1, total_chunks)), 3)
            info = r.info("memory")
            redis_info = {
                "used_memory_human": info.get("used_memory_human", "N/A"),
                "connected_clients": r.info("clients").get("connected_clients", 1),
            }
    except Exception:
        pass

    # 3. Provisioner Instance Metrics & Live Container Detection
    active_spot_workers = 2
    active_od_workers = 2
    try:
        import subprocess
        res = subprocess.run(
            ["docker", "ps", "--filter", "name=splitstream-worker", "--format", "{{.Names}}"],
            capture_output=True,
            text=True,
            timeout=1.5,
        )
        if res.returncode == 0 and res.stdout.strip():
            lines = [l.strip() for l in res.stdout.strip().split("\n") if l.strip()]
            spot_count = sum(1 for l in lines if "spot" in l)
            od_count = sum(1 for l in lines if "ondemand" in l)
            if spot_count > 0 or od_count > 0:
                active_spot_workers = max(1, spot_count)
                active_od_workers = max(1, od_count)
        else:
            supervisor = get_supervisor()
            prov = supervisor._provisioner_instance
            if prov:
                active_spot_workers = prov.current_spot_workers
                active_od_workers = prov.current_od_workers
    except Exception:
        try:
            supervisor = get_supervisor()
            prov = supervisor._provisioner_instance
            if prov:
                active_spot_workers = prov.current_spot_workers
                active_od_workers = prov.current_od_workers
        except Exception:
            pass

    try:
        avg_chunk_sec = get_expected_chunk_duration("3840x2160", "h264", 0.08)
    except Exception:
        avg_chunk_sec = 22.0

    effective_spot_throughput = max(1, active_spot_workers) * (1.0 - p_preempt)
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
