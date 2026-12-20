"""Unit tests for preemption-rate tracking, overflow failover, and idle scale-down (#8)."""

import os
import sys
from unittest.mock import MagicMock, patch

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

import src.orchestration.provisioner as prov_mod
from src.core.redis_state import init_job, record_chunk_complete
from tests.test_redis_state import FakeRedis


def test_total_processed_chunks_increments_once_per_unique_chunk():
    r = FakeRedis()
    init_job("job_p", total_chunks=2, client=r)
    record_chunk_complete("job_p", 0, "SPOT-w1", 2.0, client=r)
    record_chunk_complete("job_p", 0, "SPOT-w2", 2.5, client=r)  # duplicate
    record_chunk_complete("job_p", 1, "SPOT-w1", 3.0, client=r)
    assert int(r.hget("system:stats", "total_processed_chunks")) == 2


def test_get_preemption_rate_uses_processed_chunks_not_stuck_at_90pct():
    r = FakeRedis()
    r.hset("system:chaos", "total_preemptions", 1)
    prov = prov_mod.RemedialProvisioner()
    assert prov.get_preemption_rate(r) == 0.0
    r.hset("system:stats", "total_processed_chunks", 10)
    assert prov.get_preemption_rate(r) == 0.1
    r.hset("system:chaos", "total_preemptions", 15)
    assert prov.get_preemption_rate(r) == 0.9


def test_failover_scales_overflow_pool_and_does_not_drift_on_failure():
    r = FakeRedis()
    r.hset("system:chaos", "total_preemptions", 5)
    r.hset("system:stats", "total_processed_chunks", 10)
    prov = prov_mod.RemedialProvisioner()

    with patch.object(prov_mod, "get_rabbitmq_connection", return_value=MagicMock()), \
         patch.object(prov_mod, "get_queue_depth", side_effect=[30, 0]), \
         patch.object(prov_mod, "get_redis_client", return_value=r), \
         patch.object(prov_mod, "get_expected_chunk_duration", return_value=20.0), \
         patch.object(prov, "reconcile_worker_counts"), \
         patch.object(prov, "scale_containers", return_value=False) as mock_scale:
        prov.evaluate_and_scale()

    assert prov.current_spot_workers == prov_mod.MIN_SPOT_WORKERS
    assert prov.current_overflow_workers == 0
    assert any(c.args[0] == "worker-ondemand-overflow" for c in mock_scale.call_args_list)

    with patch.object(prov_mod, "get_rabbitmq_connection", return_value=MagicMock()), \
         patch.object(prov_mod, "get_queue_depth", side_effect=[30, 0]), \
         patch.object(prov_mod, "get_redis_client", return_value=r), \
         patch.object(prov_mod, "get_expected_chunk_duration", return_value=20.0), \
         patch.object(prov, "reconcile_worker_counts"), \
         patch.object(prov, "scale_containers", return_value=True):
        prov.evaluate_and_scale()

    assert prov.current_overflow_workers == 2


def test_idle_scale_down_resets_spot_and_overflow_pools():
    r = FakeRedis()
    prov = prov_mod.RemedialProvisioner()
    prov.current_spot_workers = 5
    prov.current_overflow_workers = 2
    prov.idle_cycles = 5

    with patch.object(prov_mod, "get_rabbitmq_connection", return_value=MagicMock()), \
         patch.object(prov_mod, "get_queue_depth", side_effect=[0, 0]), \
         patch.object(prov_mod, "get_redis_client", return_value=r), \
         patch.object(prov_mod, "get_expected_chunk_duration", return_value=20.0), \
         patch.object(prov, "reconcile_worker_counts"), \
         patch.object(prov, "scale_containers", return_value=True) as mock_scale:
        prov.evaluate_and_scale()

    assert prov.current_spot_workers == prov_mod.MIN_SPOT_WORKERS
    assert prov.current_overflow_workers == 0
    assert prov.idle_cycles == 0
    assert ("worker-spot", prov_mod.MIN_SPOT_WORKERS) in [c.args for c in mock_scale.call_args_list]
    assert ("worker-ondemand-overflow", 0) in [c.args for c in mock_scale.call_args_list]
