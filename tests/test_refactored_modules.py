"""
Comprehensive Test Suite for SplitStream Refactored Architecture.

Validates:
1. Core Configuration & Bandwidth Maps
2. Intelligence Layer: Random Forest Decision Engine & Feature Evaluation
3. Gather Layer: RFC 8216 HLS Master & Variant Playlist Generation
4. Worker Layer: Chaos & Spot Preemption Decision Logic
5. Orchestration Layer: Predictive Remedial Provisioning QoS Scaling
"""

import os
import sys
import tempfile
import pytest

# Ensure root is in sys.path
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from src.core.config import (
    DEFAULT_BUCKET,
    PREMIUM_QUEUE,
    FREE_QUEUE,
    PREMIUM_ROUTING_KEY,
    FREE_ROUTING_KEY,
    HLS_BANDWIDTH_MAP,
)
from src.intelligence.classifier import DecisionEngine
from src.gather.hls import (
    generate_variant_playlist,
    generate_master_playlist,
    get_chunk_index,
)
from src.worker.chaos import should_trigger_preemption
from src.orchestration.provisioner import RemedialProvisioner
from src.core.config import FREE_SLA_DEADLINE_SEC
from src.gather.profiler import get_expected_chunk_duration


class TestCoreConfiguration:
    def test_queue_and_routing_constants(self):
        assert PREMIUM_QUEUE == "premium_queue"
        assert FREE_QUEUE == "free_queue"
        assert PREMIUM_ROUTING_KEY == "transcode.premium"
        assert FREE_ROUTING_KEY == "transcode.free"
        assert DEFAULT_BUCKET == "splitstream"

    def test_hls_bandwidth_map(self):
        assert "1080p" in HLS_BANDWIDTH_MAP
        assert "720p" in HLS_BANDWIDTH_MAP
        assert "480p" in HLS_BANDWIDTH_MAP
        assert "240p" in HLS_BANDWIDTH_MAP
        assert "180p" in HLS_BANDWIDTH_MAP
        assert HLS_BANDWIDTH_MAP["1080p"]["bw"] > HLS_BANDWIDTH_MAP["720p"]["bw"]


class TestIntelligenceDecisionEngine:
    def setup_method(self):
        self.engine = DecisionEngine()

    def test_model_training_and_weights(self):
        # Model bundle should be loaded and contain all classifiers
        assert self.engine.bundle is not None
        assert "clf_mode" in self.engine.bundle
        assert "clf_chunk" in self.engine.bundle
        assert "reg_score" in self.engine.bundle

    def test_evaluate_4k_premium_workload(self):
        features = {
            "duration": 82.5,
            "width": 3840,
            "height": 2160,
            "fps": 24.0,
            "bitrate_kbps": 15700.0,
            "bits_per_pixel_frame": 0.0789,
        }
        decision = self.engine.evaluate_video(features, user_tier="premium")

        assert decision["processing_mode"] in ["micro_chunk_scatter", "direct_encode"]
        assert decision["recommended_chunk_sec"] in [2, 4, 6, 8, 10]
        assert decision["target_queue"] == PREMIUM_QUEUE
        assert decision["routing_key"] == PREMIUM_ROUTING_KEY
        assert 1.0 <= decision["compute_score"] <= 10.0

    def test_evaluate_free_tier_workload(self):
        features = {
            "duration": 45.0,
            "width": 1280,
            "height": 720,
            "fps": 30.0,
            "bitrate_kbps": 2500.0,
            "bits_per_pixel_frame": 0.09,
        }
        decision = self.engine.evaluate_video(features, user_tier="free")

        assert decision["target_queue"] == FREE_QUEUE
        assert decision["routing_key"] == FREE_ROUTING_KEY


class TestGatherHLSGenerator:
    def test_chunk_index_extraction(self):
        assert get_chunk_index("chunk_001.ts") == 1
        assert get_chunk_index("chunk_042.ts") == 42
        assert get_chunk_index("segment_105.ts") == 105

    def test_variant_playlist_rfc_8216_compliance(self):
        ts_files = ["chunk_002.ts", "chunk_000.ts", "chunk_001.ts"]
        content = generate_variant_playlist(ts_files, chunk_sec=2.0)

        lines = [line.strip() for line in content.strip().split("\n")]
        assert lines[0] == "#EXTM3U"
        assert "#EXT-X-VERSION:3" in lines
        assert "#EXT-X-TARGETDURATION:3" in lines
        assert "#EXT-X-PLAYLIST-TYPE:VOD" in lines
        assert "#EXT-X-ENDLIST" in lines

        # Order must be sorted
        idx_0 = lines.index("chunk_000.ts")
        idx_1 = lines.index("chunk_001.ts")
        idx_2 = lines.index("chunk_002.ts")
        assert idx_0 < idx_1 < idx_2

    def test_master_playlist_structure(self):
        resolutions = ["1080p", "720p", "480p"]
        master = generate_master_playlist(resolutions, fps=24.0)

        assert master.startswith("#EXTM3U")
        assert "1080p/index.m3u8" in master
        assert "720p/index.m3u8" in master
        assert "480p/index.m3u8" in master
        assert "FRAME-RATE=24.000" in master


class TestWorkerChaosLogic:
    def test_preemption_disabled_when_chaos_false(self, monkeypatch):
        monkeypatch.setattr("src.worker.chaos.CHAOS_MODE", False)
        assert should_trigger_preemption() is False

    def test_preemption_probabilistic(self, monkeypatch):
        monkeypatch.setattr("src.worker.chaos.CHAOS_MODE", True)
        monkeypatch.setattr("src.worker.chaos.PREEMPTION_RATE", 1.0)
        assert should_trigger_preemption() is True

        monkeypatch.setattr("src.worker.chaos.PREEMPTION_RATE", 0.0)
        assert should_trigger_preemption() is False


class TestOrchestrationProvisioner:
    def setup_method(self):
        self.provisioner = RemedialProvisioner()

    def test_provisioner_initial_state(self):
        assert self.provisioner.current_spot_workers >= 2
        assert self.provisioner.current_od_workers == 2

    def test_profiler_expected_chunk_duration(self):
        dur = get_expected_chunk_duration("3840x2160", "h264", 0.08)
        assert dur > 0
        assert isinstance(dur, (int, float))

    def test_sla_deadline_constant(self):
        assert FREE_SLA_DEADLINE_SEC > 0
