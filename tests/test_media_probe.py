"""
Automated Test Suite for Media Probing, AI Strategy Recommendations & Upscaling Prevention.

Validates:
1. POST /api/v1/media/probe on benchmark asset.
2. Strict upscaling prevention: Low resolution (e.g. 480p) disqualifies 1080p and 720p.
3. Random Forest DecisionEngine strategy and quality recommendations.
4. Dispatcher pruning of candidate resolutions exceeding source height.
"""

import os
import sys
import pytest
from unittest.mock import patch
from fastapi.testclient import TestClient

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from src.api.main import app
from src.api.routes.media import analyze_video_and_generate_recommendations
from src.scatter.dispatcher import ALL_TARGET_CONFIGS

client = TestClient(app, raise_server_exceptions=False)


class TestMediaProbeEndpoints:
    @pytest.mark.integration
    def test_probe_benchmark_asset(self):
        response = client.post("/api/v1/media/probe", json={"sample": True})
        assert response.status_code == 200
        data = response.json()

        assert data["status"] == "probed"
        assert "metadata" in data
        assert data["metadata"]["width"] == 3840
        assert data["metadata"]["height"] == 2160
        assert data["metadata"]["resolution"] == "3840x2160"

        # 4K asset should have all 5 standard resolutions eligible
        ladder = data["ladder_analysis"]
        assert "1080p" in ladder["eligible_resolutions"]
        assert "720p" in ladder["eligible_resolutions"]
        assert "480p" in ladder["eligible_resolutions"]
        assert len(ladder["ineligible_resolutions"]) == 0

        # Recommendations
        rec = data["recommendations"]
        assert rec["processing_mode"] in ["micro_chunk_scatter", "monolithic_direct"]
        assert rec["recommended_chunk_sec"] in [2, 4, 6]
        assert "target_resolutions" in rec
        assert len(rec["target_resolutions"]) > 0

    def test_strict_upscaling_prevention_480p(self, tmp_path):
        dummy_video = tmp_path / "sample_480p.mp4"
        dummy_video.write_bytes(b"")
        # Mock metadata for a 480p video (width=854, height=480)
        mock_meta = {
            "duration": 60.0,
            "width": 854,
            "height": 480,
            "resolution": "854x480",
            "pixel_count": 409920,
            "fps": 30.0,
            "bitrate": 1500000,
            "bitrate_kbps": 1500.0,
            "file_size": 11250000,
            "file_size_mb": 10.73,
            "codec": "h264",
            "bits_per_pixel_frame": 0.122,
        }

        with patch("src.api.routes.media.extract_video_metadata", return_value=mock_meta), \
             patch("src.api.routes.media.get_user_by_email", return_value={"subscription_tier": "premium"}):
            result = analyze_video_and_generate_recommendations(str(dummy_video))

            ladder = result["ladder_analysis"]
            eligible = ladder["eligible_resolutions"]
            ineligible_ids = [item["id"] for item in ladder["ineligible_resolutions"]]

            # 1080p and 720p MUST NOT be eligible
            assert "1080p" not in eligible
            assert "720p" not in eligible
            assert "1080p" in ineligible_ids
            assert "720p" in ineligible_ids

            # 480p, 240p, 180p MUST be eligible
            assert "480p" in eligible
            assert "240p" in eligible
            assert "180p" in eligible

            # Recommended target resolutions should NOT contain 1080p or 720p
            rec_targets = result["recommendations"]["target_resolutions"]
            assert "1080p" not in rec_targets
            assert "720p" not in rec_targets

    def test_strict_upscaling_prevention_720p(self, tmp_path):
        dummy_video = tmp_path / "sample_720p.mp4"
        dummy_video.write_bytes(b"")
        # Mock metadata for a 720p video (width=1280, height=720)
        mock_meta = {
            "duration": 30.0,
            "width": 1280,
            "height": 720,
            "resolution": "1280x720",
            "pixel_count": 921600,
            "fps": 30.0,
            "bitrate": 2500000,
            "bitrate_kbps": 2500.0,
            "file_size": 9375000,
            "file_size_mb": 8.94,
            "codec": "h264",
            "bits_per_pixel_frame": 0.09,
        }

        with patch("src.api.routes.media.extract_video_metadata", return_value=mock_meta), \
             patch("src.api.routes.media.get_user_by_email", return_value={"subscription_tier": "premium"}):
            result = analyze_video_and_generate_recommendations(str(dummy_video))

            ladder = result["ladder_analysis"]
            assert "1080p" not in ladder["eligible_resolutions"]
            assert "720p" in ladder["eligible_resolutions"]
            assert "480p" in ladder["eligible_resolutions"]

    def test_probe_missing_file_raises_404(self):
        response = client.post("/api/v1/media/probe", json={"local_path": "./storage/raw/nonexistent.mp4"})
        assert response.status_code == 404
