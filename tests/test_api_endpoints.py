"""
Automated Test Suite for SplitStream FastAPI Gateway & Endpoints.

Validates:
1. Static HTML Dashboard Delivery (GET /)
2. Pre-signed S3 Upload URL Generation (POST /api/v1/jobs/request-upload)
3. Cluster Telemetry & Metric Calculations (GET /api/v1/system/telemetry)
4. Job Status & S3 Output Invariants (GET /api/v1/jobs/{job_id}/status)
5. Storage Module S3 Presigning Functions (storage.py)
"""

import os
import sys
import pytest
from unittest.mock import patch, MagicMock
from fastapi.testclient import TestClient

# Ensure root directory is in sys.path
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from src.api.main import app
from src.core.storage import (
    generate_presigned_upload_url,
    generate_presigned_download_url,
    generate_job_id,
)

client = TestClient(app, raise_server_exceptions=False)


class TestStaticAndRootDelivery:
    def test_serve_index_html(self):
        response = client.get("/")
        assert response.status_code == 200
        assert "SplitStream" in response.text
        assert "Live MapReduce Visual Grid" in response.text
        assert "Adaptive Bitrate" in response.text


@pytest.mark.integration
class TestJobEndpoints:
    def test_request_s3_upload(self):
        payload = {
            "filename": "test_video_file.mp4",
            "content_type": "video/mp4",
            "user_email": "alice@example.com",
            "sla_tier": "premium",
        }
        response = client.post("/api/v1/jobs/request-upload", json=payload)
        assert response.status_code == 200
        data = response.json()

        assert "job_id" in data
        assert data["job_id"].startswith("job_")
        assert "s3_upload_url" in data
        assert "raw/" in data["s3_key"]
        assert "test_video_file.mp4" in data["s3_key"]
        assert data["sla_tier"] == "premium"

    def test_get_job_status_unknown_job(self):
        fake_id = "job_9999999999_deadbeef"
        response = client.get(f"/api/v1/jobs/{fake_id}/status")
        assert response.status_code == 200
        data = response.json()

        assert data["job_id"] == fake_id
        assert data["status"] in ["unknown", "queued"]
        assert data["completed_chunks"] == 0
        assert data["progress_percent"] == 0.0

    @patch("src.api.routes.jobs._run_scatter_background")
    def test_trigger_sample_benchmark_enforces_postgresql_tier(self, mock_scatter):
        # Alice is registered in PostgreSQL as premium, so tier must be premium even if client passes free
        payload = {
            "user_email": "alice@example.com",
            "sla_tier": "free",
            "target_resolutions": ["1080p", "720p"],
            "quality_preset": "high",
        }
        response = client.post("/api/v1/jobs/sample", json=payload)
        assert response.status_code == 200
        data = response.json()

        assert data["status"] == "processing"
        assert "job_id" in data
        assert data["sla_tier"] == "premium"  # Strictly validated against PostgreSQL
        assert mock_scatter.called

    @patch("src.api.routes.jobs._run_scatter_background")
    def test_trigger_sample_benchmark_bob_free_tier(self, mock_scatter):
        # Bob is registered in PostgreSQL as free tier
        payload = {
            "user_email": "bob@example.com",
            "target_resolutions": ["480p", "240p"],
        }
        response = client.post("/api/v1/jobs/sample", json=payload)
        assert response.status_code == 200
        data = response.json()

        assert data["status"] == "processing"
        assert "job_id" in data
        assert data["sla_tier"] == "free"  # Verified from PostgreSQL
        assert mock_scatter.called


@pytest.mark.integration
class TestAuthEndpoints:
    def test_get_users_list(self):
        response = client.get("/api/v1/auth/users")
        assert response.status_code == 200
        data = response.json()
        assert "users" in data
        emails = [u["email"] for u in data["users"]]
        assert "alice@example.com" in emails

    def test_login_and_verify_tier(self):
        response = client.post("/api/v1/auth/login", json={"email": "alice@example.com"})
        assert response.status_code == 200
        data = response.json()
        assert data["email"] == "alice@example.com"
        assert data["subscription_tier"] == "premium"

    def test_toggle_user_tier(self):
        # Update user tier
        response = client.post("/api/v1/auth/tier", json={"email": "testuser@splitstream.io", "tier": "free"})
        assert response.status_code == 200
        data = response.json()
        assert data["email"] == "testuser@splitstream.io"
        assert data["subscription_tier"] == "free"



@pytest.mark.integration
class TestClusterTelemetry:
    def test_get_telemetry_schema_and_metrics(self):
        response = client.get("/api/v1/system/telemetry")
        assert response.status_code == 200
        data = response.json()

        assert "status" in data
        assert "messaging" in data
        assert "free_queue_depth" in data["messaging"]
        assert "premium_queue_depth" in data["messaging"]
        assert "dlq_depth" in data["messaging"]

        assert "provisioning" in data
        assert "active_spot_workers" in data["provisioning"]
        assert "active_ondemand_workers" in data["provisioning"]
        assert "estimated_cost_savings_percent" in data["provisioning"]
        assert data["provisioning"]["estimated_cost_savings_percent"] >= 0


class TestStoragePresigning:
    def test_generate_job_id_format(self):
        job_id = generate_job_id()
        assert job_id.startswith("job_")
        parts = job_id.split("_")
        assert len(parts) == 3
        assert parts[1].isdigit()

    def test_presigned_url_generation(self):
        s3_key = "raw/test_job/test.mp4"
        upload_url = generate_presigned_upload_url(s3_key)
        assert isinstance(upload_url, str)
        assert len(upload_url) > 0
        assert s3_key in upload_url or "splitstream" in upload_url

        download_url = generate_presigned_download_url(s3_key)
        assert isinstance(download_url, str)
        assert len(download_url) > 0
