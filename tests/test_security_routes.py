"""Unit tests for API route security hardening (#15)."""

import os
import sys
from unittest.mock import patch
from fastapi.testclient import TestClient

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from src.api.main import app

client = TestClient(app, raise_server_exceptions=False)


def test_media_probe_rejects_path_traversal():
    resp = client.post("/api/v1/media/probe", json={"local_path": "../../etc/passwd"})
    assert resp.status_code == 403

    resp2 = client.post("/api/v1/media/probe", json={"local_path": "./src/core/config.py"})
    assert resp2.status_code == 403

    resp_dir = client.post("/api/v1/media/probe", json={"local_path": "./storage/raw"})
    assert resp_dir.status_code == 403


def test_trigger_s3_rejects_invalid_job_id_and_s3_key():
    with patch("src.api.routes.jobs.get_user_by_email", return_value={"subscription_tier": "premium"}):
        bad_job = client.post(
            "/api/v1/jobs/trigger-s3",
            json={"job_id": "../evil", "s3_key": "raw/../evil/video.mp4", "user_email": "alice@example.com"},
        )
        assert bad_job.status_code == 400

        mismatched_key = client.post(
            "/api/v1/jobs/trigger-s3",
            json={
                "job_id": "job_12345_abcdef",
                "s3_key": "raw/job_99999_deadbeef/video.mp4",
                "user_email": "alice@example.com",
            },
        )
        assert mismatched_key.status_code == 400

        traversal_key = client.post(
            "/api/v1/jobs/trigger-s3",
            json={
                "job_id": "job_12345_abcdef",
                "s3_key": "raw/job_12345_abcdef/../other/video.mp4",
                "user_email": "alice@example.com",
            },
        )
        assert traversal_key.status_code == 400

        backslash_key = client.post(
            "/api/v1/jobs/trigger-s3",
            json={
                "job_id": "job_12345_abcdef",
                "s3_key": "raw\\job_12345_abcdef\\video.mp4",
                "user_email": "alice@example.com",
            },
        )
        assert backslash_key.status_code == 400

        empty_obj = client.post(
            "/api/v1/jobs/trigger-s3",
            json={
                "job_id": "job_12345_abcdef",
                "s3_key": "raw/job_12345_abcdef/",
                "user_email": "alice@example.com",
            },
        )
        assert empty_obj.status_code == 400


def test_request_upload_and_sample_do_not_require_client_job_id():
    with patch("src.api.routes.jobs.get_user_by_email", return_value={"subscription_tier": "premium"}), \
         patch("src.api.routes.jobs.generate_presigned_upload_url", return_value="https://s3.local/presigned"):
        up = client.post(
            "/api/v1/jobs/request-upload",
            json={"filename": "clip.mp4", "user_email": "alice@example.com"},
        )
    assert up.status_code == 200
    assert up.json()["job_id"].startswith("job_")

    with patch("src.api.routes.jobs.get_user_by_email", return_value={"subscription_tier": "free"}), \
         patch("src.api.routes.jobs.os.path.exists", return_value=True), \
         patch("src.api.routes.jobs._run_scatter_background"):
        sample = client.post(
            "/api/v1/jobs/sample",
            json={"user_email": "bob@example.com"},
        )
    assert sample.status_code == 200
    assert sample.json()["job_id"].startswith("job_")


def test_upload_generates_server_side_job_id():
    with patch("src.api.routes.jobs.get_user_by_email", return_value={"subscription_tier": "free"}), \
         patch("src.api.routes.jobs._run_scatter_background"):
        resp = client.post(
            "/api/v1/jobs/upload",
            data={"user_email": "bob@example.com", "job_id": "job_client_forged"},
            files={"file": ("clip.mp4", b"fake-mp4-bytes", "video/mp4")},
        )
    assert resp.status_code == 200
    assert resp.json()["job_id"] != "job_client_forged"
    assert resp.json()["job_id"].startswith("job_")


def test_auth_tier_requires_admin_key_unless_demo_mode(monkeypatch):
    monkeypatch.delenv("DEMO_MODE", raising=False)
    monkeypatch.setenv("ADMIN_API_KEY", "super-secret-admin")

    unauth = client.post("/api/v1/auth/tier", json={"email": "bob@example.com", "tier": "premium"})
    assert unauth.status_code == 403

    wrong_key = client.post(
        "/api/v1/auth/tier",
        json={"email": "bob@example.com", "tier": "premium"},
        headers={"X-Admin-Key": "wrong-key"},
    )
    assert wrong_key.status_code == 403

    with patch(
        "src.api.routes.auth.upsert_user",
        return_value={"user_id": "u1", "email": "bob@example.com", "subscription_tier": "premium"},
    ):
        ok = client.post(
            "/api/v1/auth/tier",
            json={"email": "bob@example.com", "tier": "premium"},
            headers={"X-Admin-Key": "super-secret-admin"},
        )
    assert ok.status_code == 200
    assert ok.json()["subscription_tier"] == "premium"
