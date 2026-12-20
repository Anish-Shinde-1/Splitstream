"""Unit tests for streaming S3 Range proxy and suffix range parsing (#9)."""

import os
import sys
from unittest.mock import MagicMock, patch
from botocore.exceptions import ClientError
from fastapi.testclient import TestClient

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from src.api.main import app
from src.core.storage import get_object_stream

client = TestClient(app, raise_server_exceptions=False)


class FakeBody:
    def __init__(self, chunks):
        self._chunks, self.read_called, self.closed, self.chunk_size = chunks, False, False, None

    def read(self):
        self.read_called = True
        raise AssertionError(".read() must not be called")

    def iter_chunks(self, chunk_size=65536):
        self.chunk_size = chunk_size
        yield from self._chunks

    def close(self):
        self.closed = True


def _mock_s3(body, content_length, content_range, content_type):
    s3 = MagicMock()
    s3.get_object.return_value = {
        "Body": body, "ContentLength": content_length,
        "ContentRange": content_range, "ContentType": content_type,
    }
    return s3


def test_head_requests_close_s3_body_without_iterating():
    mp4_body = FakeBody([b"0123"])
    s3_mp4 = _mock_s3(mp4_body, 100, None, "video/mp4")
    with patch("src.core.storage.get_s3_client", return_value=s3_mp4):
        resp = client.head("/api/v1/jobs/job_1/final/final_output_720p.mp4")
    assert resp.status_code == 200
    assert resp.content == b""
    assert resp.headers["content-length"] == "100"
    assert mp4_body.closed is True
    assert mp4_body.read_called is False

    hls_body = FakeBody([b"seg"])
    s3_hls = _mock_s3(hls_body, 42, None, "video/mp2t")
    with patch("src.core.storage.get_s3_client", return_value=s3_hls):
        resp_hls = client.head("/api/v1/jobs/job_1/hls/720p/out_chunk_000.ts")
    assert resp_hls.status_code == 200
    assert resp_hls.content == b""
    assert resp_hls.headers["content-length"] == "42"
    assert hls_body.closed is True
    assert hls_body.read_called is False


def test_get_object_stream_forwards_range_and_streams_without_read():
    body = FakeBody([b"abc", b"def"])
    s3 = _mock_s3(body, 6, "bytes 10-15/100", "video/mp4")
    info = get_object_stream("final/job_1/out.mp4", range_header="bytes=10-15", bucket_name="bkt", client=s3)
    s3.get_object.assert_called_once_with(Bucket="bkt", Key="final/job_1/out.mp4", Range="bytes=10-15")
    assert (info["status_code"], info["content_range"], info["content_length"]) == (206, "bytes 10-15/100", 6)
    assert list(info["stream"]) == [b"abc", b"def"]
    assert body.chunk_size == 65536 and not body.read_called and body.closed


def test_download_final_mp4_streams_partial_content():
    body = FakeBody([b"0123", b"4567"])
    s3 = _mock_s3(body, 8, "bytes 0-7/100", "video/mp4")
    with patch("src.core.storage.get_s3_client", return_value=s3):
        resp = client.get("/api/v1/jobs/job_1/final/final_output_720p.mp4", headers={"Range": "bytes=0-7"})
    assert resp.status_code == 206 and resp.content == b"01234567" and not body.read_called
    assert (resp.headers["content-range"], resp.headers["content-length"]) == ("bytes 0-7/100", "8")
    s3.get_object.assert_called_once_with(Bucket="splitstream", Key="final/job_1/final_output_720p.mp4", Range="bytes=0-7")


def test_stream_hls_resource_forwards_suffix_range_and_handles_416():
    body = FakeBody([b"tail"])
    s3 = _mock_s3(body, 4, "bytes 96-99/100", "video/mp2t")
    with patch("src.core.storage.get_s3_client", return_value=s3):
        resp = client.get("/api/v1/jobs/job_1/hls/720p/out_chunk_000.ts", headers={"Range": "bytes=-4"})
    assert resp.status_code == 206 and resp.content == b"tail" and resp.headers["content-range"] == "bytes 96-99/100"
    s3.get_object.assert_called_once_with(Bucket="splitstream", Key="hls/job_1/720p/out_chunk_000.ts", Range="bytes=-4")
    err = ClientError({"Error": {"Code": "InvalidRange"}, "ResponseMetadata": {"HTTPStatusCode": 416}}, "GetObject")
    with patch("src.api.routes.jobs.get_object_stream", side_effect=err):
        assert client.get("/api/v1/jobs/job_1/final/out.mp4", headers={"Range": "bytes=999-1000"}).status_code == 416
