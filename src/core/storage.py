"""
SplitStream S3 / SeaweedFS Object Storage Manager.
Provides decoupled, stateless blob storage operations using boto3.
"""

import os
import time
import uuid
import threading
import boto3
from botocore.client import Config
from botocore.exceptions import ClientError, EndpointConnectionError

from src.core.config import (
    S3_ENDPOINT,
    AWS_ACCESS_KEY_ID,
    AWS_SECRET_ACCESS_KEY,
    AWS_REGION,
    DEFAULT_BUCKET,
)


def generate_job_id() -> str:
    """Generates a timestamped job ID with a UUID suffix to prevent concurrent collisions."""
    timestamp = int(time.time())
    unique_suffix = uuid.uuid4().hex[:8]
    return f"job_{timestamp}_{unique_suffix}"


_S3_CLIENTS = {}
_S3_CLIENT_LOCK = threading.Lock()


def get_s3_client(endpoint_url=None, connect_timeout=3, read_timeout=10):
    """Returns a cached singleton boto3 S3 client configured for SeaweedFS or AWS S3."""
    endpoint = endpoint_url or S3_ENDPOINT
    access_key = os.getenv("AWS_ACCESS_KEY_ID", AWS_ACCESS_KEY_ID)
    secret_key = os.getenv("AWS_SECRET_ACCESS_KEY", AWS_SECRET_ACCESS_KEY)
    region = os.getenv("AWS_REGION", AWS_REGION)
    cache_key = (endpoint, access_key, secret_key, region, connect_timeout, read_timeout)

    client = _S3_CLIENTS.get(cache_key)
    if client is not None:
        return client
    with _S3_CLIENT_LOCK:
        client = _S3_CLIENTS.get(cache_key)
        if client is None:
            client = boto3.client(
                "s3",
                endpoint_url=endpoint,
                aws_access_key_id=access_key,
                aws_secret_access_key=secret_key,
                region_name=region,
                config=Config(
                    signature_version="s3v4",
                    s3={"addressing_style": "path"},
                    connect_timeout=connect_timeout,
                    read_timeout=read_timeout,
                ),
            )
            _S3_CLIENTS[cache_key] = client
        return client



def ensure_bucket_exists(bucket_name=None, client=None, retries=8, delay=2) -> bool:
    """Verifies that the target S3 bucket exists, or creates it if missing."""
    bucket = bucket_name or os.getenv("S3_BUCKET", DEFAULT_BUCKET)
    s3 = client or get_s3_client()

    for attempt in range(1, retries + 1):
        try:
            s3.head_bucket(Bucket=bucket)
            return True
        except ClientError as e:
            error_code = str(e.response.get("Error", {}).get("Code"))
            if error_code in ["404", "NoSuchBucket"]:
                try:
                    s3.create_bucket(Bucket=bucket)
                    print(f" [S3] Created bucket '{bucket}'.")
                    return True
                except Exception as create_err:
                    print(f" [S3] Error creating bucket '{bucket}': {create_err}")
            else:
                try:
                    s3.create_bucket(Bucket=bucket)
                    print(f" [S3] Created bucket '{bucket}'.")
                    return True
                except Exception:
                    pass
        except EndpointConnectionError as conn_err:
            print(f" [S3] Attempt {attempt}/{retries}: Storage connection waiting ({conn_err})...")

        if attempt < retries:
            time.sleep(delay)

    raise RuntimeError(f"Failed to connect or ensure bucket '{bucket}' after {retries} retries.")


def upload_file(local_path: str, s3_key: str, bucket_name=None, client=None):
    """Uploads a local file to the specified S3 key."""
    bucket = bucket_name or os.getenv("S3_BUCKET", DEFAULT_BUCKET)
    s3 = client or get_s3_client()
    s3.upload_file(local_path, bucket, s3_key)


def download_file(s3_key: str, local_path: str, bucket_name=None, client=None):
    """Downloads an S3 object to a local file path."""
    bucket = bucket_name or os.getenv("S3_BUCKET", DEFAULT_BUCKET)
    s3 = client or get_s3_client()
    os.makedirs(os.path.dirname(local_path), exist_ok=True)
    s3.download_file(bucket, s3_key, local_path)


def list_objects(prefix: str = "", bucket_name=None, client=None) -> list:
    """Lists object keys in the bucket matching the given prefix."""
    bucket = bucket_name or os.getenv("S3_BUCKET", DEFAULT_BUCKET)
    s3 = client or get_s3_client()
    keys = []
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        if "Contents" in page:
            for item in page["Contents"]:
                keys.append(item["Key"])
    return keys


def object_exists(s3_key: str, bucket_name=None, client=None) -> bool:
    """Checks whether an object exists in S3."""
    bucket = bucket_name or os.getenv("S3_BUCKET", DEFAULT_BUCKET)
    s3 = client or get_s3_client()
    try:
        s3.head_object(Bucket=bucket, Key=s3_key)
        return True
    except ClientError:
        return False


def generate_presigned_upload_url(s3_key: str, bucket_name=None, expires_in=3600, client=None) -> str:
    """
    Generates a pre-signed S3 PUT URL for direct browser uploads.
    """
    bucket = bucket_name or os.getenv("S3_BUCKET", DEFAULT_BUCKET)
    s3 = client or get_s3_client()
    url = s3.generate_presigned_url(
        ClientMethod="put_object",
        Params={"Bucket": bucket, "Key": s3_key},
        ExpiresIn=expires_in,
    )
    return url


def generate_presigned_download_url(s3_key: str, bucket_name=None, expires_in=3600, client=None) -> str:
    """
    Generates a pre-signed S3 GET URL for direct downloading or streaming.
    """
    bucket = bucket_name or os.getenv("S3_BUCKET", DEFAULT_BUCKET)
    s3 = client or get_s3_client()
    url = s3.generate_presigned_url(
        ClientMethod="get_object",
        Params={"Bucket": bucket, "Key": s3_key},
        ExpiresIn=expires_in,
    )
    return url


def get_object_bytes(s3_key: str, bucket_name=None, client=None) -> bytes:
    """
    Retrieves the raw bytes of an S3 object.
    """
    bucket = bucket_name or os.getenv("S3_BUCKET", DEFAULT_BUCKET)
    s3 = client or get_s3_client()
    response = s3.get_object(Bucket=bucket, Key=s3_key)
    return response["Body"].read()


def _iter_body_chunks(body, chunk_size: int = 65536):
    """Yields chunks from a streaming S3 response body and closes it on completion."""
    try:
        yield from body.iter_chunks(chunk_size=chunk_size)
    finally:
        if hasattr(body, "close"):
            body.close()


def get_object_stream(
    s3_key: str,
    range_header: str = None,
    bucket_name=None,
    client=None,
    chunk_size: int = 65536,
) -> dict:
    """
    Streams an S3 object directly via iter_chunks without buffering the full body in memory.
    Forwards an optional HTTP Range header directly to S3 get_object().
    """
    bucket = bucket_name or os.getenv("S3_BUCKET", DEFAULT_BUCKET)
    s3 = client or get_s3_client()
    params = {"Bucket": bucket, "Key": s3_key}
    if range_header:
        params["Range"] = range_header
    response = s3.get_object(**params)
    body = response["Body"]
    content_range = response.get("ContentRange")
    return {
        "stream": _iter_body_chunks(body, chunk_size=chunk_size),
        "close": body.close if hasattr(body, "close") else (lambda: None),
        "content_length": response.get("ContentLength"),
        "content_range": content_range,
        "content_type": response.get("ContentType"),
        "status_code": 206 if (range_header and content_range) else 200,
    }

