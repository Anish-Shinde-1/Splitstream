import os
import time
import uuid
import boto3
from botocore.client import Config
from botocore.exceptions import ClientError, EndpointConnectionError

DEFAULT_ENDPOINT = os.getenv("S3_ENDPOINT") or os.getenv("MINIO_ENDPOINT") or "http://localhost:8333"
DEFAULT_ACCESS_KEY = os.getenv("AWS_ACCESS_KEY_ID", "anyadmin")
DEFAULT_SECRET_KEY = os.getenv("AWS_SECRET_ACCESS_KEY", "anyadmin")
DEFAULT_REGION = os.getenv("AWS_REGION", "us-east-1")
DEFAULT_BUCKET = os.getenv("S3_BUCKET", "splitstream")


def generate_job_id():
    """Generates a timestamped job ID with a UUID suffix to prevent concurrent collisions."""
    timestamp = int(time.time())
    unique_suffix = uuid.uuid4().hex[:8]
    return f"job_{timestamp}_{unique_suffix}"


def get_s3_client(endpoint_url=None):
    """Creates a boto3 S3 client configured for SeaweedFS or AWS S3."""
    endpoint = endpoint_url or os.getenv("S3_ENDPOINT") or os.getenv("MINIO_ENDPOINT") or DEFAULT_ENDPOINT
    return boto3.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id=os.getenv("AWS_ACCESS_KEY_ID", DEFAULT_ACCESS_KEY),
        aws_secret_access_key=os.getenv("AWS_SECRET_ACCESS_KEY", DEFAULT_SECRET_KEY),
        region_name=os.getenv("AWS_REGION", DEFAULT_REGION),
        config=Config(signature_version="s3v4", s3={"addressing_style": "path"}),
    )


def ensure_bucket_exists(bucket_name=None, client=None, retries=8, delay=2):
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
                # Some S3 implementations report 403 or 400 if bucket does not exist yet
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


def upload_file(local_path, s3_key, bucket_name=None, client=None):
    """Uploads a local file to the specified S3 key."""
    bucket = bucket_name or os.getenv("S3_BUCKET", DEFAULT_BUCKET)
    s3 = client or get_s3_client()
    s3.upload_file(local_path, bucket, s3_key)


def download_file(s3_key, local_path, bucket_name=None, client=None):
    """Downloads an S3 object to a local file path."""
    bucket = bucket_name or os.getenv("S3_BUCKET", DEFAULT_BUCKET)
    s3 = client or get_s3_client()
    os.makedirs(os.path.dirname(local_path), exist_ok=True)
    s3.download_file(bucket, s3_key, local_path)


def list_objects(prefix="", bucket_name=None, client=None):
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
