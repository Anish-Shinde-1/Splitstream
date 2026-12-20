"""
SplitStream Core Configuration
Centralizes environment variables, service defaults, and video processing presets.
"""

import os

# ---------------------------------------------------------------------------
# Object Storage (SeaweedFS / S3) Configuration
# ---------------------------------------------------------------------------
S3_ENDPOINT = os.getenv("S3_ENDPOINT") or os.getenv("MINIO_ENDPOINT") or "http://localhost:8333"
AWS_ACCESS_KEY_ID = os.getenv("AWS_ACCESS_KEY_ID", "anyadmin")
AWS_SECRET_ACCESS_KEY = os.getenv("AWS_SECRET_ACCESS_KEY", "anyadmin")
AWS_REGION = os.getenv("AWS_REGION", "us-east-1")
S3_BUCKET = os.getenv("S3_BUCKET", "splitstream")
DEFAULT_BUCKET = S3_BUCKET

# ---------------------------------------------------------------------------
# RabbitMQ Messaging Configuration
# ---------------------------------------------------------------------------
RABBITMQ_HOST = os.getenv("RABBITMQ_HOST", "localhost")
RABBITMQ_PORT = int(os.getenv("RABBITMQ_PORT", 5672))
RABBITMQ_USER = os.getenv("RABBITMQ_USER", "myuser")
RABBITMQ_PASS = os.getenv("RABBITMQ_PASS", "mypass")

EXCHANGE_NAME = "video_transcode_exchange"
DLX_EXCHANGE = "video_dlx"
DLQ_QUEUE = "transcode_dlq"
DLQ_ROUTING_KEY = "dlq.dead"

PREMIUM_QUEUE = "premium_queue"
PREMIUM_ROUTING_KEY = "transcode.premium"

FREE_QUEUE = "free_queue"
FREE_ROUTING_KEY = "transcode.free"

# ---------------------------------------------------------------------------
# Redis In-Memory State Configuration
# ---------------------------------------------------------------------------
REDIS_HOST = os.getenv("REDIS_HOST", "localhost")
REDIS_PORT = int(os.getenv("REDIS_PORT", 6379))

# ---------------------------------------------------------------------------
# PostgreSQL Relational State Configuration
# ---------------------------------------------------------------------------
POSTGRES_HOST = os.getenv("POSTGRES_HOST", "localhost")
POSTGRES_PORT = int(os.getenv("POSTGRES_PORT", 5432))
POSTGRES_USER = os.getenv("POSTGRES_USER", "postgres")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "postgrespassword")
POSTGRES_DB = os.getenv("POSTGRES_DB", "splitstream_db")

# ---------------------------------------------------------------------------
# Adaptive Bitrate (ABR) Ladder Specifications
# ---------------------------------------------------------------------------
RESOLUTIONS = ["1080p", "720p", "480p", "240p", "180p"]

DEFAULT_GOP_SEC = 2
FALLBACK_FPS = 30

ABR_TARGETS = {
    "1080p": {"res": "1920x1080", "crf": "21", "fps": 30, "maxrate": "5000k", "bufsize": "10000k"},
    "720p":  {"res": "1280x720",  "crf": "23", "fps": 30, "maxrate": "2800k", "bufsize": "5600k"},
    "480p":  {"res": "856x480",   "crf": "25", "fps": 30, "maxrate": "1400k", "bufsize": "2800k"},
    "240p":  {"res": "432x240",   "crf": "28", "fps": 30, "maxrate": "800k",  "bufsize": "1600k"},
    "180p":  {"res": "320x180",   "crf": "30", "fps": 30, "maxrate": "400k",  "bufsize": "800k"},
}

HLS_BANDWIDTH_MAP = {
    "1080p": {"bw": 5000000, "res": "1920x1080", "codecs": "avc1.640028,mp4a.40.2"},
    "720p":  {"bw": 2800000, "res": "1280x720",  "codecs": "avc1.64001f,mp4a.40.2"},
    "480p":  {"bw": 1400000, "res": "856x480",   "codecs": "avc1.64001f,mp4a.40.2"},
    "240p":  {"bw": 800000,  "res": "432x240",   "codecs": "avc1.640015,mp4a.40.2"},
    "180p":  {"bw": 400000,  "res": "320x180",   "codecs": "avc1.64000c,mp4a.40.2"},
}

# ---------------------------------------------------------------------------
# Spot Preemption & Autoscaling Parameters
# ---------------------------------------------------------------------------
CHAOS_MODE = os.getenv("CHAOS_MODE", "false").lower() in ("true", "1", "yes")
PREEMPTION_RATE = float(os.getenv("PREEMPTION_RATE", "0.20"))
PREEMPTION_TYPE = os.getenv("PREEMPTION_TYPE", "mixed").lower()

CHECK_INTERVAL_SEC = int(os.getenv("CHECK_INTERVAL_SEC", 5))
MIN_SPOT_WORKERS = int(os.getenv("MIN_SPOT_WORKERS", 2))
MAX_SPOT_WORKERS = int(os.getenv("MAX_SPOT_WORKERS", 8))
FREE_SLA_DEADLINE_SEC = float(os.getenv("FREE_SLA_DEADLINE_SEC", 180.0))
PREMIUM_SLA_DEADLINE_SEC = float(os.getenv("PREMIUM_SLA_DEADLINE_SEC", 60.0))
