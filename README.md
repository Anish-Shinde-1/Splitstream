<div align="center">

# SplitStream

**A distributed MapReduce video transcoding pipeline in Python with SLA-tiered queues, simulated Spot preemption recovery, and real-time HLS playback.**

![Python](https://img.shields.io/badge/Python-3.11+-3776AB?style=flat-square&logo=python&logoColor=white)
![FastAPI](https://img.shields.io/badge/FastAPI-ASGI-009688?style=flat-square&logo=fastapi&logoColor=white)
![RabbitMQ](https://img.shields.io/badge/RabbitMQ-4.0-FF6600?style=flat-square&logo=rabbitmq&logoColor=white)
![Redis](https://img.shields.io/badge/Redis-7-DC382D?style=flat-square&logo=redis&logoColor=white)
![SeaweedFS](https://img.shields.io/badge/SeaweedFS-S3-2E7D32?style=flat-square)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16-4169E1?style=flat-square&logo=postgresql&logoColor=white)
![FFmpeg](https://img.shields.io/badge/FFmpeg-ABR%20%2B%20HLS-007808?style=flat-square&logo=ffmpeg&logoColor=white)

[Architecture](#architecture) · [What's Implemented](#whats-implemented) · [Roadmap](#roadmap) · [Quickstart](#quickstart) · [API](#api-endpoints) · [Testing](#testing)

</div>

---

## Why SplitStream?

Transcoding long or high-resolution videos into an Adaptive Bitrate (ABR) ladder on a single machine is slow and causes head-of-line blocking behind large uploads. Running everything on dedicated On-Demand compute gets expensive fast, while running everything on discounted Spot instances risks mid-job evictions and broken SLAs.

SplitStream explores a **scatter-gather transcoding pipeline** built on standard open-source infrastructure:

- **Scatter** probes the source media, slices it at keyframe boundaries into independent micro-chunks, stages them in SeaweedFS (S3), and publishes tasks to RabbitMQ.
- **Execute** routes **Premium** users to dedicated On-Demand worker containers and **Free** users to chaos-enabled Spot worker containers that simulate evictions and requeuing.
- **Gather** tracks chunk completion idempotently in Redis, verifies every chunk landed in S3, stitches final MP4 renditions, packages multi-variant HLS playlists, and writes consolidated telemetry to PostgreSQL.

> **Status:** Active Python MVP. Everything under [What's Implemented](#whats-implemented) runs in `main` today; ongoing engineering and research work is tracked live on [GitHub Issues](https://github.com/Anish-Shinde-1/Splitstream/issues).

---

## Architecture

One unified view of how a video currently moves through SplitStream from upload to HLS playback:

```mermaid
flowchart LR
    subgraph Ingest["1. Ingest & Scatter"]
        UI["Web UI / REST / CLI"] --> GW["FastAPI Gateway (run_server.py)"]
        GW --> Probe["ffprobe + Keyframe Slicer"]
    end

    subgraph Queues["2. SLA Routing (RabbitMQ)"]
        EX{"video_transcode_exchange"}
        PQ[("premium_queue")]
        FQ[("free_queue")]
        DLQ[("transcode_dlq")]
        EX -->|transcode.premium| PQ
        EX -->|transcode.free| FQ
        EX -.->|rejected / failed| DLQ
    end

    subgraph Workers["3. Stateless FFmpeg Workers"]
        WOD["worker-ondemand (No Chaos)"]
        WSP["worker-spot (Chaos Preemption)"]
    end

    subgraph State["4. Storage & State"]
        S3[("SeaweedFS S3 (raw / processed / final / hls)")]
        RED[("Redis 7 (Idempotent Set + Pub/Sub)")]
        PG[("PostgreSQL 16 (Jobs, Chunks, Profiles)")]
    end

    subgraph Reduce["5. Gather & Packaging"]
        GATH["Gather Daemon (Verify -> Stitch MP4 -> HLS)"]
    end

    PROV["Autoscaler / Provisioner (Experimental)"]

    Probe -->|upload chunks| S3
    Probe -->|publish chunk tasks| EX
    Probe -->|log job & metadata| PG
    Probe -->|init job state| RED

    PQ --> WOD
    FQ --> WSP
    WSP -.->|preempt nack / exit| FQ

    WOD & WSP -->|pull chunk / push .ts| S3
    WOD & WSP -->|SADD chunk + heartbeat| RED

    RED -->|100% complete event| GATH
    RED -.->|live progress| GW
    GATH -->|pull .ts / push MP4 & HLS| S3
    GATH -->|batch rollup & profile| PG
    GATH -->|job_completed| RED
    GW -.->|WebSocket + HLS playback| UI

    PROV -.->|polls queues| PQ & FQ
    PROV -.->|scales workers| Workers
```

<details>
<summary>Original early ideation sketch (hand-drawn in Obsidian)</summary>

<br>

![SplitStream Original Obsidian Design](docs/architecture/SplitStream%20System%20Design.png)

*Initial system concept sketch from early ideation. The Mermaid diagram above reflects the actual current implementation.*

</details>

---

## What's Implemented

These subsystems are implemented and verified in `main`:

- **Scatter-Gather Media Pipeline:** `ffprobe` metadata extraction, keyframe-based FFmpeg segmentation (`-c copy -f segment`), S3 chunk staging (`raw/`, `processed/`, `final/`, `hls/`), and ABR transcoding up to 5 tiers (`1080p`, `720p`, `480p`, `240p`, `180p`) with automatic upscaling prevention during media probing.
- **Dual-Tier RabbitMQ Topology:** Direct exchange (`video_transcode_exchange`) isolating PostgreSQL-verified `premium` jobs (`premium_queue` → `worker-ondemand`) from `free` jobs (`free_queue` → `worker-spot` with configurable chaos preemption), backed by a dead-letter exchange (`video_dlx` → `transcode_dlq`).
- **Worker Reliability & Heartbeats:** Single-prefetch workers pump AMQP heartbeats on a background thread during long FFmpeg runs (preventing broker disconnects) and `basic_ack` only after Redis state commits succeed.
- **Idempotent Redis Accounting:** Tracks finished chunk indices in a Redis Set (`SADD`) rather than a raw counter so redelivered chunks never trigger premature completion, applies 24h TTLs to job timing/set keys, and fans out live chunk events over Pub/Sub to WebSockets (`/ws/jobs/{job_id}`).
- **Verified Stitching & HLS Packaging:** The Gather daemon verifies contiguous chunk completeness (`0..N-1`) across all target renditions before concatenating `.ts` segments into fast-start MP4s (`-c copy -bsf:a aac_adtstoasc -movflags +faststart`), streams local copies with `shutil.copyfile`, and builds RFC 8216 multi-variant HLS (`master.m3u8` + per-tier playlists).
- **Consolidated PostgreSQL Rollups & Real Cost Telemetry:** Writes job completion, chunk timings, and `transcode_profiles` updates using real job metadata (`resolution`, `codec`, `BPPF`). Cluster telemetry (`/api/v1/system/telemetry`) computes Spot vs. On-Demand cost savings strictly from recorded compute-seconds in Redis.
- **Web Dashboard & Hardened API:** Zero-dependency HTML/CSS/JS studio (`frontend/`) served by FastAPI (`run_server.py`) with presigned S3 upload, sample benchmark runner, live telemetry pills, and Video.js HLS playback. Route hardening restricts `/api/v1/media/probe` local paths to `storage/raw/`, validates `job_id`/`s3_key` prefixes on `/trigger-s3`, and gates `/api/v1/auth/tier` behind `X-Admin-Key` (unless `DEMO_MODE=true`).
- **Offline Unit Test Suite & CI:** GitHub Actions runs an offline `pytest` suite on every PR covering Redis idempotency/TTLs, worker acks & heartbeats, contiguous stitch verification, route security, DB summaries, media probing, and cost telemetry.

---

## Roadmap

Core areas currently under active engineering and academic refinement (see [GitHub Issues](https://github.com/Anish-Shinde-1/Splitstream/issues) for live status):

- **Autoscaling & Spot Failover:** Hardening empirical preemption tracking, failover worker routing, and queue-driven scaling.
- **Encoding & Streaming Efficiency:** Upgrading to single-decode multi-output FFmpeg pipelines, streaming S3 byte-range playback, non-blocking gateway I/O, and pooled DB/S3 clients.
- **Complexity & Queueing Models:** Replacing the initial synthetic-data decision model with measured spatiotemporal video complexity, analytical chunk sizing, and $M/G/N$ queueing math (COVT — Wei et al., *IEEE TCSVT* 2017).
- **Fault Injection & Benchmarks:** Expanding Spot chaos testing to mid-encode interruptions and reproducible multi-worker benchmarks.

---

## Tech Stack

| Layer | Technology |
| :--- | :--- |
| **API & Control Plane** | Python 3.11+, FastAPI, Uvicorn, WebSockets (`src/api/`) |
| **Web Dashboard** | Vanilla HTML5 / CSS3 / JS + Video.js (`frontend/`) |
| **Media Processing** | FFmpeg & FFprobe (H.264 / AAC ABR ladder + RFC 8216 HLS) |
| **Message Broker** | RabbitMQ 4.0 (direct exchange, SLA queues, DLQ) |
| **Live State & Event Bus** | Redis 7 (atomic Sets, timing hashes, Pub/Sub) |
| **Object Storage** | SeaweedFS (S3-compatible API via `boto3`) |
| **Relational Store** | PostgreSQL 16 (`psycopg2`) |

---

## Quickstart

### Prerequisites
- **Docker & Docker Compose**
- **FFmpeg & FFprobe** installed and on your `PATH`
- **Python 3.11+**

### 1. Install dependencies
```bash
pip install -r src/deploy/requirements.txt
```

### 2. Boot infrastructure and worker pools
Starts RabbitMQ, SeaweedFS, Redis, PostgreSQL, `worker-ondemand`, and `worker-spot`:
```bash
docker compose up -d --build
```

### 3. Start the gateway, dashboard, and background daemons
```bash
python run_server.py
```

| Service | URL | Notes |
| :--- | :--- | :--- |
| **Web Dashboard** | http://localhost:8000 | Seeded users: `alice@example.com` (Premium), `bob@example.com` (Free) |
| **Swagger / OpenAPI** | http://localhost:8000/docs | Interactive API explorer (`/redoc` also available) |
| **RabbitMQ UI** | http://localhost:15672 | Login: `myuser` / `mypass` |
| **SeaweedFS Filer** | http://localhost:8888 | Inspect `raw/`, `processed/`, `final/`, `hls/` buckets |

> **Note on Tier Changes:** `POST /api/v1/auth/tier` requires an `X-Admin-Key` header matching `ADMIN_API_KEY`. For local demo switching from the UI without a key, start the server with `DEMO_MODE=true`.

<details>
<summary>Alternative: Run the pipeline headlessly via CLI</summary>

```bash
# Terminal 1: Start the Gather daemon
python run_gather.py

# Terminal 2: Trigger a scatter run (PowerShell)
$env:USER_EMAIL="alice@example.com"   # or bob@example.com for Spot queue
python run_splitter.py storage/raw/input.mp4

# Linux / macOS:
USER_EMAIL="alice@example.com" python run_splitter.py storage/raw/input.mp4
```

Final stitched outputs are uploaded to SeaweedFS (`final/<job_id>/` and `hls/<job_id>/`) and mirrored locally under `storage/final/<job_id>/`.

</details>

---

## API Endpoints

Core routes exposed by `src/api/` (see [docs/guides/api_headless_guide.md](docs/guides/api_headless_guide.md) or `/docs` for schemas):

| Method | Endpoint | Purpose |
| :---: | :--- | :--- |
| `POST` | `/api/v1/auth/login` | Look up or create user and return PostgreSQL-verified SLA tier |
| `POST` | `/api/v1/auth/tier` | Update SLA tier (`free` / `premium`); requires `X-Admin-Key` unless `DEMO_MODE=true` |
| `POST` | `/api/v1/media/probe` | Non-destructive `ffprobe` analysis & upscaling check (sample, S3 key, or `storage/raw/`) |
| `POST` | `/api/v1/media/probe-upload` | Upload a local file for pre-transcode inspection |
| `POST` | `/api/v1/jobs/request-upload` | Generate a presigned SeaweedFS S3 PUT URL for direct browser upload |
| `POST` | `/api/v1/jobs/trigger-s3` | Start the scatter pipeline for a validated `raw/{job_id}/...` S3 object |
| `POST` | `/api/v1/jobs/upload` | Direct multipart video upload and scatter trigger |
| `POST` | `/api/v1/jobs/sample` | Run the pipeline on the local sample clip (`storage/raw/input.mp4`) |
| `GET` | `/api/v1/jobs/{job_id}/status` | Live Redis progress, chunk counts, and completed MP4/HLS links |
| `GET` | `/api/v1/jobs/{job_id}/hls/{path}` | Serve HLS manifests (`.m3u8`) and `.ts` segments |
| `GET` | `/api/v1/jobs/{job_id}/final/{file}` | Serve assembled MP4 renditions with HTTP Range support |
| `GET` | `/api/v1/system/telemetry` | RabbitMQ depths, worker counts, preemption count, and recorded Spot cost savings |
| `WS` | `/ws/jobs/{job_id}` | Live chunk & job completion events relayed from Redis Pub/Sub |

---

## Testing

Run the offline unit test suite (same command used by GitHub Actions CI — requires no Docker containers):

```bash
pytest -v -m "not integration" -o "markers=integration: marks tests requiring live Docker services or sample media"
```

Run live integration tests with `docker compose up -d` and `run_server.py` active:

```bash
pytest tests/test_api_endpoints.py -v
```

Reset containers and wipe local volumes cleanly between runs:

```bash
docker compose down -v
```
