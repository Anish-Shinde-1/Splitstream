# SplitStream Decoupled API & Headless Client Guide

The SplitStream backend is an autonomous, stateless distributed media coordination engine. The architecture is **100% decoupled**: the frontend dashboard is a pure static client, and any third-party service, microservice, mobile app, or CLI script can consume the API directly via HTTP and WebSockets.

---

## 1. OpenAPI Specification & Interactive Docs
- **Interactive Swagger UI**: `http://localhost:8000/docs`
- **ReDoc Technical Specification**: `http://localhost:8000/redoc`
- **OpenAPI Schema (JSON)**: `http://localhost:8000/openapi.json`

---

## 2. Core API Workflow

```mermaid
sequenceDiagram
    autonumber
    actor Client as Headless Client / API
    participant GW as SplitStream Gateway (FastAPI)
    participant DB as PostgreSQL
    participant Probe as FFprobe & ML DecisionEngine
    participant S3 as SeaweedFS S3
    participant RMQ as RabbitMQ (Spot / Dedicated)
    participant Gather as Autonomous Gather Daemon

    Client->>GW: POST /api/v1/auth/login { "email": "alice@example.com" }
    GW->>DB: Query user record & SLA tier
    GW-->>Client: { "status": "authenticated", "subscription_tier": "premium" }

    Client->>GW: POST /api/v1/media/probe { "sample": true }
    GW->>Probe: Extract metadata, BPPF & evaluate DecisionEngine
    GW-->>Client: { "eligible_resolutions": [...], "recommendations": { ... } }

    Client->>GW: POST /api/v1/jobs/sample { "user_email": "alice@example.com", "target_resolutions": ["1080p", "720p"] }
    GW->>DB: Re-verify user tier strictly against PostgreSQL
    GW->>RMQ: Enqueue parallel chunk tasks
    GW-->>Client: { "job_id": "job_...", "status": "processing", "sla_tier": "premium" }

    Client->>GW: WebSocket /ws/jobs/{job_id} or GET /api/v1/jobs/{job_id}/status
    Gather->>GW: Publish 100% completion & HLS packaging
    GW-->>Client: { "status": "completed", "hls_master_url": "/api/v1/jobs/{job_id}/hls/master.m3u8" }
```

---

## 3. API Endpoints Reference & Examples

### A. Authentication & PostgreSQL SLA Tier Verification
SLA tiers are strictly validated in PostgreSQL. The backend ignores any client-supplied tier in job payloads.

```bash
# Authenticate or retrieve user tier
curl -X POST http://localhost:8000/api/v1/auth/login \
  -H "Content-Type: application/json" \
  -d '{"email": "alice@example.com"}'
```

**Response:**
```json
{
  "status": "authenticated",
  "user_id": "880a3656-8b0c-47f3-9e60-95cd0791672a",
  "email": "alice@example.com",
  "subscription_tier": "premium",
  "message": "Authenticated via PostgreSQL as PREMIUM tier."
}
```

---

### B. Pre-Ingestion Probing & Intelligent Recommendations
Probes the video file, calculates BPPF density, identifies eligible target resolutions (strictly preventing upscaling), and runs the Random Forest DecisionEngine.

```bash
# Probe by S3 key or benchmark sample
curl -X POST http://localhost:8000/api/v1/media/probe \
  -H "Content-Type: application/json" \
  -d '{"sample": true, "user_email": "alice@example.com"}'
```

**Response Structure:**
```json
{
  "status": "probed",
  "metadata": {
    "duration": 82.52,
    "width": 3840,
    "height": 2160,
    "resolution": "3840x2160",
    "fps": 24.0,
    "bitrate_kbps": 15703.5,
    "codec": "h264",
    "bits_per_pixel_frame": 0.0789
  },
  "ladder_analysis": {
    "source_resolution": "3840x2160",
    "source_height": 2160,
    "max_eligible_rendition": "1080p",
    "eligible_resolutions": ["1080p", "720p", "480p", "240p", "180p"],
    "ineligible_resolutions": []
  },
  "recommendations": {
    "processing_mode": "micro_chunk_scatter",
    "recommended_chunk_sec": 2,
    "quality_preset": "balanced",
    "target_resolutions": ["1080p", "720p", "480p", "240p", "180p"],
    "compute_score": 4.75,
    "estimated_chunks": 42,
    "rationale": "Asset compute intensity (4.75/10.0, 3840x2160, 82.5s) benefits from distributed micro-chunk MapReduce scatter."
  }
}
```

> [!NOTE]
> If a 480p video (`height: 480`) is probed, `ladder_analysis.ineligible_resolutions` will contain `1080p` and `720p` with the notice `"Upscaling disabled: source height (480px) is below target 1080p"`.

---

### C. Launching a Job with Custom Workload Specifications

```bash
curl -X POST http://localhost:8000/api/v1/jobs/sample \
  -H "Content-Type: application/json" \
  -d '{
    "user_email": "alice@example.com",
    "target_resolutions": ["1080p", "720p", "480p"],
    "quality_preset": "high",
    "custom_chunk_sec": 4
  }'
```

---

### D. Real-Time Status & Playback Delivery

```bash
# Check status
curl http://localhost:8000/api/v1/jobs/{job_id}/status

# Stream Master HLS Manifest
curl http://localhost:8000/api/v1/jobs/{job_id}/hls/master.m3u8

# Stream Variant Playlist
curl http://localhost:8000/api/v1/jobs/{job_id}/hls/720p/index.m3u8

# Fetch Monolithic MP4 with HTTP 206 byte-range seeking
curl -i -H "Range: bytes=0-1023" http://localhost:8000/api/v1/jobs/{job_id}/final/final_output_720p.mp4
```

---

### E. Cluster Telemetry & Metric Polling

```bash
curl http://localhost:8000/api/v1/system/telemetry
```
Provides:
- `provisioning.active_spot_workers` & `active_ondemand_workers`
- `provisioning.expected_drain_spot_sec` (M/M/c queue clearance latency)
- `provisioning.empirical_preemption_rate` (simulated Spot eviction frequency)
- `provisioning.estimated_cost_savings_percent` (cost arbitrage vs AWS On-Demand)
- `messaging.free_queue_depth`, `premium_queue_depth`, `dlq_depth`
