# SplitStream: Intelligent, Cost-Aware Distributed Media Pipeline

SplitStream is a distributed cloud media transcoding engine that pairs **GOP-aligned video micro-chunking (MapReduce)** with **SLA-aware infrastructure cost arbitrage (Spot vs. On-Demand instances)**. It eliminates hardware execution limits (such as AWS Lambda 15-minute caps or single-node CPU saturation on 4K/8K media) while reducing operational cloud expenditure by 50%–70% through automated preemption fault tolerance, predictive queuing autoscaling, and a unified **FastAPI + WebSocket Gateway** with an interactive **Neobrutalist Web Dashboard**.

---

## 1. Project Specifications

| Specification | Target Parameter / Technology |
| :--- | :--- |
| **API Gateway & Protocol** | Asynchronous ASGI gateway via **FastAPI** & **Uvicorn** (`run_server.py`). Provides RESTful job coordination, OpenAPI 3.0 / Swagger UI (`/docs`), ReDoc (`/redoc`), and bidirectional WebSockets (`/ws/jobs/{job_id}`). |
| **Interactive Web Interface** | Client-side single-page dashboard (`frontend/`) built with zero-dependency HTML5, CSS3, and Vanilla JavaScript. Features drag-and-drop S3 direct uploads, live transcode telemetry pills, queue depth tracking, and HLS video playback. |
| **Unified Supervisor** | Autonomous daemon supervisor (`src/orchestration/supervisor.py`) running the Gather reduction daemon and predictive autoscaler concurrently in background threads. |
| **Input Media Support** | Container: MP4, MKV, MOV \| Codecs: H.264, HEVC, VP9, AV1 \| Resolutions: SD up to 4K/8K UHD |
| **Output Renditions (ABR Ladder)** | 5 Resolution Tiers: `1080p` (CRF 21, 5.0 Mbps), `720p` (CRF 23, 2.8 Mbps), `480p` (CRF 25, 1.4 Mbps), `240p` (CRF 28, 800 kbps), `180p` (CRF 30, 400 kbps) |
| **Output Deliverables** | 1. Five monolithic MP4 renditions (`final_output_{res}.mp4`)<br>2. Complete RFC 8216 Multi-Variant HLS package (`master.m3u8` and per-tier `index.m3u8` playlists) |
| **Object Storage Plane** | S3-compatible API (SeaweedFS / MinIO / AWS S3) via `boto3`. Fully decoupled and stateless with presigned S3 direct multipart upload support. |
| **Messaging Fabric** | RabbitMQ 4.0: Direct exchange (`video_transcode_exchange`), Dual-tier SLA queues (`premium_queue`, `free_queue`), and Dead Letter Exchange (`video_dlx` / `transcode_dlq`). |
| **In-Memory Atomic State** | Redis 7: Sub-millisecond atomic chunk accounting (`HINCRBY`), execution timing hashes, and Pub/Sub event broadcasting (`job_events:{job_id}`). |
| **Durable Relational Store** | PostgreSQL 16: Relational durability for users, jobs, extracted video features, chunk telemetry, and historical profiles. Single-batch consolidated rollup writes (`execute_values`). |
| **Intelligent Decision Engine** | Scikit-Learn Random Forest models: Bits Per Pixel Frame ($\text{BPPF}$) spatial-temporal density analysis, mode selection (`monolithic_direct` vs `micro_chunk_scatter`), dynamic GOP chunk sizing (2s, 5s, 10s), and compute intensity scoring (1.0 to 10.0). |
| **Predictive Remedial Autoscaler** | Dynamic container scaling controller: Continuous $M/M/c$ queuing model evaluating expected drain latency $E[L_{spot}]$ against SLA budgets to scale Spot replicas or trigger emergency On-Demand failover. |
| **Spot Preemption Fault Tolerance** | Automated Chaos Monkey simulation: Mitigates graceful evictions (`basic_nack(requeue=True)`) and abrupt container evaporation (`SIGKILL os._exit(137)`) with **100% chunk recovery and zero data loss**. |

---

## 2. System Architecture & Topology

### 2.1. Target Architectural Design
![SplitStream System Design](docs/architecture/SplitStream%20System%20Design.png)

### 2.2. Distributed Component Topology

![Distributed Component Topology](docs/architecture/topology_diagram.png)

<details>
<summary><b>View Mermaid Source Code</b></summary>

```mermaid
flowchart TD
    subgraph ClientLayer ["1. Ingestion & Client Trigger"]
        BrowserUI["Web UI Dashboard\n(frontend/index.html)"]:::client -->|Direct S3 PUT & REST| Gateway["FastAPI Ingestion Gateway\n(run_server.py / src/api)"]:::script
        CLIClient(["Headless CLI / Script"]):::client -->|Submit Video File| Gateway
        CLIClient -.->|Direct Batch Run| Ingest["run_splitter.py\n(Scatter Orchestrator)"]:::script
    end

    subgraph IntelligencePlane ["2. Intelligent Feature & Decision Plane"]
        Gateway & Ingest -->|Run FFprobe| Extractor["extractor.py\n(Feature Extractor)"]:::intelligence
        Extractor -->|Feature Vector: duration, res, fps, bitrate, BPPF| DecisionEngine["classifier.py\n(Random Forest Engine)"]:::intelligence
        UserDB[(PostgreSQL:\nusers Table)]:::storage -.->|SLA Tier: Free / Premium| DecisionEngine
        
        DecisionEngine -->|Routing & Chunk Policy| DecisionOutput{Decision Engine Policy\nMode: Scatter vs Direct\nGOP: 2s / 5s / 10s\nTarget: Premium vs Free}:::intelligence
    end

    subgraph StateAndStorage ["3. Staging & Decoupled Storage"]
        DecisionOutput -->|Log Job & Metadata| PGJob[(PostgreSQL:\nvideo_jobs & metadata)]:::storage
        DecisionOutput -->|Initialize Atomic Hash| RedisInit[(Redis 7:\njob:job_id Hash)]:::storage
        DecisionOutput -->|Segment Muxing| Slicer["slicer.py\n(FFmpeg GOP Slicer)"]:::scatter
        Slicer -->|Upload Micro-Chunks| S3Raw[(S3 Object Storage:\nraw/job_id/chunk_*.mp4)]:::storage
    end

    subgraph MessagingFabric ["4. Dual-Tier Messaging Fabric"]
        DecisionOutput -->|Dispatch Tasks| Dispatcher["dispatcher.py\n(Task Dispatcher)"]:::scatter
        Dispatcher -->|Persistent JSON Message| Exchange{"RabbitMQ Direct Exchange\nvideo_transcode_exchange"}:::messaging
        
        Exchange -->|routing_key: transcode.premium| PQ[("premium_queue\n(Dedicated On-Demand Pool)")]:::messaging
        Exchange -->|routing_key: transcode.free| FQ[("free_queue\n(Transient Spot Pool)")]:::messaging
        Exchange -.->|Reject / Poison Pill| DLX{"video_dlx"}:::messaging --> DLQ[("transcode_dlq")]:::messaging
    end

    subgraph AutoscalingEngine ["5. Predictive Remedial Autoscaler"]
        Provisioner["provisioner.py\n(RemedialProvisioner)"]:::orchestration
        FQ & PQ -.->|Queue Depths| Provisioner
        Provisioner -->|Scale Container Replicas| SpotPool
        Provisioner -.->|Emergency Failover Scale-Up| OnDemandPool
    end

    subgraph WorkerPools ["6. Distributed Transcoding Clusters"]
        subgraph OnDemandPool ["Dedicated On-Demand Workers"]
            W_OD1["worker-ondemand-1"]:::worker
        end
        subgraph SpotPool ["Transient Spot Workers (Chaos Enabled)"]
            W_SP1["worker-spot-1"]:::worker
        end
        
        PQ --> OnDemandPool
        FQ --> SpotPool
        
        OnDemandPool & SpotPool -->|Download Chunk| S3Raw
        OnDemandPool & SpotPool -->|FFmpeg 5-Tier ABR Transcode| EphemeralScratch["Ephemeral Scratch /tmp"]:::worker
        EphemeralScratch -->|Upload .ts Segments| S3Proc[(S3 Object Storage:\nprocessed/job_id/res/*.ts)]:::storage
        
        SpotPool -.->|Eviction Trigger| PreemptNotice{"Simulated Preemption"}:::worker
        PreemptNotice -->|Graceful basic_nack or Hard SIGKILL| FQ
    end

    subgraph StateBus ["7. Atomic Coordination & Event Bus"]
        OnDemandPool & SpotPool -->|Atomic HINCRBY & Log Timing| RedisState[(Redis 7 In-Memory State)]:::storage
        RedisState -->|Broadcast Progress Event| PubSub["Redis Pub/Sub:\njob_events:job_id"]:::messaging
        PubSub -.->|Relay WebSockets| Gateway
        Gateway -.->|Stream Progress Events| BrowserUI
    end

    subgraph ReducePlane ["8. Autonomous Reduce & Streaming Packaging"]
        PubSub -->|Event: is_complete == true| GatherDaemon["daemon.py\n(Autonomous Gather Daemon)"]:::gather
        GatherDaemon -->|Acquire Lock: gather_lock:job_id| Stitcher["stitcher.py\n(FFmpeg Concat Assembler)"]:::gather
        S3Proc -->|Download .ts Segments| Stitcher
        Stitcher -->|Upload 5 Stitched MP4s| S3Final[(S3 Object Storage:\nfinal/job_id/*.mp4)]:::storage
        
        GatherDaemon -->|Generate Master & Variant Playlists| HLS["hls.py\n(RFC 8216 HLS Generator)"]:::gather
        HLS -->|Upload HLS Package| S3HLS[(S3 Object Storage:\nhls/job_id/)]:::storage
        
        GatherDaemon -->|Calibrate Historical Profile| Profiler["profiler.py\n(COVT Resource Profiler)"]:::gather
        Profiler -->|Update TTF Metrics| DBProfiles[(PostgreSQL:\ntranscode_profiles)]:::storage
        
        GatherDaemon -->|Single Batch Rollup Write| DBRollup[(PostgreSQL:\nvideo_jobs & chunks)]:::storage
        GatherDaemon -->|Broadcast job_completed| PubSub
    end

    classDef client fill:#3b82f6,stroke:#1d4ed8,color:#ffffff,stroke-width:2px;
    classDef script fill:#6366f1,stroke:#4338ca,color:#ffffff,stroke-width:2px;
    classDef intelligence fill:#8b5cf6,stroke:#6d28d9,color:#ffffff,stroke-width:2px;
    classDef storage fill:#059669,stroke:#047857,color:#ffffff,stroke-width:2px;
    classDef scatter fill:#d97706,stroke:#b45309,color:#ffffff,stroke-width:2px;
    classDef messaging fill:#ea580c,stroke:#c2410c,color:#ffffff,stroke-width:2px;
    classDef worker fill:#dc2626,stroke:#b91c1c,color:#ffffff,stroke-width:2px;
    classDef orchestration fill:#0284c7,stroke:#0369a1,color:#ffffff,stroke-width:2px;
    classDef gather fill:#10b981,stroke:#059669,color:#ffffff,stroke-width:2px;
```
</details>

---

## 3. End-to-End Control Flowchart

The following flowchart details the execution path, designating **Sequential**, **Parallel**, and **Async / Event-Driven** operations across the hot data path, cold control paths, and fault-tolerance branches:

![End-to-End Control Flowchart](docs/architecture/control_flow_diagram.png)

<details>
<summary><b>View Mermaid Source Code</b></summary>

```mermaid
flowchart TD
    classDef seqHot fill:#fee2e2,stroke:#ef4444,stroke-width:2px,color:#991b1b;
    classDef parHot fill:#ffedd5,stroke:#f97316,stroke-width:2px,color:#9a3412;
    classDef asyncHot fill:#fef3c7,stroke:#f59e0b,stroke-width:2px,color:#92400e;
    classDef coldPath fill:#f1f5f9,stroke:#64748b,stroke-width:2px,color:#334155;
    classDef faultPath fill:#fce7f3,stroke:#ec4899,stroke-width:2px,color:#9d174d;

    subgraph P1 ["Phase 1: Ingestion & Feature Extraction (Sequential)"]
        A1["run_server.py (FastAPI Gateway) or run_splitter.py"]:::seqHot
        A1 --> A2["storage.py: ensure_bucket_exists() & generate_job_id()"]:::seqHot
        A2 --> A3["extractor.py: extract_video_metadata() (FFprobe non-interactive)"]:::seqHot
        A3 --> A4["Compute Spatial-Temporal BPPF = bitrate / (width * height * fps)"]:::seqHot
    end

    subgraph P2 ["Phase 2: Decision Engine & Dynamic Slicing (Sequential)"]
        A4 --> B1["database.py: get_user_by_email() (SLA Entitlement Lookup)"]:::coldPath
        B1 --> B2["classifier.py: DecisionEngine.evaluate_video()"]:::seqHot
        B2 --> B3{"Mode Decision"}:::seqHot
        B3 -->|<=25s & <=1080p| B3A["Monolithic Direct Mode\n(Slicing overhead exceeds encode)"]:::coldPath
        B3 -->|High Res / 4K / Long Video| B3B["Micro-Chunk Scatter Selected"]:::seqHot
        B3B --> B4["Predict GOP: 2s / 5s / 10s\nPredict Workload Score (1-10)\nAssign Queue: Premium vs Free"]:::seqHot
        B4 --> B5["database.py: create_job() & log_metadata()"]:::coldPath
        B5 --> B6["slicer.py: slice_video()\n(FFmpeg -f segment -c copy -reset_timestamps 1)"]:::seqHot
        B6 --> B7["redis_state.py: init_job()\n(HSET job:job_id total_chunks, TTL=24h)"]:::seqHot
    end

    subgraph P3 ["Phase 3: S3 Staging & Task Dispatch (Sequential / Async)"]
        B7 --> C1["dispatcher.py: upload_chunks_to_s3() -> s3://raw/job_id/"]:::seqHot
        C1 --> C2["topology.py: setup_queue_topology() (Idempotent verify)"]:::coldPath
        C2 --> C3["dispatcher.py: dispatch_transcode_tasks()\n(Persistent JSON payloads with SLA headers)"]:::asyncHot
        C3 --> C4{"RabbitMQ:\nvideo_transcode_exchange"}:::asyncHot
        C4 -->|transcode.premium| C5[("premium_queue")]:::asyncHot
        C4 -->|transcode.free| C6[("free_queue")]:::asyncHot
    end

    subgraph P4 ["Phase 4: Predictive Remedial Provisioning (Async Loop)"]
        D1["provisioner.py: evaluate_and_scale() (Runs every 5s)"]:::asyncHot
        C5 & C6 -.->|Poll Queue Depths Qt| D1
        D1 --> D2["profiler.py: get_expected_chunk_duration()"]:::coldPath
        D1 --> D3["Calculate Expected Latency:\nE[L] = Qt * avg_time / (N * (1 - P_preempt))"]:::asyncHot
        D3 --> D4{"Latency > 70% SLA\nor Preempt > 40%?"}:::asyncHot
        D4 -->|Yes| D5["provisioner.py: scale_containers()\n(Docker Compose Scale Up / Failover)"]:::faultPath
        D4 -->|Idle 30s| D6["Consolidate to Baseline Replicas"]:::coldPath
    end

    subgraph P5 ["Phase 5: Distributed Parallel Transcoding (Parallel Execution)"]
        C5 --> E1["worker.py (On-Demand Worker Pool)"]:::parHot
        C6 --> E2["worker.py (Spot Worker Pool)"]:::parHot
        
        E2 --> F1{"chaos.py:\nTrigger Preemption?"}:::faultPath
        F1 -->|Graceful Notice| F2["basic_nack(requeue=True) & sys.exit(143)"]:::faultPath
        F1 -->|Hard Evaporation| F3["Sudden os._exit(137) (SIGKILL TCP Drop)"]:::faultPath
        F2 & F3 -.->|RabbitMQ Instant Redelivery| C6
        
        F1 -->|Normal Execution| E3["Download raw chunk into ephemeral /tmp"]:::parHot
        E1 --> E3
        E3 --> E4["transcoder.py: transcode_chunk_to_abr()"]:::parHot
        E4 --> E5["Render 5 Tiers: 1080p, 720p, 480p, 240p, 180p (.ts)"]:::parHot
        E5 --> E6["Upload .ts segments -> s3://processed/job_id/res/"]:::parHot
        E5 -.->|FFmpeg Crash / Corrupt| E_ERR["basic_nack(requeue=False) -> transcode_dlq"]:::faultPath
    end

    subgraph P6 ["Phase 6: Atomic Accounting & Live Event Bus (Async Sub-Millisecond)"]
        E6 --> H1["redis_state.py: record_chunk_complete()"]:::asyncHot
        H1 --> H2["HINCRBY job:job_id completed_chunks 1\n(Sub-millisecond memory op, zero SQL disk locks)"]:::asyncHot
        H1 --> H3["HSET timing hash & PUBLISH job_events:job_id"]:::asyncHot
        H1 --> H4["worker.py: channel.basic_ack()"]:::parHot
    end

    subgraph P7 ["Phase 7: Autonomous Reduce & HLS Assembly (Sequential / Async)"]
        H3 -->|is_complete == true| I1["daemon.py: start_daemon() (listen)"]:::asyncHot
        I1 --> I2["Acquire Lock: SET gather_lock:job_id NX EX 600"]:::asyncHot
        I2 --> I3["daemon.py: reduce_job()"]:::seqHot
        I3 --> I4["stitcher.py: stitch_all_renditions() (FFmpeg Concat MP4s)"]:::seqHot
        I4 --> I5["Upload final MP4s -> s3://final/job_id/"]:::seqHot
        
        I3 --> J1["hls.py: build_and_upload_hls_package()"]:::seqHot
        J1 --> J2["Generate index.m3u8 per tier & master.m3u8 playlist"]:::seqHot
        J2 --> J3["Upload HLS package -> s3://hls/job_id/"]:::seqHot
        
        I3 --> K1["profiler.py: record_job_profile() (COVT EMA TTF calibration)"]:::coldPath
        K1 --> K2["database.py: complete_job_rollup() (Single Batch execute_values)"]:::coldPath
        K2 --> K3["PUBLISH job_events:job_id {event: job_completed}"]:::asyncHot
        K3 --> K4["Relay to WebSocket -> Browser Client (Real-Time Playback Ready)"]:::asyncHot
    end
```
</details>

---

## 4. Web Dashboard & Headless REST/WebSocket API

SplitStream provides a production-grade, 100% decoupled architecture. Workloads can be executed via the **interactive web dashboard** or orchestrated headlessly via programmatic **REST and WebSocket APIs**.

### 4.1. Interactive Web Dashboard (`frontend/`)
- **Direct S3 Presigned Uploads:** Upload multi-GB media files directly to SeaweedFS S3 with real-time percentage progress bars.
- **Dynamic SLA Selector:** Switch between **Premium** (guaranteed dedicated on-demand pool) and **Free** (transient spot pool with simulated chaos preemption).
- **Live Cluster Telemetry Pills:** Real-time visibility into active workers, spot preemption events, queue backlogs, and running jobs.
- **Integrated HLS Video Player:** Instantly preview and playback multi-variant adaptive bitrate streams upon transcode completion.

### 4.2. Headless API Specifications
- **Interactive Swagger UI:** `http://localhost:8000/docs`
- **ReDoc Technical Schema:** `http://localhost:8000/redoc`
- **Comprehensive API Guide:** See [docs/guides/api_headless_guide.md](docs/guides/api_headless_guide.md)

| Endpoint | Method | Description |
| :--- | :---: | :--- |
| `/api/v1/jobs/request-upload` | `POST` | Generates presigned S3 upload URLs for direct client-to-storage uploads. |
| `/api/v1/jobs/trigger-s3` | `POST` | Triggers the ML decision engine and Scatter pipeline on an uploaded S3 object. |
| `/api/v1/jobs/{job_id}/status` | `GET` | Queries real-time Redis atomic progress, chunk counts, and playback URLs. |
| `/api/v1/jobs/sample` | `POST` | Dispatches an automated synthetic benchmark job for pipeline verification. |
| `/api/v1/telemetry/stats` | `GET` | Fetches system-wide health, worker pools, preemption rates, and queue depths. |
| `/api/v1/auth/login` | `POST` | Authenticates users and retrieves database-enforced SLA tiers. |
| `/api/v1/auth/tier` | `POST` | Dynamically updates a user's SLA tier between `free` and `premium`. |
| `/ws/jobs/{job_id}` | `WS` | Bi-directional WebSocket stream relaying Redis Pub/Sub events to client tabs. |

---

## 5. Pipeline Mechanics & Subsystem Operation

### 5.1. Spatial-Temporal Feature Extraction & BPPF
Rather than enforcing arbitrary chunk slices, SplitStream computes spatial-temporal video complexity via **Bits Per Pixel Frame ($\text{BPPF}$)**:
$$\text{BPPF} = \frac{\text{bitrate}}{\text{width} \times \text{height} \times \text{fps}}$$
- $\text{BPPF} < 0.08$ (Low motion, static backgrounds, talking heads): Slices into $10\text{s}$ chunks to maximize compression efficiency.
- $0.08 \le \text{BPPF} \le 0.16$ (Medium motion, general broadcast): Slices into $5\text{s}$ chunks.
- $\text{BPPF} > 0.16$ or $4\text{K}$ high-bitrate media: Slices into $2\text{s}$ chunks to prevent encoding stragglers and avoid worker execution timeouts.

### 5.2. Machine Learning Decision Engine
Trained on 5,000 empirical video profiles modeling transcoding latency vs. MapReduce coordination overhead ($t_{split} + t_{stitch} + t_{S3}$):
1. **Mode Classifier (`RandomForestClassifier`):** $99.9\%$ accuracy identifying whether a file should bypass slicing (`monolithic_direct`) or enter distributed processing (`micro_chunk_scatter`).
2. **Chunk Duration Classifier (`RandomForestClassifier`):** $96.8\%$ accuracy assigning optimal $2\text{s}$, $5\text{s}$, or $10\text{s}$ GOP duration.
3. **Workload Intensity Regressor (`RandomForestRegressor`):** Continuous compute score prediction ($R^2 = 0.9953$).

### 5.3. Dual-Tier Workload Segregation & Spot Preemption
RabbitMQ direct exchanges route workloads according to subscriber SLA tiers:
- **`transcode.premium` $\to$ `premium_queue`:** Consumed by dedicated On-Demand worker instances (`worker-ondemand`) with guaranteed completion QoS.
- **`transcode.free` $\to$ `free_queue`:** Consumed by transient Spot worker instances (`worker-spot`) operating at 50%–70% lower cloud cost.
- **Spot Preemption Fault Tolerance:** Spot workers incorporate Chaos Monkey testing simulating:
  - *Graceful Eviction Notice:* Container issues `basic_nack(requeue=True)` and cleanly terminates with status 143.
  - *Hard Node Evaporation:* Abrupt `SIGKILL` termination via `os._exit(137)`.
  - In both scenarios, RabbitMQ detects socket disconnects and instantly redelivers the unacknowledged chunk to surviving workers, ensuring **100% chunk recovery with zero data loss**.

### 5.4. Zero-Contention State Tracking & Consolidated Rollup
In high-throughput distributed pipelines, parallel workers issuing concurrent `UPDATE chunks ...` queries exhaust database connection pools and trigger severe Write-Ahead Log (WAL) lock contention:
- **Active Encoding Phase:** Workers perform memory-only atomic increments in Redis via `HINCRBY job:{job_id} completed_chunks 1` and push events to `job_events:{job_id}`.
- **Job Completion Phase:** Only when the atomic counter reaches 100% does the Gather Daemon execute a single batch query via `psycopg2.extras.execute_values()` to commit all chunk timings and mark the job completed in PostgreSQL.

### 5.5. Predictive Remedial Autoscaler
The autoscaling controller (`provisioner.py`) continuously applies $M/M/c$ queuing theory to prevent SLA violations:
$$E[L_{spot}] = \frac{Q_{spot}(t) \times \overline{T}_{chunk}}{N_{spot} \times (1 - P_{preempt})}$$
- If expected drain latency exceeds $70\%$ of the SLA deadline, the provisioner dynamically scales Spot worker replicas via Docker Compose CLI.
- If empirical preemption rate ($P_{preempt}$) exceeds $40\%$ or latency exceeds $90\%$ of budget, it provisions emergency On-Demand workers to prevent deadline misses.
- Consolidates workers back to baseline after 30 seconds of queue inactivity.

### 5.6. Autonomous Gather Daemon & Multi-Variant HLS Packaging
Upon receiving a 100% completion event on Redis Pub/Sub:
1. Acquires a distributed Redis mutex lock (`gather_lock:{job_id}`) with a 600-second TTL to prevent duplicate reduction.
2. Downloads all `.ts` segments from S3, sorts them numerically, and losslessly concatenates 5 full MP4 renditions via FFmpeg concat demuxer (`-c copy -bsf:a aac_adtstoasc`).
3. Generates RFC 8216 media playlists (`index.m3u8`) and a master multi-variant playlist (`master.m3u8`) with exact bandwidth, framerate, and codec specifications.
4. Calibrates historical Transcoding Time Factor ($TTF$) in PostgreSQL (`transcode_profiles`) using Exponential Moving Averages ($80\%/20\%$) to optimize future core allocations.

---

## 6. Execution Guide: Step-by-Step Instructions

### Step 1: System Requirements & Setup
1. **Operating System:** Windows, Linux, or macOS.
2. **Docker & Docker Compose:** Installed and running.
3. **FFmpeg & FFprobe:** Installed and accessible in your system `PATH`.
4. **Python 3.11+ Environment:**
   ```bash
   pip install -r src/deploy/requirements.txt
   pip install fastapi uvicorn websockets httpx pytest
   ```

---

### Step 2: Boot Cloud Infrastructure
Launch all backing services (RabbitMQ, SeaweedFS S3, Redis 7, PostgreSQL 16, and Worker containers):
```bash
docker compose up -d --build
```
Verify that all containers are healthy:
```bash
docker compose ps
```
Follow active worker transcode logs in a terminal:
```bash
docker compose logs -f worker-ondemand worker-spot
```

---

### Step 3: Start the Unified Server (Web UI + API Gateway + Daemons)
The unified entrypoint starts the **FastAPI gateway**, mounts the **Web Dashboard**, and boots the background **Gather Daemon** & **Predictive Autoscaler supervisor**:
```bash
python run_server.py
```
```text
==================================================
   SPLITSTREAM DISTRIBUTED PIPELINE GATEWAY       
   API & Web Dashboard: http://localhost:8000 
   WebSocket Event Bus: /ws/jobs/{job_id}         
==================================================
```

- **Interactive Web Dashboard:** Open [`http://localhost:8000`](http://localhost:8000) in your browser.
- **Interactive Swagger Docs:** Open [`http://localhost:8000/docs`](http://localhost:8000/docs).
- **SeaweedFS S3 Web Browser:** Open [`http://localhost:8888`](http://localhost:8888).
- **RabbitMQ Management Dashboard:** Open [`http://localhost:15672`](http://localhost:15672) (User: `myuser`, Password: `mypass`).

---

### Step 4: (Alternative) Headless CLI Pipeline Execution
If you prefer running batch jobs without the Web UI or API server, you can invoke the individual daemons and scatter runners directly:

```bash
# Terminal 1: Launch Gather Daemon
python run_gather.py

# Terminal 2: (Optional) Launch Autoscaler Monitor
python run_provisioner.py

# Terminal 3: Dispatch Premium Workload (On-Demand Pool)
# PowerShell:
$env:USER_EMAIL="alice@example.com"
python run_splitter.py storage/raw/input.mp4

# Linux / macOS:
USER_EMAIL="alice@example.com" python run_splitter.py storage/raw/input.mp4

# Terminal 3: Dispatch Free Workload (Spot Pool with Preemption Chaos)
# PowerShell:
$env:USER_EMAIL="bob@example.com"
python run_splitter.py storage/raw/input.mp4

# Linux / macOS:
USER_EMAIL="bob@example.com" python run_splitter.py storage/raw/input.mp4
```

---

### Step 5: Verify Deliverables & Pipeline State

#### 1. Inspect Assembled Video Deliverables
Final stitched MP4 renditions and HLS streaming playlists are saved in local storage and mirrored in S3:
```bash
storage/final/<job_id>/final_output_1080p.mp4
storage/final/<job_id>/final_output_720p.mp4
storage/final/<job_id>/final_output_480p.mp4
storage/final/<job_id>/final_output_240p.mp4
storage/final/<job_id>/final_output_180p.mp4
storage/final/<job_id>/hls/master.m3u8
```

#### 2. Query PostgreSQL Audit Records
Verify the completed job and all recorded micro-chunks in PostgreSQL:
```bash
docker exec -it local_postgres psql -U postgres -d splitstream_db -c "
SELECT j.job_id, u.email, j.sla_tier, j.processing_mode, j.status, 
       j.total_processing_time, j.output_s3_prefix, count(c.chunk_id) as chunks_recorded
FROM video_jobs j
LEFT JOIN users u ON j.user_id = u.user_id
LEFT JOIN chunks c ON j.job_id = c.job_id
GROUP BY j.job_id, u.email, j.sla_tier, j.processing_mode, j.status, j.total_processing_time, j.output_s3_prefix
ORDER BY j.created_at DESC LIMIT 1;
"
```

---

### Step 6: Run Automated Test Suites
SplitStream includes unit tests, media probe tests, and full API endpoint suites:

```bash
# Run core unit and integration tests (isolated, no external services required):
pytest tests/test_refactored_modules.py tests/test_media_probe.py -v

# Run full API endpoint tests (with Docker containers running):
pytest tests/test_api_endpoints.py -v
```

---

### Step 7: Clean Reset Between Runs
To stop all containers and wipe ephemeral volume states:
```bash
docker compose down -v
```
Re-run `docker compose up -d` to restart with clean database and storage instances.

---

## 7. Repository Structure

```text
SplitStream/
├── docs/                                  # Organized documentation hub
│   ├── architecture/                      # Architectural designs, topologies & Mermaid vectors
│   │   ├── SplitStream System Design.png
│   │   ├── control_flow_diagram.{mmd,png,svg}
│   │   └── topology_diagram.{mmd,png,svg}
│   ├── guides/                            # System specifications & developer manuals
│   │   ├── Project Spec.md                # Core problem definition & research novelty
│   │   └── api_headless_guide.md          # REST/WebSocket integration & schema documentation
│   ├── research/                          # Academic literature reviews & paper analyses
│   │   ├── Paper Review.md                # Detailed reviews of foundational distributed systems
│   │   └── Research Papers.md             # Theoretical takeaway matrices
│   ├── snapshots/                         # Development milestones & engineering progress logs
│   │   ├── Project_Analysis_Snapshot_07102026.md
│   │   ├── Project_Analysis_Snapshot_08102026.md
│   │   ├── Project_Analysis_Snapshot_22102026.md
│   │   └── Project_Analysis_Snapshot_23102026_Final.md
│   └── synopsis/                          # Semester 7 Capstone Project academic deliverables
│       ├── SplitStream SYNOPSIS Final.pdf
│       ├── SplitStream SYNOPSIS Final.docx
│       └── project_synopsis_content.md
├── frontend/                              # Neobrutalist Web Dashboard
│   ├── app.js                             # Reactive state manager, WebSocket client, S3 uploader
│   ├── index.html                         # Single-page application interface
│   └── style.css                          # Custom CSS design system
├── ppt/                                   # Project evaluation presentations
│   ├── Splitstream_Review-1.pptx
│   └── literature review.pptx
├── research papers/                       # 15 Academic reference PDFs (Jiang et al., MapReduce, etc.)
├── src/                                   # Core pipeline implementation
│   ├── api/                               # FastAPI gateway service
│   │   ├── routes/                        # REST routes (auth, jobs, media, telemetry)
│   │   ├── main.py                        # FastAPI application & static mount
│   │   └── websockets.py                  # Real-time WebSocket connection manager
│   ├── core/                              # Base infrastructure adapters
│   │   ├── config.py                      # Environment configurations
│   │   ├── database.py                    # PostgreSQL connection pooling & models
│   │   ├── redis_state.py                 # Atomic progress accounting & pub/sub
│   │   └── storage.py                     # S3 / SeaweedFS storage client
│   ├── deploy/                            # Deployment manifests & container configs
│   │   ├── Dockerfile.worker              # Worker image with FFmpeg
│   │   ├── docker-compose.yaml            # Backing services deployment
│   │   ├── init.sql                       # PostgreSQL schema & initial seed data
│   │   └── requirements.txt               # Python package dependencies
│   ├── gather/                            # Reduce phase: stitching & packaging
│   │   ├── daemon.py                      # Redis Pub/Sub listener daemon
│   │   ├── hls.py                         # RFC 8216 multi-variant HLS generator
│   │   ├── profiler.py                    # Historical TTF profile calibrator
│   │   └── stitcher.py                    # FFmpeg lossless concat assembler
│   ├── intelligence/                      # Machine learning decision plane
│   │   ├── classifier.py                  # Scikit-Learn Random Forest decision models
│   │   ├── dataset_generator.py           # Empirical transcode profile generator
│   │   └── extractor.py                   # FFprobe BPPF spatial-temporal density analyzer
│   ├── messaging/                         # Message broker orchestration
│   │   └── topology.py                    # RabbitMQ exchanges, DLQ, and SLA queue topologies
│   ├── orchestration/                     # Predictive autoscaling & supervisor
│   │   ├── provisioner.py                 # M/M/c queuing autoscaler
│   │   └── supervisor.py                  # Multi-threaded platform daemon supervisor
│   ├── scatter/                           # Scatter phase: slicing & task dispatch
│   │   ├── dispatcher.py                  # Micro-chunk AMQP task publisher
│   │   ├── slicer.py                      # FFmpeg GOP keyframe segmenter
│   │   └── splitter.py                    # Scatter pipeline coordinator
│   └── worker/                            # Transcoder node implementation
│       ├── chaos.py                       # Spot preemption Chaos Monkey simulation
│       ├── transcoder.py                  # FFmpeg 5-tier ABR renditions
│       └── worker.py                      # AMQP consumer worker loop
├── storage/                               # Local storage volume directories (.gitkeep)
├── tests/                                 # Automated test suites
│   ├── test_refactored_modules.py         # Unit tests for core subsystems
│   ├── test_media_probe.py                # Media probe & feature extraction tests
│   └── test_api_endpoints.py              # REST API & WebSocket endpoint tests
├── docker-compose.yaml                    # Multi-container orchestration specification
├── run_server.py                          # Unified server runner (Web Dashboard + API Gateway)
├── run_gather.py                          # Standalone gather daemon CLI runner
├── run_provisioner.py                     # Standalone autoscaler CLI runner
├── run_splitter.py                        # Standalone scatter pipeline CLI runner
├── run_merger.py                          # Standalone concatenation CLI runner
└── README.md                              # Master project overview & guide
```
