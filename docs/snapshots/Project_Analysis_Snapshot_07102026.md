# SplitStream: Comprehensive Project Analysis Snapshot
**Date:** October 7, 2026  
**Project:** SplitStream — An Intelligent, Cost-Aware Distributed Media Pipeline  
**Institution:** Department of Information Technology, Datta Meghe College of Engineering, University of Mumbai  
**Team:** Vaishnavi Jamkhandi, Dhruv Kadam, Anish Shinde, Sandesh Rane  
**Project Guide:** Dr. Vidya Kubde  

---

## 1. Executive Summary & Context

SplitStream is a distributed cloud media transcoding pipeline designed to address two acute bottlenecks in modern video infrastructure:
1. **Hardware Execution Limits:** Processing large, high-resolution (4K/8K) media files sequentially exhausts serverless execution caps (e.g., AWS Lambda's 15-minute timeout), leading to worker crashes, lost progress, and out-of-memory errors.
2. **Unsustainable Operational Expenditure (OpEx):** Indiscriminately running all transcoding jobs on premium, high-speed On-Demand instances results in exorbitant cloud bills. Commercial SaaS offerings (such as AWS Elemental MediaConvert) operate as costly black boxes without fine-grained infrastructure cost arbitrage.

SplitStream bridges **GOP-aligned video micro-chunking (MapReduce)** with **SLA-aware cloud infrastructure arbitrage (Spot vs. On-Demand instances)** to achieve an estimated 3×–5× turnaround speedup and up to 50%–70% infrastructure cost savings.

### Timeline Context & Milestone State
- **Mid-July 2026 (July 14–15):** Initial experimental phase. Created foundational prototypes in `src/`:
  - `src/no-tool`: Local multithreaded FFmpeg pipeline.
  - `src/base`: RabbitMQ message queue, fair dispatch, and Dead Letter Queue (DLQ) experiments.
  - `src/containerized`: Dockerized Python worker with reconnect loop.
  - `src/mapreduce_local`: Core local MVP tying together RabbitMQ, containerized worker with FFmpeg, bind-mounted storage, 5-tier ABR chunking, and concatenation merger.
- **End of August – Early September 2026 (Aug 31 – Sep 11):** Project specifications ([Project Spec.md](file:///c:/Users/Anish/Desktop/Splitstream/docs/guides/Project%20Spec.md)), comprehensive literature review ([Paper Review.md](file:///c:/Users/Anish/Desktop/Splitstream/docs/research/Paper%20Review.md), [Research Papers.md](file:///c:/Users/Anish/Desktop/Splitstream/docs/research/Research%20Papers.md)), and the BE Semester 7 **Review 1 Presentation** ([Splitstream_Review-1.pptx](file:///c:/Users/Anish/Desktop/Splitstream/ppt/Splitstream_Review-1.pptx)).
- **October 7, 2026 (Today):** Resuming the project. Updated architecture diagram finalized in [SplitStream System Design.png](file:///c:/Users/Anish/Desktop/Splitstream/docs/architecture/SplitStream%20System%20Design.png). The local MVP is functionally validated on synthetic media chunks, but needs to evolve into the complete decoupled, database-backed, dual-tier system outlined in the system design.

---

## 2. Research & Academic Foundation

The project is grounded in 9 research papers located in [`research papers/`](file:///c:/Users/Anish/Desktop/Splitstream/research%20papers). These papers provide the theoretical justification for every major architectural choice:

| Research Paper | Direct Architectural Justification |
| :--- | :--- |
| **Dean & Ghemawat (2004)**<br>_Google MapReduce_ | **MapReduce Paradigm:** Scatter (Map chunking) and Gather (Reduce stitching) with built-in task rescheduling, worker fault handling, and deterministic keyframe assembly. |
| **Jiang et al. (2019)**<br>_Scalable Video Transcoding in Public Clouds (CCGRID)_ | **Decoupling Control Plane from Data Plane:** Proves database polling creates a crippling I/O bottleneck at ~1,000 vCPUs. Introducing RabbitMQ message queues enables linear scaling to 10,100+ cores. |
| **Li et al. (2018)**<br>_Cost-Efficient On-Demand Video Transcoding (IEEE TPDS)_ | **Heterogeneous Cloud Provisioning & CVS2:** Priority allocation, startup segment prioritization, and dynamic Spot vs On-Demand VM routing to cut OpEx by up to 85%. |
| **Zakerinasab & Wang (2015)**<br>_Does Chunk Size Matter? (IEEE IWQoS)_ | **Chunk Size Dynamics:** Proves optimal chunk size depends on motion and visual similarity; motivates dynamic/adaptive keyframe chunking rather than arbitrary fixed slices. |
| **Chen et al. (2016)**<br>_Parallel Video Transcoding Using Hadoop MapReduce_ | **Storage/Compute Decoupling:** Replaces heavy distributed filesystem (HDFS) overhead with shared object storage + metadata coordination. |
| **Moina-Rivera et al. (2024)**<br>_Cloud Media Video Encoding Survey (MTA)_ | **Modern Cloud Media Review:** Documents the transition from VMs to containerized and serverless microservices, and highlights that serverless hits strict execution time caps. |
| **Grois et al. (2016)** / **Li et al.**<br>_Codec Comparison & Fundamentals_ | **Codec Computational Complexity:** Justifies the multi-bitrate ladder (1080p down to 180p) and keyframe GOP structure requirements. |

---

## 3. End-State Architecture Blueprint

Based on [Project Spec.md](file:///c:/Users/Anish/Desktop/Splitstream/docs/guides/Project%20Spec.md), [Splitstream_Review-1.pptx](file:///c:/Users/Anish/Desktop/Splitstream/ppt/Splitstream_Review-1.pptx), and [SplitStream System Design.png](file:///c:/Users/Anish/Desktop/Splitstream/docs/architecture/SplitStream%20System%20Design.png), the target system comprises 7 modular subsystems:

```mermaid
flowchart TD
    Client([Client / Web UI]) -->|1. Upload Video| Gateway[API Gateway / Ingestion API]
    Gateway -->|2. Store Raw Video| MinIO[(Object Storage / MinIO S3)]
    Gateway -->|3. Extract Metadata & Log Job| PG[(Relational DB / PostgreSQL)]
    Gateway -->|4. Metadata Payload| DecisionEngine{Decision Engine\nTabular ML / Heuristics}
    
    DecisionEngine -->|Small Video & Premium Tier| Lambda[Direct Transcoding / Serverless]
    DecisionEngine -->|Large Video / Compute Heavy| Scatter[Scatter Service\nGOP Keyframe Splitter]
    
    Scatter -->|Store Micro-Chunks| MinIO
    Scatter -->|Log Chunks| PG
    
    Scatter -->|Premium Workload| PremQ[RabbitMQ: Premium Queue]
    Scatter -->|Free-Tier Workload| FreeQ[RabbitMQ: Free Queue]
    
    PremQ -->|Chunk Tasks| ECSWorkers[Dedicated Workers / ECS]
    FreeQ -->|Chunk Tasks| SpotWorkers[Spot Workers / Preemptible VMs]
    
    ECSWorkers -->|Upload .ts Chunks| MinIO
    SpotWorkers -->|Upload .ts Chunks| MinIO
    
    ECSWorkers -->|Process ACK| PremQ
    SpotWorkers -->|Process ACK / NACK on eviction| FreeQ
    SpotWorkers -.->|Poison Pill / Failure| DLQ[Dead Letter Queue]
    
    ECSWorkers & SpotWorkers -->|Task Done Event| Redis[(Redis Pub/Sub)]
    Redis -->|Live Progress WebSockets| Client
    
    MinIO -.->|All Chunks Completed| Gather[Gather Service / Reduce Phase]
    Gather -->|Concatenate & Build HLS Manifests| FinalStorage[(MinIO / Final Renditions)]
    Gather -->|Update Finished Status & Paths| PG
    FinalStorage -->|Stream 1080p, 720p, 480p, 240p| Client
```

### Key Data Entities (PostgreSQL Schema)
- **`Users`**: `user_id`, `user_email`, `user_subscription` (Free vs. Premium), `user_created`
- **`Video_Jobs`**: `job_id`, `user_id`, `status` (`queued`, `processing`, `completed`, `failed`), `created_at`, `finished_at`, `original_file_path`, `output_file_path`, `processing_mode`
- **`Video_Metadata`**: `job_id`, `duration`, `bitrate`, `codec`, `resolution`, `fps`, `file_size`
- **`Chunks`**: `chunk_id`, `job_id`, `chunk_number`, `status`, `worker_id`, `processing_time`

---

## 4. Deep Dive: Codebase Audit & Progression

The [`src/`](file:///c:/Users/Anish/Desktop/Splitstream/src) directory documents the iterative development of the local prototype:

### 4.1. Iteration 1: `src/no-tool` (Single-Node In-Memory Baseline)
- **Primary File:** [pipeline.py](file:///c:/Users/Anish/Desktop/Splitstream/src/no-tool/pipeline.py)
- **Architecture:** Standalone Python script using Python's standard library `ThreadPoolExecutor(max_workers=4)`.
- **How It Works:**
  1. `split_video()`: Invokes `ffmpeg -i input.mp4 -f segment -segment_time 2 -c copy -reset_timestamps 1 chunks/chunk_%03d.mp4`.
  2. `process_chunk()`: Encodes each chunk into 5 resolutions (`1080p`, `720p`, `480p`, `240p`, `180p`) using `scale={res},fps=30`, `libx264`, `-crf`, and output container `.ts`.
  3. `merge_chunks()`: Collects all `.ts` segments per resolution, writes a `concat_list.txt`, and merges them using `ffmpeg -f concat -safe 0 -c copy -bsf:a aac_adtstoasc final/final_output_{res}.mp4`.
- **Significance:** Proved that segmenting to `.ts` micro-chunks and concatenating without transcoding overhead produces zero audio-video drift.
- **Limitations:** Monolithic script; cannot scale horizontally across multiple machines; no message broker; no fault isolation.

### 4.2. Iteration 2: `src/base` (Messaging & Fault-Tolerance Primitives)
- **Primary Files:** [docker-compose.yaml](file:///c:/Users/Anish/Desktop/Splitstream/src/base/docker-compose.yaml), [send.py](file:///c:/Users/Anish/Desktop/Splitstream/src/base/send.py), [worker.py](file:///c:/Users/Anish/Desktop/Splitstream/src/base/worker.py), [send_dlq.py](file:///c:/Users/Anish/Desktop/Splitstream/src/base/send_dlq.py), [worker_dlq.py](file:///c:/Users/Anish/Desktop/Splitstream/src/base/worker_dlq.py)
- **Architecture:** Host Python scripts interfacing with a containerized RabbitMQ (`rabbitmq:4.0-management`).
- **Key Mechanics Tested:**
  - `durable=True` & `pika.DeliveryMode.Persistent` for message durability.
  - `channel.basic_qos(prefetch_count=1)` for fair load dispatch across heterogeneous workers.
  - Manual ACKs (`basic_ack`) vs. automatic acknowledgments.
  - Dead Letter Exchange (`dlx_exchange`) and DLQ (`dead_letter_queue`) using `x-dead-letter-exchange` and `basic_nack(requeue=False)` to catch unprocessable tasks.

### 4.3. Iteration 3: `src/containerized` (Container-to-Container AMQP Networking)
- **Primary Files:** [docker-compose.yaml](file:///c:/Users/Anish/Desktop/Splitstream/src/containerized/docker-compose.yaml), [Dockerfile](file:///c:/Users/Anish/Desktop/Splitstream/src/containerized/Dockerfile), [worker.py](file:///c:/Users/Anish/Desktop/Splitstream/src/containerized/worker.py), [send_heavy.py](file:///c:/Users/Anish/Desktop/Splitstream/src/containerized/send_heavy.py)
- **Architecture:** Fully containerized worker communicating with RabbitMQ over Docker bridge network (`host: "rabbitmq"`).
- **Key Mechanics Tested:**
  - Robust AMQP connection retry loop (`while not connection: try... except pika.exceptions.AMQPConnectionError`).
  - Worker identification using container hostname (`os.getenv('HOSTNAME')`).
  - Batch queuing of 20 tasks via `send_heavy.py` to evaluate container queue consumption.

### 4.4. Iteration 4: `src/mapreduce_local` (The Flagship Local MVP)
- **Primary Files:**
  - [docker-compose.yaml](file:///c:/Users/Anish/Desktop/Splitstream/src/mapreduce_local/docker-compose.yaml): Deploys RabbitMQ with diagnostic health checks and worker service.
  - [Dockerfile.worker](file:///c:/Users/Anish/Desktop/Splitstream/src/mapreduce_local/Dockerfile.worker): Python 3.13-slim + FFmpeg + Pika.
  - [splitter.py](file:///c:/Users/Anish/Desktop/Splitstream/src/mapreduce_local/splitter.py): Scatter producer.
  - [worker.py](file:///c:/Users/Anish/Desktop/Splitstream/src/mapreduce_local/worker.py): Transcode consumer.
  - [merger.py](file:///c:/Users/Anish/Desktop/Splitstream/src/mapreduce_local/merger.py): Gather reducer.
- **End-to-End Execution Flow:**
  1. `splitter.py` takes a 162 MB input file (`storage/raw/input.mp4`), segments it into 42 chunks of 2 seconds each (`chunk_000.mp4` to `chunk_041.mp4`).
  2. Publishes 42 JSON task payloads to RabbitMQ's `transcode_queue` containing target specifications for 5 resolutions (`1080p`, `720p`, `480p`, `240p`, `180p`) with discrete CRF values.
  3. The containerized worker consumes chunk tasks, executes FFmpeg scaling and transcoding into MPEG-TS format with fixed timescale (`90000`) and audio resampling (`48000 Hz AAC`).
  4. If all 5 resolutions succeed, it issues `basic_ack`; if any fail, it issues `basic_nack(requeue=False)` to prevent head-of-line blocking.
  5. `merger.py` sorts completed `.ts` chunks by index, generates `concat_list_{res}.txt`, and stitches them into full `final_output_{res}.mp4` files.
- **Archived Experiments:**
  - `.working_archive_to_720p`: Initial single-resolution test.
  - `.working_archive_to_240p&720p`: Dual-resolution ladder test.
  - `.workin_archive_all_for_1worker`: Full 5-resolution ladder test.

---

## 5. Comprehensive Gap Analysis: Implemented vs. Target

| Architectural Component | Target Design (System Spec & Blueprint) | Current State (`src/mapreduce_local`) | Implementation Gap |
| :--- | :--- | :--- | :--- |
| **API & Ingestion** | REST API / FastAPI Gateway for video upload, job creation, and SLA tagging | Manual CLI execution (`python splitter.py`) | **High:** No HTTP API gateway exists |
| **Storage Layer** | MinIO / S3 distributed object storage (bypasses filesystem coupling) | Host-mounted bind volume (`./storage:/storage`) | **High:** Cannot scale across multiple physical nodes without S3 API |
| **State & Persistence** | PostgreSQL tracking `Users`, `Video_Jobs`, `Metadata`, and `Chunks` | Ephemeral local disk folders (`chunks/`, `processed/`, `final/`) | **High:** Zero database tracking or job recovery state |
| **Metadata & ML Decision** | FFprobe metadata extraction + Random Forest complexity classification | Fixed 2-second chunking; hardcoded resolutions | **High:** Decision engine is completely missing |
| **Dual-Tier Queueing** | `premium_queue` (Dedicated/ECS) vs. `free_queue` (Spot workers) | Single `transcode_queue` | **Medium:** Need dual queue topology & worker tags |
| **Fault Tolerance Simulation** | Spot worker preemption/eviction simulation + automated re-queueing | Tested DLQ in isolation (`src/base`), basic NACK in worker | **Medium:** No simulated worker preemption test harness |
| **Gather Automation** | Automated Reduce service triggered when 100% chunks finish | Manual execution of `merger.py` from CLI | **Medium:** Gatherer must listen for job completion event |
| **Streaming Delivery** | Adaptive Bitrate HLS manifest (`.m3u8` master & variant playlists) | Raw MP4 files (`final_output_{res}.mp4`) | **Medium:** Modern players require HLS/DASH manifests |
| **Live Updates & UI** | Redis Pub/Sub + WebSockets for real-time client UI progress | Worker prints to `stdout` in console | **Low-Medium:** No WebSocket or Redis pub/sub layer |
| **Benchmarking Suite** | Empirical comparison: Monolithic vs. SplitStream (Latency & Simulated Cost) | Manual wall-clock printouts | **High:** No automated benchmark scripts or graphs |

---

## 6. Strategic Roadmap & Action Plan

```mermaid
gantt
    title SplitStream Implementation Roadmap
    dateFormat  YYYY-MM-DD
    section Phase 1: Decoupling & Storage
    MinIO S3 Integration & Docker Compose Expansion :milestone, 2026-10-08, 1d
    MinIO Upload/Download Helper in Worker & Splitter :active, 2026-10-08, 2d
    section Phase 2: Metadata & Database
    PostgreSQL Schema & SQLAlchemy Setup             :2026-10-10, 2d
    FFprobe Metadata Extractor & Job Logger          :2026-10-12, 1d
    Random Forest Complexity Classifier (Decision)  :2026-10-13, 2d
    section Phase 3: Dual-Tier & Orchestration
    Dual-Tier RabbitMQ (Premium vs Free Queues)      :2026-10-15, 2d
    Automated Event-Driven Gather Service            :2026-10-17, 2d
    Spot Worker Chaos/Preemption Simulation Script   :2026-10-19, 1d
    section Phase 4: API, Streaming & Live UI
    FastAPI Gateway + HLS Manifest Generator         :2026-10-20, 2d
    Redis Pub/Sub + WebSocket Progress Streaming     :2026-10-22, 2d
    React / Minimal Dashboard UI                     :2026-10-24, 2d
    section Phase 5: Evaluation & Benchmarks
    Monolithic vs SplitStream Benchmark Harness      :2026-10-26, 2d
    Cost-Savings Simulation & Final Report Data      :2026-10-28, 2d
```

### Milestone 1: Distributed Decoupling via MinIO (Target: Immediate)
1. Add MinIO service to `docker-compose.yaml` (MinIO server + console on ports 9000 & 9001).
2. Replace local file paths in `splitter.py` and `worker.py` with MinIO S3 SDK (`boto3` / `minio-py`):
   - Splitter uploads micro-chunks directly to `s3://splitstream-raw/job_id/chunk_*.mp4`.
   - Worker streams/downloads chunk from MinIO, encodes, and uploads `.ts` outputs to `s3://splitstream-processed/job_id/...`.
3. Eliminate host bind mounts (`./storage`) to achieve true worker statelessness.

### Milestone 2: PostgreSQL State Engine & Decision Engine
1. Spin up PostgreSQL container in `docker-compose.yaml`.
2. Implement relational schema (`Users`, `Video_Jobs`, `Video_Metadata`, `Chunks`).
3. Build **Phase 1 Decision Engine**:
   - `extractor.py`: Runs `ffprobe -v quiet -print_format json -show_format -show_streams` to pull bitrate, duration, FPS, and resolution.
   - `classifier.py`: Trains a lightweight Random Forest model (using Scikit-Learn on synthetic/sample video profiles) to assign compute score and determine dynamic chunk duration (e.g., 2s vs. 6s vs. 10s based on motion/bitrate) and routing policy.

### Milestone 3: Dual-Tier Scheduling & Automated Gather Service
1. Configure RabbitMQ exchanges:
   - `premium_queue`: Handled by high-priority workers.
   - `free_queue`: Handled by simulated Spot workers.
2. Spot Preemption Fault-Tolerance Test:
   - Implement a chaotic worker wrapper that randomly terminates worker containers or sends `basic_nack` to verify automatic reassignment to surviving workers.
3. Event-Driven Gather Service:
   - Workers emit a `chunk_completed` event or update PostgreSQL.
   - When chunk count reaches 100%, Gather Service triggers automatically, downloads `.ts` chunks from MinIO, concatenates them, generates HLS `.m3u8` playlists alongside MP4s, and updates job status to `completed`.

### Milestone 4: API Gateway, Live WebSockets & Client Dashboard
1. Implement FastAPI Gateway:
   - `POST /api/videos/upload`: Multipart video upload + tier header (`premium` / `free`).
   - `GET /api/videos/:id/status`: Poll job status.
   - `WS /ws/jobs/:id`: Real-time chunk completion stream.
2. Redis Pub/Sub: Worker completion notifications push to Redis channel, broadcast over WebSockets.
3. Lightweight React or Vanilla Web Dashboard displaying live visual progress of each chunk on a MapReduce grid.

### Milestone 5: Empirical Benchmarking & Academic Paper Deliverables
1. Build an automated benchmarking script comparing:
   - **Baseline 1:** Monolithic sequential FFmpeg encoding (1 machine, full video, 5 resolutions).
   - **Baseline 2:** Static unmanaged parallel encoding.
   - **SplitStream:** Dynamic ML-routed MapReduce pipeline with 2, 4, and 8 worker containers.
2. Collect empirical metrics:
   - Total pipeline makespan (latency).
   - CPU utilization across cores.
   - Simulated AWS EC2 billing cost (comparing `c5.xlarge` On-Demand rates vs. Spot rates).
3. Generate graphs (Speedup factor, Cost reduction curve) to fulfill the experimental commitments made in the Review 1 presentation.
