## SplitStream
**Subtitle:** An Intelligent, Cost-Aware Distributed Media Pipeline

## 1. Executive Summary & Problem Definition

In the modern web ecosystem, platforms must process massive volumes of user-generated video—converting raw media into multiple resolutions and bitrates (transcoding) to support diverse devices. However, traditional media processing on standard cloud infrastructure faces two critical bottlenecks:

1. **The Hardware Limit:** Processing a monolithic, high-resolution video file synchronously routinely exhausts serverless compute limits (e.g., AWS Lambda’s 15-minute timeout cap), resulting in inevitable system crashes and lost tasks.
2. **Unsustainable OpEx:** Routing all media workloads through premium, high-speed compute instances—regardless of the user's priority level—results in heavily inflated operational expenditure (OpEx). Existing SaaS solutions (like AWS MediaConvert) operate as expensive "black boxes," locking startups out of cost-saving infrastructure optimizations.

**The Need:** There is a critical need for an open-source, deployable architecture that bypasses hardware execution limits while dynamically routing workloads to cost-optimal cloud infrastructure based on Service Level Agreements (SLA).

## 2. Proposed Architecture (The Solution)

SplitStream is a distributed systems architecture designed to optimize cloud economics for media processing. It operates through three core mechanisms:

* **Phase 1: Intelligent Metadata Classification**
Instead of processing every video identically, the Gateway API uses `FFprobe` to instantly extract media metadata (Bitrate, FPS, Resolution, Duration). A lightweight Machine Learning model (Random Forest) evaluates these features to predict the computational complexity of the file and determines the optimal chunking strategy.
* **Phase 2: MapReduce Micro-Chunking (Scatter)**
To bypass serverless timeouts, heavy files are shattered into discrete, 10-second micro-chunks at the nearest keyframe. This ensures no single computing task ever hits a hardware time limit.
* **Phase 3: SLA-Aware Dynamic Routing**
The system evaluates the end-user's tier. **Premium** workloads are routed to high-speed, synchronous serverless functions for instant parallel execution. **Free-tier** workloads are offloaded into an asynchronous RabbitMQ message queue, where stateless worker nodes running on highly discounted Cloud Spot Instances process them sequentially.

## 3. Research Contribution & Novelty

While MapReduce is an established paradigm used by giants like Netflix, their proprietary systems optimize purely for absolute quality on custom hardware.

SplitStream introduces a novel contribution by bridging **Adaptive Video Chunking** with **Cloud Infrastructure Arbitrage**. We are not building a consumer platform; we are building an infrastructure framework. Our research will benchmark the processing latency and simulated infrastructure cost of a static monolithic pipeline versus our ML-routed MapReduce pipeline, proving a theoretical OpEx reduction of up to 70% for budget-constrained companies.

## 4. Technical Stack & Feasibility

To ensure zero financial risk and robust local testing, the entire architecture will be built using open-source tools and simulated locally via Docker containerization before any cloud deployment.

* **Client & Gateway:** React (Frontend UI), Node.js / Express (API Orchestrator).
* **Storage Layer:** MinIO (Local open-source twin for AWS S3).
* **Message Broker:** RabbitMQ (Task queueing and fault tolerance via Message Acknowledgment).
* **Worker Nodes:** Python scripts wrapped around the FFmpeg CLI, containerized via Docker to simulate scalable cloud workers (Lambda vs. Spot Instances).
* **Decision Engine:** Scikit-learn (Lightweight tabular ML classification).

## 5. System Fault Tolerance

Because Cloud Spot Instances are volatile and can be reclaimed by providers with minimal warning, SplitStream is designed to be highly resilient. By utilizing RabbitMQ's Message Acknowledgment (ACK) protocols, if a Spot Worker crashes mid-transcode, the queue instantly reassigns that specific 10-second micro-chunk to a surviving worker, preventing data loss and ensuring absolute system reliability.
