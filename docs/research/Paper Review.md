## Scalable Video Transcoding in Public Clouds

## The problem:
- Older systems utilized a central database for all of its workflow from video storage to  video fetching to video status updates 
- Stateless worker nodes constantly polled the central database to grab a video with a PENDING status and keep updating its status from PROCESSING to finally UPDATED
- This leads to a I/O bottleneck at a certain limit (1000 vCPU in paper), as every single file requires multiple database R/W operation which overwhelmed the database due to its sheer volume. The CPU was rather idle but the I/O wait time for the R/W operations was the main issue.

## The solution:
- The authors realised that the current implementation was more similar to an OLTP server instead of a media processing pipeline
- They implemented a seperate data handling method called Message Queues between the database and the workers
- Now the videos would get stored in database, but would get queued as a job in the message queue for workers to grab
- After completion of process the worker updates the queue with an ack which then updates the database in batches

Conclusion:
After moving to a Producer/Consumer Model the authors observed that the system could handle 10,100+ vCPU cores (horizontal scaling) without any performance issues. Thus implementing the principle of architectural decoupling (delegation of responsibilities) of the control plane from the data plane ensures the system remains scalable 

---
### MapReduce: Simplified Data Processing on Large Clusters

#### **The problem:**

- Developers at Google frequently needed to process multi-terabyte datasets (crawled web documents, search query logs, graph structures) across hundreds or thousands of commodity machines.
- Although computations like term-frequency counting and inverted indexing were conceptually simple, the application code became dominated by complex boilerplate to manage distributed mechanics.
- Programmers had to manually write ad-hoc distributed code for partitioning input data, scheduling across nodes, balancing cluster load, handling frequent hardware crashes, and managing inter-machine network traffic.

#### **The solution:**

- The authors introduced an abstraction inspired by functional programming primitives: **Map** (transforms an input key/value pair into intermediate pairs) and **Reduce** (merges all values sharing an intermediate key).
- Under-the-hood distributed runtime: Developers implement only the Map and Reduce logic, while the runtime library automatically handles data splitting, master/worker task coordination, and dynamic scheduling.
- **Transparent Fault Tolerance & Determinism:** Master periodically pings workers; failed workers have their in-progress and locally saved Map tasks rescheduled to other machines. Atomic file renames ensure that distributed executions produce deterministic output equivalent to a non-faulting sequential run.
- **Architectural Optimizations for Physical Realities:**
    - _Locality-Aware Scheduling:_ Schedules Map tasks directly on machines containing local copies of the input 64 MB GFS blocks, conserving scarce cluster network bandwidth.
    - _Combiner Functions:_ Merges intermediate values on Map nodes prior to network transmission, reducing shuffle overhead.
    - _Backup Tasks:_ Re-schedules duplicate executions of remaining in-progress tasks near job completion, eliminating the long-tail latency of slow "straggler" nodes.

#### **Conclusion:**

By restricting the programming interface to strict functional primitives, MapReduce **decouples user business logic from distributed systems engineering**. This allows developers with no distributed systems background to safely harness thousands of commodity nodes. The architecture proved that automatic parallelization and transparent fault tolerance could scale to thousands of machines processing petabytes daily, setting the foundational execution paradigm for the next two decades of distributed computing.

---

###  Parallel Video Transcoding Using Hadoop MapReduce

_(Mingang Chen, Wenjie Chen, Zhenyu Liu, & Lizhi Cai, 2016)_

#### **The problem:**

- Modern Content Distribution Networks (CDNs) must adapt high-definition video content to heterogeneous playback devices (varying CPU, resolutions, codecs, and bitrates) under unpredictable network conditions.
- Single-machine transcoding cannot handle high-definition or large-scale media volumes within reasonable time limits.
- When migrating video transcoding to distributed Hadoop clusters, native **Hadoop Distributed File System (HDFS) incurs massive disk I/O and network replication overheads** for multi-gigabyte media streams.
- Furthermore, MapReduce natively splits plain-text files on arbitrary byte boundaries; it cannot parse compressed video containers, forcing developers to rewrite complex custom Java classes (e.g., `FileInputFormat`).

#### **The solution:**

- **Storage and Compute Decoupling:** Original and transcoded video assets are hosted on an external **Shared File System** accessible to all nodes, while HDFS is strictly reserved for storing lightweight XML/text task configuration files.
- **The "No-Split" Splitting Heuristic:** Instead of physically cutting large media files on disk, FFmpeg scans the media once to calculate split time-codes.
- **Strict Keyframe Alignment:** Time-code splits are pinned strictly to **key frames (I-frames)**, preventing missing frames, dropped timestamps, or frozen video artifacts during final stitching.
- **Lightweight Mapper Invocation:** By configuring Hadoop's `MapReduce.input.lineinputformat.linespermap` to 1, each Mapper reads one configuration line and spawns a local FFmpeg command over its designated temporal range from shared storage.
- **Lossless Reduce Assembly:** The Reducer sorts transcoded sub-clips chronologically and concatenates them into a unified video container without re-encoding.

#### **Conclusion:**

The authors demonstrated that media-heavy pipelines can run efficiently on commodity Hadoop clusters by **decoupling heavy binary media streams from the underlying distributed file system**. Bypassing HDFS for media storage reduced execution time for a 5.46 GB movie file to **only 40% of single-machine transcoding**. This confirmed that using metadata coordination while streaming media from shared storage avoids distributed file system penalties.

---

### Cost-Efficient and Robust On-Demand Video Stream Transcoding Using Heterogeneous Cloud Services

_(Xiangbo Li, Mohsen Amini Salehi, Magdy Bayoumi, Nian-Feng Tzeng, & Rajkumar Buyya, 2018)_

#### **The problem:**

- Video streaming accounts for the majority of Internet traffic, yet viewer access patterns follow a **long-tail distribution**—a small fraction of videos are popular, while the vast majority are rarely watched.
- Standard "pre-transcoding" (storing dozens of pre-rendered formats for every catalog item) is economically cost-prohibitive for infrequently accessed long-tail titles.
- On-demand ("lazy") transcoding using cloud VMs introduces a dual Quality of Service (QoS) challenge: viewers are sensitive to **startup delay**, while the playback buffer must avoid **presentation deadline violations** during playback.
- Cloud providers offer heterogeneous VM architectures (GPU, CPU-optimized, Memory-optimized, General) with wide price-to-performance variances; naive allocation leads to budget inflation or missed deadlines.

#### **The solution:**

- The authors developed the **CVS2 (Cloud-based Video Streaming Services)** architecture featuring a specialized QoS Task Scheduler and an elastic VM Provisioner.
- **Utility-Based GOP Prioritization:** Video streams are split into Groups of Pictures (GOPs). An exponential decay function (\(U_i = e^{-c \cdot i}\)) assigns high priority to startup GOPs. Filtering these into a **Virtual Queue** accelerates startup playback while giving the system more time to schedule later frames.
- **Heterogeneous Affinity Scheduling:** Transcoding durations are modeled via historical execution distributions (ETC matrices). The **MMUT (MinCompletion-MinCompletion with Utility)** heuristic pairs tasks with VMs providing the minimum expected completion time while prioritizing high-utility startup frames.
- **Heterogeneity-Aware Auto-Scaling:**
    - _Suitability Index (\(S_i\)):_ Ranks VM types by weighting execution performance (\(T_i\)) against hourly rental costs (\(C_i\)).
    - _Shannon-Wiener Diversity Metric (\(\eta\)):_ Evaluates cluster equitability to safely deallocate under-utilized VMs without causing performance collapses.
    - _Remedial Provisioning:_ A lightweight reactive policy that monitors Virtual Queue spikes and immediately boots cost-effective instances (e.g., `c4.xlarge`) to absorb request bursts.

#### **Conclusion:**

By shifting from static infrastructure to **heterogeneity-aware, utility-driven dynamic scheduling**, CVS2 treats cloud resources as an elastic multi-tier continuum. The system maintains viewer QoS below a 10% deadline miss threshold while **slashing cloud infrastructure costs by up to 85%** under light loads and 50% under oversubscribed loads. This established that matching media segment urgency to specific VM architectures provides high resilience against unpredictable traffic spikes at minimal cost.

---

### Cloud Media Video Encoding: Review and Challenges

_(Wilmer Moina-Rivera, Miguel Garcia-Pineda, Juan Gutiérrez-Aguado, & Jose M. Alcaraz-Calero, 2024)_

#### **The problem:**

- Video streaming represents over **53% of overall Internet traffic**, placing extreme computational pressure on transcoding infrastructure to preserve Quality of Experience (QoE).
- While generic Multimedia Cloud Computing (MCC) had been reviewed in broad surveys, no previous systematic review examined the specific architectural intersection of cloud/edge virtualization with video encoding/transcoding.
- Advanced compression codecs (HEVC, VP9, AV1, VVC) substantially improve compression efficiency over legacy H.264, but they do so by exponentiating computational encoding complexity.
- Existing academic research has suffered from historical blindspots, focusing heavily on static Video-on-Demand (VoD) and legacy codecs while ignoring live real-time demands and emerging microservice patterns.

#### **The solution:**

- Conducted a rigorous **Systematic Literature Review (SLR)** following Kitchenham's methodology, analyzing 49 primary peer-reviewed studies published between 2011 and 2022.
- **Systematic Classification Taxonomy:** Categorized the modern cloud media landscape into three virtualization paradigms:
    - _VM-Based Architectures:_ Traced the transition from static MapReduce/Spark clusters to elastic public clouds (AWS, Azure), hyper-converged private clouds (OpenStack), and federated cloud brokers.
    - _Container & Serverless Architectures:_ Examined microservice orchestration (Docker, Kubernetes) and massive fine-grained parallelism via serverless functions (AWS Lambda frameworks like Mu and Sprocket).
    - _Delivery-Aware & Edge Architectures:_ Analyzed Mobile Edge Computing (MEC) proactive caching, collaborative edge networks (MRSCP), and 5G network slicing running virtual transcoding network functions.
- **Empirical Research Gaps Identified:** Discovered that academic literature is heavily skewed toward H.264/AVC; only 3 studies evaluated VP9, and **only a single study evaluated AV1**, with zero primary works investigating VVC.
- **Roadmap for Next-Gen Frontiers:** Formulated concrete architectural agendas, including: sub-10ms glass-to-glass latency for machine-to-machine streaming, ultra-low-power (<1W) IoT micro-encoders, sub-1ms jitter control for remote tactile haptic synchronization, and field-of-view-aware encoding for 16K/32K immersive media.

#### **Conclusion:**

This paper provides an empirical map of how media encoding transitioned from **monolithic distributed engines to containerized, serverless, and edge-assisted microservices**. It highlights a disconnect where academic benchmarks continue to use legacy codecs (H.264) despite industry adoption of AV1 and VP9. By identifying open frontiers across latency, power, and protocol design, the survey establishes that future cloud-media systems must abandon single-factor bandwidth optimization in favor of **multi-dimensional orchestration across compute, edge caches, network slices, and low-power hardware**.

