
# Paper 1 — MapReduce: Simplified Data Processing on Large Clusters (Dean & Ghemawat, 2004)



**MapReduce: Foundation of Distributed Processing**

### Content

- Introduced the **MapReduce programming model**, allowing large computational tasks to be automatically divided and executed across thousands of machines.
- The programmer only defines **Map** and **Reduce** functions, while the framework manages scheduling, synchronization, and communication.
- Built-in fault tolerance automatically detects worker failures and reassigns unfinished tasks, improving system reliability.
- Data locality minimizes network traffic by executing computation close to where the data is stored.
- Demonstrated that commodity hardware can collectively process massive datasets efficiently.

### Why it matters to SplitStream

- Inspired our **Scatter–Worker–Gather** workflow.
- Demonstrates how independent tasks (video chunks) can be processed in parallel with automatic recovery from failures.

---

# Paper 3 — Scalable Video Transcoding in Public Clouds (Jiang et al., 2019)



**Scalable Cloud Video Transcoding**

### Content

- Investigated scalability challenges when transcoding videos on large public cloud clusters.
- Identified that frequent database updates became the major performance bottleneck rather than CPU resources.
- Introduced **RabbitMQ** to replace synchronous database coordination with asynchronous message passing.
- This reduced database write operations dramatically and eliminated I/O waiting.
- The redesigned architecture achieved near-linear scaling across more than **10,000 cloud cores**.

### Why it matters to SplitStream

- Justifies the use of **RabbitMQ** for communication between services.
- Reinforces an event-driven architecture rather than direct database communication.

---

# Paper 4 — Cost-Efficient and Robust On-Demand Video Transcoding (Li et al., 2018)



**Cost-Aware Cloud Scheduling**

### Content

- Explores how cloud resources can be allocated intelligently to reduce operational cost while maintaining Quality of Service.
- Prioritizes early video segments to reduce startup delay experienced by users.
- Dynamically provisions different types of cloud virtual machines based on workload requirements.
- Uses performance and cost metrics together to determine the most suitable computing resources.
- Reports infrastructure cost reductions of up to **85%** while maintaining acceptable service quality.

### Why it matters to SplitStream

- Inspired our **Premium vs Free** scheduling strategy.
- Supports adaptive allocation of high-performance and cost-optimized worker pools.

---

# Paper 5 — Cloud Media Video Encoding: Review and Challenges (Moina-Rivera et al., 2024)

**Current Trends in Cloud Video Encoding**

### Content

- Reviews over a decade of research on cloud-based video encoding and transcoding systems.
- Shows the evolution from traditional virtual machines towards containers, serverless computing, and edge-based architectures.
- Identifies H.264 as the dominant codec in existing research while highlighting limited work on newer codecs such as AV1.
- Highlights emerging trends including serverless media processing, edge computing, and cloud-native deployment.
- Identifies cost optimization and intelligent scheduling as important future research directions.

### Why it matters to SplitStream

- Confirms that cloud-native transcoding remains an active research area.
- Positions our project as an implementation combining distributed processing with cost-aware scheduling.

---

# Literature Support for **SplitStream**

Your SplitStream idea is **well aligned** with the attached distributed video transcoding literature, especially on chunked parallel transcoding, adaptive chunk sizing, QoS-aware scheduling, and low-cost cloud execution. The strongest support comes from the attached papers on chunk-based transcoding, scalable cloud architectures, and heterogeneous cloud provisioning, while the lower-ranked papers strengthen your claims about ML-based prediction, SLA-aware routing, and spot-instance fault tolerance (Li et al., 2017; Zakerinasab & Wang, 2015; Jiang et al., 2019; Gao et al., 2019).

## Architecture Fit

Distributed cloud transcoding commonly works by **segmenting video into chunks**, assigning chunks to multiple workers, and merging outputs afterward (Zakerinasab & Wang, 2015; Chen et al., 2022). MapReduce is a natural abstraction for this because it hides parallelization, scheduling, load balancing, and failure handling behind a simple map-then-reduce workflow (Dean & Ghemawat, 2004).

<mermaid_diagram chart="flowchart LR; A[Upload Video] --> B[Extract Metadata]; B --> C[Predict Complexity]; C --> D{Choose Route}; D -->|Premium| E[Split Chunks]; D -->|Free Tier| F[Queue Jobs]; E --> G[Parallel Workers]; F --> H[Spot Workers]; G --> I[Merge Output]; H --> I; I --> J[Deliver Renditions]" title="SplitStream Workflow" /> **Figure 1:** Chunked cloud transcoding and SLA-aware routing flow

## Chunking and Parallelism

The attached chunk-size study reports a real tradeoff: **larger chunks improve coding efficiency** but increase transcoding time, and the best chunk size depends on visual similarity across frames (Zakerinasab & Wang, 2015). That directly supports your idea of **adaptive chunking** rather than fixed 10-second segmentation for every file (Moina-Rivera et al., 2024; Chen et al., 2022).

- **Parallel transcoding** reduces access delay and is a standard cloud design pattern (Zakerinasab & Wang, 2015; Moina-Rivera et al., 2024).
- A RabbitMQ-based distributed encoder achieved **61% to nearly 91%** lower execution time with 3 to 15 workers than single-worker full-video encoding (Moina-Rivera et al., 2024).
- Large-scale public-cloud evaluation showed a queue-based producer/consumer redesign maintained **linear scalability at 10,100 vCPUs** (Jiang et al., 2019).

## Scheduling and Cost Logic

Your **SLA-aware dynamic routing** is supported by papers showing that transcoding systems should distinguish delay-sensitive from delay-tolerant jobs instead of treating all jobs equally (Gao et al., 2019). QoS-aware provisioning and scheduling on heterogeneous VMs is a recurring theme, with one attached architecture reporting up to **85% cost reduction** while maintaining viewer QoS (Li et al., 2017).

|Feature|Result / Value|
|---|---|
|**Chunking logic**|Dynamic sizing is preferable to fixed chunks (Zakerinasab & Wang, 2015; Chen et al., 2022)|
|**Scheduler target**|Minimize makespan while balancing heterogeneous workers (Chen et al., 2022)|
|**Priority model**|Delay-sensitive and delay-tolerant jobs should be separated (Gao et al., 2019)|
|**Provisioning model**|Dynamic heterogeneous VM clusters reduce cost while preserving QoS (Li et al., 2017)|
|**ML role**|Predict transcoding time or complexity before scheduling (Chen et al., 2022; Zabrovskiy et al., 2020; Bukhari et al., 2023)|

**Figure 2:** Evidence mapping for SplitStream design choices

## ML and Fault Tolerance

The evidence supports using **ML for prediction**, but more strongly for transcoding-time estimation and scheduler assistance than for a full end-to-end routing policy (Chen et al., 2022; Zabrovskiy et al., 2020). ANN-based segment-level prediction reduced error for x264 and x265 time estimates, and another cloud-edge study trained on **80,000+** transcoding-time records to guide cost/QoS-aware mapping (Zabrovskiy et al., 2020; Bukhari et al., 2023).

- **Spot or preemptible VMs** are attractive for fault-tolerant batch jobs because they are much cheaper but can be revoked unilaterally (Chen et al., 2021; Kadupitige et al., 2020).
- Fault tolerance usually requires **re-execution, checkpointing, migration, or replication**, not just cheap capacity alone (Dean & Ghemawat, 2004; Kadupitige et al., 2020; Poola et al., 2016).
- Spot infrastructure does **not always** minimize cost; savings depend on interruption rates, machine type, and cluster sizing (Munhoz et al., 2022; Kadupitige et al., 2020).

SplitStream is therefore strongest as a **research prototype** if you frame its novelty narrowly: adaptive chunk sizing, ML-assisted complexity prediction, and tier-aware routing across fast workers versus queued low-cost workers. The literature supports the core architecture, but the boldest claims in your draft—especially **“absolute system reliability”** and a fixed **70% OpEx reduction**—need experimental validation rather than assertion (Kadupitige et al., 2020; Gao et al., 2019; Bukhari et al., 2023).

_These search results were found and analyzed using Consensus, an AI-powered search engine for research. Try it at [https://consensus.app](https://consensus.app). © 2026 Consensus NLP, Inc. Personal, non-commercial use only; redistribution requires copyright holders’ consent._

## References

Bukhari, S. M. A. H., Baccour, E., Bilal, K., Shuja, J., Erbad, A., & Bilal, M. (2023). To transcode or not? A machine learning based edge video caching and transcoding strategy. _Comput. Electr. Eng., 109_, 108741. [https://doi.org/10.1016/j.compeleceng.2023.108741](https://doi.org/10.1016/j.compeleceng.2023.108741)

Chen, J.-J., Yu, H.-Y., Hwuang, C.-C., Sung, C.-J., & Wu, Y.-S. (2022). A Complexity Aware Scheduler With Dynamic Slot Allocation for Cloud Video Transcoding. _IEEE Access, 10_, 104226-104241. [https://doi.org/10.1109/access.2022.3210528](https://doi.org/10.1109/access.2022.3210528)

Chen, S., Moinzadeh, K., & Tan, Y. (2021). Discount Schemes for the Preemptible Service of a Cloud Platform with Unutilized Capacity. _Inf. Syst. Res., 32_, 967-986. [https://doi.org/10.1287/isre.2021.1011](https://doi.org/10.1287/isre.2021.1011)

Dean, J., & Ghemawat, S. (2004). MapReduce: Simplified Data Processing on Large Clusters.

Gao, G., Wen, Y., & Westphal, C. (2019). Dynamic Priority-Based Resource Provisioning for Video Transcoding With Heterogeneous QoS. _IEEE Transactions on Circuits and Systems for Video Technology, 29_, 1515-1529. [https://doi.org/10.1109/tcsvt.2018.2840351](https://doi.org/10.1109/tcsvt.2018.2840351)

Jiang, Q., Lee, Y. C., & Zomaya, A. Y. (2019). Scalable Video Transcoding in Public Clouds. _2019 19th IEEE/ACM International Symposium on Cluster, Cloud and Grid Computing (CCGRID)_. [https://doi.org/10.1109/ccgrid.2019.00017](https://doi.org/10.1109/ccgrid.2019.00017)

Kadupitige, J., Jadhao, V., & Sharma, P. (2020). Modeling The Temporally Constrained Preemptions of Transient Cloud VMs. _Proceedings of the 29th International Symposium on High-Performance Parallel and Distributed Computing_. [https://doi.org/10.1145/3369583.3392671](https://doi.org/10.1145/3369583.3392671)

Li, X., Salehi, M., Bayoumi, M., Tzeng, N., & Buyya, R. (2017). Cost-Efficient and Robust On-Demand Video Transcoding Using Heterogeneous Cloud Services. _IEEE Transactions on Parallel and Distributed Systems_. [https://doi.org/10.1109/tpds.2017.2766069](https://doi.org/10.1109/tpds.2017.2766069)

Li, X., Salehi, M., Bayoumi, M., Tzeng, N., & Buyya, R. (2017). Cost-Efficient and Robust On-Demand Video Transcoding Using Heterogeneous Cloud Services. _IEEE Transactions on Parallel and Distributed Systems, 29_, 556-571. [https://doi.org/10.1109/tpds.2017.2766069](https://doi.org/10.1109/tpds.2017.2766069)

Moina-Rivera, W., García-Pineda, M., Gutiérrez-Aguado, J., & Alcaraz-Calero, J. (2024). Cloud media video encoding: review and challenges. _Multimedia Tools and Applications_. [https://doi.org/10.1007/s11042-024-18763-2](https://doi.org/10.1007/s11042-024-18763-2)

Munhoz, V., Castro, M., & Mendizabal, O. (2022). Strategies for Fault-Tolerant Tightly-Coupled HPC Workloads Running on Low-Budget Spot Cloud Infrastructures. _2022 IEEE 34th International Symposium on Computer Architecture and High Performance Computing (SBAC-PAD)_, 263-272. [https://doi.org/10.1109/sbac-pad55451.2022.00037](https://doi.org/10.1109/sbac-pad55451.2022.00037)

Poola, D., Ramamohanarao, K., & Buyya, R. (2016). Enhancing Reliability of Workflow Execution Using Task Replication and Spot Instances. _ACM Transactions on Autonomous and Adaptive Systems (TAAS), 10_, 1 - 21. [https://doi.org/10.1145/2815624](https://doi.org/10.1145/2815624)

Zabrovskiy, A., Agrawal, P., Mathá, R., Timmerer, C., & Prodan, R. C. (2020). ComplexCTTP: Complexity Class Based Transcoding Time Prediction for Video Sequences Using Artificial Neural Network. _2020 IEEE Sixth International Conference on Multimedia Big Data (BigMM)_, 316-325. [https://doi.org/10.1109/bigmm50055.2020.00056](https://doi.org/10.1109/bigmm50055.2020.00056)

Zakerinasab, M. R., & Wang, M. (2015). Does Chunk Size Matter in Distributed Video Transcoding?. _2015 IEEE 23rd International Symposium on Quality of Service (IWQoS)_.