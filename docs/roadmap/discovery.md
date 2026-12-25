<!-- [LAYER: UI] -->
# Roadmap — Discovery

Open technical investigations requiring measurement or formal modeling before committing to implementation.

### 1. Adaptive GDSF Host-Restore Cost Smoothing Under NVMe Tail Latency

- **Status:** Investigating
- **Question:** Should `CopierWaitTracker` and `RestoreProfitability` weight p95/p99 NVMe queue latency alongside 3-sample median throughput when computing `host_restore_ns` hints for GPU GDSF?

### 2. Incremental Delta Snapshots for High-Churn `ContinuationStore` DAGs

- **Status:** Investigating
- **Question:** For agent deployments exceeding `10_000` continuations, would an append-only CRC32 WAL segment ahead of periodic `H3CONT01` compaction outperform full-DAG atomic rewrites?

### 3. Variable Page-Size Mixed-Model `SlabPool` Partitioning

- **Status:** Investigating
- **Question:** Can a single host `SlabPool` serve heterogeneous models with different KV page byte sizes via buddy/power-of-two slab classes while preserving zero fragmentation and `4096`-byte Direct-I/O alignment?
