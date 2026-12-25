<!-- [LAYER: UI] -->
# Roadmap — Now

Immediate active engineering, hardware-integration, and verification priorities.

### 1. CUDA Runtime Driver Binding & Pinned `MemoryRegistrar` Adapter

- **Status:** Active
- **Goal:** Provide an optional hardware adapter crate/module binding `cuMemHostRegister`, CUDA stream fence callbacks, and `native/kv_codec_gpu.cu` `GKV1` kernel dispatch onto the existing pure-Rust traits without adding dependencies to core `heav3ns-cache`.

### 2. Continuous TLC Model-Checking Gate for `specs/*.tla`

- **Status:** Active
- **Goal:** Automate bounded TLC state-space verification across all 8 TLA+ specs (`AsyncTransfer`, `CacheOwnership`, `CheckpointReservation`, `CopyEngineGate`, `KvMigration`, `OffloadTransfer`, `ReclaimedPageMasking`, `SharedResident`) alongside Rust CI tests.

### 3. Reproducible NVMe & Multi-Agent Contention Benchmark Harness

- **Status:** Active
- **Goal:** Add an opt-in criterion/CLI benchmark harness measuring `ZKV1`/`GKV1` codec throughput, `WindowCoalescer` read amplification, and 16–64 sibling single-flight scaling with machine-readable JSON evidence.
