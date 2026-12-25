<!-- [LAYER: UI] -->
# Roadmap — Later

Longer-term architecture, multi-node scale, and ecosystem investments.

### 1. C / Python FFI Bindings Over `SharedKvCacheEngine`

- **Status:** Planned
- **Goal:** Expose a thin `cdylib` / PyO3 bridge allowing Python/C++ LLM serving engines to embed `SharedKvCacheEngine` single-flight and `CompositeStore` orchestration directly.

### 2. Cross-Node Prefix Routing Directory

- **Status:** Planned
- **Goal:** Publish compact 64-token `PrefixKey` bloom/summary digests for cluster-level sticky routing before sessions enter local single-flight admission.

### 3. Zero-Copy Multi-GPU NVLink Peer Transfer Scheduler

- **Status:** Planned
- **Goal:** Extend `KvMigrationController` and `SharedHostKvBacking` to coordinate peer-to-peer GPU VRAM KV transfers across NVLink domains under `CopyEngineGate`.
