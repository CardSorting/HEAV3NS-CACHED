<!-- [LAYER: UI] -->
# Current System Architecture (`v0.1.0`)

`heav3ns-cache` is a distilled, standalone Rust KV-cache substrate (`Edition 2024`, MSRV `1.88`) engineered to salvage, harden, and unify multi-tier GPU/DRAM/NVMe prefix caching, aliased VRAM snapshot reservation, two-tier VMM migration, lossless KV compression, and multi-agent hierarchical single-flight session orchestration inside **one zero-bloat library crate**.

![HEAV3NS-CACHE Multi-Tier KV Architecture](../visuals/01_heav3ns_cache_5tier_architecture_v1.0.0.jpg)

---

## 1. Five-Tier Architecture Overview

| Tier / Subsystem | Owning Modules | Core Responsibility | Hard Invariants |
|---|---|---|---|
| **Tier 0 — Identity, Hashing & Geometry** | [`src/types.rs`](../../src/types.rs), [`src/hash.rs`](../../src/hash.rs), [`src/geometry.rs`](../../src/geometry.rs), [`src/rates.rs`](../../src/rates.rs) | Strong newtypes (`PrefixKey`, `PageId`, `SnapshotId`, `CheckpointId`, `Fence`), 64-token salted `BLAKE2b-128` hashing, 4 KiB-aligned page geometry, sanitized EWMA transfer rates | Deterministic cross-rank hashing; NaN/Inf-proof `Rate`; zero-overflow geometry math |
| **Tier 1 — GPU Prefix Tree, Reservation & VMM** | [`src/cache.rs`](../../src/cache.rs), [`src/reservation.rs`](../../src/reservation.rs), [`src/migration.rs`](../../src/migration.rs) | $O(L/64)$ bucketized GPU prefix tree, offload-aware GDSF eviction, row compaction, snapshot-first `AliasedPagePool`, fence-masked `junk_pages`, two-tier VMM `KvMigrationController` | `CacheOwnership.tla`, `CheckpointReservation.tla`, `ReclaimedPageMasking.tla`, `KvMigration.tla` |
| **Tier 2 — DMA Arbitration & Async Transport** | [`src/copy_gate.rs`](../../src/copy_gate.rs), [`src/transfer.rs`](../../src/transfer.rs) | Starvation-free `CopyEngineGate` (peer graph vs. urgent H2D vs. background D2H waves), `SliceLayout`, `WindowCoverage`, `AsyncTransferPipeline`, `DrainGuard<T>`, `MultiRankBarrier` | `CopyEngineGate.tla`, `AsyncTransfer.tla`; fail-closed poison; zero DMA UAF |
| **Tier 3 — L1 DRAM, L2 NVMe & Lossless Codecs** | [`src/index.rs`](../../src/index.rs), [`src/slab.rs`](../../src/slab.rs), [`src/record.rs`](../../src/record.rs), [`src/tiered.rs`](../../src/tiered.rs), [`src/codec/`](../../src/codec/mod.rs), [`native/`](../../native/kv_codec_cpu.cpp) | 4 KiB-aligned `SlabPool`, `MemoryStore`, `DiskStore` (`.ckpt v3/v4`, `.catalog`), `CompositeStore`, `WindowCoalescer`, `ZKV1` (SIMD+Zstd) & `GKV1` (rANS32) lossless codecs | `OffloadTransfer.tla`; strict `Memory ⊆ Disk`; self-healing startup; atomic slot rollback |
| **Tier 4 — Multi-Agent Session & Finality Bridge** | [`src/session.rs`](../../src/session.rs) | `KvCacheEngine`, `SharedKvCacheEngine`, RAII `SessionLease`, `SingleFlightCoordinator` (2-stage hierarchical dedup + zero-spin `Condvar`), `ContinuationStore` (`H3CONT01` CRC32 vault + CAS), multi-hop LCA reconciliation, `reconcile_and_settle` | `SharedResident.tla`; `0` dup trunk/suffix; `leaked_pages == 0`; append-only `settlement_ledger` |

---

## 2. Module Dependency Graph (Acyclic Layered Core)

```mermaid
flowchart TD
    Types["types.rs · geometry.rs · rates.rs · hash.rs"]
    Cache["cache.rs (PrefixCheckpointCache · GDSF)"]
    Res["reservation.rs (AliasedPagePool · SnapshotQuotePool)"]
    Mig["migration.rs (KvMigrationController)"]
    Gate["copy_gate.rs (CopyEngineGate)"]
    Index["index.rs · slab.rs · record.rs"]
    Codec["codec/{mod,zkv1,gkv1}.rs (optional feature)"]
    Tiered["tiered.rs (MemoryStore · DiskStore · CompositeStore)"]
    Transfer["transfer.rs (AsyncTransferPipeline · DrainGuard)"]
    Session["session.rs (KvCacheEngine · SharedKvCacheEngine · SessionLease)"]

    Types --> Cache
    Types --> Res
    Types --> Gate
    Types --> Index
    Types --> Codec
    Cache --> Res
    Cache --> Mig
    Index --> Tiered
    Codec --> Tiered
    Gate --> Transfer
    Tiered --> Transfer
    Cache --> Session
    Res --> Session
    Mig --> Session
    Gate --> Session
    Tiered --> Session
    Transfer --> Session
```

---

## 3. Minimal Dependency Footprint

| Dependency | Feature Scope | Purpose |
|---|---|---|
| `blake2` | Core (always) | Salted 64-token `BLAKE2b-128` incremental prefix hashing |
| `crc32fast` | Core (always) | Hardware-accelerated IEEE CRC32 for `H3CONT01` vaults & records |
| `libc` | Core (always) | Page-aligned host allocation (`posix_memalign` / `mmap`) and `flock` `DirectoryLock` |
| `twox-hash` | Core (always) | High-speed `xxh3` payload checksums for `.ckpt` records |
| `rayon` | `codec` (default) | Parallel chunk compression/decompression in `ZKV1` |
| `zstd-safe` | `codec` (default) | Streaming Zstd compression inside `ZKV1` |
| `cc` (build-dep) | `codec` (default) | Compiles SIMD 64-pivot f32 matrix predictor [`native/kv_codec_cpu.cpp`](../../native/kv_codec_cpu.cpp) |

Explicitly excluded: **zero** async runtimes (`tokio`), **zero** RPC/HTTP frameworks (`tonic`, `axum`), **zero** macro serialization (`serde`, `prost`).

---

## 4. Hardware Boundary & Portability

`heav3ns-cache` cleanly decouples **control-plane state machines and host persistence** (100% pure Rust, deterministic, testable on macOS/Linux without a GPU) from **device-plane DMA execution** via 6 explicit trait boundaries (`History`, `Registration`, `SplitMapping`, `MemoryRegistrar`, `PageTransfer`, `HostStore`):
- An in-process `InMemoryKvBackend` implementing `PageTransfer` (bounds-checked in Pass 4) enables full end-to-end deterministic testing of multi-tier offload, restore, compaction, VMM migration, and concurrency without CUDA hardware.
- Production GPU runtimes bind their CUDA driver streams, pinned host memory registration (`cuMemHostRegister`), and VMM remap calls directly into those traits while inheriting all formal safety invariants.
- [`native/kv_codec_gpu.cu`](../../native/kv_codec_gpu.cu) ships as a reference CUDA kernel matching the byte-exact `GKV1` format decoded by [`src/codec/gkv1.rs`](../../src/codec/gkv1.rs).
