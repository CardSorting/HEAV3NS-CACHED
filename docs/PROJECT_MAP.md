<!-- [LAYER: UI] -->
# Project Map

Complete, authoritative inventory of every source module, native kernel, formal TLA+ specification, test suite, executable guardrail script, and documentation collection in `HEAV3NS-CACHE`.

---

## 1. Repository Tree

```text
HEAV3NS-CACHE/
├── Cargo.toml                      # Crate manifest (Edition 2024, MSRV 1.88, 4 core deps + codec feature)
├── build.rs                        # Optional C++ SIMD predictor build script (gated by `codec` feature)
├── LICENSE                         # Apache-2.0 license
├── NOTICE                          # Salvage attribution & copyright notices
├── .docs-check.json                # Fail-closed required-file manifest for docs-check.mjs
├── bin/
│   ├── docs-check.mjs              # Zero-dependency GALXAI documentation sovereignty validator (v3.0.0)
│   └── docs-roll.mjs               # Atomic midnight-safe ROADMAP.md / CHANGELOG.md autoroller
├── src/
│   ├── lib.rs                      # Public crate exports & rustdoc quickstart
│   ├── types.rs                    # Core newtypes, constants, RetentionRole, Error, ChecksumDomain
│   ├── hash.rs                     # Incremental 64-token salted BLAKE2b-128 PrefixHistory
│   ├── geometry.rs                 # CacheGeometry, Layout, Plane, RankLayout, fingerprints
│   ├── rates.rs                    # NaN/Inf-sanitized Rate, TierRanking, RestoreProfitability
│   ├── cache.rs                    # PrefixCheckpointCache, offload-aware GDSF, compaction, O(L/64) buckets
│   ├── reservation.rs              # AliasedPagePool, SnapshotQuotePool, CheckpointBudgeter, junk_pages
│   ├── migration.rs                # Two-tier VMM KvMigrationController & CopyDescriptor coalescing
│   ├── copy_gate.rs                # CopyEngineGate (H2D vs D2H vs PeerGraph arbitration & poisoning)
│   ├── index.rs                    # Generic tree Index<R> for host tiers
│   ├── slab.rs                     # 4 KiB-aligned SlabPool & MemoryRegistrar trait
│   ├── record.rs                   # FLARECKP .ckpt v3/v4, FLRCAT01 .catalog, self-healing scan_directory
│   ├── tiered.rs                   # HostStore, MemoryStore, DiskStore, CompositeStore, WindowCoalescer
│   ├── transfer.rs                 # AsyncTransferPipeline, DrainGuard<T>, MultiRankBarrier, SliceLayout
│   ├── session.rs                  # KvCacheEngine, SharedKvCacheEngine, SessionLease, SingleFlight, ContinuationStore
│   └── codec/
│       ├── mod.rs                  # Codec dispatch & bounds validation
│       ├── zkv1.rs                 # ZKV1/v1 (64-pivot f32 matrix predictor + parallel Zstd)
│       └── gkv1.rs                 # GKV1/v2 (32-way interleaved rANS32 lossless codec)
├── native/
│   ├── kv_codec_cpu.cpp            # SIMD 64-pivot f32 matrix predictor for ZKV1
│   └── kv_codec_gpu.cu             # Reference CUDA kernel for GKV1/v2 rANS32
├── specs/                          # 8 formal TLA+ state-machine specifications
│   ├── AsyncTransfer.tla
│   ├── CacheOwnership.tla
│   ├── CheckpointReservation.tla
│   ├── CopyEngineGate.tla
│   ├── KvMigration.tla
│   ├── OffloadTransfer.tla
│   ├── ReclaimedPageMasking.tla
│   └── SharedResident.tla
├── tests/
│   └── integration.rs              # 36 integration, concurrency, crash-recovery & fuzzing tests
├── docs/                           # Complete GALXAI Diátaxis & operational documentation tree
└── README.md, AGENTS.md, SOUL.md, ROADMAP.md, CHANGELOG.md, VALIDATION_REPORT.md, ...
```

---

## 2. Footprint Summary

| Surface | Count | Verification |
|---|---:|---|
| Rust source files (`src/**/*.rs`) | 18 (`21,947` LOC) | `cargo clippy --all-targets -- -D warnings` (`0` warnings) |
| Native codec sources (`native/*`) | 2 (`3,152` LOC) | Compiled & tested under default `codec` feature |
| Formal TLA+ specs (`specs/*.tla`) | 8 (`2,149` LOC) | Mapped 1-to-1 in [`docs/wiki/formal-tla-specifications-and-invariants.md`](wiki/formal-tla-specifications-and-invariants.md) |
| Integration & TLA+ fuzzer suite (`tests/integration.rs`) | 36 tests (`4,897` LOC) | Part of `65/65` default and `60/60` pure-Rust suites |
| Hardware / storage pure traits (`src/`) | 6 (`History`, `Registration`, `SplitMapping`, `MemoryRegistrar`, `PageTransfer`, `HostStore`) | Pure trait seams with zero async-runtime lock-in |
| Architectural Visual Plates (`docs/visuals/*.jpg`) | 6 (`v1.0.0`) | 6-Point Pixel QA Gate passed across all 6 plates |
| Executable doc scripts (`bin/*.mjs`) | 2 | `node bin/docs-check.mjs . --strict-readme` (`0` errors) |
