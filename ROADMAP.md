<!-- [LAYER: UI] -->
# Roadmap

Autorolled roadmap summary for `heav3ns-cache` (`HEAV3NS-CACHE`). Edit horizon slices under [`docs/roadmap/`](docs/roadmap/README.md) and run `node bin/docs-roll.mjs` to synchronize this view (enforced `<= 160` lines).

<!-- AUTOROLL:START -->
## Horizon Index (`docs/roadmap/` · Synced 2026-12-25)

| Horizon | Focus | Items | Source |
|---|---|---:|---|
| **Now** | Immediate active engineering & verification priorities | 3 | [`docs/roadmap/now.md`](docs/roadmap/now.md) |
| **Next** | Upcoming queued work ready for promotion | 3 | [`docs/roadmap/next.md`](docs/roadmap/next.md) |
| **Later** | Longer-term architecture & scale investments | 3 | [`docs/roadmap/later.md`](docs/roadmap/later.md) |
| **Discovery** | Open technical investigations & questions | 3 | [`docs/roadmap/discovery.md`](docs/roadmap/discovery.md) |
| **Decision Log** | Durable architectural & governance decisions | 4 | [`docs/roadmap/decision-log.md`](docs/roadmap/decision-log.md) |
| **Completed Archive** | Rolled & completed milestones | 7 | [`docs/roadmap/archive.md`](docs/roadmap/archive.md) |

## Now

- **CUDA Runtime Driver Binding & Pinned `MemoryRegistrar` Adapter** *(Active)*: Provide an optional hardware adapter crate/module binding `cuMemHostRegister`, CUDA stream fence callbacks, and `native/kv_codec_gpu.cu` `GKV1` kernel dispatch onto the existing pure-Rust traits without adding dependencies to core `heav3ns-cache`.
- **Continuous TLC Model-Checking Gate for `specs/*.tla`** *(Active)*: Automate bounded TLC state-space verification across all 8 TLA+ specs (`AsyncTransfer`, `CacheOwnership`, `CheckpointReservation`, `CopyEngineGate`, `KvMigration`, `OffloadTransfer`, `ReclaimedPageMasking`, `SharedResident`) alongside Rust CI tests.
- **Reproducible NVMe & Multi-Agent Contention Benchmark Harness** *(Active)*: Add an opt-in criterion/CLI benchmark harness measuring `ZKV1`/`GKV1` codec throughput, `WindowCoalescer` read amplification, and 16–64 sibling single-flight scaling with machine-readable JSON evidence.

## Next

- **`io_uring` & Direct-I/O Async Backend for `DiskStore`** *(Ready)*: Implement an optional Linux `O_DIRECT` / `io_uring` scatter-gather transport feeding `WindowCoalescer` byte spans directly into 4 KiB-aligned `SlabPool` slots with zero intermediate copies.
- **Remote L3 Object/RDMA `HostStore` Trait Adapter** *(Ready)*: Operationalize the `Tier::Remote` variant with a pluggable distributed L3 pool adapter honoring `RestoreProfitability`, `MultiRankBarrier`, and `agree_sharded_records`.
- **Fuzzing Corpus & Property-Based Invariant Harness** *(Ready)*: Add `cargo-fuzz` / proptest targets continuously exercising `ZKV1`/`GKV1` decoders, `FLARECKP` record parsers, `H3CONT01` snapshots, and randomized multi-agent `SharedKvCacheEngine` schedules against `reconcile_and_settle()`.

## Later & Discovery

- **Later — C / Python FFI Bindings Over `SharedKvCacheEngine`:** Expose a thin `cdylib` / PyO3 bridge allowing Python/C++ LLM serving engines to embed `SharedKvCacheEngine` single-flight and `CompositeStore` orchestration directly.
- **Later — Cross-Node Prefix Routing Directory:** Publish compact 64-token `PrefixKey` bloom/summary digests for cluster-level sticky routing before sessions enter local single-flight admission.
- **Later — Zero-Copy Multi-GPU NVLink Peer Transfer Scheduler:** Extend `KvMigrationController` and `SharedHostKvBacking` to coordinate peer-to-peer GPU VRAM KV transfers across NVLink domains under `CopyEngineGate`.
- **Discovery — Adaptive GDSF Host-Restore Cost Smoothing Under NVMe Tail Latency:** Should `CopierWaitTracker` and `RestoreProfitability` weight p95/p99 NVMe queue latency alongside 3-sample median throughput when computing `host_restore_ns` hints for GPU GDSF?
- **Discovery — Incremental Delta Snapshots for High-Churn `ContinuationStore` DAGs:** For agent deployments exceeding `10_000` continuations, would an append-only CRC32 WAL segment ahead of periodic `H3CONT01` compaction outperform full-DAG atomic rewrites?
- **Discovery — Variable Page-Size Mixed-Model `SlabPool` Partitioning:** Can a single host `SlabPool` serve heterogeneous models with different KV page byte sizes via buddy/power-of-two slab classes while preserving zero fragmentation and `4096`-byte Direct-I/O alignment?

## Recent Decisions

- **2026-12-25 — Enforce GALXAI Zero-Drift Documentation Sovereignty** — Operationalize the complete Diátaxis + Operational documentation tree with `bin/docs-check.mjs` (v3.0.0 Zenith), atomic `bin/docs-roll.mjs`, 9 ADRs, 6 Playbooks, 4 Post-Mortems, 4 Visual Plates, and crystallized handoffs.
- **2026-12-25 — Adopt Self-Healing `.ckpt` Quarantine & Atomic `MemoryStore` Rollback (Pass 7)** — Quarantine corrupt, truncated, or filename-swapped `.ckpt` files during `scan_directory` rather than aborting startup, and enforce atomic `SlabPool` slot rollback on any L1 offload error.
- **2026-12-25 — Enforce Snapshot-First Aliased VRAM Clamping & Two-Stage Single-Flight (Passes 5–6)** — Reserve aliased snapshot slices first behind `writable_limit` (`allocate_snapshot_preserving_pages`) and couple Stage-3b trunk coalescing with Stage-2 `claim_remaining_prefill` suffix re-election and TOCTOU-free `admit_or_reuse_settled`.
<!-- AUTOROLL:END -->

---

## Governance

- **Source of truth:** [`docs/roadmap/README.md`](docs/roadmap/README.md)
- **Sync command:** `node bin/docs-roll.mjs && node bin/docs-roll.mjs --check --json`
