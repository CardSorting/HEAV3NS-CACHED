<!-- [LAYER: UI] -->
# Roadmap — Next

Upcoming queued work ready for automatic promotion into [`now.md`](now.md).

### 1. `io_uring` & Direct-I/O Async Backend for `DiskStore`

- **Status:** Ready
- **Goal:** Implement an optional Linux `O_DIRECT` / `io_uring` scatter-gather transport feeding `WindowCoalescer` byte spans directly into 4 KiB-aligned `SlabPool` slots with zero intermediate copies.

### 2. Remote L3 Object/RDMA `HostStore` Trait Adapter

- **Status:** Ready
- **Goal:** Operationalize the `Tier::Remote` variant with a pluggable distributed L3 pool adapter honoring `RestoreProfitability`, `MultiRankBarrier`, and `agree_sharded_records`.

### 3. Fuzzing Corpus & Property-Based Invariant Harness

- **Status:** Ready
- **Goal:** Add `cargo-fuzz` / proptest targets continuously exercising `ZKV1`/`GKV1` decoders, `FLARECKP` record parsers, `H3CONT01` snapshots, and randomized multi-agent `SharedKvCacheEngine` schedules against `reconcile_and_settle()`.
