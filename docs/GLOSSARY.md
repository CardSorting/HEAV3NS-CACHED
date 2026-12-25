<!-- [LAYER: UI] -->
# Glossary

Canonical terminology used across `heav3ns-cache` source code, formal TLA+ specifications, operational playbooks, and ADRs.

---

| Term | Definition | Primary Module / Spec |
|---|---|---|
| **Aliased VRAM Pool (`AliasedPagePool`)** | GPU memory manager where recurrent/SSM snapshot rows alias the upper tail of physical KV page indices, protected by `writable_limit` and snapshot-first reservation. | [`src/reservation.rs`](../src/reservation.rs), [`CheckpointReservation.tla`](../specs/CheckpointReservation.tla) |
| **Bucket Indexing (`O(L/64)`)** | Prefix tree lookup acceleration grouping checkpoints by aligned 64-token `PrefixKey` block digests so lookup scales linearly with block depth rather than total cache size. | [`src/cache.rs`](../src/cache.rs), [`src/hash.rs`](../src/hash.rs) |
| **`cache_salt`** | Cryptographic tenant/namespace salt mixed into every 64-token `BLAKE2b-128` block hash to isolate cross-tenant KV prefixes. | [`src/hash.rs`](../src/hash.rs) |
| **Composite Store (`CompositeStore`)** | Unified L1 DRAM (`MemoryStore`) + L2 NVMe (`DiskStore`) host store enforcing the strict subset invariant `Memory ⊆ Disk`, self-parent chain pinning, and post-order eviction cascades. | [`src/tiered.rs`](../src/tiered.rs) |
| **Continuation Store (`ContinuationStore`)** | DAG-indexed registry of settled agent turns (`ContinuationRecord`), supporting `O(1)` lookup, optimistic `compare_and_swap`, multi-hop LCA lookup, and atomic CRC32 `H3CONT01` persistence. | [`src/session.rs`](../src/session.rs) |
| **`CopyEngineGate`** | Starvation-free hardware DMA arbiter separating GPU peer graphs, urgent H2D restores (`MAX_PEER_STREAK_URGENT = 4`), and background D2H waves (`1:5` duty), with fail-closed poisoning. | [`src/copy_gate.rs`](../src/copy_gate.rs), [`CopyEngineGate.tla`](../specs/CopyEngineGate.tla) |
| **`DrainGuard<T>`** | RAII transfer barrier ensuring pinned `SlabPool` memory is never unmapped while an async DMA operation is inflight (choosing leak over DMA UAF on unrecoverable drain timeout). | [`src/transfer.rs`](../src/transfer.rs), [`AsyncTransfer.tla`](../specs/AsyncTransfer.tla) |
| **Fence (`Fence(u64)`)** | Monotonic GPU completion counter governing when pending publications become ready and when reclaimed `junk_pages` can safely return to `AliasedPagePool`. | [`src/types.rs`](../src/types.rs), [`ReclaimedPageMasking.tla`](../specs/ReclaimedPageMasking.tla) |
| **GDSF (Offload-Aware)** | Greedy-Dual-Size-Frequency eviction ranking checkpoints by `min(prefill_ns, host_restore_ns) / pages` with `4x` reuse multiplier and `RetentionRole` tiers (`Anchor > Message > Endpoint`). | [`src/cache.rs`](../src/cache.rs) |
| **`GKV1` (`v2`)** | Lossless 32-way interleaved rANS32 KV codec with CPU Rust implementation and reference CUDA kernel (`native/kv_codec_gpu.cu`). | [`src/codec/gkv1.rs`](../src/codec/gkv1.rs) |
| **Hierarchical Single-Flight** | Two-stage concurrent prefill deduplication: Stage 3b coalesces shared trunks onto one leader via zero-spin `Condvar`, and Stage 2 (`claim_remaining_prefill`) re-elects sole suffix leaders per sub-branch. | [`src/session.rs`](../src/session.rs) |
| **`junk_pages`** | Reclaimed physical GPU page indices temporarily masked from reallocation until the monotonic completed fence surpasses `last_use_fence` / `last_write_fence`. | [`src/reservation.rs`](../src/reservation.rs), [`ReclaimedPageMasking.tla`](../specs/ReclaimedPageMasking.tla) |
| **LCA Reconciliation** | Bottom-up pruning of losing speculative agent branches down to their shared multi-hop Lowest Common Ancestor (`find_common_ancestor` / `reconcile_divergent_branches`). | [`src/session.rs`](../src/session.rs) |
| **Row Compaction** | Merging an unpinned single-child intermediate GPU checkpoint into its sole child (`on_compacted` / `compacted_ancestors_for`) to recover snapshot slots and shrink chains. | [`src/cache.rs`](../src/cache.rs), [`src/tiered.rs`](../src/tiered.rs) |
| **`SessionLease`** | Panic-safe RAII handle returned by `SharedKvCacheEngine::admit` / `admit_or_reuse_settled` that automatically unpins checkpoints and fails over queued followers on `Drop`. | [`src/session.rs`](../src/session.rs) |
| **VMM Migration** | Two-tier virtual-memory page demotion (`GPU -> Host`) and promotion (`Host -> GPU`) orchestrated by `KvMigrationController` with contiguous DMA descriptor coalescing. | [`src/migration.rs`](../src/migration.rs), [`KvMigration.tla`](../specs/KvMigration.tla) |
| **`ZKV1` (`v1`)** | Lossless CPU KV codec pairing a SIMD 64-pivot f32 matrix predictor (`native/kv_codec_cpu.cpp`) with parallel Rayon Zstd compression. | [`src/codec/zkv1.rs`](../src/codec/zkv1.rs) |
