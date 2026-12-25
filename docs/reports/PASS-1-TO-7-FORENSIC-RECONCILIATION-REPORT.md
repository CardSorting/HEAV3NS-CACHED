<!-- [LAYER: UI] -->
# Passes 1–7 Forensic Reconciliation & Proof Ledger (`v0.1.0`)

Authoritative engineering proof report reconciling every source module, lock hierarchy, formal TLA+ invariant, and integration regression test across Passes 1–7 of `HEAV3NS-CACHE`.

---

## 1. Authoritative Source Inventory (`32,145` Total Engineered LOC)

| File | LOC | Tier | Primary Responsibility |
|---|---:|---|---|
| [`src/types.rs`](../../src/types.rs) | 243 | Tier 0 | Strong newtypes, `HASH_BLOCK_TOKENS=64`, `BLOCK_BYTES=4096`, `WINDOW_PAGES=64`, `Error`, `ChecksumDomain`, `History` |
| [`src/hash.rs`](../../src/hash.rs) | 426 | Tier 0 | Salted 64-token `BLAKE2b-128` `PrefixHistory`, `ConditioningEvent`, `canonical_f32_param` |
| [`src/geometry.rs`](../../src/geometry.rs) | 330 | Tier 0 | 4 KiB-aligned multi-rank `CacheGeometry`, `Layout`, `Plane`, `fingerprint`, `shard_fingerprint` |
| [`src/rates.rs`](../../src/rates.rs) | 321 | Tier 0 | NaN/Inf-sanitized 3-sample median `Rate`, `CopierWaitTracker`, `RestoreProfitability`, `TierRanking` |
| [`src/cache.rs`](../../src/cache.rs) | 1,786 | Tier 1 | `PrefixCheckpointCache`, $O(L/64)$ buckets, offload-aware GDSF, compaction, `evict_branch`, `verify_invariants()` |
| [`src/reservation.rs`](../../src/reservation.rs) | 1,754 | Tier 1 | `AliasedPagePool`, snapshot-first clamping, `junk_pages` masking, `SnapshotQuotePool`, `CheckpointBudgeter` |
| [`src/migration.rs`](../../src/migration.rs) | 475 | Tier 1 | Two-tier VMM `KvMigrationController`, `SharedHostKvBacking`, `coalesce_descriptors`, `expand_kv_migration_quanta` |
| [`src/copy_gate.rs`](../../src/copy_gate.rs) | 889 | Tier 2 | `CopyEngineGate`, `PeerGraphGuard`, `OffloadBatchGuard`, bounded peer streaks, fail-closed `poison` |
| [`src/transfer.rs`](../../src/transfer.rs) | 1,734 | Tier 2 | `AsyncTransferPipeline`, `DrainGuard<T>`, `MultiRankBarrier`, `SliceLayout`, `WindowCoverage`, `agree_sharded_records` |
| [`src/index.rs`](../../src/index.rs) | 966 | Tier 3 | Generic tree `Index<R>`, `Node<R>`, `Match`, `Eviction`, `NodeNotices` |
| [`src/slab.rs`](../../src/slab.rs) | 469 | Tier 3 | 4 KiB-aligned `SlabPool`, `Slot`, `RankPart`, `MemoryRegistrar`, `Registration`, `SplitMapping` |
| [`src/record.rs`](../../src/record.rs) | 1,177 | Tier 3 | `FLARECKP` `.ckpt v3/v4`, `FLRCAT01` `.catalog`, `DirectoryLock`, self-healing `scan_directory` |
| [`src/tiered.rs`](../../src/tiered.rs) | 3,086 | Tier 3 | `HostStore`, `PageTransfer`, `MemoryStore`, `DiskStore`, `CompositeStore`, `WindowCoalescer`, `InMemoryKvBackend` |
| [`src/codec/mod.rs`](../../src/codec/mod.rs) | 610 | Tier 3 | Codec framing, dispatch, and pre-allocation bounds enforcement |
| [`src/codec/zkv1.rs`](../../src/codec/zkv1.rs) | 920 | Tier 3 | `ZKV1/v1` 64-pivot f32 matrix predictor + parallel Zstd |
| [`src/codec/gkv1.rs`](../../src/codec/gkv1.rs) | 1,401 | Tier 3 | `GKV1/v2` 32-way interleaved rANS32 lossless encoder/decoder |
| [`src/session.rs`](../../src/session.rs) | 5,222 | Tier 4 | `KvCacheEngine`, `SharedKvCacheEngine`, `SessionLease`, `SingleFlightCoordinator`, `ContinuationStore`, LCA reconciliation |
| [`src/lib.rs`](../../src/lib.rs) | 138 | Root | Public crate API re-exports and compiled rustdoc quickstart |
| [`native/kv_codec_cpu.cpp`](../../native/kv_codec_cpu.cpp) | 1,416 | Native | SIMD CPU 64-pivot f32 matrix predictor |
| [`native/kv_codec_gpu.cu`](../../native/kv_codec_gpu.cu) | 1,736 | Native | Reference CUDA kernel for `GKV1/v2` rANS32 |
| [`specs/*.tla`](../../specs/CacheOwnership.tla) | 2,149 | Formal | 8 formal TLA+ state-machine models |
| [`tests/integration.rs`](../../tests/integration.rs) | 4,897 | Proof | 36 integration, concurrency, chaos, fault-injection, and TLA+ fuzzer tests |

---

## 2. Concurrency & Lock-Order Graph (Deadlock-Free Guarantee)

`HEAV3NS-CACHE` maintains a strict acyclic lock hierarchy across all thread-safe coordination primitives:

```mermaid
flowchart TD
    L1["1. SharedKvCacheEngine Mutex + Condvar\n(Metadata admission, single-flight, settlement)"]
    L2["2. ContinuationStore internal RwLock/Mutex\n(O(1) by_prefix / by_prompt_digest + CAS)"]
    L3["3. SlabPool Free-List Mutex\n(Fast O(1) slot allocate / release)"]
    L4["4. CopyEngineGate Mutex + Condvar\n(Acquired OUTSIDE engine lock during DMA)"]
    L5["5. MultiRankBarrier Mutex + Condvar\n(Acquired OUTSIDE engine lock during rank sync)"]

    L1 --> L2
    L1 --> L3
    L4 -. "Never nested inside L1" .-> L1
    L5 -. "Never nested inside L1" .-> L1
```

**Invariants Enforced:**
1. GPU prefill compute, disk I/O, codec compression, `CopyEngineGate` waits, and `MultiRankBarrier` waits execute **strictly outside** `SharedKvCacheEngine`'s metadata mutex.
2. `SessionLease::wait_until_ready` / `wait_until_claimed` releases the mutex cleanly inside `Condvar::wait_timeout`, achieving `0%` busy-spin CPU overhead and deadlock-free leader promotion on panic unwind.

---

## 3. Formal Invariant Registry & Proof Coverage

| Invariant ID | Statement | Runtime Assertion | Primary Proof Test |
|---|---|---|---|
| **INV-01** | Every physical GPU page in `0..page_capacity` belongs to one disjoint set (`leaked_pages == 0`) | `reconcile_and_settle(fence)` | `tla_fuzzer_cache_ownership_3000_steps` |
| **INV-02** | Zero overlap between writable KV pages (`0..writable_limit`) and `snapshot_backing_pages` | `AliasedPagePool::verify_invariants()` | `pass6_aliased_vram_engine_snapshot_first_allocation_and_backing_accounting` |
| **INV-03** | Reclaimed pages remain masked in `junk_pages` until `completed_fence >= last_use_fence` | `AliasedPagePool::verify_invariants()` | `tla_fuzzer_aliased_pool_and_snapshot_quote_2000_steps` |
| **INV-04** | `MemoryStore` keys are strictly contained within `DiskStore` (`Memory ⊆ Disk`) | `CompositeStore::verify_subset_invariant()` | `composite_store_deep_parity_subset_delta_mixed_chain_and_fork_promotion` |
| **INV-05** | Failed L1 offload/codec/index operations roll back `SlabPool` slots atomically (`0` leaks) | `MemoryStore::verify_invariants()` | `pass7_memory_store_atomic_slot_rollback_on_transfer_failure_and_reoffload_after_evict` |
| **INV-06** | Corrupt/truncated/swapped `.ckpt` files quarantine cleanly (`*.corrupt`) without aborting startup | `scan_directory` + `DiskStore::verify_invariants()` | `pass7_self_healing_disk_scan_quarantines_corrupt_truncated_and_swapped_ckpt` |
| **INV-07** | Zero duplicate trunk or suffix prefill under concurrent branching fan-out | `SingleFlightCoordinator` counters | `hierarchical_multi_stage_single_flight_trunk_and_suffix_dedup` |
| **INV-08** | Failed inbound restore preserves existing GPU parent checkpoints onto every waiter | `KvCacheEngine` rollback | `pass7_failed_inbound_restore_preserves_gpu_parent_and_fallback_single_flight` |
| **INV-09** | `CopyEngineGate::poison` latches permanently; `DrainGuard<T>` never unmaps DMA-active slabs | `CopyEngineGate::is_poisoned()` + `DrainGuard` | `pass6_drain_guard_unwind_safety_sharded_consensus_and_graceful_shutdown` |
| **INV-10** | Multi-hop divergent forks prune bottom-up to LCA without touching shared ancestor | `reconcile_divergent_branches` + `settlement_ledger` | `nested_multi_hop_lca_branch_reconciliation_and_malformed_rans_defense` |
