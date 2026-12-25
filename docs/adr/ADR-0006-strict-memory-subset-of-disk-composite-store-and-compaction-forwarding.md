<!-- [LAYER: UI] -->
# ADR-0006: Strict Memory-Subset-of-Disk `CompositeStore`, Atomic Rollback & Compaction Forwarding

## Status

**Accepted** — Implemented & Verified (`src/slab.rs`, `src/tiered.rs`, `src/rates.rs`, `src/session.rs`; verified by `composite_store_deep_parity_subset_delta_mixed_chain_and_fork_promotion`, `full_stack_compaction_forwarding_and_multi_tier_finality_audit`, and `pass7_memory_store_atomic_slot_rollback_on_transfer_failure_and_reoffload_after_evict`).

## Context

Two-tier host caches (L1 DRAM `MemoryStore` + L2 NVMe `DiskStore`) fail silently in three subtle ways if not formally coupled: (1) storing full ancestor chains in RAM causes $O(N^2)$ slab blowup; (2) disk eviction or row truncation can desynchronize DRAM, violating memory-is-subset-of-disk or leaving orphan delta children; (3) linear GPU compactions can look like multi-branch forks to write-profitability gates and trigger false NVMe spills; and (4) transfer/codec errors mid-write can leak slab slots permanently (see [`PM-002`](../post-mortems/PM-002-composite-delta-spill-parent-eviction-and-row-compaction-drift.md) & [`PM-004`](../post-mortems/PM-004-crash-corrupted-ckpt-startup-abort-and-memory-store-slab-leak.md)).

## Decision

1. **Flat-Delta L1 DRAM + Atomic Slab Rollback** ([`src/slab.rs`](../../src/slab.rs), [`src/tiered.rs`](../../src/tiered.rs)):
   - `SlabPool` manages 4 KiB-aligned `mmap`/THP slabs with FIFO free list, intake reserve, double-free immunity, and `leak()` for undrained DMA.
   - `MemoryStore::store`, `store_flat_delta`, and `promote_raw_node` perform full atomic slot rollback on any transfer, compression, or index error—upholding `MemoryStore::verify_invariants()` (`indexed_slots + free_slots == slot_count`).
2. **Strict Page+Row Memory-is-Subset-of-Disk `CompositeStore`** ([`src/tiered.rs`](../../src/tiered.rs)):
   - Every durable DRAM record (and its state row) MUST exist on disk (`CompositeStore::verify_subset_invariant` + `CompositeStore::verify_invariants`).
   - Disk row compactions propagate immediately via `MemoryStore::drop_row_slots`; disk evictions cascade post-order through `unified` subtrees (`invalidate_disk_evictions`) so no orphan `dram_only`/`parked` delta child survives.
   - `spill_key` waits cleanly if a delta child's parent is not yet durable on disk and pins its disk parent chain (`pin_chain` / `unpin_chain`) across disk budget eviction so spilling a child can never evict its own parent.
   - Supports mixed Disk+DRAM chain fetches with opportunistic DRAM promotion, demand-prioritized `WindowCoalescer` reads, ENOSPC backoff, stall latching (`SpillStallKey`), `is_covered_endpoint`, and strict-colder shutdown drain (`drain_on_shutdown`).
3. **Automatic GPU Compaction Forwarding & Adaptive Rates** ([`src/rates.rs`](../../src/rates.rs), [`src/session.rs`](../../src/session.rs)):
   - `HostStore::on_compacted(heir, evicted)` automatically receives transitive GPU compaction lineage from `KvCacheEngine::retire_eviction_report`, preventing false fork-dedup promotion on linear GPU compactions.
   - `Rate` (sanitized 3-sample median + 10 s exponential recovery) and `RestoreProfitability` (`transfer < 0.5 * saved_prefill`) gate unprofitable disk spills and Stage-4 host restores.

## Consequences

- **Positive**: Zero $O(N^2)$ RAM duplication, zero slab leaks under fault injection, zero parent-eviction spill failures, and continuous end-to-end invariant auditing inside `reconcile_and_settle`.
- **Trade-offs / Mitigations**: Non-durable `parked` and `dram_only` records are excluded from durable LRU eviction until spilled or cascade-reclaimed, bounded by the pool's intake reserve and `drain_on_shutdown`.

## Verification

```bash
cargo test composite_store_deep_parity_subset_delta_mixed_chain_and_fork_promotion
cargo test full_stack_compaction_forwarding_and_multi_tier_finality_audit
cargo test pass7_memory_store_atomic_slot_rollback_on_transfer_failure_and_reoffload_after_evict
```
