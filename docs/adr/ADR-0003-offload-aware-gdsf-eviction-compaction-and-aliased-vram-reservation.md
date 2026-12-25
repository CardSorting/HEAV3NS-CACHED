<!-- [LAYER: UI] -->
# ADR-0003: Offload-Aware GDSF Eviction, Compaction & Snapshot-First Aliased VRAM Reservation

## Status

**Accepted** — Implemented & Verified (`src/cache.rs`, `src/reservation.rs`, `src/session.rs`; verified by 3,000-step `CacheOwnership.tla` fuzzer, 2,000-step `CheckpointReservation.tla` fuzzer, and `pass6_aliased_vram_engine_snapshot_first_allocation_and_backing_accounting`).

## Context

Standard LRU KV eviction fails under heterogeneous workloads: it evicts high-compute long prefills ahead of cheap short prompts, ignores whether a checkpoint can be cheaply restored from RAM/NVMe (`host_restore_ns`), and ignores physical VRAM aliasing where hybrid SSM/state snapshots share physical pages with KV blocks. Furthermore, allocating KV pages *before* selecting an aliased snapshot caused KV pages `[0..k]` to poison `SnapshotId(0)`'s alias range and falsely trigger capacity deadlocks (see [`PM-001`](../post-mortems/PM-001-aliased-vram-kv-allocation-poisoning-snapshot-ranges.md)).

## Decision

1. **Offload-Aware GDSF Eviction & Single-Child Compaction** ([`src/cache.rs`](../../src/cache.rs)):
   - Compute eviction priority in nanoseconds per freed VRAM page (`clock_base_l + (miss_cost_ns * mult) / freed_pages`), using `min(prefill_ns, host_restore_ns)`, a `4×` reuse priority multiplier (`REUSE_PRIORITY_MULTIPLIER`), and monotonic inflation clock `inflation_l`.
   - Separate pin counts (`direct_pins` vs subtree `pins`) from GPU completion fences (`ready_after`, `last_use`) so eviction retires resources logically without corrupting in-flight kernels (`specs/CacheOwnership.tla`).
   - Compact unpinned single-child interior checkpoints (`compact_ancestor`) by prepending tail pages into the sole surviving child while propagating `prefill_ns` and `EvictionNoticeTracker::compacted_ancestors_for` through un-offered intermediate nodes.
   - Branch eviction (`evict_branch`) retires speculative/aborted branches strictly past `retain_up_to_tokens` **without inflating `inflation_l`**.
2. **Exact Union-Minimizing Snapshot-First Aliased Reservation** ([`src/reservation.rs`](../../src/reservation.rs)):
   - `select_snapshots_with_limit` excludes KV-blocked snapshot ranges and solves exact $O(N \log N)$ 2-snapshot union minimization under `writable_limit`.
   - `AliasedPagePool` enforces `specs/CheckpointReservation.tla` (`Guard -> Armed -> Copying -> Published -> Retired`) and `specs/ReclaimedPageMasking.tla` (`junk_pages` masking for unzeroed aliased pages).
   - `KvCacheEngine` enforces **snapshot-first allocation** (`allocate_snapshot_preserving_pages` / `allocate_inbound_snapshot_preserving_pages` guaranteeing `need_pages` remain), followed by unaliased-first `allocate_writable_pages`, and records exact `snapshot_backing_pages` in `CheckpointCost`.
3. **Read-Only Multi-Lane Quote Simulator & Work-Budgeted Cut Planner** ([`src/reservation.rs`](../../src/reservation.rs)):
   - `SnapshotQuotePool` simulates multi-request eviction feasibility without mutating live VRAM.
   - `CheckpointBudgeter::plan_cuts` allocates message anchors, open-reasoning preservation, and zero-charged fan-out leader endpoints within work/time budgets (`fallback_budget_fits`).

## Consequences

- **Positive**: Eliminates aliased-VRAM deadlocks, preserves reused & expensive prefixes under pressure, and upholds 100% physical page conservation (`allocated_kv_page_count == cache.owned_pages + inbound_reserved_pages`).
- **Trade-offs / Mitigations**: Aliased snapshot pages released without zeroing require callers to check `page_needs_masking(page)` until `mark_page_full_written(page)` clears the flag.

## Verification

```bash
cargo test tla_fuzzer_cache_ownership_3000_steps
cargo test tla_fuzzer_aliased_pool_and_snapshot_quote_2000_steps
cargo test pass6_aliased_vram_engine_snapshot_first_allocation_and_backing_accounting
```
