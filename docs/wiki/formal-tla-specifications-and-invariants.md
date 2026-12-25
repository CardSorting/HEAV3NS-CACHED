<!-- [LAYER: UI] -->
# Formal TLA+ Specifications & Runtime Invariants

`HEAV3NS-CACHE` salvages and preserves **8 formal TLA+ specifications** under [`specs/`](../../specs/CacheOwnership.tla), each directly paired with runtime `verify_invariants()` assertions and integration tests in [`tests/integration.rs`](../../tests/integration.rs).

---

## Specification-to-Code Correspondence Matrix

| TLA+ Specification | Domain & Safety Property Proven | Owning Rust Module(s) | Runtime Verification Surface |
|---|---|---|---|
| [`specs/CacheOwnership.tla`](../../specs/CacheOwnership.tla) | Prefix tree ownership, pin reference counting, parent-before-child liveness, fence-ordered publication & retirement | [`src/cache.rs`](../../src/cache.rs) | `PrefixCheckpointCache::verify_invariants()` |
| [`specs/CheckpointReservation.tla`](../../specs/CheckpointReservation.tla) | Aliased VRAM non-overlap between writable KV pages (`0..writable_limit`) and reserved recurrent snapshot backing slices | [`src/reservation.rs`](../../src/reservation.rs) | `AliasedPagePool::verify_invariants()`, `select_snapshots_with_limit` |
| [`specs/ReclaimedPageMasking.tla`](../../specs/ReclaimedPageMasking.tla) | Reclaimed GPU pages remain masked in `junk_pages` until monotonic `completed` fence passes `last_use_fence` / `last_write_fence` | [`src/cache.rs`](../../src/cache.rs), [`src/reservation.rs`](../../src/reservation.rs) | `PrefixCheckpointCache::advance_completed`, `AliasedPagePool::verify_invariants()` |
| [`specs/KvMigration.tla`](../../specs/KvMigration.tla) | Two-tier VMM page demotion (`device -> host`) and promotion (`host -> device`) atomicity and page conservation | [`src/migration.rs`](../../src/migration.rs), [`src/cache.rs`](../../src/cache.rs) | `KvMigrationController`, `commit_page_migration` |
| [`specs/CopyEngineGate.tla`](../../specs/CopyEngineGate.tla) | Bounded starvation-free arbitration between GPU peer graphs and urgent/background DMA waves, plus fail-closed poison latching | [`src/copy_gate.rs`](../../src/copy_gate.rs) | `CopyEngineGate::stats()`, `CopyEngineGate::is_poisoned()` |
| [`specs/OffloadTransfer.tla`](../../specs/OffloadTransfer.tla) | Host offload ticket lifecycle, compaction lineage forwarding, and safe slot release on error/cancellation | [`src/tiered.rs`](../../src/tiered.rs), [`src/slab.rs`](../../src/slab.rs) | `MemoryStore::verify_invariants()`, `DiskStore::verify_invariants()`, `CompositeStore::verify_subset_invariant()` |
| [`specs/AsyncTransfer.tla`](../../specs/AsyncTransfer.tla) | Asynchronous H2D/D2H slice transfer completion, `DrainGuard<T>` UAF prevention, and multi-rank barrier agreement | [`src/transfer.rs`](../../src/transfer.rs) | `AsyncTransferPipeline`, `DrainGuard<T>`, `MultiRankBarrier` |
| [`specs/SharedResident.tla`](../../specs/SharedResident.tla) | Shared resident checkpoint visibility across concurrent sessions, inbound restore dedup, and parent preservation on failed restore | [`src/session.rs`](../../src/session.rs), [`src/cache.rs`](../../src/cache.rs) | `KvCacheEngine::reconcile_and_settle()`, `SingleFlightCoordinator` |

---

## The Triple-Invariant Finality Contract

Calling `KvCacheEngine::reconcile_and_settle(completed_fence)` checks the composed cross-specification invariants atomically:

1. **Page Conservation (`leaked_pages == 0`)**: Every physical page index in `0..page_capacity` is accounted for in exactly one disjoint set: free unaliased, allocated to live ready/pending checkpoints, active session working pages, aliased snapshot backing, or fence-masked `junk_pages`.
2. **Pin & Tree Coherence**: Every node's `pin_count` equals its `direct_pins` plus active pinned children; no pinned node or ancestor of a ready node is evicted; every bucket index entry maps back to a live checkpoint.
3. **Tier Subset & Lineage Coherence**: Whenever a `HostStore` is attached (`MemoryStore`, `DiskStore`, or `CompositeStore`), `HostStore::verify_invariants()` confirms exact `SlabPool` slot accounting, disk budget limits, compacted lineage consistency, and `Memory ⊆ Disk`.

---

## Model-Checking & Maintenance Rule

Whenever a PR modifies state transitions in `cache.rs`, `reservation.rs`, `migration.rs`, `copy_gate.rs`, `tiered.rs`, `transfer.rs`, or `session.rs`:
1. Re-read the corresponding `specs/*.tla` invariant before implementing the state change.
2. Update the TLA+ model synchronously if a new legal state transition is intentionally introduced.
3. Add a deterministic regression test in [`tests/integration.rs`](../../tests/integration.rs) that asserts `reconcile_and_settle(...).leaked_pages == 0` under adversarial interleaving.
