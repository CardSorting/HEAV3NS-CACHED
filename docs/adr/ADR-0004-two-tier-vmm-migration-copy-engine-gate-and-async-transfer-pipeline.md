<!-- [LAYER: UI] -->
# ADR-0004: Two-Tier VMM Migration, Copy Engine Gate, Async Transfer Pipeline & DrainGuard

## Status

**Accepted** — Implemented & Verified (`src/migration.rs`, `src/copy_gate.rs`, `src/transfer.rs`, `src/session.rs`; verified by 3,000-step `AsyncTransfer.tla` fuzzer, `MultiRankBarrier` fuzzer, multithreaded `CopyEngineGate` stress, and `DrainGuard` unwind tests).

## Context

In multi-tier GPU/host KV-cache deployments, background D2H offload captures starve urgent H2D prompt restores on shared PCIe Copy Engines, uncoordinated VMM page migrations corrupt in-flight kernels, multi-rank partial acceptances hang barriers, and panicking or timed-out hardware drains can unmap host memory while DMA/RDMA engines still reference it.

## Decision

1. **Two-Tier VMM Page Migration** ([`src/migration.rs`](../../src/migration.rs), [`src/session.rs`](../../src/session.rs)):
   - `KvMigrationController` enforces `specs/KvMigration.tla`: pins the target checkpoint during active DMA, checks quiescence (`last_use <= completed`), rolls back cleanly on abort, and swaps page mappings atomically (`KvCacheEngine::commit_page_migration` synchronizing `PrefixCheckpointCache::remap_tail_pages` and `AliasedPagePool::allocate_specific_page`).
   - `expand_kv_migration_quanta` slices copies to 8 MiB quanta and elides redundant D2H writes against `SharedHostKvBacking` (`specs/SharedResident.tla`); `coalesce_descriptors` merges contiguous runs within batch limits.
2. **Priority-Aware `CopyEngineGate`** ([`src/copy_gate.rs`](../../src/copy_gate.rs)):
   - Enforces `specs/CopyEngineGate.tla`: isolates `Urgent` H2D restores (4-step streaks, 4 ms peer credits) from `Background` D2H captures (64-step streaks, 1:5 duty-cycled urgent background waves capped at 8 ms) with terminal `poison()` semantics on hardware fault.
3. **Formal `AsyncTransferPipeline`, `MultiRankBarrier`, `SliceLayout`, `WindowCoverage` & Sharded Consensus** ([`src/transfer.rs`](../../src/transfer.rs)):
   - `AsyncTransferPipeline` enforces all `specs/AsyncTransfer.tla` invariants (bounce-slot conservation, background bounce caps, epoch cancellation, faulted-DMA ownership retention, `can_release()` unmap guard).
   - `MultiRankBarrier` enforces `specs/OffloadTransfer.tla` (FIFO per-rank window ordering, partial-acceptance error propagation, exact single-reply finality).
   - `agree_sharded_records` implements fixed-point multi-rank startup consensus (`selene/src/shard.rs::agree_with_packed`) intersecting shape/row availability and pruning orphans and rowless dead leaves.
4. **Unwind-Safe `DrainGuard<T>`** ([`src/transfer.rs`](../../src/transfer.rs)):
   - Retains (`std::mem::forget`) any guarded DMA/slab resource on drop or panic unwind unless `confirm_drained()` was explicitly called, matching `helios/src/server/session.rs::DrainGuard`.

## Consequences

- **Positive**: Urgent prompt restores never suffer head-of-line Copy Engine starvation, multi-rank transfers have mathematically verified finality, and unconfirmed drains never trigger IOMMU/DMA use-after-free faults.
- **Trade-offs / Mitigations**: Unconfirmed `DrainGuard` drops intentionally leak process address space until exit rather than risking kernel/GPU memory corruption.

## Verification

```bash
cargo test multithreaded_copy_engine_gate_stress_and_poison
cargo test tla_fuzzer_async_transfer_pipeline_3000_steps
cargo test tla_fuzzer_multi_rank_barrier_and_export_fits
cargo test tla_kv_migration_quiescence_rollback_and_undrained_leak
cargo test pass6_drain_guard_unwind_safety_sharded_consensus_and_graceful_shutdown
cargo test pass7_orchestrator_cut_planning_quote_pool_vmm_migration_and_session_inspection
```
