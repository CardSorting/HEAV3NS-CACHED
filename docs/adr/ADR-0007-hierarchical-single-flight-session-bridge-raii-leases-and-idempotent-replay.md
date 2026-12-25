<!-- [LAYER: UI] -->
# ADR-0007: Hierarchical Multi-Stage Single-Flight Session Bridge, RAII Leases & Idempotent Replay

## Status

**Accepted** — Implemented & Verified (`src/session.rs`, `src/lib.rs`; verified by `session_bridge_prefill_fanout_dedup_failover_and_prompt_isolation`, `shared_trunk_coalescing_8_diverging_subagents_condvar_wakeup_and_failover`, `hierarchical_multi_stage_single_flight_trunk_and_suffix_dedup`, `pass6_idempotent_admit_or_reuse_settled_eliminates_async_retry_decode`, `pass7_failed_inbound_restore_preserves_gpu_parent_and_fallback_single_flight`, and `multithreaded_shared_engine_raii_session_lease_panic_and_chaos`).

## Context

Multi-agent swarms and parallel coding sessions suffer from four severe context-sharing failure modes: (1) **duplicate/triple work** when concurrent sessions prefill identical prompts or shared system/repo trunks simultaneously; (2) **post-trunk suffix stampedes** when siblings sharing a diverging suffix wake from a trunk flight and recompute the suffix in duplicate (see [`PM-003`](../post-mortems/PM-003-post-trunk-suffix-stampede-and-exact-host-hit-blindspot.md)); (3) **runaway context leaks** when panicked/hung worker sessions leave GPU pins, speculative intermediate flush checkpoints, or parent continuation pins uncollected; and (4) **async retry decode waste** when a retried request arrives milliseconds after the leader already settled.

## Decision

Unify all KV-cache subsystems behind [`KvCacheEngine`](../../src/session.rs) + thread-safe [`SharedKvCacheEngine`](../../src/session.rs) + panic-safe RAII [`SessionLease`](../../src/session.rs):

1. **5-Stage Admission Cascade** (`KvCacheEngine::admit_session`):
   - **Stage 1**: Exact GPU hit (`lookup_below`, respecting `require_uncached_tail_token`).
   - **Stage 2**: Shared-trunk or exact in-flight `InboundFlight` join (`join_matching_inbound`) bypassing redundant `HostStore::lookup`.
   - **Stage 3a / 3b**: Exact-prompt prefill fan-out AND shared-trunk coalescing (`shared_prefix_tokens` + aligned 64-token boundaries) with prompt-end isolation (leader decode tokens never leak to followers) and automatic leader failover preserving partial GPU trunks.
   - **Stage 4**: `HostStore::lookup` + optional `RestoreProfitability` gate + single-flight `InboundFlight` with atomic failure rollback preserving `flight.parent` GPU checkpoints onto every waiter.
   - **Stage 5**: Partial GPU hit + single-flight leader election (`PrefillAsLeader` / `PrefillIsolated`).
2. **Multi-Stage Hierarchical Single-Flight (`Trunk -> Sub-Trunk -> Exact Prompt`)**:
   - `KvCacheEngine::claim_post_wait_execution` + `SessionLease::wait_until_claimed(timeout)` run a zero-spin `Condvar` second-stage barrier after waking from a trunk or partial inbound restore—collapsing concurrent identical suffixes into 1 Leader + N Followers.
3. **TOCTOU-Free Idempotent Replay Bridge**:
   - `ContinuationStore` maintains O(1) `by_prefix` and `by_prompt_digest` indices; `SharedKvCacheEngine::admit_or_reuse_settled` atomically returns `SettledOrAdmitted::AlreadySettled(rec)` on exact prompt/header/conditioning match under one lock—eliminating both duplicate prefill and duplicate decode on retries.
4. **Leak-Proof Lifecycle & Orchestration**:
   - Dropping `SessionLease` (including on panic unwind) automatically aborts, triggers leader failover, wakes `Condvar` waiters, releases GPU & continuation pins, cancels pending async flush publications, and prunes intermediate side-leaves.
   - `heartbeat` + `reap_expired_sessions` reclaim hung remote agents; `inspect_session`, `plan_session_cuts`, `snapshot_quote_pool`, `select_demotable_checkpoints`, and `commit_page_migration` expose unified orchestrator controls.

## Consequences

- **Positive**: Zero duplicate trunk work, zero duplicate suffix work, zero async-retry decode waste, zero CPU busy-spinning, and zero VRAM/pin leaks under panic chaos.
- **Trade-offs / Mitigations**: `SharedKvCacheEngine` serializes metadata state transitions under a single `Mutex + Condvar` while actual GPU compute and DMA transfers execute completely outside the lock.

## Verification

```bash
cargo test hierarchical_multi_stage_single_flight_trunk_and_suffix_dedup
cargo test shared_trunk_coalescing_8_diverging_subagents_condvar_wakeup_and_failover
cargo test pass6_idempotent_admit_or_reuse_settled_eliminates_async_retry_decode
cargo test pass7_failed_inbound_restore_preserves_gpu_parent_and_fallback_single_flight
cargo test multithreaded_shared_engine_raii_session_lease_panic_and_chaos
```
