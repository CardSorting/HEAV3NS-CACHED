<!-- [LAYER: UI] -->
# ADR-0008: Durable `H3CONT01` Continuation Snapshots, Multi-Hop LCA Reconciliation & Finality Audit

## Status

**Accepted** — Implemented & Verified (`src/session.rs`, `src/tiered.rs`; verified by `knowledge_reconciliation_cas_divergent_branches_and_stale_reaper`, `continuation_snapshot_persistence_restart_recovery_and_corrupt_tamper`, `nested_multi_hop_lca_branch_reconciliation_and_malformed_rans_defense`, and `pass6_drain_guard_unwind_safety_sharded_consensus_and_graceful_shutdown`).

## Context

In multi-branch agent exploration (speculative trees, competing worker forks, and multi-turn restarts), three finality gaps break production reliability: (1) concurrent agents advancing the same continuation handle suffer silent lost updates without optimistic concurrency control; (2) reconciling nested multi-hop forks (`trunk -> mid_a -> leaf_a` vs. `trunk -> mid_b -> leaf_b`) fails if parent continuations are deleted before children or if retention boundaries use immediate parents rather than the true lowest common ancestor (LCA); and (3) purely in-memory continuation stores lose all `continuation_id` lineage across process restarts even when `.ckpt` files survive on `DiskStore`.

## Decision

1. **Transactional Acyclic `ContinuationStore` with Optimistic CAS** ([`src/session.rs`](../../src/session.rs)):
   - Bounded LRU (`DEFAULT_MAX_CONTINUATIONS = 1_024`, `DEFAULT_MAX_CONTINUATION_BYTES = 1 GiB`) with `Arc`-shared tokens/conditioning, live-child & active-session parent pinning, fail-closed `verify_exact_prefix`, multi-hop cycle rejection, `compare_and_swap(expected_revision, ...)`, and `SessionRequest::expected_parent_revision`.
   - Cycle-guarded lineage graph queries: `lineage(id)`, `children_of(parent_id)`, and exact `find_common_ancestor(id_a, id_b)`.
2. **Zero-Dependency CRC32 Atomic Continuation Persistence (`H3CONT01`)** ([`src/session.rs`](../../src/session.rs)):
   - `save_snapshot` / `load_snapshot` (exposed on `KvCacheEngine` & `SharedKvCacheEngine` as `save_continuations` / `load_continuations`) serialize all records, LRU recency, lineage, and `next_revision` with magic `H3CONT01`, version `1`, trailing CRC32 authentication (`Error::Checksum(ChecksumDomain::Stored)` on any bit flip or truncation), and `.tmp` + `sync_data()` + `rename` atomicity.
   - Volatile GPU `checkpoint_id` values clear safely on load while `prefix_key` and `by_prompt_digest` resume straight off recovered `DiskStore` `.ckpt` files.
3. **Multi-Hop LCA Branch Reconciliation, Settlement Ledger & Full-Stack Finality Barrier** ([`src/session.rs`](../../src/session.rs)):
   - `reconcile_divergent_branches` promotes the winner (`Anchor` + `preserve_boundary` + `offloadable`), computes each loser's exact trunk boundary via `find_common_ancestor`, sorts losing subtrees deepest-first for clean bottom-up deletion, prunes losing GPU branches without inflating `inflation_l`, and appends an immutable `ReconciliationAuditEntry` to `settlement_ledger`.
   - `reconcile_and_settle(fence)` and `close_gracefully(fence, force_abort_sessions)` advance fences, settle host/inbound events, and verify **every** invariant across GPU `PrefixCheckpointCache`, `AliasedPagePool`, attached `HostStore::verify_invariants()`, and physical KV page conservation (`FinalityReport { invariants_ok: true, host_invariants_ok: true, leaked_pages: 0 }`).

## Consequences

- **Positive**: Competing agent forks converge into auditable canonical finality with zero orphaned continuations, zero lost updates, and seamless cold-restart recovery off disk.
- **Trade-offs / Mitigations**: `load_snapshot` refuses to overwrite the store while live sessions hold continuation pins (`Error::State`), guaranteeing startup-only atomic hydration.

## Verification

```bash
cargo test knowledge_reconciliation_cas_divergent_branches_and_stale_reaper
cargo test continuation_snapshot_persistence_restart_recovery_and_corrupt_tamper
cargo test nested_multi_hop_lca_branch_reconciliation_and_malformed_rans_defense
cargo test pass6_drain_guard_unwind_safety_sharded_consensus_and_graceful_shutdown
```
