<!-- [LAYER: UI] -->
# Knowledge Reconciliation, Session Context Bridging & Finality Architecture

`HEAV3NS-CACHE` prevents **runaway context leaks**, **duplicate/triple agent prefill**, and **orphaned speculative KV branches** by coupling a deterministic multi-tier KV substrate with a strict four-phase **Admission → Single-Flight Deduplication → Branch Reconciliation → Settlement Finality** bridge in [`src/session.rs`](../../src/session.rs).

![Reconciliation, Settlement & Finality Vault](../visuals/04_reconciliation_settlement_and_finality_vault_v1.0.0.jpg)

---

## 1. The Four-Stage Admission & Deduplication Bridge

When an agent submits a `SessionRequest` through `SharedKvCacheEngine::admit_or_reuse_settled(req)` (or `KvCacheEngine::admit_session(req)`), the bridge resolves shared context through four deterministic stages before allocating a single new GPU KV page:

```mermaid
flowchart LR
    Req["SessionRequest"] --> S0["Stage 0: O(1) Idempotent Replay\n(admit_or_reuse_settled)"]
    S0 -- "Exact settled hit" --> Done0["AlreadySettled\n(0 compute)"]
    S0 -- "Miss" --> S1["Stage 1: GPU Exact/Prefix Lookup\n(O(L/64) buckets + lookup_below)"]
    S1 --> S2["Stage 2: Host L1/L2 & Inbound Dedup\n(join_matching_inbound + RestoreProfitability)"]
    S2 --> S3["Stage 3: Hierarchical Single-Flight\n(Exact Flight + Stage 3b Trunk + Condvar)"]
    S3 -- "Leader" --> Exec["Execute Prefill\n& flush_checkpoint"]
    S3 -- "Follower" --> Wait["wait_until_claimed\n(Stage-2 Suffix Re-Election)"]
    Wait --> Exec
    Exec --> Settle["settle_turn -> H3CONT01\n& reconcile_and_settle"]
```

### Stage 0 — TOCTOU-Free Idempotent Replay (`O(1)`)
- `SharedKvCacheEngine::admit_or_reuse_settled` acquires the engine mutex once and checks `ContinuationStore::find_by_prompt` / `find_by_prefix` using O(1) secondary indexes (`by_prefix`, `by_prompt_digest`), guarded by `verify_exact_prefix`.
- Duplicate retries return `SettledOrAdmitted::AlreadySettled(Arc<ContinuationRecord>)` immediately with **zero** KV page allocation and **zero** TOCTOU race window.

### Stage 1 — GPU Prefix Tree Lookup (`O(L/64)`)
- `PrefixHistory` computes incremental 64-token salted `BLAKE2b-128` block keys (`src/hash.rs`).
- `PrefixCheckpointCache::lookup` (or `lookup_below` when `require_uncached_tail_token` is enabled so decode logits always have at least one uncached token) walks 64-token bucket slices in $O(L/64)$ time.

### Stage 2 — Host Tier Lookup, Inbound Coalescing & Profitability Gating
- If L1 `MemoryStore` or L2 `DiskStore` holds a deeper prefix than GPU VRAM, `SingleFlightCoordinator::join_matching_inbound` coalesces concurrent waiters onto an already in-flight H2D restore rather than launching duplicate disk/DRAM reads.
- `RestoreProfitability` compares expected H2D restore time against estimated GPU prefill cost (`prefill_ns_per_token`) so tiny unrewarding host restores are skipped in favor of direct compute.

### Stage 3 — Hierarchical Single-Flight Deduplication (Zero-Spin `Condvar`)
- **Stage 3a (Exact Flight):** Identical concurrent prompts join one `FlightKey` leader (`prefill_dedup_hits`).
- **Stage 3b (Shared Trunk):** Diverging concurrent prompts sharing a common prefix (e.g., a 256-token system/context trunk) coalesce behind one trunk leader (`trunk_dedup_hits`) and block on a zero-spin `Condvar` (`wait_until_ready` / `wait_until_claimed`).
- **Stage-2 Post-Wait Suffix Election (`claim_post_wait_execution` / `claim_remaining_prefill`):** After the trunk leader flushes the shared prefix, waking siblings re-enter single-flight election on their remaining suffixes so identical sub-tasks (`TaskA`, `TaskB`) elect a single suffix leader instead of stampeding.
- **Verified Empirical Savings:**
  - 4 concurrent branching agents (`Trunk + TaskA` × 2, `Trunk + TaskB` × 2): **`96 -> 32` pages** (`3x` reduction, `0` duplicate trunk pages, `0` duplicate suffix pages).
  - 8 diverging siblings sharing a trunk: **`160 -> 48` pages** (`3.33x` reduction).

---

## 2. RAII Session Leases & Deterministic Leader Failover

Raw sessions that crash or panic while holding GPU pins cause silent VRAM leaks and follower deadlocks. `SharedKvCacheEngine` closes both vectors structurally:

1. **RAII `SessionLease`**: Every admitted session returns a `SessionLease`. Dropping an unsettled lease automatically calls `abort_session(discard_on_drop)`, unpins every held GPU checkpoint, and releases reserved pages.
2. **Atomic Leader Failover**: `SingleFlightCoordinator::abort_prefill_session_all` immediately promotes the oldest queued follower (`PrefillFailover::Promoted`) and signals the `Condvar`, keeping all remaining followers coalesced with zero thundering herd.
3. **Liveness Reaping**: Long-running leaders call `lease.heartbeat()`, while `reap_expired_sessions(max_idle)` cleanly aborts stalled sessions whose heartbeat expired.

---

## 3. Multi-Hop LCA Branch Reconciliation & Continuation Vault

When multi-agent orchestrators fork speculative reasoning branches from a shared session via `fork_session`:

- **Optimistic Concurrency (`compare_and_swap`)**: `ContinuationStore::compare_and_swap` validates expected parent/fingerprint state before advancing a continuation ID, returning `Error::State` instead of silently clobbering concurrent agent progress.
- **Multi-Hop Lowest Common Ancestor (`find_common_ancestor`)**: `reconcile_divergent_branches(winning_id, &losing_ids)` walks arbitrary-depth ancestor chains to locate the exact LCA for every losing branch.
- **Bottom-Up Branch Pruning**: Losing nodes are evicted strictly bottom-up from leaf to LCA using bucketized $O(\sum L_h / 64)$ `evict_branch` so the shared LCA remains completely intact while every losing page and continuation record is reclaimed (`total_side_leaves_pruned`).
- **Winner Promotion**: The winning branch leaf is promoted to `RetentionRole::Anchor` and marked `offloadable` for L1/L2 persistence.
- **Durable `H3CONT01` Vault**: `save_snapshot` / `load_snapshot` persist the full continuation lineage via atomic `.tmp -> fsync -> rename` with an IEEE CRC32 checksum, rejecting truncated or tampered files fail-closed.

---

## 4. Settlement Finality (`reconcile_and_settle`)

Every turn lifecycle culminates in `KvCacheEngine::reconcile_and_settle(completed_fence) -> Result<FinalityReport>`, which enforces a **Triple-Invariant Finality Lock** and appends an immutable `ReconciliationAuditEntry` to `settlement_ledger`:

| Lock Ring | Verified Surface | Enforced Guarantee |
|---|---|---|
| **Ring 1 — CacheOwnership** | `PrefixCheckpointCache::verify_invariants()` | Pin counts, parent-child links, fence ordering, bucket index consistency, and ready state match [`specs/CacheOwnership.tla`](../../specs/CacheOwnership.tla). |
| **Ring 2 — AliasedPagePool** | `AliasedPagePool::verify_invariants()` | `writable_limit` non-overlap against `snapshot_backing_pages`, `junk_pages` masking, and `leaked_pages == 0` match [`specs/CheckpointReservation.tla`](../../specs/CheckpointReservation.tla) & [`specs/ReclaimedPageMasking.tla`](../../specs/ReclaimedPageMasking.tla). |
| **Ring 3 — HostStore** | `HostStore::verify_invariants()` (`MemoryStore`, `DiskStore`, `CompositeStore`) | `SlabPool` slot conservation, disk byte budget accounting, compacted lineage integrity, and strict `Memory ⊆ Disk` subset preservation. |

---

## Related References

- [ADR-0007: Hierarchical Single-Flight Session Bridge](../adr/ADR-0007-hierarchical-single-flight-session-bridge-raii-leases-and-idempotent-replay.md)
- [ADR-0008: Durable Continuation Snapshots & Multi-Hop LCA Reconciliation](../adr/ADR-0008-durable-continuation-snapshots-multi-hop-lca-reconciliation-and-finality-audit.md)
- [PB-002: Single-Flight Leader Failover & Suffix Stampede](../playbooks/PB-002-single-flight-leader-failover-suffix-stampede-and-stale-session-reaping.md)
- [PB-005: Continuation Snapshot Tamper, CAS Conflict & Divergent Reconciliation](../playbooks/PB-005-continuation-snapshot-tamper-cas-conflict-and-divergent-branch-reconciliation.md)
