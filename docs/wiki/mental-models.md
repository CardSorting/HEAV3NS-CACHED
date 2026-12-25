<!-- [LAYER: UI] -->
# Maintainer Mental Models

Seven first-principles mental models govern every design choice in `heav3ns-cache`. Internalize these physical mechanisms before modifying any allocator, scheduler, store, or session bridge.

---

## 1. The Prefix Tree Is a Salted 64-Token Ledger (`src/hash.rs`, `src/cache.rs`)

Think of every prompt not as a raw `Vec<u32>`, but as a chain of immutable **64-token cryptographic checkpoints**:
- Every 64 tokens folds into an incremental `BLAKE2b-128` `PrefixKey` mixed with `cache_salt` and KV geometry identity.
- Lookup walks 64-token bucket slices in $O(L/64)$ rather than scanning token arrays or global hash tables.
- When `require_uncached_tail_token` is enabled, `lookup_below` deliberately stops strictly short of the full prompt so the inference engine always has at least one token left to produce next-token logits.

---

## 2. Aliased VRAM Is a Two-Sided Hydraulic Chamber (`src/reservation.rs`)

![Aliased VRAM & GDSF Eviction Machine](../visuals/03_aliased_vram_and_gdsf_eviction_machine_v1.0.0.jpg)

In hybrid Transformer + SSM/Mamba models, GPU HBM serves two masters: KV cache pages growing upward from index `0` and recurrent state snapshots aliasing the upper tail of VRAM downward from the top.
- **Snapshot-first clamping (`select_snapshots_with_limit`, `allocate_snapshot_preserving_pages`)** locks the high-index `snapshot_backing_pages` slice first and establishes the hard vertical boundary `writable_limit`.
- **Unaliased-first KV allocation (`allocate_writable_pages`)** fills low unaliased pages (`0..writable_limit`) so KV writes can **never** overwrite live snapshot memory (`0 overlap`).
- **Fence-guarded `junk_pages`**: Reclaimed pages whose GPU fence has not yet retired stay masked in `junk_pages` until `advance_completed(fence)` proves the hardware stream is finished reading them.

---

## 3. Offload-Aware GDSF Values Work Saved, Not Mere Recency (`src/cache.rs`)

Pure LRU evicts a 200 ms system prompt just because 50 short 2 ms turns ran after it. `heav3ns-cache` replaces LRU with **Offload-Aware Greedy-Dual-Size-Frequency (GDSF)**:
- Priority weights effective replacement cost as `min(prefill_ns, host_restore_ns)` divided by page footprint, with a `4x` boost for reused prefixes and role tiers (`Anchor` > `Message` > `Endpoint`).
- If a checkpoint is safely cached in fast L1 `MemoryStore` DRAM, `host_restore_ns << prefill_ns` drops its GPU retention priority automatically so VRAM yields to un-offloaded, high-cost prefixes.

---

## 4. `CopyEngineGate` Is a Dual-Lane DMA Traffic Controller (`src/copy_gate.rs`)

GPU peer-to-peer collective traffic (tensor-parallel all-reduce / CUDA graphs) and PCIe host offload/restore contend on hardware copy engines.
- `CopyEngineGate` arbitrates both streams without starving either: urgent H2D restores cap peer bursts at `MAX_PEER_STREAK_URGENT = 4`, while background D2H waves pace at `1:5` duty (`MAX_URGENT_BACKGROUND_WAVE_DURATION = 8ms`, `MAX_PEER_STREAK_BACKGROUND = 64`).
- If any peer CUDA graph faults mid-flight, `CopyEngineGate::poison(reason)` latches permanently fail-closed to prevent DMA corruption.

---

## 5. `CompositeStore` Enforces Strict Subset Containment (`Memory ⊆ Disk`) (`src/tiered.rs`)

L1 `MemoryStore` (4 KiB-aligned `SlabPool` DRAM) is **always a strict subset** of L2 `DiskStore` (atomic `.ckpt v3/v4` files on NVMe):
- Dropping an L1 DRAM entry under memory pressure is free and lossless because L2 already owns the durable copy.
- Spilling a delta checkpoint pins its own ancestor chain during `ensure_budget()` so disk eviction can never cannibalize a delta's parent.
- Evicting a cold prefix from L2 cascades **post-order** (children before parents, L1 before L2), guaranteeing `verify_subset_invariant()` never drifts.

---

## 6. Hierarchical Single-Flight Is a Two-Stage Dedup Funnel (`src/session.rs`)

![Hierarchical Single-Flight Dedup Funnel](../visuals/02_hierarchical_single_flight_dedup_funnel_v1.0.0.jpg)

When multiple concurrent agents share a long system/document trunk and branch into overlapping sub-tasks:
- **Stage 0 (`admit_or_reuse_settled`)**: Already-settled prompts short-circuit in $O(1)$ (`AlreadySettled`, `0` compute).
- **Stage 1 (Trunk Funnel)**: Concurrent siblings elect one trunk leader; followers sleep on a zero-spin `Condvar`.
- **Stage 2 (`claim_remaining_prefill`)**: When the trunk settles, waking followers re-enter single-flight on their remaining suffixes so identical sub-tasks (`TaskA`, `TaskB`) elect sole suffix leaders (`96 -> 32` pages, `0` duplicate trunk or suffix pages).

---

## 7. Finality Is Mechanical, Not Assumed (`reconcile_and_settle`)

No session is truly finished until:
1. Competing speculative forks are pruned bottom-up to their multi-hop LCA (`reconcile_divergent_branches`).
2. Winning continuation state is sealed via `compare_and_swap` and atomic CRC32 `H3CONT01` persistence.
3. `reconcile_and_settle(fence)` passes all three invariant rings (`CacheOwnership`, `AliasedPagePool`, `HostStore`) with `leaked_pages == 0` and records a `ReconciliationAuditEntry` in `settlement_ledger`.
