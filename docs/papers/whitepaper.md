<!-- [LAYER: UI] -->
# Technical Whitepaper — `HEAV3NS-CACHE` Multi-Tier KV-Cache Substrate

<p align="center">
  <a href="README.md">Papers Hub</a> ·
  <a href="companion-brief.md">Companion Brief</a> ·
  <a href="philosophy.md">Philosophy</a> ·
  <a href="empirical-benchmarking.md">Empirical Benchmarking</a> ·
  <a href="../visuals/VISUAL_GUIDE.md">Visual Plates</a>
</p>

**Version:** `0.1.0` (Passes 1–7 Consolidated)  
**Crate:** `heav3ns-cache` (`Rust Edition 2024`, MSRV `1.88`, Apache-2.0)

---

## Abstract

We present **HEAV3NS-CACHE**, a standalone, hardware-agnostic Rust KV-cache substrate (`21,947` LOC Rust + `3,152` LOC native SIMD/CUDA codecs + `2,149` LOC across `8` TLA+ specifications) unifying five tiers of inference memory management: (0) salted 64-token `BLAKE2b-128` prefix identity and 4 KiB-aligned geometry; (1) an $O(L/64)$ bucketized GPU prefix tree with offload-aware GDSF eviction, single-child row compaction, snapshot-first aliased VRAM reservation, fence-masked page reclamation, and two-tier VMM migration; (2) starvation-free `CopyEngineGate` DMA arbitration and `DrainGuard<T>` async multi-rank transfer pipelines; (3) strict `Memory ⊆ Disk` L1 DRAM (`SlabPool`) / L2 NVMe (`FLARECKP v3/v4` + `FLRCAT01`) tiered storage with lossless `ZKV1`/`GKV1` compression and self-healing startup; and (4) a thread-safe multi-agent session bridge (`SharedKvCacheEngine` + RAII `SessionLease`) implementing two-stage hierarchical single-flight deduplication, atomic `O(1)` idempotent replay, CRC32-sealed `H3CONT01` continuation vaults, multi-hop LCA branch reconciliation, and triple-invariant settlement finality (`leaked_pages == 0`).

![Plate 1 — HEAV3NS-CACHE Multi-Tier KV Architecture](../visuals/01_heav3ns_cache_5tier_architecture_v1.0.0.jpg)

---

## 1. Tier 0: Salted 64-Token Prefix Identity & Geometry (`src/hash.rs`, `src/geometry.rs`)

For a token sequence $T = (t_0, \dots, t_{L-1})$, cache geometry identity $I \in \{0,1\}^{256}$, optional `cache_salt` $S$, and ordered `ConditioningEvent`s $E$:
- `PrefixHistory` partitions $T$ into aligned blocks of `HASH_BLOCK_TOKENS = 64` tokens.
- Each boundary key $K_b = \langle 64b, \text{BLAKE2b-128}(K_{b-1} \parallel T_{64(b-1)..64b} \parallel E_b) \rangle$ folds incrementally from the salted root hash $K_0 = \text{BLAKE2b-128}(I \parallel S)$.
- Multi-rank KV geometry (`CacheGeometry` / `Layout`) pads every tensor plane to `BLOCK_BYTES = 4096` bytes for Direct-I/O and computes address-independent `fingerprint` and `shard_fingerprint` digests.

---

## 2. Tier 1: GPU Prefix Tree, Offload-Aware GDSF & Snapshot-First Aliased VRAM

### 2.1 Bucketized Lookup & Eviction (`src/cache.rs`)
Checkpoints are indexed by their 64-token aligned block digest (`bucket`), reducing longest-prefix lookup to $O(L/64)$ independent of total cache cardinality, and branch eviction (`evict_branch`) to $O(\sum L_h / 64)$.

For any evictable checkpoint node $n$, `PrefixCheckpointCache::gdsf_priority` computes:

$$\text{GDSF}(n) = L_{\text{base}}(n) + \left\lfloor \frac{\text{miss\_cost\_ns}(n) \times M_{\text{reuse}}(n)}{\text{freed\_pages}(n)} \right\rfloor$$

where:
- $\text{miss\_cost\_ns}(n) = \min(\text{prefill\_ns}(n), \text{host\_restore\_ns}(n))$ when a verified host-tier copy exists (dropping GPU priority automatically once offloaded to fast L1 DRAM),
- $M_{\text{reuse}}(n) = \texttt{REUSE\_PRIORITY\_MULTIPLIER} = 4$ if $n$ has experienced at least one reuse hit, else $1$,
- $\text{freed\_pages}(n) = \max(1, |\text{tail\_pages}(n)| + \text{snap}(n))$ for leaves and $\max(1, \text{snap}(n))$ for internal nodes,
- Tie-breaking obeys total order `eviction_key(n) = (gdsf_priority, RetentionRank(use_epoch, role, consumed_tokens), id)` where `RetentionRole::Endpoint < Message < Anchor`.

### 2.2 Snapshot-First Aliased VRAM & Fence Masking (`src/reservation.rs`)
In hybrid attention + recurrent/SSM architectures, snapshot rows $s \in [0, S)$ alias high physical KV page ranges $[a_s, b_s) \subseteq [0, P)$. `AliasedPagePool` enforces two safety invariants from [`CheckpointReservation.tla`](../../specs/CheckpointReservation.tla) and [`ReclaimedPageMasking.tla`](../../specs/ReclaimedPageMasking.tla):
1. **Non-Overlap:** Every allocated writable KV page $p$ satisfies $p < \text{writable\_limit}$, where `select_snapshots_with_limit` and `allocate_snapshot_preserving_pages` reserve snapshot backing ranges first and `allocate_writable_pages` allocates unaliased low indices first.
2. **Fence-Guarded Reclamation:** Any retired page $p$ with $\text{last\_use\_fence}(p) > F_{\text{completed}}$ stays masked in `junk_pages` until `advance_completed(F)` proves hardware completion.

---

## 3. Tier 2: `CopyEngineGate` Arbitration & Zero-UAF Async Transport

[`CopyEngineGate`](../../src/copy_gate.rs) (modeled in [`CopyEngineGate.tla`](../../specs/CopyEngineGate.tla)) arbitrates three contending DMA classes without starvation:
- **Peer Graphs** (TP collectives / CUDA graphs): yield after `MAX_PEER_STREAK_URGENT = 4` steps when urgent H2D restores wait, or after `MAX_PEER_STREAK_BACKGROUND = 64` steps under steady background D2H traffic.
- **Urgent H2D Restores:** preempt background waves with bounded deferral (`MAX_URGENT_WAVES_BEFORE_BACKGROUND = 2`).
- **Background D2H Captures:** pace at `1:5` duty (`URGENT_BACKGROUND_WAVE_DUTY_NUM / DEN`, `MAX_URGENT_BACKGROUND_WAVE_DURATION = 8 ms`, default `GATED_BACKGROUND_BATCH_BYTES = 4 MiB`).
- **Fail-Closed Poisoning:** `CopyEngineGate::poison(reason)` terminally blocks all future peer and offload calls (`Error::Poisoned`), while `PEER_GRAPH_GATE_TIMEOUT = 120 s` prevents indefinite host hangs.

[`AsyncTransferPipeline`](../../src/transfer.rs) pairs `SliceLayout` multi-rank gather/scatter, `WindowCoverage` exact ordering, `MultiRankBarrier` FIFO quorum agreement, `agree_sharded_records`, and `DrainGuard<T>`, which enforces **leak-over-UAF**: if registered `SlabPool` memory cannot drain active DMA transfers before drop, `SlabPool::leak()` sacrifices virtual memory rather than risking DMA Use-After-Free.

---

## 4. Tier 3: Strict `Memory ⊆ Disk` Composite Storage & Lossless Codecs

[`CompositeStore`](../../src/tiered.rs) couples 4 KiB-aligned L1 `MemoryStore` (`SlabPool`) and L2 `DiskStore` (`FLARECKP` `.ckpt v3/v4` + `FLRCAT01` `.catalog`) under four hard invariants:
1. **Strict Subset Containment (`Memory ⊆ Disk`):** Verified continuously by `CompositeStore::verify_subset_invariant()`. L1 eviction is lossless; L2 eviction cascades **post-order** (descendants before ancestors, L1 before L2).
2. **Self-Parent Chain Pinning & Compaction Forwarding:** Spilling a delta pins its ancestor chain during `ensure_budget()`. GPU single-child compaction propagates via `HostStore::on_compacted` and transitive `compacted_ancestors_for` even across un-offered intermediate checkpoints.
3. **Self-Healing Disk Startup & Transactional Rollback:** Atomic `.tmp -> fsync -> rename` writes clean up `.tmp` on failure; `scan_directory` quarantines corrupt, truncated, or filename-swapped `.ckpt` files (`*.corrupt`) instead of aborting startup; `MemoryStore` rolls back allocated `SlabPool` slots atomically on any transfer, codec, or index error.
4. **Bit-Exact Lossless Compression:** `ZKV1/v1` (SIMD 64-pivot f32 matrix predictor + parallel Zstd) and `GKV1/v2` (32-way interleaved rANS32 + CUDA reference kernel) enforce pre-allocation bounds validation against malformed/OOM streams.

---

## 5. Tier 4: Two-Stage Hierarchical Single-Flight & Multi-Hop LCA Finality

[`SharedKvCacheEngine`](../../src/session.rs) coordinates concurrent multi-agent sessions across a 5-stage admission cascade plus Stage-2 suffix re-election:
- **Stage 0 (`admit_or_reuse_settled`):** Single-lock $O(1)$ lookup across `by_prefix` and `by_prompt_digest` returning `AlreadySettled` with zero TOCTOU race and zero compute on retries.
- **Stage 1–5 Admission:** GPU `lookup_below` (honoring `require_uncached_tail_token`) → Stage-2 `join_matching_inbound` → Stage-3a/3b exact and shared-trunk coalescing (`Condvar`, `0%` CPU spin) → Stage-4 `HostStore::lookup` gated by `RestoreProfitability` (50% prefill-cost threshold) → Stage-5 leader election.
- **Stage-2 Post-Wait Suffix Election (`claim_post_wait_execution` / `claim_remaining_prefill`):** Waking trunk followers re-enter single-flight on their remaining suffixes (`PostWaitDecision::{ReadyExact, JoinedFlight, ExecuteAsLeader, ExecuteIsolated}`), eliminating post-trunk suffix stampedes (`96 -> 32` pages, `0` dup trunk, `0` dup suffix).
- **Multi-Hop LCA Reconciliation & Finality:** Competing forks settle via optimistic `compare_and_swap`, bottom-up `find_common_ancestor` pruning (`reconcile_divergent_branches`), atomic CRC32 `H3CONT01` snapshot persistence, and `reconcile_and_settle(fence)` verifying all three invariant rings (`CacheOwnership`, `AliasedPagePool`, `HostStore`) with `leaked_pages == 0`.
