<!-- [LAYER: UI] -->
# Engineering Handoff Docket — `HEAV3NS-CACHE` (`v0.1.0`, Passes 1–7)

> [!IMPORTANT]
> **Purpose:** This docket is the single authoritative continuity transfer for engineers and autonomous agents taking over `heav3ns-cache`. Every claim, metric, file path, and invariant below is grounded directly in live Rust source and verified CI commands.

---

## 1. Mission & Architectural Summary

`HEAV3NS-CACHE` salvages, distills, and hardens the entire multi-tier KV-cache subsystem from NVIDIA Hyperflare / Flare into one self-contained, zero-bloat Rust library crate (`Edition 2024`, MSRV `1.88`, Apache-2.0, **4 core runtime dependencies**: `blake2`, `crc32fast`, `libc`, `twox-hash` + optional `codec` feature: `rayon`, `zstd-safe`, `cc`).

![Plate 1 — HEAV3NS-CACHE Multi-Tier KV Architecture](../visuals/01_heav3ns_cache_5tier_architecture_v1.0.0.jpg)

---

## 2. Verified Hard-Fought Wins Ledger (Passes 1–7)

| Pass | Milestone Focus | Key Salvaged & Hardened Capabilities | Verification Anchor |
|---|---|---|---|
| **Pass 1–2** | Core Distillation & Salvage | Distilled 15 Rust modules, 2 native codecs (`ZKV1/v1` 64-pivot f32 predictor + Zstd, `GKV1/v2` 32-way rANS32 + CUDA source), 8 formal TLA+ specs (`specs/*.tla`), GPU prefix cache + GDSF + compaction, aliased reservation, VMM migration, `CopyEngineGate`, `WindowCoalescer`, `CompositeStore`, `KvCacheEngine` | [`src/lib.rs`](../../src/lib.rs) |
| **Pass 3** | Transport & Session Bridge | Salvaged `transfer.rs` (`SliceLayout`, `WindowCoverage`, `AsyncTransferPipeline`, `MultiRankBarrier`, `ExportChain`/`export_fits`); built `SharedKvCacheEngine`, panic-safe RAII `SessionLease`, `compare_and_swap` CAS, `reconcile_divergent_branches`, `reap_expired_sessions` | [`src/transfer.rs`](../../src/transfer.rs), [`src/session.rs`](../../src/session.rs) |
| **Pass 4** | Production Hardening & Complexity | `DiskStore` codec + multi-rank replication + `.catalog` on close, `v4` exact byte-window coalescing, GPU row-compaction propagation to DRAM, $O(L/64)$ GPU bucket lookup, shared-trunk coalescing (`8` diverging siblings: `160 -> 48` pages), zero-spin `Condvar` `wait_until_ready`, async-fence `pending_own_checkpoint` promotion/cancel, OOM DoS length check before allocation, `Rate` NaN/Inf sanitization, bounds-checked `InMemoryKvBackend` | [`src/tiered.rs`](../../src/tiered.rs), [`src/cache.rs`](../../src/cache.rs), [`src/rates.rs`](../../src/rates.rs) |
| **Pass 5** | Hierarchical Dedup & Durable Continuity | `HostStore::on_compacted` + `verify_invariants()`, `CompositeStore` self-parent chain pinning & post-order eviction cascade, 2-stage hierarchical single-flight (`claim_post_wait_execution` / `claim_remaining_prefill` / `wait_until_claimed`: **`96 -> 32` pages**, `0` dup trunk + `0` dup suffix), durable IEEE CRC32 `H3CONT01` `ContinuationStore` snapshots, multi-hop LCA `find_common_ancestor` bottom-up reconciliation, malformed rANS32 decode defense | [`src/session.rs`](../../src/session.rs), [`src/codec/gkv1.rs`](../../src/codec/gkv1.rs) |
| **Pass 6** | Snapshot-First Safety & Zero-TOCTOU | Snapshot-first aliased VRAM allocation (`allocate_snapshot_preserving_pages` + unaliased-first `allocate_writable_pages` + exact `snapshot_backing_pages`), exact host hits + `require_uncached_tail_token` + `lookup_below` + Stage-2 `join_matching_inbound` + Stage-4 `RestoreProfitability` gate, TOCTOU-free `admit_or_reuse_settled` + O(1) `by_prefix`/`by_prompt_digest`, `compacted_ancestors_for` through un-offered intermediates, $O(\sum L_h/64)$ bucketized `evict_branch`, `DrainGuard<T>`, `agree_sharded_records`, `close_gracefully` | [`src/reservation.rs`](../../src/reservation.rs), [`src/session.rs`](../../src/session.rs), [`src/transfer.rs`](../../src/transfer.rs) |
| **Pass 7** | Self-Healing Crash Recovery & Observability | Self-healing `scan_directory` quarantining corrupt/truncated/swapped `.ckpt` + `.tmp` rollback on write failure, atomic `MemoryStore` `SlabPool` rollback on transfer/codec/index error, `offered_keys` eviction cleanup & post-eviction re-offload, failed inbound restore GPU parent preservation, `CompositeStore::is_covered_endpoint`, `inspect_session` / `plan_session_cuts` / `snapshot_quote_pool` / `select_demotable_checkpoints` / `commit_page_migration` | [`src/record.rs`](../../src/record.rs), [`src/tiered.rs`](../../src/tiered.rs), [`src/session.rs`](../../src/session.rs) |

---

## 3. Core Physical Mechanisms (Visual Plates 2–6)

![Plate 2 — Hierarchical Single-Flight Dedup Funnel](../visuals/02_hierarchical_single_flight_dedup_funnel_v1.0.0.jpg)

![Plate 3 — Aliased VRAM & GDSF Eviction Machine](../visuals/03_aliased_vram_and_gdsf_eviction_machine_v1.0.0.jpg)

![Plate 4 — Reconciliation, Settlement & Finality Vault](../visuals/04_reconciliation_settlement_and_finality_vault_v1.0.0.jpg)

![Plate 5 — CopyEngineGate and Zero-UAF DMA Drain](../visuals/05_copy_engine_gate_and_dma_drain_safety_v1.0.0.jpg)

![Plate 6 — CompositeStore Subset and Self-Healing Disk](../visuals/06_composite_store_subset_and_self_healing_ckpt_v1.0.0.jpg)

---

## 4. Session Lifecycle State Machine

```mermaid
stateDiagram-v2
    [*] --> Admitted : admit_or_reuse_settled()
    Admitted --> AlreadySettled : Stage 0 O(1) hit (0 compute)
    AlreadySettled --> [*]
    Admitted --> ExecutingLeader : Elected leader (exact or trunk)
    Admitted --> WaitingFollower : Joined active leader / inbound restore
    WaitingFollower --> Stage2Claim : Condvar wakeup (0% CPU spin)
    Stage2Claim --> ExecutingLeader : claim_remaining_prefill() -> ExecuteAsLeader
    Stage2Claim --> WaitingFollower : JoinedFlight
    Stage2Claim --> AlreadySettled : ReadyExact
    Stage2Claim --> Aborted : Timeout / Lease Drop
    ExecutingLeader --> ExecutingLeader : flush_checkpoint() / heartbeat()
    ExecutingLeader --> Settled : settle_turn() -> H3CONT01 + CAS
    ExecutingLeader --> Aborted : abort_session() / Drop / reap_expired_sessions()
    Aborted --> WaitingFollower : Atomic leader failover (oldest waiter promoted)
    Settled --> Reconciled : reconcile_divergent_branches() + reconcile_and_settle()
    Reconciled --> [*]
```

---

## 5. Module Ownership & File Map

| Path | Ownership & Role |
|---|---|
| [`src/types.rs`](../../src/types.rs), [`src/hash.rs`](../../src/hash.rs), [`src/geometry.rs`](../../src/geometry.rs), [`src/rates.rs`](../../src/rates.rs) | Foundational newtypes, `Error`/`ChecksumDomain`, 64-token `BLAKE2b-128`, 4 KiB geometry, NaN/Inf-sanitized `Rate` & `RestoreProfitability` |
| [`src/cache.rs`](../../src/cache.rs), [`src/reservation.rs`](../../src/reservation.rs), [`src/migration.rs`](../../src/migration.rs) | GPU prefix tree, GDSF eviction, row compaction, snapshot-first `AliasedPagePool`, `junk_pages` masking, VMM `KvMigrationController` |
| [`src/copy_gate.rs`](../../src/copy_gate.rs), [`src/transfer.rs`](../../src/transfer.rs) | `CopyEngineGate` DMA fairness/poisoning, `AsyncTransferPipeline`, `DrainGuard<T>`, `MultiRankBarrier`, `agree_sharded_records` |
| [`src/index.rs`](../../src/index.rs), [`src/slab.rs`](../../src/slab.rs), [`src/record.rs`](../../src/record.rs), [`src/tiered.rs`](../../src/tiered.rs) | Host tree index, 4 KiB `SlabPool`, self-healing `FLARECKP` `.ckpt v3/v4` & `FLRCAT01` `.catalog`, `MemoryStore`, `DiskStore`, `CompositeStore`, `WindowCoalescer` |
| [`src/codec/`](../../src/codec/mod.rs), [`native/kv_codec_cpu.cpp`](../../native/kv_codec_cpu.cpp), [`native/kv_codec_gpu.cu`](../../native/kv_codec_gpu.cu) | Lossless `ZKV1/v1` (64-pivot f32 matrix predictor + Zstd) & `GKV1/v2` (32-way rANS32 + CUDA source) |
| [`src/session.rs`](../../src/session.rs) | `KvCacheEngine`, `SharedKvCacheEngine`, `SessionLease`, `SingleFlightCoordinator`, `ContinuationStore`, LCA reconciliation, `reconcile_and_settle` |
| [`specs/`](../../specs/CacheOwnership.tla) | 8 formal TLA+ specifications (`AsyncTransfer`, `CacheOwnership`, `CheckpointReservation`, `CopyEngineGate`, `KvMigration`, `OffloadTransfer`, `ReclaimedPageMasking`, `SharedResident`) |
| [`tests/integration.rs`](../../tests/integration.rs) | 36 integration, concurrency, crash-recovery, and adversarial fuzzing tests |

---

## 6. Non-Negotiable Red Lines

1. **Never weaken invariants or CI gates** (`verify_invariants()`, `verify_subset_invariant()`, `.docs-check.json`, `-D warnings`) to force a pass.
2. **Never unmap a registered `SlabPool` with live DMA transfers** — preserve `DrainGuard<T>` leak-over-UAF semantics.
3. **Never reset a poisoned `CopyEngineGate`** — poisoning is permanently fail-closed.
4. **Never add async runtimes or RPC frameworks** (`tokio`, `serde`, `prost`, `tonic`, `axum`) to `Cargo.toml`.
5. **Never break `--no-default-features`** — pure-Rust builds without the `codec` feature MUST stay warning-free and green (`60/60` tests).
6. **Never commit unverified docs or broken anchors** — always run `node bin/docs-roll.mjs --check --json` and `node bin/docs-check.mjs . --strict-readme`.

---

## 7. Authoritative Verification Matrix

```bash
# Rust compilation, lints, docs, and dual feature test matrices
cargo clippy --all-targets -- -D warnings
cargo clippy --no-default-features --all-targets -- -D warnings
RUSTDOCFLAGS="-D warnings" cargo doc --no-deps
cargo test
cargo test --release
cargo test --no-default-features

# GALXAI zero-drift documentation sovereignty gates
node bin/docs-roll.mjs --check --json
node bin/docs-check.mjs . --strict-readme
```

---

## 8. Copy-Paste Successor Agent Prompt

```text
You are taking over maintenance and evolution of `heav3ns-cache` (`HEAV3NS-CACHE`).
1. Read `AGENTS.md`, `SOUL.md`, `docs/handoffs/ENGINEERING_HANDOFF_DOCKET.md`, and `docs/CODE_TO_DOC_MAP.md` first.
2. Preserve all 8 TLA+ formal invariants (`specs/*.tla`), strict `Memory ⊆ Disk` containment, snapshot-first `AliasedPagePool` ordering, zero-spin hierarchical single-flight deduplication, self-healing `.ckpt` quarantine, and 4-dependency pure-Rust `--no-default-features` compatibility.
3. Every code edit MUST update mapped documentation synchronously (`docs/CODE_TO_DOC_MAP.md`, `docs/changelog/unreleased.md`) and pass the full Rust + GALXAI verification matrix (`cargo clippy` both feature sets, `cargo doc -D warnings`, `cargo test` both feature sets, `node bin/docs-roll.mjs --check`, `node bin/docs-check.mjs . --strict-readme`) with 0 warnings and 0 errors.
```
