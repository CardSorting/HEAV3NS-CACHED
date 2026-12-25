<!-- [LAYER: UI] -->
# HEAV3NS-CACHE Visual Architecture Guide

This guide pairs each physical mechanism inside `heav3ns-cache` with a verified 16:9 dark-mode blueprint plate (6 plates total) so maintainers, SREs, and onboarding engineers can internalize the system's invariants in under five seconds per plate.

---

## Plate 1 — Multi-Tier KV Architecture

![Plate 1 — HEAV3NS-CACHE Multi-Tier KV Architecture](01_heav3ns_cache_5tier_architecture_v1.0.0.jpg)

Tokens stream through salted 64-token `BLAKE2b-128` hashing into an $O(L/64)$ GPU prefix tree backed by `AliasedPagePool` and offload-aware GDSF, cross a bounded `CopyEngineGate` (`4-step` urgent H2D vs. `1:5` background D2H wave) into 4 KiB-aligned L1 `SlabPool` DRAM strictly contained within `Memory ⊆ Disk`, and settle through lossless `ZKV1`/`GKV1` codecs into self-healing `.ckpt v3/v4` and `.catalog` vaults.

- **Deep Dive:** [Architecture Overview](../architecture/current.md) · [ADR-0002](../adr/ADR-0002-incremental-64-token-blake2b-prefix-hashing-and-bucket-indexing.md) · [ADR-0004](../adr/ADR-0004-two-tier-vmm-migration-copy-engine-gate-and-async-transfer-pipeline.md) · [ADR-0006](../adr/ADR-0006-strict-memory-subset-of-disk-composite-store-and-compaction-forwarding.md)

---

## Plate 2 — Hierarchical Single-Flight Dedup Funnel

![Plate 2 — Hierarchical Single-Flight Dedup Funnel](02_hierarchical_single_flight_dedup_funnel_v1.0.0.jpg)

Four concurrent branching agents collapse from `96` redundant GPU KV pages down to `32` (`3x` reduction with `0` duplicate trunk pages and `0` duplicate suffix pages) via Stage-3b trunk coalescing, zero-spin `Condvar` waits, Stage-2 `claim_remaining_prefill` suffix re-election, and an `O(1)` `admit_or_reuse_settled` express bypass for retries.

- **Deep Dive:** [ADR-0007](../adr/ADR-0007-hierarchical-single-flight-session-bridge-raii-leases-and-idempotent-replay.md) · [PB-002](../playbooks/PB-002-single-flight-leader-failover-suffix-stampede-and-stale-session-reaping.md) · [PM-003](../post-mortems/PM-003-post-trunk-suffix-stampede-and-exact-host-hit-blindspot.md)

---

## Plate 3 — Aliased VRAM & GDSF Eviction Machine

![Plate 3 — Aliased VRAM and GDSF Eviction Machine](03_aliased_vram_and_gdsf_eviction_machine_v1.0.0.jpg)

`AliasedPagePool` clamps snapshot backing tails first behind `writable_limit` (`0 overlap`), masks fence-in-flight reclaimed pages in `junk_pages`, feeds eviction ordering into an offload-aware GDSF hopper (`4x` reuse + `min(prefill_ns, host_restore_ns)`), and couples with `KvMigrationController` for lossless `GPU HBM ↔ Host DRAM` demotion and promotion.

- **Deep Dive:** [ADR-0003](../adr/ADR-0003-offload-aware-gdsf-eviction-compaction-and-aliased-vram-reservation.md) · [PB-001](../playbooks/PB-001-vram-exhaustion-aliased-snapshot-deadlock-and-gdsf-triage.md) · [PM-001](../post-mortems/PM-001-aliased-vram-kv-allocation-poisoning-snapshot-ranges.md)

---

## Plate 4 — Reconciliation, Settlement & Finality Vault

![Plate 4 — Reconciliation, Settlement and Finality Vault](04_reconciliation_settlement_and_finality_vault_v1.0.0.jpg)

Speculative agent forks settle through bottom-up multi-hop LCA pruning (`find_common_ancestor` / `reconcile_divergent_branches`), persist atomically via `.tmp -> rename` into the CRC32-sealed `H3CONT01` continuation vault with `compare_and_swap` CAS guards, and close every turn under the `reconcile_and_settle` triple-invariant lock (`CacheOwnership` + `AliasedPagePool` + `HostStore` → `leaked_pages == 0`).

- **Deep Dive:** [Knowledge Reconciliation & Finality Architecture](../knowledgebase/knowledge-reconciliation-and-finality-architecture.md) · [ADR-0008](../adr/ADR-0008-durable-continuation-snapshots-multi-hop-lca-reconciliation-and-finality-audit.md) · [PB-005](../playbooks/PB-005-continuation-snapshot-tamper-cas-conflict-and-divergent-branch-reconciliation.md)

---

## Plate 5 — CopyEngineGate & Zero-UAF DMA Drain

![Plate 5 — CopyEngineGate and Zero-UAF DMA Drain](05_copy_engine_gate_and_dma_drain_safety_v1.0.0.jpg)

`CopyEngineGate` isolates urgent H2D restores (`4-step` peer streak cap) from paced `1:5` (`8 ms`) background D2H waves with a permanent fail-closed `Poisoned` breaker (`120 s` timeout), feeds `AsyncTransferPipeline` across `MultiRankBarrier` and 64-page `SliceLayout` windows, and shields 4 KiB-aligned `SlabPool` memory behind `DrainGuard<T>` (`close_gracefully · 0 UAF` or leak-safe bypass if DMA cannot drain).

- **Deep Dive:** [ADR-0004](../adr/ADR-0004-two-tier-vmm-migration-copy-engine-gate-and-async-transfer-pipeline.md) · [PB-006](../playbooks/PB-006-dma-drain-timeout-copy-engine-poisoning-and-graceful-shutdown.md) · [Formal TLA+ Specs](../wiki/formal-tla-specifications-and-invariants.md)

---

## Plate 6 — CompositeStore Subset & Self-Healing Disk

![Plate 6 — CompositeStore Subset and Self-Healing Disk](06_composite_store_subset_and_self_healing_ckpt_v1.0.0.jpg)

`CompositeStore` enforces strict `Memory ⊆ Disk` concentric containment with atomic `MemoryStore` slot rollback, self-parent delta pinning, and post-order cascade eviction, merges spans via `WindowCoalescer` (`v4`) through pre-allocation-bounded `ZKV1` (`f32 + Zstd`) and `GKV1` (`32-way rANS32`) lossless codecs, and recovers crash-damaged disks via `scan_directory` isolating bad `.ckpt` files into `*.ckpt.corrupt` with `0` startup aborts.

- **Deep Dive:** [ADR-0005](../adr/ADR-0005-lossless-zkv1-gkv1-codecs-and-self-healing-ckpt-record-format.md) · [ADR-0006](../adr/ADR-0006-strict-memory-subset-of-disk-composite-store-and-compaction-forwarding.md) · [PB-003](../playbooks/PB-003-disk-ckpt-corruption-catalog-desync-and-self-healing-recovery.md) · [PM-004](../post-mortems/PM-004-crash-corrupted-ckpt-startup-abort-and-memory-store-slab-leak.md)
