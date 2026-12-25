<!-- [LAYER: UI] -->
# Architectural Visual Plates

High-immersion, 16:9 dark-mode **Show, Don't Tell** systems blueprints for `HEAV3NS-CACHE` (`v1.0.0`), engineered under the GALXAI & Maintainer Visual Immersion doctrine (85/15 physical-mechanism-to-text ratio, strict headless purity, verified source identifiers, and 6-Point Pixel QA).

---

## Visual Index

| Document / Asset | Description | Version |
|---|---|---|
| [Visual Architecture Guide](VISUAL_GUIDE.md) | Curated 6-plate maintainer walkthrough embedding all verified 16:9 dark-mode blueprints with one-sentence takeaways | `v1.0.0` |
| [`01_heav3ns_cache_5tier_architecture_v1.0.0.jpg`](01_heav3ns_cache_5tier_architecture_v1.0.0.jpg) | Plate 1 — End-to-end 5-tier KV substrate (`PrefixHistory` → GPU Prefix Tree → `CopyEngineGate` → `MemoryStore L1` → `DiskStore L2`) | `v1.0.0` |
| [`02_hierarchical_single_flight_dedup_funnel_v1.0.0.jpg`](02_hierarchical_single_flight_dedup_funnel_v1.0.0.jpg) | Plate 2 — Hierarchical multi-stage single-flight deduplication funnel (`96 -> 32` pages, `0` duplicate trunk/suffix, `O(1)` idempotent replay) | `v1.0.0` |
| [`03_aliased_vram_and_gdsf_eviction_machine_v1.0.0.jpg`](03_aliased_vram_and_gdsf_eviction_machine_v1.0.0.jpg) | Plate 3 — Snapshot-first `AliasedPagePool`, `junk_pages` masking, offload-aware GDSF hopper, and `KvMigrationController` | `v1.0.0` |
| [`04_reconciliation_settlement_and_finality_vault_v1.0.0.jpg`](04_reconciliation_settlement_and_finality_vault_v1.0.0.jpg) | Plate 4 — Multi-hop LCA branch pruning, `H3CONT01` CRC32 vault, `reconcile_and_settle` triple-lock, and verified empirical proof bar | `v1.0.0` |
| [`05_copy_engine_gate_and_dma_drain_safety_v1.0.0.jpg`](05_copy_engine_gate_and_dma_drain_safety_v1.0.0.jpg) | Plate 5 — `CopyEngineGate` dual-lane DMA arbiter (`4-step` urgent / `1:5` `8ms` bg / fail-closed poison), `MultiRankBarrier`, and leak-over-UAF `DrainGuard<T>` | `v1.0.0` |
| [`06_composite_store_subset_and_self_healing_ckpt_v1.0.0.jpg`](06_composite_store_subset_and_self_healing_ckpt_v1.0.0.jpg) | Plate 6 — Strict `Memory ⊆ Disk` `CompositeStore`, `WindowCoalescer` + `ZKV1`/`GKV1` lossless turbines, and Pass 7 self-healing `.corrupt` quarantine gate | `v1.0.0` |

---

## Quality Assurance Standard

Every visual asset checked into `docs/visuals/` has passed all six Maintainer Visual Immersion gates:

1. **5-Second Squint Test** — Physical geometry conveys flow, contention, boundaries, and savings without reading prose.
2. **85/15 Visual-to-Text Discipline** — Zero full prose sentences inside diagram containers.
3. **Verbatim Source Identifiers** — Every struct, method, wire magic, and numeric metric matches compiled Rust code and executed tests.
4. **Zero Overlaps or Clipping** — Clean breathing room (`>= 30%` dark blueprint canvas) and razor-sharp labels.
5. **Proportional Honesty** — Reductions (`96 -> 32` pages, `3x`) and invariant splits accurately reflect measured math.
6. **Headless Purity** — Zero browser chrome, fake admin UIs, or decorative stock art.
