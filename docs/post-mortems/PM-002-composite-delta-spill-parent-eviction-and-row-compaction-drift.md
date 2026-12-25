<!-- [LAYER: UI] -->
# PM-002: Composite Delta Spill Parent Eviction & Row-Compaction Drift

**Date:** 2026-12-25  
**Severity:** P1 — Multi-Tier Coherence (`Memory ⊆ Disk`) & Lineage Integrity  
**Status:** Final (Permanently Resolved Across Passes 4–6)  
**Affected Modules:** [`src/tiered.rs`](../../src/tiered.rs), [`src/cache.rs`](../../src/cache.rs), [`src/index.rs`](../../src/index.rs), [`src/session.rs`](../../src/session.rs)

---

## Summary

Two coupled multi-tier coherence defects existed in early host-tier implementations when delta checkpoints spanned GPU VRAM, L1 `MemoryStore`, and L2 `DiskStore`: (1) GPU row compaction of an intermediate single-child checkpoint could break parent-chain resolution in `MemoryStore` / `CompositeStore` when intermediate nodes were never offered to disk, and (2) `DiskStore` cold eviction during a `CompositeStore` delta spill could evict an ancestor currently referenced by the in-flight delta child or leave a stale child resident in L1 DRAM violating `Memory ⊆ Disk`. Passes 4–6 permanently resolved both through `HostStore::on_compacted`, transitive `compacted_ancestors_for` resolution, self-parent chain pinning during spill, and post-order eviction cascades.

---

## Root cause

1. **Row-compaction blindspot across tiers:** When `PrefixCheckpointCache` compacted an unpinned intermediate node `B` (`A -> B -> C` merged into `A -> C`), `C`'s GPU parent changed to `A` while L1/L2 `Index` entries still referenced `B` (or had never seen `B` if `B` was un-offered). Restoring `C` from host storage failed to resolve its ancestor chain cleanly.
2. **Self-parent cannibalization under disk pressure:** Writing a delta checkpoint `C` (parent `B`, grandparent `A`) into `DiskStore` triggers `ensure_budget()`. Without pinning `C`'s own ancestor chain (`A`, `B`) as non-evictable during the write, `DiskStore` could evict `B` to free bytes for `C`, corrupting `C`'s parent chain immediately upon arrival.
3. **Subtree cascade order:** Evicting a cold prefix from `DiskStore` without post-order evicting its descendants from `MemoryStore` first broke the `Memory ⊆ Disk` subset invariant, allowing L1 to serve prefixes whose L2 backing files no longer existed.

---

## Action items

| Priority | Action | Owner / Module | Status |
|---|---|---|---|
| P0 | Propagate GPU row compaction via `HostStore::on_compacted` and `CompositeStore::record_compacted_lineage` + transitive `compacted_ancestors_for` | [`src/tiered.rs`](../../src/tiered.rs), [`src/session.rs`](../../src/session.rs) | Completed |
| P0 | Pin self-parent ancestor chain during `CompositeStore` spill so `ensure_budget` never cannibalizes its own ancestors | [`src/tiered.rs`](../../src/tiered.rs) | Completed |
| P0 | Enforce post-order eviction cascade (children before parents, L1 before L2) and add `CompositeStore::verify_subset_invariant()` + `is_covered_endpoint()` | [`src/tiered.rs`](../../src/tiered.rs) | Completed |
| P1 | Add multi-hop compaction and spill-under-budget-pressure integration tests | [`tests/integration.rs`](../../tests/integration.rs) | Completed |
| P2 | Codify invariant contract in [ADR-0006](../adr/ADR-0006-strict-memory-subset-of-disk-composite-store-and-compaction-forwarding.md) and runbook in [PB-004](../playbooks/PB-004-composite-tier-spill-stall-enospc-backoff-and-subset-invariant-triage.md) | [`docs/adr/`](../adr/README.md) | Completed |

---

## Lessons learned

- **What held up:** Maintaining an explicit tree-structured `Index<R>` per tier made post-order traversal and transitive lineage audits straightforward once compaction forwarding was exposed as a first-class `HostStore` method.
- **What failed:** Treating L1 and L2 eviction as independent LRU pools rather than enforcing the hierarchical subset invariant `Memory ⊆ Disk` across every spill and eviction transition.
- **Systemic guardrails added:** `CompositeStore::verify_subset_invariant()` and `HostStore::verify_invariants()` run automatically during `KvCacheEngine::reconcile_and_settle()`, catching any parent/child or L1/L2 drift immediately.

---

## Verification

```bash
cargo test composite
cargo test compacted
cargo test verify_invariants
cargo test --release
```

Verified 100% pass across default and `--no-default-features` test matrices with strict `Memory ⊆ Disk` preservation under adversarial disk budget exhaustion.
