<!-- [LAYER: UI] -->
# PM-001: Aliased VRAM KV Allocation Poisoning Snapshot Ranges

**Date:** 2026-12-25  
**Severity:** P1 — VRAM Safety & Recurrent/SSM Snapshot Integrity  
**Status:** Final (Permanently Resolved in Pass 6)  
**Affected Modules:** [`src/reservation.rs`](../../src/reservation.rs), [`src/cache.rs`](../../src/cache.rs), [`src/session.rs`](../../src/session.rs), [`specs/CheckpointReservation.tla`](../../specs/CheckpointReservation.tla)

---

## Summary

Under high VRAM utilization in hybrid attention + recurrent/SSM workloads where `AliasedPagePool` aliases recurrent snapshot slots onto the upper tail of the KV page pool, naive KV-first allocation could allocate high-index pages belonging to the aliased snapshot backing slice before snapshot reservation ran. When the turn later attempted to reserve snapshot slots, either snapshot reservation deadlocked with `Error::Capacity` or KV writes threatened to overlap snapshot backing memory. Pass 6 eliminated this failure class permanently by introducing **snapshot-first reservation** (`allocate_snapshot_preserving_pages`), **unaliased-first KV allocation** (`allocate_writable_pages`), and exact `snapshot_backing_pages` accounting enforced by `AliasedPagePool::verify_invariants()`.

---

## Root cause

1. **Order-of-allocation inversion:** `AliasedPagePool` maps snapshot slots `0..S` onto high physical page indices starting at the top of VRAM while writable KV pages grow from `0..writable_limit`. Allocating KV pages from an unsorted free list before reserving snapshots allowed KV pages to claim indices inside the upper alias window even when ample unaliased low pages existed.
2. **Coarse backing-page estimate:** Estimating snapshot backing footprint from total snapshot capacity rather than exact live `snapshot_backing_pages` either over-reserved VRAM (causing premature evictions) or under-protected the alias tail when active snapshot count spiked.
3. **Missing invariant gate at settlement:** Without verifying `writable_limit` non-overlap between every live KV page and every allocated snapshot backing page on every settlement cycle, boundary regressions could remain silent until full pool saturation.

---

## Action items

| Priority | Action | Owner / Module | Status |
|---|---|---|---|
| P0 | Implement `allocate_snapshot_preserving_pages` and unaliased-first `allocate_writable_pages` respecting `writable_limit` | [`src/reservation.rs`](../../src/reservation.rs) | Completed |
| P0 | Track exact `snapshot_backing_pages` and clamp `select_snapshots_with_limit` against live KV high-water mark | [`src/reservation.rs`](../../src/reservation.rs) | Completed |
| P1 | Add Pass 6 adversarial saturation tests proving zero overlap and zero snapshot deadlock under high pressure | [`tests/integration.rs`](../../tests/integration.rs) | Completed |
| P2 | Document incident response in [PB-001](../playbooks/PB-001-vram-exhaustion-aliased-snapshot-deadlock-and-gdsf-triage.md) and architecture in [ADR-0003](../adr/ADR-0003-offload-aware-gdsf-eviction-compaction-and-aliased-vram-reservation.md) | [`docs/playbooks/`](../playbooks/README.md) | Completed |

---

## Lessons learned

- **What held up:** Formal modeling in [`specs/CheckpointReservation.tla`](../../specs/CheckpointReservation.tla) already expressed the exact non-overlap safety invariant between writable KV allocations and live snapshot backing ranges, providing an unambiguous specification to audit against.
- **What failed:** Relying on caller convention to reserve snapshots before allocating KV pages rather than enforcing unaliased-first allocation and `writable_limit` bounds inside `AliasedPagePool` itself.
- **Systemic guardrails added:** `AliasedPagePool::verify_invariants()` is invoked directly inside `KvCacheEngine::reconcile_and_settle()`, making any alias overlap an immediate fail-closed `Error::State`.

---

## Verification

```bash
cargo test aliased
cargo test snapshot_quote_pool
cargo test --release
```

Verified 100% pass across all 65 default tests and 60 `--no-default-features` tests with `leaked_pages == 0` and zero alias overlap.
