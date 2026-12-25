<!-- [LAYER: UI] -->
# PB-001: VRAM Exhaustion, Aliased Snapshot Deadlock & GDSF Triage

**Severity:** P1 — Serving Capacity & Allocation Safety  
**Scope:** [`src/cache.rs`](../../src/cache.rs), [`src/reservation.rs`](../../src/reservation.rs), [`src/migration.rs`](../../src/migration.rs), [`specs/CheckpointReservation.tla`](../../specs/CheckpointReservation.tla), [`specs/ReclaimedPageMasking.tla`](../../specs/ReclaimedPageMasking.tla)

---

## Triage at a glance

| Signal / Symptom | Telemetry or Error Surface | Likely Root Cause | Immediate First Check |
|---|---|---|---|
| Prefill admission fails with `Error::Capacity` | `engine.telemetry().free_pages == 0` or `free_snapshots == 0` | Pinned sessions holding pages/snapshots or insufficient evictable leaves | Inspect `engine.active_session_count()` and `engine.snapshot_quote_pool()` |
| Snapshot reservation refused despite free KV pages | `select_snapshots_with_limit` returns fewer rows than planned | Alias-tail pages consumed by unguarded KV writes or pinned snapshots | Verify `pool.writable_limit()` and `pool.snapshot_backing_pages()` |
| Reclaimed GPU pages fail to return to allocator | `pool.junk_page_count() > 0` across multiple turns | Completed fence not advancing past `last_use_fence` / `last_write_fence` | Check `engine.cache().completed()` vs. active turn completion fences |
| Repeated recomputation of warm shared prefixes | `eviction_count` spikes while host store holds copies | Missing `set_host_restore_ns` hints or `RetentionRole::Anchor` not promoted | Audit `gdsf_priority` inputs and `reconcile_and_settle` host-hint sync |
| VRAM full while pinned host DRAM sits unused | `KvMigrationController::device_pages_in_use()` near cap | Unpinned device checkpoints not demoted via `select_demotable_checkpoints` | Call `engine.select_demotable_checkpoints(...)` and verify VMM migration hook |

```mermaid
flowchart TD
    Start["Error::Capacity / VRAM Pressure"] --> Q1{"active_session_count\n> live workers?"}
    Q1 -- "Yes" --> PB2["Run reap_expired_sessions()\n(see PB-002)"]
    Q1 -- "No" --> Q2{"junk_pages > 0?"}
    Q2 -- "Yes" --> Fence["Advance fence via\nreconcile_and_settle(fence)"]
    Q2 -- "No" --> Q3{"Snapshot rows\nblocked by KV?"}
    Q3 -- "Yes" --> Snap["Enforce snapshot-first\nallocate_snapshot_preserving_pages"]
    Q3 -- "No" --> Demote["Demote cold leaves via\nselect_demotable_checkpoints\n+ sync host_restore_ns"]
```

---

## Remediation steps

### 1. Audit live VRAM & aliased snapshot pressure (Read-Only)

Query the engine's non-mutating inspection surfaces before evicting or demoting:

```rust
let stats = engine.telemetry();
let quotes = engine.snapshot_quote_pool();
let pool = engine.pool();

// Confirm exact capacity split across unaliased KV, aliased tail, and junk pages:
let writable_limit = pool.writable_limit();
let snapshot_backing = pool.snapshot_backing_pages();
let free_pages = pool.free_page_count();
```

If `active_session_count` is elevated relative to active worker threads, jump to [PB-002](PB-002-single-flight-leader-failover-suffix-stampede-and-stale-session-reaping.md) and run `reap_expired_sessions(max_idle)` first so leaked pins do not block eviction.

### 2. Advance the completed GPU fence and reclaim masked `junk_pages`

Pages evicted while a prior GPU kernel fence is still in flight remain masked in `junk_pages` (per [`specs/ReclaimedPageMasking.tla`](../../specs/ReclaimedPageMasking.tla)) until `reconcile_and_settle(completed_fence)` advances the monotonic fence:

```rust
let report = engine.reconcile_and_settle(latest_completed_gpu_fence)?;
assert_eq!(report.leaked_pages, 0);
```

Advancing `completed_fence` atomically:
1. Drains `PrefixCheckpointCache::advance_completed(fence)` and releases retired pages/snapshots.
2. Unmasks eligible `junk_pages` back into `AliasedPagePool`.
3. Synchronizes host-tier restore hints (`set_host_restore_ns`) so GDSF stops over-valuing checkpoints cheaply restorable from L1 DRAM.

### 3. Enforce snapshot-first aliased allocation ordering

Never allocate writable KV pages for a turn before reserving snapshot rows when `AliasedPagePool` shares high VRAM pages with recurrent/SSM state snapshots:

1. Compute cut proposals with `engine.plan_session_cuts(session_id, ...)`.
2. Reserve snapshot rows first via `select_snapshots_with_limit` / `allocate_snapshot_preserving_pages` so the aliased tail is clamped under `writable_limit`.
3. Allocate remaining KV tail pages through `allocate_writable_pages`, which prioritizes unaliased pages (`0..writable_limit`) and never encroaches on live `snapshot_backing_pages`.

See [PM-001](../post-mortems/PM-001-aliased-vram-kv-allocation-poisoning-snapshot-ranges.md) for the exact failure mechanism this ordering prevents.

### 4. Demote cold device checkpoints to Host VMM tier

When VRAM remains saturated after reclaiming unpinned `RetentionRole::Endpoint` leaves, demote cold unpinned device checkpoints to the pinned host tier via two-tier VMM migration ([ADR-0004](../adr/ADR-0004-two-tier-vmm-migration-copy-engine-gate-and-async-transfer-pipeline.md)):

```rust
let candidates = engine.select_demotable_checkpoints(needed_pages, &excluded_checkpoints);
// After async D2H page migration completes on the host/device runtime:
engine.commit_page_migration(checkpoint_id, migrated_page_mapping)?;
```

### 5. Restore GDSF cost signals and retention roles

Verify that:
- High-value system prefixes or reconciled winning branches are promoted to `RetentionRole::Anchor` (avoiding premature eviction behind `RetentionRole::Endpoint` leaves).
- `PrefixCheckpointCache::set_host_restore_ns` is populated whenever a checkpoint lands in `MemoryStore` / `CompositeStore`, ensuring GDSF evaluates `min(prefill_ns, host_restore_ns)` with the verified `4x` reuse multiplier.

---

## Verification

Run the targeted reservation, GDSF eviction, junk-page masking, and VMM migration tests plus full workspace invariant checks:

```bash
cargo test aliased
cargo test gdsf
cargo test migration
cargo test --release
```

Confirm in live runtime telemetry after remediation:
- `engine.reconcile_and_settle(fence)?.leaked_pages == 0`
- `engine.cache().verify_invariants()` and `engine.pool().verify_invariants()` return `Ok(())`
- `free_pages` and `free_snapshots` remain above the single-turn admission headroom without `Error::Capacity` errors.
