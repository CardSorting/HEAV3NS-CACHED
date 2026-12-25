<!-- [LAYER: UI] -->
# PB-004: Composite Tier Spill Stall, `ENOSPC` Backoff & Subset Invariant Triage

**Severity:** P2 — L1/L2 Tier Coherence & Capacity Management  
**Scope:** [`src/tiered.rs`](../../src/tiered.rs), [`src/slab.rs`](../../src/slab.rs), [`src/index.rs`](../../src/index.rs), [`docs/adr/ADR-0006`](../adr/ADR-0006-strict-memory-subset-of-disk-composite-store-and-compaction-forwarding.md)

---

## Triage at a glance

| Signal / Symptom | Telemetry or Error Surface | Likely Root Cause | Immediate First Check |
|---|---|---|---|
| L2 spill stops accepting new checkpoints | `disk.in_backoff() == true` | Filesystem returned `ENOSPC` (`trigger_enospc_backoff`) or disk budget saturated | Check `df -h` and `disk.ensure_budget(needed)` |
| `CompositeStore::verify_subset_invariant()` fails | `Error::State` reporting memory key absent on disk | Out-of-band file deletion on disk or bypassed `CompositeStore` mutation | Run `composite.verify_invariants()` and check disk directory permissions |
| L1 `MemoryStore` slab slots steadily decline without matching entries | `slab.free_slots()` drifts below `slot_count() - indexed_slots` | Failed offload/codec path on older version lacking atomic slot rollback | Verify `memory.verify_invariants()` (Pass 7 enforces atomic rollback on error) |
| Delta checkpoints fail to promote or spill cleanly | `offered_keys` / parent chain mismatch during spill | Intermediate checkpoint compacted on GPU before host store saw `on_compacted` | Confirm `HostStore::on_compacted` and `compacted_ancestors_for` forwarding are wired |
| High latency during L2 cold restore | Multiple tiny disk seeks per restore chain | Uncoalesced reads instead of `DiskStore::fetch_batch_coalesced` + `WindowCoalescer` | Verify restore path routes through `fetch_batch_coalesced` |

```mermaid
flowchart TD
    Start["Tier Spill Stall / Subset Drift"] --> Q1{"disk.in_backoff()\n== true?"}
    Q1 -- "Yes" --> Space["Reclaim disk space +\nsweep_expiry_tracking(now, true)"]
    Q1 -- "No" --> Q2{"verify_subset_invariant()\nfailed?"}
    Q2 -- "Yes" --> Reopen["close_gracefully() -> DiskStore::open()\n-> CompositeStore::new()"]
    Q2 -- "No" --> Q3{"Compaction lineage\nmismatch?"}
    Q3 -- "Yes" --> Comp["Verify HostStore::on_compacted\n& record_compacted_lineage()"]
    Q3 -- "No" --> Slab["Audit memory_store.verify_invariants()\n& evict_one_strictly_colder()"]
```

---

## Remediation steps

### 1. Check `ENOSPC` backoff and reclaim disk space

When L2 storage hits `ENOSPC`, `DiskStore` enters backoff (`disk.in_backoff() == true`) so offload workers do not spin on failing syscalls while L1 DRAM continues serving hits:

1. Inspect disk utilization and remove unrelated artifacts or expired cache files.
2. Trigger an unthrottled TTL sweep and budget enforcement pass:

```rust
let expired = disk.sweep_expiry_tracking(SystemTime::now(), true);
let has_room = disk.ensure_budget(required_bytes);
```

3. Once headroom is restored, backoff expires automatically and pending offloads resume cleanly.

### 2. Audit and preserve the strict `Memory ⊆ Disk` invariant

`CompositeStore` guarantees that every prefix resident in L1 `MemoryStore` has a durable backing record in L2 `DiskStore` ([ADR-0006](../adr/ADR-0006-strict-memory-subset-of-disk-composite-store-and-compaction-forwarding.md)). This enables:
- Zero-cost L1 eviction (dropping DRAM slots never loses data because L2 already owns the durable copy).
- Safe post-order cascade eviction when L2 evicts a cold root (the matching L1 subtree is evicted first so no dangling DRAM entry outlives disk).

Run both tier invariant audits:

```rust
composite.verify_subset_invariant()?;
composite.verify_invariants()?;
```

If an external process manually deleted `.ckpt` files underneath a live `DiskStore`, do **not** hot-patch the index; run `close_gracefully`, reopen `DiskStore::open` (triggering `scan_directory`), and reinitialize `CompositeStore::new(memory, disk)?` which reconciles the tiers cleanly.

### 3. Verify GPU row-compaction propagation into L1/L2

When GPU `PrefixCheckpointCache` compacts an intermediate checkpoint (`evict` / merge into its single child):
1. `KvCacheEngine` forwards compacted lineage via `HostStore::on_compacted` and `CompositeStore::record_compacted_lineage(heir, evicted)`.
2. Verify `offered_keys` does not retain stale keys from evicted checkpoints so subsequent re-creation of an evicted prefix can be re-offloaded cleanly (Pass 7 invariant).
3. Verify `composite.is_covered_endpoint(&cp)` returns `true` only when the endpoint's full chain is backed on disk.

### 4. Inspect L1 `SlabPool` slot accounting

Confirm zero leaked DRAM slab slots:

```rust
memory_store.verify_invariants()?;
```

If `free_slots()` is persistently low under legitimate workload pressure, increase `SlabPool` byte budget or allow `MemoryStore` to evict colder records via `evict_one_strictly_colder(cutoff_accessed)` while keeping L2 warm.

---

## Verification

Run the composite store, subset invariant, slab rollback, compaction forwarding, and `ENOSPC` backoff tests:

```bash
cargo test composite
cargo test memory_store
cargo test compacted_lineage
cargo test slab
```

Confirm in runtime diagnostics:
- `composite.verify_subset_invariant()` returns `Ok(())`.
- `composite.verify_invariants()` returns `Ok(())`.
- `disk.in_backoff()` returns `false` and new offloads succeed without `Error::Capacity` or `Error::Io` errors.
