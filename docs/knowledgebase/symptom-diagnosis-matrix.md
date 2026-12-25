<!-- [LAYER: UI] -->
# Symptom-Diagnosis Matrix

Fast-path lookup table connecting observable errors, latency anomalies, and invariant failures in `heav3ns-cache` directly to their owning module, root cause, and authoritative playbook.

---

## Primary Incident Matrix

| Observable Symptom / Error | Telemetry / Signal | Owning Module | Root Cause Class | Authoritative Playbook |
|---|---|---|---|---|
| `Error::Capacity` during admission or flush | `free_pages == 0` or `free_snapshots == 0` | [`src/cache.rs`](../../src/cache.rs), [`src/reservation.rs`](../../src/reservation.rs) | Active session pins, unadvanced GPU fence (`junk_pages`), or aliased snapshot tail pressure | [PB-001](../playbooks/PB-001-vram-exhaustion-aliased-snapshot-deadlock-and-gdsf-triage.md) |
| Duplicate GPU prefill compute across parallel agents | `prefill_dedup_hits == 0` or `trunk_dedup_hits == 0` | [`src/session.rs`](../../src/session.rs) | Mismatched `ContinuationHeader` (`cache_salt`/`kv_schema_hash`) or missing Stage-2 `claim_remaining_prefill` | [PB-002](../playbooks/PB-002-single-flight-leader-failover-suffix-stampede-and-stale-session-reaping.md) |
| Follower threads hit `WaitOutcome::TimedOut` | Stagnant `prefill_flight_count() > 0` | [`src/session.rs`](../../src/session.rs) | Hung leader missed `heartbeat()` / failed to drop `SessionLease` | [PB-002](../playbooks/PB-002-single-flight-leader-failover-suffix-stampede-and-stale-session-reaping.md) |
| `*.ckpt.corrupt` files appear after host reboot | `scan_directory` quarantined files; startup succeeded | [`src/record.rs`](../../src/record.rs) | Power-loss truncated or corrupted `.ckpt` isolated by Pass 7 self-healing recovery | [PB-003](../playbooks/PB-003-disk-ckpt-corruption-catalog-desync-and-self-healing-recovery.md) |
| `Error::Checksum` / `Error::InvalidInput` on disk restore or codec decode | Failed `xxh3` / `CRC32` or malformed `ZKV1`/`GKV1` stream | [`src/record.rs`](../../src/record.rs), [`src/codec/gkv1.rs`](../../src/codec/gkv1.rs) | Underlying media corruption or adversarial malformed payload caught before allocation | [PB-003](../playbooks/PB-003-disk-ckpt-corruption-catalog-desync-and-self-healing-recovery.md) |
| `disk.in_backoff() == true` and L2 spills paused | Filesystem `ENOSPC` triggered `trigger_enospc_backoff` | [`src/tiered.rs`](../../src/tiered.rs) | Disk partition full or quota ceiling reached | [PB-004](../playbooks/PB-004-composite-tier-spill-stall-enospc-backoff-and-subset-invariant-triage.md) |
| `CompositeStore::verify_subset_invariant()` error | Key resident in `MemoryStore` missing from `DiskStore` | [`src/tiered.rs`](../../src/tiered.rs) | Out-of-band file deletion on disk or bypassed `CompositeStore` mutation | [PB-004](../playbooks/PB-004-composite-tier-spill-stall-enospc-backoff-and-subset-invariant-triage.md) |
| `Error::Checksum` / `Error::InvalidInput` on `load_continuations` | Bad `H3CONT01` magic, version, or CRC32 digest | [`src/session.rs`](../../src/session.rs) | Tampered or truncated continuation snapshot file | [PB-005](../playbooks/PB-005-continuation-snapshot-tamper-cas-conflict-and-divergent-branch-reconciliation.md) |
| `Error::State` on `compare_and_swap` | Expected `parent_id` / fingerprint mismatch | [`src/session.rs`](../../src/session.rs) | Concurrent agent settled same continuation ID first (normal CAS protection) | [PB-005](../playbooks/PB-005-continuation-snapshot-tamper-cas-conflict-and-divergent-branch-reconciliation.md) |
| Speculative agent forks steadily consume VRAM | `total_side_leaves_pruned` flat; checkpoint count climbing | [`src/session.rs`](../../src/session.rs) | Losing agent branches never pruned via `reconcile_divergent_branches` | [PB-005](../playbooks/PB-005-continuation-snapshot-tamper-cas-conflict-and-divergent-branch-reconciliation.md) |
| `CopyEngineGate::is_poisoned() == true` | All subsequent DMA gate calls return `Error::Poisoned` | [`src/copy_gate.rs`](../../src/copy_gate.rs) | Unrecoverable GPU peer graph or DMA stream fault poisoned gate fail-closed | [PB-006](../playbooks/PB-006-dma-drain-timeout-copy-engine-poisoning-and-graceful-shutdown.md) |
| `PEER_GRAPH_GATE_TIMEOUT` (120s) or shutdown drain stall | `DrainGuard<T>` active inflight transfers > 0 | [`src/copy_gate.rs`](../../src/copy_gate.rs), [`src/transfer.rs`](../../src/transfer.rs) | Unreleased `OffloadBatchGuard` or wedged async DMA worker | [PB-006](../playbooks/PB-006-dma-drain-timeout-copy-engine-poisoning-and-graceful-shutdown.md) |

---

## Diagnostic Command Quick-Reference

```bash
# Run full default test suite (65/65) including codec + integration + fuzzing checks
cargo test

# Run pure-Rust no-codec build & test matrix (60/60)
cargo test --no-default-features

# Strict zero-warning lint & documentation audit across both feature matrices
cargo clippy --all-targets -- -D warnings
cargo clippy --no-default-features --all-targets -- -D warnings
RUSTDOCFLAGS="-D warnings" cargo doc --no-deps
```
