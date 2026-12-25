<!-- [LAYER: UI] -->
# PM-004: Crash-Corrupted `.ckpt` Startup Abort & `MemoryStore` Slab Leak

**Date:** 2026-12-25  
**Severity:** P1 — Crash Resilience, Durability & Zero-Leak Slot Accounting  
**Status:** Final (Permanently Resolved in Pass 7)  
**Affected Modules:** [`src/record.rs`](../../src/record.rs), [`src/tiered.rs`](../../src/tiered.rs), [`src/slab.rs`](../../src/slab.rs), [`src/codec/gkv1.rs`](../../src/codec/gkv1.rs)

---

## Summary

Deep fault-injection auditing prior to Pass 7 revealed three crash and error-path weaknesses in host-tier persistence: (1) a single crash-truncated, bit-rotted, or swapped `.ckpt` file in the disk directory caused `scan_directory` / `DiskStore::open` to abort startup for the entire cache rather than isolating the damaged record, (2) a transfer, codec, or index error during `MemoryStore` offload could leave allocated `SlabPool` slots unreturned (a slow memory leak), and (3) stale keys left in `offered_keys` after checkpoint eviction prevented future re-offload of recreated prefixes. Pass 7 fixed all three atomically with self-healing `.ckpt` quarantine + `.tmp` rollback, transactional `MemoryStore` slot rollback, and `offered_keys` lifecycle cleanup.

---

## Root cause

1. **Fail-stop directory scan:** `scan_directory` previously propagated `Err(Error::Checksum / Error::InvalidInput)` on the first unreadable or filename-mismatched `.ckpt` file instead of quarantining the corrupted file and continuing recovery of healthy checkpoints.
2. **Non-transactional slab allocation on offload:** `MemoryStore` allocated `SlabPool` slots prior to running codec encoding (`ZKV1`/`GKV1`) and index insertion. If an error returned mid-path, the error bypassed `slab.release(slots)` and leaked slots until process restart.
3. **Orphaned write-error `.tmp` files and stale `offered_keys`:** Failed disk writes could leave stray `.tmp` artifacts consuming quota, while evicted checkpoints remained in `offered_keys`, suppressing re-offload when the same prefix returned hot later.

---

## Action items

| Priority | Action | Owner / Module | Status |
|---|---|---|---|
| P0 | Make `scan_directory` self-healing: quarantine corrupt, truncated, or filename-mismatched `.ckpt` files (`*.corrupt`) and clean up `.tmp` on write failure | [`src/record.rs`](../../src/record.rs) | Completed |
| P0 | Enforce atomic `SlabPool` slot rollback in `MemoryStore` on any transfer, codec, or index error, verified by `MemoryStore::verify_invariants()` | [`src/tiered.rs`](../../src/tiered.rs), [`src/slab.rs`](../../src/slab.rs) | Completed |
| P0 | Clean `offered_keys` on eviction so recreated prefixes re-offload cleanly, and preserve parent GPU checkpoints on failed inbound restores | [`src/tiered.rs`](../../src/tiered.rs), [`src/session.rs`](../../src/session.rs) | Completed |
| P1 | Add fault-injection tests for corrupt/truncated/swapped `.ckpt` recovery, failed offload slot rollback, post-eviction re-offload, and failed inbound parent preservation | [`tests/integration.rs`](../../tests/integration.rs) | Completed |
| P2 | Publish operational procedure in [PB-003](../playbooks/PB-003-disk-ckpt-corruption-catalog-desync-and-self-healing-recovery.md) and format spec in [ADR-0005](../adr/ADR-0005-lossless-zkv1-gkv1-codecs-and-self-healing-ckpt-record-format.md) | [`docs/playbooks/`](../playbooks/README.md) | Completed |

---

## Lessons learned

- **What held up:** Atomic write-temp + `fsync` + `rename` already guaranteed that healthy `.ckpt` files were never half-overwritten in place; the gap was strictly in startup tolerance for pre-existing crash debris and mid-flight error rollback.
- **What failed:** Assuming error paths in offload/recovery are rare enough not to require strict RAII or rollback symmetry with the happy path.
- **Systemic guardrails added:** `MemoryStore::verify_invariants()`, `DiskStore::verify_invariants()`, and `CompositeStore::verify_invariants()` assert exact slot, byte-budget, and parent-chain conservation after every fault-injection scenario.

---

## Verification

```bash
cargo test self_healing
cargo test slab
cargo test offered
cargo test failed_inbound
cargo test --no-default-features
```

Verified 65/65 default tests and 60/60 `--no-default-features` tests green with zero leaked `SlabPool` slots and clean self-healing startup under injected `.ckpt` corruption.
