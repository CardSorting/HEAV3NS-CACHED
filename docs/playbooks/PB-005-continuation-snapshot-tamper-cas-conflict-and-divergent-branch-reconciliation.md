<!-- [LAYER: UI] -->
# PB-005: Continuation Snapshot Tamper, CAS Conflict & Divergent Branch Reconciliation

**Severity:** P2 — Session Lineage, Knowledge Reconciliation & Finality  
**Scope:** [`src/session.rs`](../../src/session.rs), [`docs/adr/ADR-0008`](../adr/ADR-0008-durable-continuation-snapshots-multi-hop-lca-reconciliation-and-finality-audit.md), [`docs/knowledgebase/knowledge-reconciliation-and-finality-architecture.md`](../knowledgebase/knowledge-reconciliation-and-finality-architecture.md)

---

## Triage at a glance

| Signal / Symptom | Telemetry or Error Surface | Likely Root Cause | Immediate First Check |
|---|---|---|---|
| `load_continuations(path)` fails with `Error::Checksum` / `Error::InvalidInput` | Bad magic (`H3CONT01`), unsupported version, or CRC32 mismatch | Truncated file, manual edit, or disk corruption on continuation snapshot | Check snapshot file size and restore prior atomic backup |
| `ContinuationStore::compare_and_swap` returns `Error::State` | Expected `parent_id` / fingerprint differs from current record | Concurrent agent settled the same continuation branch first (optimistic concurrency) | Re-read `continuations.get(id)` and reconcile or rebase turn |
| Memory growth from speculative agent forks | `total_side_leaves_pruned` flat while `cache.checkpoints().count()` climbs | Losing branches from parallel agent exploration never reconciled | Run `reconcile_divergent_branches(winning_id, &losing_ids)` |
| `verify_exact_prefix` rejects continuation reuse | `Error::InvalidInput` / prefix token mismatch | Caller passed mismatched token stream or wrong `continuation_id` | Inspect `ContinuationRecord::combined_tokens()` vs. request tokens |
| `reconcile_and_settle` reports invariant error | `Err(Error::State(...))` | Unreconciled pins or mismatch across `CacheOwnership` / `AliasedPagePool` / `HostStore` | Inspect `engine.settlement_ledger()` and active sessions |

```mermaid
flowchart TD
    Start["Continuation / Branch Reconciliation Alert"] --> Q1{"Error::Checksum on\nload_continuations()?"}
    Q1 -- "Yes" --> Quar["Quarantine tampered H3CONT01\nRestore backup or rebuild cleanly"]
    Q1 -- "No" --> Q2{"Error::State on\ncompare_and_swap()?"}
    Q2 -- "Yes" --> CAS["Re-read continuations.get(id)\nCheck find_settled_continuation()"]
    Q2 -- "No" --> Q3{"Speculative forks\ngrowing VRAM?"}
    Q3 -- "Yes" --> LCA["Run reconcile_divergent_branches(\nwinner, &losers)"]
    Q3 -- "No" --> Settle["Run reconcile_and_settle(fence)\nAssert leaked_pages == 0"]
```

---

## Remediation steps

### 1. Recover from tampered or corrupted `H3CONT01` continuation snapshots

`ContinuationStore::save_snapshot` writes an atomic temporary file (`*.tmp`), appends an IEEE CRC32 integrity checksum over the `H3CONT01` v1 payload, `fsync`s, and atomically renames into place.

If `load_continuations(path)` returns `Error::Checksum` or `Error::InvalidInput`:
1. Quarantine the corrupted snapshot file (`mv <snapshot> <snapshot>.corrupt`) so it is never partially ingested.
2. Restore the last known-good snapshot backup if available; otherwise start with an empty `ContinuationStore` (active GPU/L1/L2 prefix checkpoints remain reusable via exact prefix hash lookup even without continuation IDs).
3. Never strip or bypass the CRC32 check — tampering or truncation would violate exact-prefix lineage guarantees (`verify_exact_prefix`).

### 2. Resolve `compare_and_swap` optimistic concurrency conflicts

An `Error::State` conflict from `ContinuationStore::compare_and_swap` is a **safety success**, preventing a stale agent turn from overwriting a newer settled turn:

1. Read the current authoritative record via `engine.continuations().get(id)`.
2. Check whether the incoming turn is an idempotent retry of the already-settled prompt (`engine.find_settled_continuation(...)`).
3. If the turns legitimately diverged into competing hypotheses, settle the second turn under a distinct branch `continuation_id` and invoke Step 3 to pick the winner.

### 3. Prune multi-hop speculative branches via LCA reconciliation

When parallel agent sessions fork from a shared ancestor and explore multi-hop branches, settle finality by calling `reconcile_divergent_branches`:

```rust
let report = shared_engine.reconcile_divergent_branches(
    &winning_continuation_id,
    &losing_continuation_ids,
)?;
```

Internally this executes the multi-hop Lowest Common Ancestor (LCA) reconciliation pass:
1. Computes `find_common_ancestor(winner, loser)` across arbitrary hop depths.
2. Walks each losing branch **bottom-up** down to (but never deleting) the shared LCA, deleting continuation records and evicting losing GPU KV subtrees via bucketized $O(\sum L_h / 64)$ `evict_branch`.
3. Promotes the winning branch leaf to `RetentionRole::Anchor` and marks it `offloadable` so downstream sessions inherit it immediately.

### 4. Close the reconciliation loop with `reconcile_and_settle`

Run the triple-invariant finality gate and verify the append-only settlement ledger:

```rust
let finality = shared_engine.reconcile_and_settle(completed_fence)?;
assert_eq!(finality.leaked_pages, 0);
```

---

## Verification

Run the continuation durability, tamper rejection, CAS conflict, multi-hop LCA pruning, and settlement finality tests:

```bash
cargo test continuation_snapshot
cargo test compare_and_swap
cargo test reconcile_divergent_branches
cargo test reconcile_and_settle
```

Confirm in post-remediation state:
- `load_continuations` succeeds cleanly on freshly saved snapshots.
- `engine.telemetry().total_side_leaves_pruned` increments matching the number of pruned losing nodes.
- `engine.settlement_ledger().back()` records the latest clean `ReconciliationAuditEntry` with `leaked_pages == 0`.
