<!-- [LAYER: UI] -->
# Operational Playbooks

Deterministic, copy-paste incident response runbooks for `heav3ns-cache` (`HEAV3NS-CACHE`). Every playbook enforces the GALXAI operational contract: **Triage at a glance**, **Remediation steps**, and **Verification**, anchored directly to Rust source symbols, formal TLA+ invariants, and executable verification tests.

> [!IMPORTANT]
> Before mutating live cache state or quarantining disk directories during an incident, consult [Master Operations Runbook](../OPERATIONS.md) and [Symptom-Diagnosis Matrix](../knowledgebase/symptom-diagnosis-matrix.md) to confirm you have matched the exact failure signature.

---

## Playbook Catalog

| ID | Playbook | Primary Failure Modes Covered | Owning Source Modules |
|---|---|---|---|
| **PB-001** | [VRAM Exhaustion, Aliased Snapshot Deadlock & GDSF Triage](PB-001-vram-exhaustion-aliased-snapshot-deadlock-and-gdsf-triage.md) | `Error::Capacity`, aliased snapshot/KV contention, `junk_pages` masking lag, GDSF thrashing, VMM demotion stalls | [`src/cache.rs`](../../src/cache.rs), [`src/reservation.rs`](../../src/reservation.rs), [`src/migration.rs`](../../src/migration.rs) |
| **PB-002** | [Single-Flight Leader Failover, Suffix Stampede & Stale Session Reaping](PB-002-single-flight-leader-failover-suffix-stampede-and-stale-session-reaping.md) | Stalled leader sessions, follower `Condvar` timeouts, post-trunk suffix stampedes, leaked `SessionLease` pins | [`src/session.rs`](../../src/session.rs) |
| **PB-003** | [Disk `.ckpt` Corruption, `.catalog` Desync & Self-Healing Recovery](PB-003-disk-ckpt-corruption-catalog-desync-and-self-healing-recovery.md) | Power-loss truncated `.ckpt` files, header/CRC32 mismatch, `.catalog` fingerprint drift, `FLARECKP` quarantine inspection | [`src/record.rs`](../../src/record.rs), [`src/tiered.rs`](../../src/tiered.rs), [`src/codec/mod.rs`](../../src/codec/mod.rs) |
| **PB-004** | [Composite Tier Spill Stall, `ENOSPC` Backoff & Subset Invariant Triage](PB-004-composite-tier-spill-stall-enospc-backoff-and-subset-invariant-triage.md) | `Memory ⊆ Disk` invariant breach, `ENOSPC` backoff, DRAM slab exhaustion, compacted lineage eviction cascades | [`src/tiered.rs`](../../src/tiered.rs), [`src/slab.rs`](../../src/slab.rs), [`src/index.rs`](../../src/index.rs) |
| **PB-005** | [Continuation Snapshot Tamper, CAS Conflict & Divergent Branch Reconciliation](PB-005-continuation-snapshot-tamper-cas-conflict-and-divergent-branch-reconciliation.md) | `H3CONT01` CRC32 failure, `Conflict` on `compare_and_swap`, multi-hop speculative fork sprawl, side-leaf leaks | [`src/session.rs`](../../src/session.rs) |
| **PB-006** | [DMA Drain Timeout, Copy-Engine Poisoning & Graceful Shutdown](PB-006-dma-drain-timeout-copy-engine-poisoning-and-graceful-shutdown.md) | `CopyEngineGate` poison state, `PEER_GRAPH_GATE_TIMEOUT` (120s), `DrainGuard<T>` stuck transfers, multi-rank barrier hangs | [`src/copy_gate.rs`](../../src/copy_gate.rs), [`src/transfer.rs`](../../src/transfer.rs), [`src/session.rs`](../../src/session.rs) |

---

## Authoring Contract

Every file matching `docs/playbooks/PB-*.md` MUST:

1. Start on line 1 with `<!-- [LAYER: UI] -->`.
2. Contain exactly one `# H1` title and the three required `##` sections enforced by [`bin/docs-check.mjs`](../../bin/docs-check.mjs) (`DOC-TPL-001`):
   - `## Triage at a glance`
   - `## Remediation steps`
   - `## Verification`
3. Reference only verified repository-relative paths, real symbols, and reproducible `cargo test` commands.
4. Be indexed in this file (`DOC-IDX-001`).
