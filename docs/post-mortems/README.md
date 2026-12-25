<!-- [LAYER: UI] -->
# Blameless Post-Mortems

Canonical engineering incident and defect reviews capturing the highest-severity failure modes uncovered and permanently eliminated across `HEAV3NS-CACHE` Passes 1–7. Every post-mortem documents the exact physical mechanism, root cause, architectural fix (never a monkey patch), regression test coverage, and formal invariant guarantee.

> [!NOTE]
> All post-mortems in this repository follow the **blameless engineering review standard**: every root cause is analyzed as a systemic invariant gap, state-machine blindspot, or boundary-contract weakness—never human fault.

---

## Post-Mortem Index

| ID | Post-Mortem | Pass Eliminated | Owning Modules | Related Playbook / ADR |
|---|---|---|---|---|
| **Template** | [Blameless Post-Mortem Template](0000-postmortem-template.md) | Baseline | All | [`docs/DOCS_GUIDE.md`](../DOCS_GUIDE.md) |
| **PM-001** | [Aliased VRAM KV Allocation Poisoning Snapshot Ranges](PM-001-aliased-vram-kv-allocation-poisoning-snapshot-ranges.md) | Pass 6 | [`src/reservation.rs`](../../src/reservation.rs), [`src/cache.rs`](../../src/cache.rs) | [PB-001](../playbooks/PB-001-vram-exhaustion-aliased-snapshot-deadlock-and-gdsf-triage.md), [ADR-0003](../adr/ADR-0003-offload-aware-gdsf-eviction-compaction-and-aliased-vram-reservation.md) |
| **PM-002** | [Composite Delta Spill Parent Eviction & Row-Compaction Drift](PM-002-composite-delta-spill-parent-eviction-and-row-compaction-drift.md) | Passes 4–6 | [`src/tiered.rs`](../../src/tiered.rs), [`src/cache.rs`](../../src/cache.rs) | [PB-004](../playbooks/PB-004-composite-tier-spill-stall-enospc-backoff-and-subset-invariant-triage.md), [ADR-0006](../adr/ADR-0006-strict-memory-subset-of-disk-composite-store-and-compaction-forwarding.md) |
| **PM-003** | [Post-Trunk Suffix Stampede & Exact Host-Hit Blindspot](PM-003-post-trunk-suffix-stampede-and-exact-host-hit-blindspot.md) | Passes 5–6 | [`src/session.rs`](../../src/session.rs), [`src/cache.rs`](../../src/cache.rs) | [PB-002](../playbooks/PB-002-single-flight-leader-failover-suffix-stampede-and-stale-session-reaping.md), [ADR-0007](../adr/ADR-0007-hierarchical-single-flight-session-bridge-raii-leases-and-idempotent-replay.md) |
| **PM-004** | [Crash-Corrupted `.ckpt` Startup Abort & `MemoryStore` Slab Leak](PM-004-crash-corrupted-ckpt-startup-abort-and-memory-store-slab-leak.md) | Pass 7 | [`src/record.rs`](../../src/record.rs), [`src/tiered.rs`](../../src/tiered.rs) | [PB-003](../playbooks/PB-003-disk-ckpt-corruption-catalog-desync-and-self-healing-recovery.md), [ADR-0005](../adr/ADR-0005-lossless-zkv1-gkv1-codecs-and-self-healing-ckpt-record-format.md) |

---

## Authoring Contract

Every file matching `docs/post-mortems/PM-*.md` MUST:

1. Start on line 1 with `<!-- [LAYER: UI] -->`.
2. Contain exactly one `# H1` title and all five mandatory `##` headings enforced by [`bin/docs-check.mjs`](../../bin/docs-check.mjs) (`DOC-TPL-001`):
   - `## Summary`
   - `## Root cause`
   - `## Action items`
   - `## Lessons learned`
   - `## Verification`
3. Be linked in this index (`DOC-IDX-001`).
