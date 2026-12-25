<!-- [LAYER: UI] -->
# Code-to-Doc Synchronization Map

Every code change in `HEAV3NS-CACHE` MUST update its mapped documentation surfaces **in the same commit/PR** and pass `node bin/docs-roll.mjs --check --json` and `node bin/docs-check.mjs . --strict-readme`.

---

## Source-to-Documentation Mapping Matrix

| Source Path | Owning ADRs | Owning Architecture / API / Wiki | Owning Playbooks & Post-Mortems | Formal Spec |
|---|---|---|---|---|
| [`Cargo.toml`](../Cargo.toml), [`build.rs`](../build.rs) | [ADR-0001](adr/ADR-0001-distilled-standalone-kv-cache-substrate-and-zero-bloat-deps.md) | [Architecture](architecture/current.md), [Getting Started](GETTING_STARTED.md), [FAQ](knowledgebase/faq-and-edge-cases.md) | — | — |
| [`src/lib.rs`](../src/lib.rs), [`src/types.rs`](../src/types.rs) | [ADR-0001](adr/ADR-0001-distilled-standalone-kv-cache-substrate-and-zero-bloat-deps.md) | [Public API](api/public-api.md), [Error Taxonomy](api/errors.md), [Glossary](GLOSSARY.md) | [Symptom Matrix](knowledgebase/symptom-diagnosis-matrix.md) | — |
| [`src/hash.rs`](../src/hash.rs), [`src/geometry.rs`](../src/geometry.rs), [`src/rates.rs`](../src/rates.rs) | [ADR-0002](adr/ADR-0002-incremental-64-token-blake2b-prefix-hashing-and-bucket-indexing.md) | [Mental Models](wiki/mental-models.md), [Security Best Practices](SECURITY_BEST_PRACTICES.md) | [FAQ](knowledgebase/faq-and-edge-cases.md) | — |
| [`src/cache.rs`](../src/cache.rs), [`src/reservation.rs`](../src/reservation.rs) | [ADR-0003](adr/ADR-0003-offload-aware-gdsf-eviction-compaction-and-aliased-vram-reservation.md) | [Mental Models](wiki/mental-models.md), [Visual Plate 3](visuals/VISUAL_GUIDE.md#plate-3--aliased-vram--gdsf-eviction-machine) | [PB-001](playbooks/PB-001-vram-exhaustion-aliased-snapshot-deadlock-and-gdsf-triage.md), [PM-001](post-mortems/PM-001-aliased-vram-kv-allocation-poisoning-snapshot-ranges.md) | [`CacheOwnership.tla`](../specs/CacheOwnership.tla), [`CheckpointReservation.tla`](../specs/CheckpointReservation.tla), [`ReclaimedPageMasking.tla`](../specs/ReclaimedPageMasking.tla) |
| [`src/migration.rs`](../src/migration.rs), [`src/copy_gate.rs`](../src/copy_gate.rs), [`src/transfer.rs`](../src/transfer.rs) | [ADR-0004](adr/ADR-0004-two-tier-vmm-migration-copy-engine-gate-and-async-transfer-pipeline.md) | [Architecture](architecture/current.md), [Mental Models](wiki/mental-models.md), [Visual Plate 5](visuals/VISUAL_GUIDE.md#plate-5--copyenginegate--zero-uaf-dma-drain) | [PB-006](playbooks/PB-006-dma-drain-timeout-copy-engine-poisoning-and-graceful-shutdown.md) | [`KvMigration.tla`](../specs/KvMigration.tla), [`CopyEngineGate.tla`](../specs/CopyEngineGate.tla), [`AsyncTransfer.tla`](../specs/AsyncTransfer.tla) |
| [`src/codec/`](../src/codec/mod.rs), [`native/`](../native/kv_codec_cpu.cpp), [`src/record.rs`](../src/record.rs) | [ADR-0005](adr/ADR-0005-lossless-zkv1-gkv1-codecs-and-self-healing-ckpt-record-format.md) | [Codecs & Wire Formats](wiki/lossless-codecs-and-record-wire-format.md), [Security Best Practices](SECURITY_BEST_PRACTICES.md), [Visual Plate 6](visuals/VISUAL_GUIDE.md#plate-6--compositestore-subset--self-healing-disk) | [PB-003](playbooks/PB-003-disk-ckpt-corruption-catalog-desync-and-self-healing-recovery.md), [PM-004](post-mortems/PM-004-crash-corrupted-ckpt-startup-abort-and-memory-store-slab-leak.md) | [`OffloadTransfer.tla`](../specs/OffloadTransfer.tla) |
| [`src/index.rs`](../src/index.rs), [`src/slab.rs`](../src/slab.rs), [`src/tiered.rs`](../src/tiered.rs) | [ADR-0006](adr/ADR-0006-strict-memory-subset-of-disk-composite-store-and-compaction-forwarding.md) | [Architecture](architecture/current.md), [Mental Models](wiki/mental-models.md), [Metrics Encyclopedia](wiki/metrics-and-memory-encyclopedia.md), [Visual Plate 6](visuals/VISUAL_GUIDE.md#plate-6--compositestore-subset--self-healing-disk) | [PB-004](playbooks/PB-004-composite-tier-spill-stall-enospc-backoff-and-subset-invariant-triage.md), [PM-002](post-mortems/PM-002-composite-delta-spill-parent-eviction-and-row-compaction-drift.md), [PM-004](post-mortems/PM-004-crash-corrupted-ckpt-startup-abort-and-memory-store-slab-leak.md) | [`OffloadTransfer.tla`](../specs/OffloadTransfer.tla) |
| [`src/session.rs`](../src/session.rs) | [ADR-0007](adr/ADR-0007-hierarchical-single-flight-session-bridge-raii-leases-and-idempotent-replay.md), [ADR-0008](adr/ADR-0008-durable-continuation-snapshots-multi-hop-lca-reconciliation-and-finality-audit.md) | [Reconciliation & Finality](knowledgebase/knowledge-reconciliation-and-finality-architecture.md), [Public API](api/public-api.md), [Visual Plates 2 & 4](visuals/VISUAL_GUIDE.md) | [PB-002](playbooks/PB-002-single-flight-leader-failover-suffix-stampede-and-stale-session-reaping.md), [PB-005](playbooks/PB-005-continuation-snapshot-tamper-cas-conflict-and-divergent-branch-reconciliation.md), [PM-003](post-mortems/PM-003-post-trunk-suffix-stampede-and-exact-host-hit-blindspot.md) | [`SharedResident.tla`](../specs/SharedResident.tla) |
| [`bin/docs-check.mjs`](../bin/docs-check.mjs), [`bin/docs-roll.mjs`](../bin/docs-roll.mjs), [`.docs-check.json`](../.docs-check.json) | [ADR-0009](adr/ADR-0009-diataxis-documentation-sovereignty-and-zero-drift-ci-guardrails.md) | [Docs Guide](DOCS_GUIDE.md), [CI Integration](CI_INTEGRATION.md) | — | — |

---

## Synchronous Update Checklist

Whenever any file above changes:
1. Update the mapped doc(s) and [`docs/changelog/unreleased.md`](changelog/unreleased.md).
2. Run `node bin/docs-roll.mjs` if roadmap or changelog slices changed.
3. Run `node bin/docs-check.mjs . --strict-readme` and confirm `0` errors.
