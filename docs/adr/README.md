<!-- [LAYER: UI] -->
# Architecture Decision Records (`HEAV3NS-CACHE`)

<p align="center">
  <a href="../README.md">Docs Hub</a> ·
  <a href="0000-adr-template.md">ADR Template</a> ·
  <a href="../playbooks/README.md">Playbooks</a> ·
  <a href="../knowledgebase/README.md">Knowledge Base</a> ·
  <a href="../post-mortems/README.md">Post-Mortems</a> ·
  <a href="../handoffs/ENGINEERING_HANDOFF_DOCKET.md">Handoff Docket</a>
</p>

Immutable MADR-format decision records documenting every load-bearing architectural decision in **`HEAV3NS-CACHE`** (`v0.1.0`, Passes 1–7). Every ADR carries mandatory `Status`, `Context`, `Decision`, `Consequences`, and `Verification` sections enforced mechanically by [`bin/docs-check.mjs`](../../bin/docs-check.mjs).

---

## Decision Registry

| ADR | Title | Status | Owning Modules |
| :--- | :--- | :---: | :--- |
| [ADR-0001](ADR-0001-distilled-standalone-kv-cache-substrate-and-zero-bloat-deps.md) | Distilled Standalone KV-Cache Substrate & Zero-Bloat Dependency Boundary | Accepted | `Cargo.toml`, `src/lib.rs`, `src/types.rs`, `src/geometry.rs` |
| [ADR-0002](ADR-0002-incremental-64-token-blake2b-prefix-hashing-and-bucket-indexing.md) | Incremental 64-Token BLAKE2b-128 Prefix Hashing & $O(L/64)$ Bucket Indexing | Accepted | `src/hash.rs`, `src/cache.rs`, `src/index.rs` |
| [ADR-0003](ADR-0003-offload-aware-gdsf-eviction-compaction-and-aliased-vram-reservation.md) | Offload-Aware GDSF Eviction, Compaction & Snapshot-First Aliased VRAM Reservation | Accepted | `src/cache.rs`, `src/reservation.rs` |
| [ADR-0004](ADR-0004-two-tier-vmm-migration-copy-engine-gate-and-async-transfer-pipeline.md) | Two-Tier VMM Migration, Copy Engine Gate, Async Transfer Pipeline & DrainGuard | Accepted | `src/migration.rs`, `src/copy_gate.rs`, `src/transfer.rs` |
| [ADR-0005](ADR-0005-lossless-zkv1-gkv1-codecs-and-self-healing-ckpt-record-format.md) | Lossless `ZKV1/v1` & `GKV1/v2` Codecs and Self-Healing `.ckpt` v3/v4 Record Format | Accepted | `src/codec/`, `native/`, `src/record.rs` |
| [ADR-0006](ADR-0006-strict-memory-subset-of-disk-composite-store-and-compaction-forwarding.md) | Strict Memory-Subset-of-Disk `CompositeStore`, Atomic Rollback & Compaction Forwarding | Accepted | `src/slab.rs`, `src/tiered.rs`, `src/rates.rs` |
| [ADR-0007](ADR-0007-hierarchical-single-flight-session-bridge-raii-leases-and-idempotent-replay.md) | Hierarchical Multi-Stage Single-Flight Session Bridge, RAII Leases & Idempotent Replay | Accepted | `src/session.rs` |
| [ADR-0008](ADR-0008-durable-continuation-snapshots-multi-hop-lca-reconciliation-and-finality-audit.md) | Durable `H3CONT01` Continuation Snapshots, Multi-Hop LCA Reconciliation & Finality Audit | Accepted | `src/session.rs`, `src/tiered.rs` |
| [ADR-0009](ADR-0009-diataxis-documentation-sovereignty-and-zero-drift-ci-guardrails.md) | Diátaxis + Institutional Memory Documentation Sovereignty & Zero-Drift CI Guardrails | Accepted | `bin/docs-check.mjs`, `bin/docs-roll.mjs`, `docs/` |

---

## Decision Dependency Graph

```mermaid
flowchart LR
  A1["ADR-0001<br/>Standalone Crate"] --> A2["ADR-0002<br/>64-Tok Hashing"]
  A2 --> A3["ADR-0003<br/>GDSF & Aliased VRAM"]
  A3 --> A4["ADR-0004<br/>VMM, Gate & Transfer"]
  A1 --> A5["ADR-0005<br/>ZKV1/GKV1 & .ckpt"]
  A2 --> A6["ADR-0006<br/>CompositeStore"]
  A5 --> A6
  A3 --> A7["ADR-0007<br/>Single-Flight Bridge"]
  A6 --> A7
  A7 --> A8["ADR-0008<br/>LCA & Finality"]
  A1 --> A9["ADR-0009<br/>Docs Sovereignty"]
```

---

## Authoring a New ADR

1. Copy [`0000-adr-template.md`](0000-adr-template.md) to `ADR-XXXX-<slug>.md` with the next sequential ID.
2. Fill all five mandatory sections (`Status`, `Context`, `Decision`, `Consequences`, `Verification`).
3. Add a row to this registry and link it in [`../CODE_TO_DOC_MAP.md`](../CODE_TO_DOC_MAP.md).
4. Run `node bin/docs-check.mjs .` to verify zero drift.
