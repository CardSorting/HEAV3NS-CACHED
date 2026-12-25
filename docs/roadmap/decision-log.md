<!-- [LAYER: UI] -->
# Roadmap — Strategic Decision Log

Durable architectural and governance decisions linked directly to [`docs/adr/`](../adr/README.md).

### 2026-12-25 — Enforce GALXAI Zero-Drift Documentation Sovereignty

- **Decision:** Operationalize the complete Diátaxis + Operational documentation tree with `bin/docs-check.mjs` (v3.0.0 Zenith), atomic `bin/docs-roll.mjs`, 9 ADRs, 6 Playbooks, 4 Post-Mortems, 4 Visual Plates, and crystallized handoffs.
- **Reason:** Prevent silent drift between fast-evolving low-level systems code and operational/architectural documentation ([ADR-0009](../adr/ADR-0009-diataxis-documentation-sovereignty-and-zero-drift-ci-guardrails.md)).
- **Impact:** Every code change is mechanically audited against source-mapped docs, `#anchor` validity, template completeness, and autoroll parity.

### 2026-12-25 — Adopt Self-Healing `.ckpt` Quarantine & Atomic `MemoryStore` Rollback (Pass 7)

- **Decision:** Quarantine corrupt, truncated, or filename-swapped `.ckpt` files during `scan_directory` rather than aborting startup, and enforce atomic `SlabPool` slot rollback on any L1 offload error.
- **Reason:** Sudden host power loss or codec/transfer errors must never brick cold restarts or silently leak pinned host DRAM ([ADR-0005](../adr/ADR-0005-lossless-zkv1-gkv1-codecs-and-self-healing-ckpt-record-format.md), [PM-004](../post-mortems/PM-004-crash-corrupted-ckpt-startup-abort-and-memory-store-slab-leak.md)).
- **Impact:** Guaranteed crash-tolerant recovery and exact slot/budget conservation verified by `verify_invariants()`.

### 2026-12-25 — Enforce Snapshot-First Aliased VRAM Clamping & Two-Stage Single-Flight (Passes 5–6)

- **Decision:** Reserve aliased snapshot slices first behind `writable_limit` (`allocate_snapshot_preserving_pages`) and couple Stage-3b trunk coalescing with Stage-2 `claim_remaining_prefill` suffix re-election and TOCTOU-free `admit_or_reuse_settled`.
- **Reason:** Eliminates aliased VRAM overlap deadlocks and post-trunk suffix stampedes under concurrent multi-agent fan-out ([ADR-0003](../adr/ADR-0003-offload-aware-gdsf-eviction-compaction-and-aliased-vram-reservation.md), [ADR-0007](../adr/ADR-0007-hierarchical-single-flight-session-bridge-raii-leases-and-idempotent-replay.md)).
- **Impact:** Verified `96 -> 32` page reduction (`3x`, `0` dup trunk/suffix) and `0` alias overlap across all saturation tests.

### 2026-12-25 — Keep Core Crate Strictly Zero-Bloat (4 Dependencies + Optional `codec`)

- **Decision:** Distill all salvaged Hyperflare KV-cache machinery into one standalone Rust crate with only `blake2`, `crc32fast`, `libc`, and `twox-hash` in core and optional `codec` (`rayon`, `zstd-safe`, `cc`), excluding `tokio`, `serde`, `prost`, `tonic`, and `axum`.
- **Reason:** Maximize embeddability across arbitrary sync/async LLM runtimes and guarantee pure-Rust zero-C++ builds ([ADR-0001](../adr/ADR-0001-distilled-standalone-kv-cache-substrate-and-zero-bloat-deps.md)).
- **Impact:** Fast clean builds and 100% pass rate across both default (`65/65`) and `--no-default-features` (`60/60`) test matrices.
