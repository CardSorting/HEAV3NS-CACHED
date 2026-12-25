<!-- [LAYER: UI] -->
# AGENTS.md — Autonomous Agent Operating Manual

Authoritative rules for AI coding agents and human maintainers operating inside `HEAV3NS-CACHE` (`heav3ns-cache` v0.1.0). Pair this file with [`SOUL.md`](SOUL.md) and [`docs/CONSTITUTION.md`](docs/CONSTITUTION.md).

---

## 1. Five-Tier Architecture Mental Model

Every module in `HEAV3NS-CACHE` belongs to one strictly ordered tier:

1. **Tier 0 — Identity, Hashing & Geometry** (`src/types.rs`, `src/hash.rs`, `src/geometry.rs`, `src/rates.rs`) — Strong newtypes, `Error`/`ChecksumDomain`, salted 64-token `BLAKE2b-128`, 4 KiB layout math, NaN/Inf-sanitized `Rate`.
2. **Tier 1 — GPU Prefix Tree, Aliased Reservation & VMM** (`src/cache.rs`, `src/reservation.rs`, `src/migration.rs`) — $O(L/64)$ buckets, offload-aware GDSF, row compaction, snapshot-first `AliasedPagePool`, `junk_pages` fence masking, `KvMigrationController`.
3. **Tier 2 — DMA Arbitration & Async Transport** (`src/copy_gate.rs`, `src/transfer.rs`) — `CopyEngineGate`, `AsyncTransferPipeline`, `DrainGuard<T>`, `MultiRankBarrier`, `SliceLayout`, `WindowCoverage`.
4. **Tier 3 — L1 DRAM, L2 NVMe & Lossless Codecs** (`src/index.rs`, `src/slab.rs`, `src/record.rs`, `src/tiered.rs`, `src/codec/`, `native/`) — `SlabPool`, `MemoryStore`, `DiskStore`, `CompositeStore` (`Memory ⊆ Disk`), `WindowCoalescer`, `ZKV1/v1` & `GKV1/v2`.
5. **Tier 4 — Multi-Agent Session & Finality Bridge** (`src/session.rs`) — `KvCacheEngine`, `SharedKvCacheEngine`, RAII `SessionLease`, two-stage hierarchical single-flight, `ContinuationStore` (`H3CONT01` CRC32 vault + CAS), multi-hop LCA reconciliation, `reconcile_and_settle()`.

---

## 2. Five Mandatory Engineering Rules

1. **Formal Invariants First:** Before modifying any state machine, read its matching TLA+ spec in [`specs/`](specs/CacheOwnership.tla). Preserve `reconcile_and_settle(fence).leaked_pages == 0` and `CompositeStore::verify_subset_invariant()`.
2. **Zero Runtime Bloat:** Keep core dependencies strictly at `blake2`, `crc32fast`, `libc`, `twox-hash` (+ optional `codec` feature). Never add `tokio`, `serde`, `prost`, `tonic`, or `axum`.
3. **Dual-Feature Parity:** Every change MUST compile cleanly and pass 100% of tests under **both** default (`codec`) and `--no-default-features` (`cargo clippy -- -D warnings`, `cargo doc -D warnings`, `cargo test`).
4. **Transactional Error Paths:** Never leak `SlabPool` slots, leave uncleaned `.tmp` files, corrupt parent GPU checkpoints on failed inbound restores, reset a poisoned `CopyEngineGate`, or unmap DMA-active buffers (`DrainGuard<T>`).
5. **Synchronous Documentation Sovereignty:** Consult [`docs/CODE_TO_DOC_MAP.md`](docs/CODE_TO_DOC_MAP.md) on every edit, update owning docs + [`docs/changelog/unreleased.md`](docs/changelog/unreleased.md), and pass `node bin/docs-roll.mjs --check --json` and `node bin/docs-check.mjs . --strict-readme`.

---

## 3. Triad Audit & Producer-Before-Consumer Workflow

Before writing code:
1. **Locate truth:** Read the exact source file(s), test(s), and TLA+ spec(s) first (never assume symbol names).
2. **Fix producers before consumers:** Strengthen core invariants (`AliasedPagePool`, `HostStore`, `SingleFlightCoordinator`, `record.rs`) rather than patching symptoms at callers.
3. **Prove before claiming done:** Run every verification command below and report exact exit codes and counts.

---

## 4. Agent Self-Check Rubric

```bash
cargo clippy --all-targets -- -D warnings
cargo clippy --no-default-features --all-targets -- -D warnings
RUSTDOCFLAGS="-D warnings" cargo doc --no-deps
cargo test
cargo test --release
cargo test --no-default-features
node bin/docs-roll.mjs --check --json
node bin/docs-check.mjs . --strict-readme
```

Never weaken `.docs-check.json`, `bin/docs-check.mjs`, or compiler lints to force green output. For fast onboarding, read [`docs/handoffs/AGENT_HANDOFF.md`](docs/handoffs/AGENT_HANDOFF.md).
