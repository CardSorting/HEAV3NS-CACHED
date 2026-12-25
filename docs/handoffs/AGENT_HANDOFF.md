<!-- [LAYER: UI] -->
# Agent Continuity Handoff

Compact, high-density orientation packet for autonomous AI coding agents operating inside `HEAV3NS-CACHE` under [`AGENTS.md`](../../AGENTS.md) and [`SOUL.md`](../../SOUL.md).

---

## 1. First-Turn Boot Sequence (Smallest Sufficient Context)

Before editing any file, read strictly in this order:
1. [`AGENTS.md`](../../AGENTS.md) — 5-zone architecture rules, coding laws, and self-check rubric.
2. [`docs/CODE_TO_DOC_MAP.md`](../CODE_TO_DOC_MAP.md) — exact source-to-documentation synchronization map.
3. The owning Rust module(s) in `src/` and their matching TLA+ spec in [`specs/`](../../specs/CacheOwnership.tla).

---

## 2. Hard Architectural Invariants (Do Not Violate)

| Invariant | Verification Method | Owning Module |
|---|---|---|
| Zero leaked VRAM pages (`leaked_pages == 0`) | `engine.reconcile_and_settle(fence)` | [`src/session.rs`](../../src/session.rs), [`src/cache.rs`](../../src/cache.rs) |
| Zero KV/snapshot alias overlap | `AliasedPagePool::verify_invariants()` | [`src/reservation.rs`](../../src/reservation.rs) |
| Strict `Memory ⊆ Disk` tier containment | `CompositeStore::verify_subset_invariant()` | [`src/tiered.rs`](../../src/tiered.rs) |
| Zero `SlabPool` slot leaks on error | `MemoryStore::verify_invariants()` | [`src/tiered.rs`](../../src/tiered.rs), [`src/slab.rs`](../../src/slab.rs) |
| Self-healing `.ckpt` quarantine & `.tmp` cleanup | `scan_directory` + `DiskStore::verify_invariants()` | [`src/record.rs`](../../src/record.rs), [`src/tiered.rs`](../../src/tiered.rs) |
| Two-stage hierarchical single-flight (0 dup trunk/suffix) | `admit_or_reuse_settled` + `claim_remaining_prefill` | [`src/session.rs`](../../src/session.rs) |
| Fail-closed `CopyEngineGate` poison & `DrainGuard<T>` UAF guard | `CopyEngineGate::is_poisoned()` + `DrainGuard` | [`src/copy_gate.rs`](../../src/copy_gate.rs), [`src/transfer.rs`](../../src/transfer.rs) |
| Dual-feature zero-warning build (default + pure-Rust) | `cargo clippy` + `cargo test` (both feature flags) | [`Cargo.toml`](../../Cargo.toml) |

---

## 3. Exact Error & Role Vocabulary (Zero Drift)

Always use exact crate identifiers — never invent aliases:
- Error enum: `heav3ns_cache::Error::{InvalidInput, Capacity, State, NotFound, Poisoned, Timeout, Checksum(ChecksumDomain), Io}`
- Checksum domains: `ChecksumDomain::{Stored, Original, Header, Catalog, RawXxh3}`
- Retention roles: `RetentionRole::{Endpoint, Message, Anchor}`
- Codecs: `ZKV1/v1` (64-pivot f32 matrix predictor + Zstd) and `GKV1/v2` (32-way rANS32 + CUDA source)

---

## 4. Mandatory End-of-Turn Gate

Never report a task complete until **all** commands below exit `0`:

```bash
cargo clippy --all-targets -- -D warnings && \
cargo clippy --no-default-features --all-targets -- -D warnings && \
RUSTDOCFLAGS="-D warnings" cargo doc --no-deps && \
cargo test && \
cargo test --no-default-features && \
node bin/docs-roll.mjs --check --json && \
node bin/docs-check.mjs . --strict-readme
```
