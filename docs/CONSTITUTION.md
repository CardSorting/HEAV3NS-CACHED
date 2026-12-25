<!-- [LAYER: UI] -->
# Engineering Constitution

Normative architectural constitution governing every design, code review, and release decision inside `HEAV3NS-CACHE`. These clauses are load-bearing—violations are rejected in review and CI.

---

## Article I — Minimalist Standalone Sovereignty
1. `heav3ns-cache` remains a **single, focused, hardware-agnostic KV-cache library crate**.
2. Core runtime dependencies stay strictly bounded (`blake2`, `crc32fast`, `libc`, `twox-hash`). Async runtimes (`tokio`), RPC/web frameworks (`tonic`, `axum`), and heavy derive stacks (`serde`, `prost`) are prohibited.
3. Both default (`codec`) and pure-Rust (`--no-default-features`) feature profiles MUST build and pass 100% of their tests with zero warnings.

## Article II — Mathematical & Formal Invariants First
1. Every critical state machine (`PrefixCheckpointCache`, `AliasedPagePool`, `KvMigrationController`, `CopyEngineGate`, `MemoryStore`/`DiskStore`/`CompositeStore`, `AsyncTransferPipeline`, `SharedKvCacheEngine`) obeys its corresponding TLA+ specification in [`specs/`](../specs/CacheOwnership.tla).
2. Invariants are checked mechanically via `verify_invariants()`, `verify_subset_invariant()`, and `reconcile_and_settle(fence)` (`leaked_pages == 0`).
3. Never monkey-patch around a failed invariant; identify the structural root cause, fix the state machine cleanly, and add a deterministic regression test.

## Article III — Memory, DMA & Crash Safety
1. **Zero KV/Snapshot Overlap:** `AliasedPagePool` always clamps snapshot backing slices first behind `writable_limit` and allocates writable KV pages unaliased-first.
2. **Leak Over DMA UAF:** `DrainGuard<T>` NEVER unmaps a registered `SlabPool` while async DMA transfers remain inflight.
3. **Fail-Closed Poisoning & Checksums:** A poisoned `CopyEngineGate` never silently resets; corrupt `H3CONT01`, `.catalog`, or codec streams never allocate unbounded buffers or return unverified bytes.
4. **Self-Healing Disk Startup:** Atomic `.tmp -> fsync -> rename` writes paired with `scan_directory` quarantine ensure power loss never bricks cold restart.

## Article IV — Zero Duplicate Work & Context Finality
1. Multi-agent prompts sharing trunks or suffixes coalesce through hierarchical single-flight (`admit_or_reuse_settled` + `wait_until_claimed` / `claim_remaining_prefill`) with zero busy-spin CPU overhead.
2. Competing speculative agent branches settle through multi-hop LCA reconciliation (`reconcile_divergent_branches`) and optimistic `compare_and_swap` CAS so abandoned context never leaks VRAM.

## Article V — Zero-Drift Documentation Sovereignty
1. Documentation follows live implementation and verified test evidence—never speculative prose.
2. Every commit modifying source code updates its mapped docs ([`docs/CODE_TO_DOC_MAP.md`](CODE_TO_DOC_MAP.md)) and passes `node bin/docs-roll.mjs --check --json` and `node bin/docs-check.mjs . --strict-readme` with `0` errors.
