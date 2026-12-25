<!-- [LAYER: UI] -->
# GitHub Copilot Instructions — `HEAV3NS-CACHE`

Follow [`AGENTS.md`](../AGENTS.md), [`SOUL.md`](../SOUL.md), and [`docs/CONSTITUTION.md`](../docs/CONSTITUTION.md) on every edit:

1. **Five-Tier Architecture:** Tier 0 (`types`, `hash`, `geometry`, `rates`) → Tier 1 (`cache`, `reservation`, `migration`) → Tier 2 (`copy_gate`, `transfer`) → Tier 3 (`index`, `slab`, `record`, `tiered`, `codec`) → Tier 4 (`session`).
2. **Formal Invariants First:** Preserve all 8 TLA+ specs in `specs/*.tla`, `reconcile_and_settle(fence).leaked_pages == 0`, and `CompositeStore::verify_subset_invariant()`.
3. **Zero Runtime Bloat:** Keep core dependencies strictly at `blake2`, `crc32fast`, `libc`, `twox-hash` (+ optional `codec` feature). Never add `tokio`, `serde`, `prost`, `tonic`, or `axum`.
4. **Dual-Feature Zero-Warning Bar:** Pass `cargo clippy --all-targets -- -D warnings`, `cargo clippy --no-default-features --all-targets -- -D warnings`, `RUSTDOCFLAGS="-D warnings" cargo doc --no-deps`, `cargo test`, `cargo test --no-default-features`, `node bin/docs-roll.mjs --check --json`, and `node bin/docs-check.mjs . --strict-readme`.
5. **Synchronous Docs:** Update mapped files in [`docs/CODE_TO_DOC_MAP.md`](../docs/CODE_TO_DOC_MAP.md) and [`docs/changelog/unreleased.md`](../docs/changelog/unreleased.md) with every code change.
