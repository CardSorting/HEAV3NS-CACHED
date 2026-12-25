<!-- [LAYER: UI] -->
# Contributing to `HEAV3NS-CACHE`

Thank you for contributing to `heav3ns-cache` (`HEAV3NS-CACHE`). All contributions adhere to the engineering discipline in [`docs/CONSTITUTION.md`](docs/CONSTITUTION.md), [`docs/CODEBASE_STANDARDS.md`](docs/CODEBASE_STANDARDS.md), and [`CODE_OF_CONDUCT.md`](CODE_OF_CONDUCT.md).

---

## 1. Before You Open a Pull Request

1. **Check architectural alignment:** Read [`AGENTS.md`](AGENTS.md) and relevant ADRs in [`docs/adr/`](docs/adr/README.md).
2. **Preserve minimal dependencies:** Do not add async runtimes, RPC stacks, or serialization frameworks to [`Cargo.toml`](Cargo.toml).
3. **Preserve formal invariants:** If touching state transitions covered by [`specs/*.tla`](specs/CacheOwnership.tla), verify TLA+ alignment and assert `reconcile_and_settle(fence).leaked_pages == 0` in tests.
4. **Update docs synchronously:** Check [`docs/CODE_TO_DOC_MAP.md`](docs/CODE_TO_DOC_MAP.md), update mapped documentation, and add an entry to [`docs/changelog/unreleased.md`](docs/changelog/unreleased.md).

---

## 2. Mandatory Local Verification

Run the complete dual-feature Rust and GALXAI documentation gate before pushing:

```bash
cargo clippy --all-targets -- -D warnings
cargo clippy --no-default-features --all-targets -- -D warnings
RUSTDOCFLAGS="-D warnings" cargo doc --no-deps
cargo test
cargo test --release
cargo test --no-default-features
node bin/docs-roll.mjs
node bin/docs-roll.mjs --check --json
node bin/docs-check.mjs . --strict-readme
```

---

## 3. Licensing

By submitting a contribution, you agree that your contribution is licensed under the Apache License, Version 2.0 ([`LICENSE`](LICENSE)).
