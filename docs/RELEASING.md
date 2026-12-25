<!-- [LAYER: UI] -->
# Releasing Guide

Deterministic SemVer release procedure for `heav3ns-cache` (`HEAV3NS-CACHE`), pairing full Rust dual-feature verification with atomic `docs-roll.mjs --release` changelog cutting.

---

## 1. Pre-Release Verification Gate

Every release tag MUST achieve **0 warnings** and **0 errors** across the entire verification matrix:

```bash
# 1. Clean dual-feature lint & rustdoc audit
cargo clippy --all-targets -- -D warnings
cargo clippy --no-default-features --all-targets -- -D warnings
RUSTDOCFLAGS="-D warnings" cargo doc --no-deps

# 2. Full debug, release, and pure-Rust test execution
cargo test
cargo test --release
cargo test --no-default-features

# 3. Verify package tarball completeness without publishing
cargo package --allow-dirty --list
```

---

## 2. Cutting the Release Version & Autorolling Docs

1. Bump `version` in [`Cargo.toml`](../Cargo.toml) following SemVer (`MAJOR.MINOR.PATCH`).
2. Review [`docs/changelog/unreleased.md`](changelog/unreleased.md) and confirm every user-visible change is documented accurately with source references.
3. Cut the versioned changelog slice atomically via `docs-roll.mjs`:

```bash
node bin/docs-roll.mjs --release <X.Y.Z>
```

This atomically creates `docs/changelog/v<X.Y.Z>.md`, resets `docs/changelog/unreleased.md`, and regenerates `docs/changelog/README.md` and root [`CHANGELOG.md`](../CHANGELOG.md) within the `160`-line cap.
4. Update [`VALIDATION_REPORT.md`](../VALIDATION_REPORT.md) with fresh verbatim verification outputs for `<X.Y.Z>`.
5. Verify zero documentation drift:

```bash
node bin/docs-roll.mjs --check --json
node bin/docs-check.mjs . --strict-readme
```

---

## 3. Tagging & Verification

```bash
git status
git commit -m "release: v<X.Y.Z>"
git tag -a "v<X.Y.Z>" -m "heav3ns-cache v<X.Y.Z>"
```

Never tag a release if any check was skipped or weakened.
