<!-- [LAYER: UI] -->
# CI Integration Guide

Continuous Integration verification contract for `heav3ns-cache` (`HEAV3NS-CACHE`). Every pull request and main-branch build MUST run both the **Rust Dual-Feature Matrix** and the **GALXAI Zero-Drift Documentation Gate**.

---

## 1. Mandatory CI Jobs

| Job | Commands | Failure Policy |
|---|---|---|
| **Rust Default (`codec`)** | `cargo clippy --all-targets -- -D warnings && cargo test && cargo test --release` | Fail closed on any warning or test failure |
| **Rust Minimal (`--no-default-features`)** | `cargo clippy --no-default-features --all-targets -- -D warnings && cargo test --no-default-features` | Fail closed (guarantees pure-Rust zero-C++ portability) |
| **Rustdoc Quality** | `RUSTDOCFLAGS="-D warnings" cargo doc --no-deps` | Fail closed on broken intra-doc links or missing docs warnings |
| **Docs Autoroll Check** | `node bin/docs-roll.mjs --check --json` | Fail closed on unrolled roadmap/changelog drift (midnight-safe) |
| **Docs Sovereignty Gate** | `node bin/docs-check.mjs . --strict-readme` (plus `--sarif` for GitHub Code Scanning) | Fail closed on any broken link, `#anchor`, layer tag, template, index, or secret violation |

---

## 2. Reference GitHub Actions Workflow Snippet

```yaml
# [LAYER: INFRASTRUCTURE]
name: CI
on: [push, pull_request]

jobs:
  rust-matrix:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - uses: dtolnay/rust-toolchain@stable
        with:
          components: clippy
      - name: Default feature matrix (codec)
        run: |
          cargo clippy --all-targets -- -D warnings
          cargo test
          cargo test --release
      - name: Pure-Rust minimal matrix
        run: |
          cargo clippy --no-default-features --all-targets -- -D warnings
          cargo test --no-default-features
      - name: Rustdoc audit
        env:
          RUSTDOCFLAGS: "-D warnings"
        run: cargo doc --no-deps

  docs-sovereignty:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - uses: actions/setup-node@v4
        with:
          node-version: "20"
      - name: Autoroll drift check
        run: node bin/docs-roll.mjs --check --json
      - name: Fail-closed documentation audit (SARIF + strict README)
        run: |
          node bin/docs-check.mjs . --strict-readme
          node bin/docs-check.mjs . --sarif > docs-check.sarif
```

---

## 3. SARIF 2.1.0 & JSON Diagnostics

[`bin/docs-check.mjs`](../bin/docs-check.mjs) emits exact 1-based line numbers and stable rule IDs (`DOC-REQ-001`, `DOC-LAY-001`, `DOC-STY-001..004`, `DOC-LNK-001..005`, `DOC-ANC-001`, `DOC-SEC-001..005`, `DOC-TPL-001`, `DOC-IDX-001..002`, `DOC-ROL-001..002`, `DOC-RDM-001`) in both `--json` and `--sarif` modes for direct IDE or GitHub Security tab ingestion.
