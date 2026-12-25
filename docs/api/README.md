<!-- [LAYER: UI] -->
# API Reference

Public Rust API surface and structured error catalog for the `heav3ns-cache` (`heav3ns_cache`) library crate (`v0.1.0`, Rust Edition `2024`, MSRV `1.88`).

---

## Reference Documents

| Document | Scope |
|---|---|
| [Public API Surface](public-api.md) | Complete module-by-module export reference matching [`src/lib.rs`](../../src/lib.rs), trait boundaries, and ergonomic RAII session bridge workflows |
| [Error Taxonomy & Checksum Domains](errors.md) | Exhaustive reference for `heav3ns_cache::Error`, `ChecksumDomain`, recovery semantics, and playbook mapping |

---

## Live Rustdoc Verification

Generate and verify zero-warning local Rust API documentation directly from the crate:

```bash
RUSTDOCFLAGS="-D warnings" cargo doc --no-deps --open
```
