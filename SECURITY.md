<!-- [LAYER: UI] -->
# Security Policy

## Supported Versions

| Version | Supported | Notes |
|---|---|---|
| `0.1.x` | Yes | Active mainline (`heav3ns-cache`, Rust Edition 2024, MSRV `1.88`) |

---

## Security Architecture Highlights

Detailed operational controls are documented in [`docs/SECURITY_BEST_PRACTICES.md`](docs/SECURITY_BEST_PRACTICES.md):
- **Cross-Tenant Isolation:** Cryptographic `cache_salt` mixed into every 64-token `BLAKE2b-128` prefix hash (`src/hash.rs`) plus `PrefixCacheWritePolicy::{Default, GpuOnly, NoStore}`.
- **Untrusted Input & OOM DoS Guards:** Pre-allocation magic, version, length, and frequency-table validation across `ZKV1`, `GKV1`, `FLARECKP` `.ckpt`, `FLRCAT01` `.catalog`, and `H3CONT01` continuation vaults.
- **DMA & Memory Safety:** Leak-over-UAF `DrainGuard<T>` shutdown protection, permanently fail-closed `CopyEngineGate::poison`, and bounds-checked `InMemoryKvBackend`.

---

## Reporting a Vulnerability

Do **not** open a public issue for suspected security vulnerabilities (cross-tenant leakage, OOM DoS in decoders/parsers, unsafe DMA/memory corruption, or checksum bypasses).

1. Report privately to the repository maintainers with:
   - Affected crate version, Rust feature flags (`default` vs. `--no-default-features`), and OS/architecture.
   - Minimal reproducible input, failing test case, or corrupted byte sequence.
   - Impact assessment and suggested remediation if known.
2. Maintainers will acknowledge receipt promptly, coordinate a fix with deterministic regression tests, and publish a blameless advisory upon release.
