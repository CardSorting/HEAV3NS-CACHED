<!-- [LAYER: UI] -->
# Support

How to get help, triage operational incidents, and file high-signal bug reports for `heav3ns-cache` (`HEAV3NS-CACHE`).

---

## 1. Self-Service First (Fastest Resolution)

| Need | Authoritative Resource |
|---|---|
| First build & `SharedKvCacheEngine` integration | [`docs/GETTING_STARTED.md`](docs/GETTING_STARTED.md) |
| Live incident triage (VRAM, single-flight, disk, DMA) | [`docs/OPERATIONS.md`](docs/OPERATIONS.md) · [`docs/knowledgebase/symptom-diagnosis-matrix.md`](docs/knowledgebase/symptom-diagnosis-matrix.md) · [`docs/playbooks/README.md`](docs/playbooks/README.md) |
| Common build, feature-flag & edge-case questions | [`docs/knowledgebase/faq-and-edge-cases.md`](docs/knowledgebase/faq-and-edge-cases.md) |
| Public API & `Error` variants | [`docs/api/public-api.md`](docs/api/public-api.md) · [`docs/api/errors.md`](docs/api/errors.md) |
| Security disclosures | [`SECURITY.md`](SECURITY.md) |

---

## 2. Filing a High-Signal Issue

When reporting a bug or invariant violation, include:
1. `rustc --version`, OS/CPU architecture, and feature flags (`default` vs. `--no-default-features`).
2. Exact failing `cargo test` command or minimal Rust reproduction snippet.
3. Relevant `EngineTelemetry`, `FinalityReport`, `CopyGateStats`, or `Error` variant observed.
4. Whether `reconcile_and_settle(fence)` reported `leaked_pages > 0` or an `Error::State` / `Error::Checksum` failure.
