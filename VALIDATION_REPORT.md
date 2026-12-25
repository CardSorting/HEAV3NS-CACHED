<!-- [LAYER: UI] -->
# Validation Report — `HEAV3NS-CACHE` (`v0.1.0`)

Verified mechanical audit evidence for `heav3ns-cache` across Passes 1–7 and full GALXAI Documentation Sovereignty operationalization.

---

## 1. Crate & Environment Profile

| Property | Verified Value |
|---|---|
| **Crate** | `heav3ns-cache` (`heav3ns_cache`) `v0.1.0` |
| **Rust Edition / MSRV** | Edition `2024`, MSRV `1.88` |
| **License** | Apache-2.0 ([`LICENSE`](LICENSE), [`NOTICE`](NOTICE)) |
| **Core Runtime Dependencies** | 4 (`blake2`, `crc32fast`, `libc`, `twox-hash`) |
| **Optional `codec` Feature** | `rayon`, `zstd-safe`, build-dep `cc` ([`native/kv_codec_cpu.cpp`](native/kv_codec_cpu.cpp)) |
| **Engineered Footprint** | 18 Rust files (`21,947` LOC), 2 native codecs (`3,152` LOC), 8 TLA+ specs (`2,149` LOC), 1 integration/fuzzer suite (`4,897` LOC) = **`32,145` LOC** |
| **Pure Trait Seams** | 6 (`History`, `Registration`, `SplitMapping`, `MemoryRegistrar`, `PageTransfer`, `HostStore`) |

---

## 2. Rust Verification Matrix

| Gate | Command | Verified Outcome |
|---|---|---|
| **Clippy (Default / `codec`)** | `cargo clippy --all-targets -- -D warnings` | Pass (`0` warnings) |
| **Clippy (Pure-Rust Minimal)** | `cargo clippy --no-default-features --all-targets -- -D warnings` | Pass (`0` warnings) |
| **Rustdoc Strict Audit** | `RUSTDOCFLAGS="-D warnings" cargo doc --no-deps` | Pass (`0` warnings) |
| **Default Test Suite (Debug)** | `cargo test` | **65 / 65 passed** (`28` unit + `36` integration + `1` doc-test) |
| **Default Test Suite (Release)** | `cargo test --release` | **65 / 65 passed** (`28` unit + `36` integration + `1` doc-test) |
| **Pure-Rust Minimal Suite** | `cargo test --no-default-features` | **60 / 60 passed** (`24` unit + `35` integration + `1` doc-test) |

---

## 3. Hardened Invariant & Empirical Evidence Summary

| Verified Property | Empirical / Mechanical Proof | Owning Test / Module |
|---|---|---|
| **Hierarchical Multi-Stage Single-Flight** | 4 concurrent branching agents (`Trunk + TaskA` × 2, `Trunk + TaskB` × 2): **`96 -> 32` pages** (`3x` reduction, `0` dup trunk, `0` dup suffix) | [`tests/integration.rs`](tests/integration.rs), [`src/session.rs`](src/session.rs) |
| **Shared-Trunk Coalescing** | 8 diverging siblings sharing a 256-token trunk: **`160 -> 48` pages** (`3.33x` reduction, zero-spin `Condvar`) | [`tests/integration.rs`](tests/integration.rs), [`src/session.rs`](src/session.rs) |
| **Randomized TLA+ Fuzzing** | **`8,000+` randomized steps** (`3,000` `CacheOwnership`, `3,000` `AsyncTransfer`, `2,000` `AliasedPagePool`) with `0` invariant violations | [`tests/integration.rs`](tests/integration.rs), [`specs/`](specs/CacheOwnership.tla) |
| **Snapshot-First Aliased VRAM Safety** | `0` overlap between writable KV pages (`0..writable_limit`) and `snapshot_backing_pages`, verified under saturation | [`src/reservation.rs`](src/reservation.rs), [`specs/CheckpointReservation.tla`](specs/CheckpointReservation.tla) |
| **Strict Tier Subset Containment** | `Memory ⊆ Disk` verified under disk budget exhaustion, self-parent pinning, and row-compaction forwarding | [`src/tiered.rs`](src/tiered.rs) |
| **Self-Healing Crash Recovery** | Corrupt, truncated, and filename-swapped `.ckpt` files quarantined on `scan_directory`; `.tmp` rolled back on error; `0` leaked `SlabPool` slots | [`src/record.rs`](src/record.rs), [`src/tiered.rs`](src/tiered.rs) |
| **Settlement Finality Lock** | `reconcile_and_settle(fence)` verifies `CacheOwnership` + `AliasedPagePool` + `HostStore` with `leaked_pages == 0` | [`src/session.rs`](src/session.rs) |

---

## 4. Documentation Sovereignty Verification

| Gate | Command | Verified Outcome |
|---|---|---|
| **Autoroll Parity (Midnight-Safe)** | `node bin/docs-roll.mjs --check --json` | Pass (`ok: true`, `0` stale files, `0` invariant errors) |
| **Fail-Closed Docs Audit** | `node bin/docs-check.mjs . --strict-readme` | Pass (`0` errors across layer tags, links, `#anchors`, portal sections, playbook Mermaid trees, templates, 14 indexed collections, secrets, README blueprint, and `llms.txt`) |
| **SARIF 2.1.0 Export** | `node bin/docs-check.mjs . --sarif` | Valid SARIF `2.1.0`, `0` findings |
| **Visual QA Gate** | 6-Point Pixel QA on Plates 1–6 (`docs/visuals/*_v1.0.0.jpg`) | **6 / 6 plates passed** (Squint test, 85/15 ratio, verbatim IDs, 0 overlaps, proportional honesty, headless purity) |
