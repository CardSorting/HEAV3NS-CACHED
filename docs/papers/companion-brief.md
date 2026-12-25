<!-- [LAYER: UI] -->
# Companion Brief — `HEAV3NS-CACHE` (`v0.1.0`)

<p align="center">
  <a href="README.md">Papers Hub</a> ·
  <a href="philosophy.md">Philosophy</a> ·
  <a href="whitepaper.md">Whitepaper</a> ·
  <a href="empirical-benchmarking.md">Empirical Benchmarking</a> ·
  <a href="../README.md">Docs Portal</a>
</p>

A concise, workspace-verified executive and architectural briefing on **HEAV3NS-CACHE** (`heav3ns-cache` v0.1.0) — the distilled, hardware-agnostic multi-tier KV-cache substrate and multi-agent single-flight session bridge.

---

## 1. What `HEAV3NS-CACHE` Solves

Large-scale LLM inference and parallel multi-agent orchestrators waste massive GPU VRAM and compute on three preventable pathologies:
1. **Redundant Prefill Compute:** Concurrent agents sharing system prompts, codebases, or branching tool tasks re-prefill the same KV blocks in parallel (`3x`–`3.33x` avoidable GPU compute).
2. **Framework Lock-In:** Battle-tested GPU prefix trees, aliased recurrent snapshot pools, VMM migration, Copy Engine gating, and lossless KV codecs are trapped inside monolithic serving engines coupled to `tokio`, `tonic`, `prost`, and server binaries.
3. **Silent State Drift & Crash Fragility:** Under saturation, crash recovery, or concurrent leader panics, naive caches leak VRAM pages, overwrite aliased recurrent snapshots, desynchronize L1 DRAM from L2 NVMe, or abort startup on a single truncated `.ckpt` file.

`HEAV3NS-CACHE` resolves all three in **one self-contained Rust crate** (`Edition 2024`, MSRV `1.88`, Apache-2.0) with **4 core runtime dependencies** (`blake2`, `crc32fast`, `libc`, `twox-hash`) and an optional default `codec` feature (`rayon`, `zstd-safe`, `cc`).

---

## 2. Live Workspace-Verified Footprint

| Dimension | Verified Figure | Source / Verification |
| :--- | :--- | :--- |
| **Rust Core Codebase (`src/`)** | **18 files · `21,947` LOC** | `wc -l src/*.rs src/codec/*.rs` |
| **Native Codec Sources (`native/`)** | **2 files · `3,152` LOC** (`kv_codec_cpu.cpp` + `kv_codec_gpu.cu`) | `wc -l native/*` |
| **Formal TLA+ Specifications (`specs/`)** | **8 models · `2,149` LOC** | `wc -l specs/*.tla` |
| **Integration & TLA+ Fuzzer Suite** | **`4,897` LOC · `36` integration tests** (`8,000+` fuzzer steps) | [`tests/integration.rs`](../../tests/integration.rs) |
| **Hardware / Storage Trait Seams** | **6 pure traits** (`History`, `Registration`, `SplitMapping`, `MemoryRegistrar`, `PageTransfer`, `HostStore`) | `grep -rn "pub trait " src/` |
| **Default Test Matrix (`codec`)** | **65 / 65 passed** (`28` unit + `36` integration + `1` doc-test), debug & `--release` | `cargo test && cargo test --release` |
| **Pure-Rust Minimal Matrix (`--no-default-features`)** | **60 / 60 passed** (`24` unit + `35` integration + `1` doc-test) | `cargo test --no-default-features` |
| **Static Analysis & Rustdoc** | **0 warnings** across both feature profiles | `cargo clippy --all-targets -- -D warnings` |

---

## 3. Five Signature Guarantees

| Guarantee | Concrete Mechanism | Verified Evidence |
| :--- | :--- | :--- |
| **Zero Duplicate Trunk or Suffix Work** | `SharedKvCacheEngine` 5-stage admission + zero-spin `Condvar` + Stage-2 `claim_remaining_prefill` + atomic `O(1)` `admit_or_reuse_settled` | `96 -> 32` pages (`3x`, `0` dup trunk/suffix) & `160 -> 48` pages (`3.33x`) |
| **Zero Aliased VRAM Overlap** | Snapshot-first `allocate_snapshot_preserving_pages` + unaliased-first `allocate_writable_pages` behind `writable_limit` + fence-masked `junk_pages` | `2,000`-step `AliasedPagePool` fuzzer + `CheckpointReservation.tla` |
| **Strict `Memory ⊆ Disk` & Crash Self-Healing** | `CompositeStore` self-parent pinning + post-order cascade + atomic `MemoryStore` slot rollback + self-healing `scan_directory` `.corrupt` quarantine | `pass7_self_healing_disk_scan_*` + `composite_store_deep_parity_*` |
| **Zero DMA Use-After-Free & Fail-Closed Poison** | `CopyEngineGate` (`4-step` urgent / `1:5` bg wave / `120s` cap / permanent `poison`) + `DrainGuard<T>` leak-over-UAF shutdown | `3,000`-step `AsyncTransferPipeline` fuzzer + `CopyEngineGate.tla` |
| **Mechanical Finality (`leaked_pages == 0`)** | Multi-hop LCA `reconcile_divergent_branches` + CRC32 `H3CONT01` vault + triple-ring `reconcile_and_settle(fence)` | Asserted at the end of every full-stack integration test |
