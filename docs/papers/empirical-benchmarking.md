<!-- [LAYER: UI] -->
# Empirical Benchmarking & Formal Verification Evidence

<p align="center">
  <a href="README.md">Papers Hub</a> ·
  <a href="companion-brief.md">Companion Brief</a> ·
  <a href="whitepaper.md">Whitepaper</a> ·
  <a href="../reports/PASS-1-TO-7-FORENSIC-RECONCILIATION-REPORT.md">Forensic Report</a> ·
  <a href="../../VALIDATION_REPORT.md">Validation Report</a>
</p>

All measurements in this document are **directly executed and reproducible** from the repository root with zero external services. Following GALXAI evidence discipline, deterministic in-process algorithmic measurements are explicitly separated from hardware-dependent GPU/NVMe wall-clock benchmarks.

---

## 1. Dual-Feature Build, Lint & Test Verification Matrix

| Verification Profile | Exact Command | Executed Result | Coverage Scope |
| :--- | :--- | :--- | :--- |
| **Default (`codec`) Debug Tests** | `cargo test` | **65 / 65 passed** (`28` unit + `36` integration + `1` doc-test) | Full stack including `ZKV1/v1` SIMD+Zstd & `GKV1/v2` rANS32 |
| **Default (`codec`) Release Tests** | `cargo test --release` | **65 / 65 passed** (`28` unit + `36` integration + `1` doc-test) | Optimized release codegen & timing-sensitive concurrency stress |
| **Pure-Rust Minimal (`--no-default-features`)** | `cargo test --no-default-features` | **60 / 60 passed** (`24` unit + `35` integration + `1` doc-test) | Strictly 4 core crates (`blake2`, `crc32fast`, `libc`, `twox-hash`), zero C++ |
| **Strict Static Analysis (Both Profiles)** | `cargo clippy --all-targets -- -D warnings` & `--no-default-features` | **0 warnings** | Lib, tests, examples across both feature matrices |
| **Rustdoc Verification** | `RUSTDOCFLAGS="-D warnings" cargo doc --no-deps` | **0 warnings** | All public crate docs and intra-doc links |
| **Documentation Sovereignty Gate** | `node bin/docs-roll.mjs --check --json && node bin/docs-check.mjs . --strict-readme` | **0 errors**, **0 drift** | Layer tags, links, `#anchors`, templates, indexes, SARIF 2.1.0 |

---

## 2. Deterministic Deduplication & Scale Measurements

| Scenario | Without Bridge (Baseline) | With `HEAV3NS-CACHE` | Measured Savings | Reproducible Integration Test |
| :--- | :---: | :---: | :---: | :--- |
| **4-Agent Hierarchical Branching** (`Trunk 256` + `TaskA` × 2 + `TaskB` × 2) | `96` GPU KV pages | **`32` GPU KV pages** | **`3.00×` VRAM/compute reduction** (`0` dup trunk, `0` dup suffix) | `hierarchical_multi_stage_single_flight_trunk_and_suffix_dedup` |
| **8-Sibling Diverging Fan-Out** (`Trunk 256` + 8 distinct task suffixes) | `160` GPU KV pages | **`48` GPU KV pages** | **`3.33×` VRAM/compute reduction** (`0%` busy-spin CPU) | `shared_trunk_coalescing_8_diverging_subagents_condvar_wakeup_and_failover` |
| **Async Retry of Settled Turn** (`admit_or_reuse_settled`) | Full prompt prefill + decode | **`0` pages, `0` decode (`AlreadySettled`)** | **`100%` retry compute elimination** ($O(1)$ index hit) | `pass6_idempotent_admit_or_reuse_settled_eliminates_async_retry_decode` |
| **Bucketized GPU Prefix Lookup** (`O(L/64)` vs linear scan) | $O(N)$ over all nodes | **$O(L/64)$ over prompt blocks** | Exact parity proven across deep/wide prefix trees | `red_team_gpu_bucket_lookup_parity_against_linear_scan_and_scale` |

---

## 3. Randomized Formal TLA+ State-Space Fuzzers (`8,000+` Steps)

Rather than relying solely on hand-crafted unit assertions, [`tests/integration.rs`](../../tests/integration.rs) embeds deterministic randomized state-machine fuzzers checking every TLA+ invariant after **every single step**:

| Fuzzer / Stress Harness | Steps / Scope | Invariants Verified Every Step | Matching TLA+ Spec |
| :--- | :--- | :--- | :--- |
| `tla_fuzzer_cache_ownership_3000_steps` | **`3,000` randomized steps** | Pin conservation, tree acyclicity, fence monotonicity, ready-prefix reachability, `verify_invariants()` | [`CacheOwnership.tla`](../../specs/CacheOwnership.tla) |
| `tla_fuzzer_async_transfer_pipeline_3000_steps` | **`3,000` randomized steps** | In-flight transfer limits, cancel/rollback safety, completion ordering, zero leaked tickets | [`AsyncTransfer.tla`](../../specs/AsyncTransfer.tla) |
| `tla_fuzzer_aliased_pool_and_snapshot_quote_2000_steps` | **`2,000` randomized steps** | `writable_limit` non-overlap, `junk_pages` fence masking, exact `SnapshotQuotePool` parity | [`CheckpointReservation.tla`](../../specs/CheckpointReservation.tla), [`ReclaimedPageMasking.tla`](../../specs/ReclaimedPageMasking.tla) |
| `tla_fuzzer_multi_rank_barrier_and_export_fits` | Multi-rank stress | FIFO barrier quorum, partial refusal, single-reply finality, exact `export_fits` sizing | [`OffloadTransfer.tla`](../../specs/OffloadTransfer.tla) |
| `tla_kv_migration_quiescence_rollback_and_undrained_leak` | VMM migration lifecycle | Quiescence rollback, shared host D2H elision, undrained leak-over-UAF safety | [`KvMigration.tla`](../../specs/KvMigration.tla) |
| `multithreaded_shared_engine_raii_session_lease_panic_and_chaos` | Multi-threaded panic injection | RAII `SessionLease` unwind cleanup, follower failover, `reconcile_and_settle().leaked_pages == 0` | [`SharedResident.tla`](../../specs/SharedResident.tla) |
| `multithreaded_copy_engine_gate_stress_and_poison` | Multi-threaded DMA contention | `4-step` urgent / `64-step` bg fairness bounds + terminal fail-closed poison | [`CopyEngineGate.tla`](../../specs/CopyEngineGate.tla) |

---

## 4. Adversarial Fault-Injection & Codec Exhaustiveness

- **Codec Exhaustiveness (`codec_exhaustive_all_layouts_dedup_windows_and_tamper`):** Verifies bit-exact roundtrip across `ZKV1/v1` (SIMD vs. scalar parity on 128×128 matrices) and `GKV1/v2` (RLE, sparse, dense, compound pages) plus tamper/bitflip detection across all `ChecksumDomain` values.
- **Bounds & OOM DoS Hardening (`red_team_bounds_dos_and_malformed_input_hardening`, `nested_multi_hop_lca_branch_reconciliation_and_malformed_rans_defense`):** Verifies zero panics and zero OOM allocations on adversarial length headers, truncated rANS32 bitstreams, and NaN/Inf `Rate` samples.
- **Crash & Corruption Self-Healing (`pass7_self_healing_disk_scan_quarantines_corrupt_truncated_and_swapped_ckpt`, `continuation_snapshot_persistence_restart_recovery_and_corrupt_tamper`):** Verifies real filesystem quarantine of corrupt `.ckpt` files and fail-closed CRC32 rejection on tampered `H3CONT01` snapshots.

---

## 5. Evidence Scope & Hardware Boundary Disclosure

> [!IMPORTANT]
> **Measured vs. Hardware-Dependent Scope:** All page-reduction ratios, invariant fuzzers, codec roundtrips, real OS `flock` / `.ckpt` / `.catalog` / `H3CONT01` persistence tests, and multi-threaded `Condvar` stress suites above are **directly executed** on the host CPU using `InMemoryKvBackend` (`PageTransfer`). Real PCIe Gen5 H2D/D2H GB/s bandwidth and CUDA kernel (`native/kv_codec_gpu.cu`) throughput depend on external GPU driver hardware and are tracked in [`docs/roadmap/now.md`](../roadmap/now.md) (`Benchmark Harness` & `CUDA Runtime Driver Binding`).
