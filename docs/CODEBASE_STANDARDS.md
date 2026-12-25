<!-- [LAYER: UI] -->
# Codebase Standards

Concrete Rust, C++/CUDA, TLA+, and testing standards enforced across `HEAV3NS-CACHE`.

---

## 1. Rust Toolchain & Compiler Discipline

- **Edition & MSRV:** Rust Edition `2024`, MSRV `1.88` (declared in [`Cargo.toml`](../Cargo.toml)).
- **Zero-Warning Policy:** Every PR MUST pass with `-D warnings` across **both** feature profiles:
  ```bash
  cargo clippy --all-targets -- -D warnings
  cargo clippy --no-default-features --all-targets -- -D warnings
  RUSTDOCFLAGS="-D warnings" cargo doc --no-deps
  ```
- **Error Handling:** Return `heav3ns_cache::Result<T>` (`Error`) on all fallible paths. Never `unwrap()` or `expect()` on external inputs, disk I/O, codec byte streams, or lock poisoning in production paths.
- **Numeric Hygiene:** Sanitize untrusted floating-point samples (`NaN`, `±Inf`) as enforced in [`src/rates.rs`](../src/rates.rs); use checked/saturating arithmetic for all page, offset, and byte-budget calculations.
- **Allocation DoS Protection:** Always validate untrusted length headers and wire bounds **before** allocating `Vec` buffers (`src/codec/`, `src/record.rs`, `src/session.rs`).

---

## 2. Concurrency & `unsafe` Boundaries

- **Minimal Audited `unsafe`:** Restrict `unsafe` strictly to OS page alignment (`libc::posix_memalign` / `mmap` / `munmap` in [`src/slab.rs`](../src/slab.rs)), FFI boundary into [`native/kv_codec_cpu.cpp`](../native/kv_codec_cpu.cpp), and documented `DrainGuard<T>` raw-buffer handoff. Every `unsafe` block requires a concise `// SAFETY:` invariant comment.
- **Zero Busy-Spinning:** All blocking coordination (`CopyEngineGate`, `SharedKvCacheEngine` single-flight followers, `MultiRankBarrier`) uses `std::sync::Condvar` with bounded timeouts.
- **RAII Resource Ownership:** Prefer drop-safe RAII guards (`SessionLease`, `PeerGraphGuard`, `OffloadBatchGuard`, `DrainGuard<T>`, `DirectoryLock`) so panics or early `?` returns never leak pins, locks, or slab slots.

---

## 3. Testing & Invariant Verification Standard

- **Dual-Profile Coverage:** Every new capability or bug fix MUST add deterministic tests covering both default (`codec`) and `--no-default-features` profiles where applicable.
- **Invariant Closure:** Every integration test exercising `KvCacheEngine` or `SharedKvCacheEngine` MUST finish by calling `reconcile_and_settle(fence)` and asserting `finality.invariants_ok && finality.leaked_pages == 0`.
- **Fault Injection:** Persistence and codec code MUST include adversarial tests (truncated files, bit-flipped bytes, filename swaps, oversized length prefixes, `ENOSPC`/budget exhaustion, and stalled leader timeouts).
