<!-- [LAYER: UI] -->
# FAQ & Integration Edge Cases

Verified answers to common architectural, build, safety, and integration questions for `heav3ns-cache`.

---

## Build & Feature Flags

### Why does `heav3ns-cache` have only 4 core runtime dependencies?
By design ([ADR-0001](../adr/ADR-0001-distilled-standalone-kv-cache-substrate-and-zero-bloat-deps.md)), the core substrate depends strictly on `blake2`, `crc32fast`, `libc`, and `twox-hash`—with **zero** `tokio`, `prost`, `tonic`, `axum`, or `serde`. This allows embedding `heav3ns-cache` inside synchronous inference schedulers, async runtimes, or C++/CUDA bridges without imposing an executor or wire-serialization framework.

### What changes when building with `--no-default-features`?
Disabling the default `codec` feature removes `rayon`, `zstd-safe`, and the `cc` C++ build dependency (`native/kv_codec_cpu.cpp`). All GPU prefix caching, aliased VRAM reservation, VMM migration, `CopyEngineGate`, `MemoryStore`, `DiskStore` (raw `v3` records), `CompositeStore`, `AsyncTransferPipeline`, `SharedKvCacheEngine`, `ContinuationStore`, and `H3CONT01` persistence remain 100% functional (verified by `60/60` passing tests under `cargo test --no-default-features`).

---

## Prefix Hashing, Multi-Tenancy & Decode Tail Semantics

### How does `cache_salt` isolate tenants without fragmenting shared system prompts?
`PrefixHistory` mixes `cache_salt` into every 64-token `BLAKE2b-128` block hash ([ADR-0002](../adr/ADR-0002-incremental-64-token-blake2b-prefix-hashing-and-bucket-indexing.md)). Assign a distinct cryptographically random `cache_salt` per tenant/security boundary to prevent cross-tenant prefix probing, and share a deterministic salt only across agents explicitly authorized to share KV state (e.g., sibling workers inside one tenant workflow).

### When should I enable `SessionRequest::with_require_uncached_tail_token(true)`?
Enable it whenever your inference backend requires at least 1 uncached token at the end of a prompt to compute next-token logits during prefill. When enabled, `KvCacheEngine` uses `PrefixCheckpointCache::lookup_below` (and matching host-tier bounds) so an exact full-prompt cache hit steps back to the deepest strictly-shorter checkpoint boundary rather than returning zero tokens to evaluate.

---

## Memory Safety, Concurrency & Numerical Edge Cases

### Why does `DrainGuard<T>` intentionally leak a `SlabPool` on drop if DMA transfers fail to drain?
If a pinned host buffer (`SlabPool`) registered with a GPU/RDMA copy engine is unmapped (`munmap` / `free`) while an asynchronous DMA operation is still writing into it, the GPU will corrupt arbitrary future host memory (**Use-After-Free**). `DrainGuard<T>` awaits completion up to the shutdown drain deadline; if the hardware stream cannot drain, `SlabPool::leak()` sacrifices process memory rather than allowing silent kernel/DMA memory corruption ([PB-006](../playbooks/PB-006-dma-drain-timeout-copy-engine-poisoning-and-graceful-shutdown.md)).

### How are malformed `GKV1`/`ZKV1` payloads and OOM length prefixes handled?
Both [`src/codec/zkv1.rs`](../../src/codec/zkv1.rs) and [`src/codec/gkv1.rs`](../../src/codec/gkv1.rs) validate magic bytes, version fields, chunk geometry, and decompressed length ceilings **before** allocating output buffers (Pass 4 & Pass 5 hardening). Truncated rANS32 bitstreams or inflated headers immediately return `Error::InvalidInput` / `Error::Checksum` with zero panics and zero OOM allocations.

### How does `Rate` (`src/rates.rs`) handle `NaN`, `Inf`, or zero-duration samples?
`Rate` sanitizes all incoming floating-point and duration inputs in [`src/rates.rs`](../../src/rates.rs) (Pass 4 hardening), rejecting `NaN`, `±Inf`, and negative/zero intervals so poisoned telemetry samples can never corrupt EWMA throughput estimates or `RestoreProfitability` gating decisions.

### Can `DiskStore` survive a sudden power loss mid-write?
Yes. Every `.ckpt` record is written to a sibling `.tmp` file, `fsync`ed, and atomically renamed over the target filename ([`src/record.rs`](../../src/record.rs)). On write failure, `.tmp` is cleaned up immediately; on reboot after sudden power loss, `scan_directory` validates every `.ckpt` header and filename hash, quarantining any truncated or corrupt artifact while preserving all intact checkpoints ([PB-003](../playbooks/PB-003-disk-ckpt-corruption-catalog-desync-and-self-healing-recovery.md), [PM-004](../post-mortems/PM-004-crash-corrupted-ckpt-startup-abort-and-memory-store-slab-leak.md)).
