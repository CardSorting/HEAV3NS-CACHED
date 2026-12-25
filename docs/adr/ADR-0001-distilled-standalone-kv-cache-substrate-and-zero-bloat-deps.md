<!-- [LAYER: UI] -->
# ADR-0001: Distilled Standalone KV-Cache Substrate & Zero-Bloat Dependency Boundary

## Status

**Accepted** — Implemented & Verified (`v0.1.0`, `65/65` default tests, `60/60` `--no-default-features` pure-Rust tests, `0` clippy & rustdoc warnings).

## Context

Production LLM serving engines such as NVIDIA Hyperflare / Flare couple battle-tested KV-cache algorithms (GPU prefix trees, aliased snapshot pools, VMM migration, Copy Engine gating, `ZKV1`/`GKV1` lossless codecs, tiered RAM/NVMe offload, and formal TLA+ protocols) tightly to server infrastructure (`tonic`, `prost`, `axum`, `tokio`, HTTP/gRPC endpoints, tokenizers, Jinja templates, CUDA graph replay, and desktop UIs). Embedding those hard-fought KV-cache mechanisms inside independent runtimes, custom schedulers, or multi-agent orchestrators was previously impossible without dragging in an entire inference server stack.

## Decision

Distill and consolidate **only** the pure KV-cache algorithms, formal TLA+ specifications, native lossless codecs, tiered storage, transfer framing, and multi-session coordination into a single standalone, hardware-agnostic Rust library crate (`heav3ns-cache` / `heav3ns_cache`):

1. **Strict Scope Boundary**: Strip 100% of HTTP/gRPC servers, protobuf/prost/tonic, Tokio async runtimes, tokenizers, Jinja, image/video pipelines, CUDA-graph capture, and CLI code.
2. **Minimal Dependency Floor** ([`Cargo.toml`](../../Cargo.toml)):
   - Core pure-Rust tier (`--no-default-features`): `blake2`, `crc32fast`, `libc`, `twox-hash` only.
   - Optional `codec` feature (enabled by default): adds `rayon`, `zstd-safe`, and build-time `cc` for `native/kv_codec_cpu.cpp` (with pure-Rust scalar fallback & embedded `native/kv_codec_gpu.cu`).
3. **Hardware-Agnostic Trait Seams**: Decouple all device/DMA memory operations behind pure traits: `History` ([`src/types.rs`](../../src/types.rs)), `PageTransfer` ([`src/tiered.rs`](../../src/tiered.rs)), `HostStore` ([`src/tiered.rs`](../../src/tiered.rs)), and `MemoryRegistrar` / `Registration` / `SplitMapping` ([`src/slab.rs`](../../src/slab.rs)).
4. **Canonical Multi-Rank Geometry** ([`src/geometry.rs`](../../src/geometry.rs)): Encode multi-rank KV plane layouts with strict 4 KiB (`BLOCK_BYTES`) padding, overflow-safe `record_bytes_for`, and BLAKE2b-128 `fingerprint` / `shard_fingerprint` digests ignoring volatile addresses and capacities.

## Consequences

- **Positive**: Any Rust runtime, agent harness, or inference scheduler can embed the complete multi-tier KV-cache engine with zero async-runtime lock-in and optional pure-Rust compilation (`--no-default-features`).
- **Trade-offs / Mitigations**: Callers supply their own GPU/RDMA buffer copier by implementing `PageTransfer` (a bounds-checked `InMemoryKvBackend` reference implementation is bundled for immediate testing and host simulation).

## Verification

```bash
cargo test
cargo test --no-default-features
cargo clippy --all-targets -- -D warnings
cargo clippy --no-default-features --all-targets -- -D warnings
RUSTDOCFLAGS="-D warnings" cargo doc --no-deps
```
