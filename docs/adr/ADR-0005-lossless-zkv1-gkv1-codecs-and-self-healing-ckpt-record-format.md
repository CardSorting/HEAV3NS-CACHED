<!-- [LAYER: UI] -->
# ADR-0005: Lossless `ZKV1/v1` & `GKV1/v2` Codecs and Self-Healing `.ckpt` v3/v4 Record Format

## Status

**Accepted** — Implemented & Verified (`src/codec/`, `native/`, `src/record.rs`; verified across `codec_exhaustive_all_layouts_dedup_windows_and_tamper`, `record_integrity_bitflip_corruption_and_disk_window_coalescing`, `regression_disk_store_packed_codec_multirank_replication_and_catalog_reopen`, and `pass7_self_healing_disk_scan_quarantines_corrupt_truncated_and_swapped_ckpt`).

## Context

Uncompressed KV-cache offload bottlenecks PCIe and NVMe bandwidth, whereas lossy quantization alters attention logits across cached vs. freshly prefilled turns. Additionally, on-disk `.ckpt` files must survive power loss, bit flips, OOM DoS via malformed headers, and crash-truncated files without poisoning server startup.

## Decision

1. **Bit-Exact Lossless Codecs** ([`src/codec/`](../../src/codec/), [`native/`](../../native/)):
   - **`ZKV1/v1`** ([`src/codec/zkv1.rs`](../../src/codec/zkv1.rs), [`native/kv_codec_cpu.cpp`](../../native/kv_codec_cpu.cpp)): 64-pivot column-major `f32` matrix predictor with AVX2/NEON/scalar bit-exact parity, bf16/FP8/FP4/NVFP4 page-split & byte-shuffle transforms, 4-lane bit-packing, and Zstd compression.
   - **`GKV1/v2`** ([`src/codec/gkv1.rs`](../../src/codec/gkv1.rs), [`native/kv_codec_gpu.cu`](../../native/kv_codec_gpu.cu)): 32-way warp-interleaved 12-bit static rANS entropy coder (RLE + sparse + dense modes) with strict bounds validation on all malformed frequency tables and lane streams, plus embedded `GPU_CODEC_CUDA_SOURCE`.
   - **Cross-Rank Replica Deduplication**: `deduplicate_rank_units` collapses identical multi-rank page/row units (`stored_rank` + `replicas`) across both `MemoryStore` and `DiskStore`.
2. **Self-Describing `.ckpt` v3/v4 Format & Self-Healing Startup** ([`src/record.rs`](../../src/record.rs)):
   - Atomic `.tmp` + `sync_data()` + `rename` writes (with `.tmp` cleanup on error) under exclusive `DirectoryLock` (`flock`).
   - Full `xxh3` authentication of every read page and state row in `read_raw_pages_range`, validating `actual_row_len == header.row_record_bytes()` *before* heap allocation to block OOM DoS.
   - Exact byte-range `read_file_window` for packed v4 records and row-truncation compaction via `truncate_row_segment`.
   - CRC32-framed `.catalog` sidecar (`persist_catalog`) verified against full `FileStamp` (`dev`, `ino`, `size`, `mtime`, `ctime`, `mode`, `uid`, `gid`) and written on `DiskStore::close()`.
   - Self-healing `scan_directory`: validates `header.key == expected_key` and minimum page-segment length, cleanly quarantining/removing corrupt, truncated, or swapped `.ckpt` files instead of aborting startup (see [`PM-004`](../post-mortems/PM-004-crash-corrupted-ckpt-startup-abort-and-memory-store-slab-leak.md)).

## Consequences

- **Positive**: 100% bit-exact KV restoration, substantial DRAM/NVMe footprint reduction, zero startup crashes from isolated corrupt cache files, and fail-closed tamper detection (`Error::Checksum`).
- **Trade-offs / Mitigations**: Default `codec` feature builds `native/kv_codec_cpu.cpp` via `cc`; environments without a C++17 compiler can disable it cleanly via `--no-default-features`.

## Verification

```bash
cargo test codec_exhaustive_all_layouts_dedup_windows_and_tamper
cargo test record_integrity_bitflip_corruption_and_disk_window_coalescing
cargo test regression_disk_store_packed_codec_multirank_replication_and_catalog_reopen
cargo test pass7_self_healing_disk_scan_quarantines_corrupt_truncated_and_swapped_ckpt
```
