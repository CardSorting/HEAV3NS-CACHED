<!-- [LAYER: UI] -->
# Lossless Codecs & Record Wire Formats

`HEAV3NS-CACHE` guarantees **bit-exact (lossless)** KV cache persistence across all CPU/GPU tensor dtypes (`BF16`, `FP16`, `FP8`, `FP32`) and fail-closed crash integrity across all on-disk artifacts.

---

## 1. Lossless KV Codecs (`src/codec/`, `native/`)

Enabled by default via the `codec` Cargo feature (optional for zero-C++ `--no-default-features` builds):

| Codec | Wire Magic | Version | Algorithm | Acceleration | Primary Use Case |
|---|---|---|---|---|---|
| **`ZKV1`** | `b"ZKV1"` | `v1` | 64-pivot f32 matrix predictor (`native/kv_codec_cpu.cpp`) + parallel chunked Zstd (`zstd-safe` + `rayon`) | CPU SIMD (AVX2 / NEON) + Rayon threads | High compression ratio on `DiskStore` L2 NVMe checkpoints |
| **`GKV1`** | `b"GKV1"` | `v2` | Byte-plane transposition + 32-way interleaved rANS32 entropy coding (`src/codec/gkv1.rs`, `native/kv_codec_gpu.cu`) | Pure Rust CPU + CUDA GPU reference kernel | Low-latency, GPU-friendly lossless compression with deterministic decode |

### Malformed Stream & OOM DoS Hardening (Passes 4–5)
- Both decoders validate wire magic, version, chunk table bounds, and declared uncompressed size **strictly before** calling `Vec::with_capacity`.
- `GKV1` validates rANS32 frequency table normalization (`sum == PROB_SCALE`), symbol lookup bounds, and stream cursor alignment on every byte step so truncated or adversarial bitstreams return `Error::InvalidInput` / `Error::Checksum` without panic or OOM.

---

## 2. On-Disk Checkpoint Record Format (`FLARECKP` `.ckpt`)

Defined in [`src/record.rs`](../../src/record.rs), every L2 checkpoint file is named `<32-hex-prefix-key>.ckpt` and written atomically via `.tmp -> fsync -> rename`:

| Version Constant | Version Value | Payload Encoding | Header Alignment | Integrity Protection |
|---|---|---|---|---|
| `RAW_VERSION` | `3` | Uncompressed raw KV pages + optional recurrent row snapshots | `4096` bytes (`BLOCK_BYTES`, Direct-I/O aligned) | `FLARECKP` magic + header metadata + `xxh3` / `CRC32` + filename hash agreement |
| `PACKED_VERSION` | `4` | `ZKV1` or `GKV1` compressed chunks with exact byte-offset window table | `4096` bytes (`BLOCK_BYTES`) | `FLARECKP` magic + per-window offset validation + codec framing + `xxh3` / `CRC32` |

Key wire constants (`src/record.rs`):
- `MAGIC = *b"FLARECKP"` (8 bytes)
- `HEADER_BYTES = 4096` (`BLOCK_BYTES`)
- Replication flags encoded in version high bits: `REPLICATED = 1 << 31`, `REPLICATED_ROW = 1 << 30`
- Version `v4` exact byte-window coalescing (`WindowCoalescer` + `DiskStore::fetch_batch_coalesced`) allows partial-chain restores to read only the exact compressed byte spans needed rather than the whole `.ckpt` file.
- **Self-Healing Startup (`scan_directory`)**: Any `.ckpt` with corrupt magic, truncated header/payload, mismatched filename `PrefixKey`, or invalid replication metadata is atomically quarantined (`*.corrupt`) instead of aborting `DiskStore::open`.

---

## 3. Fast-Boot Disk Catalog (`FLRCAT01` `.catalog`)

Defined in [`src/record.rs`](../../src/record.rs):
- **Magic / Version:** `CAT_MAGIC = *b"FLRCAT01"`, `CAT_VERSION = 1`, bounded by `CAT_MAX_BYTES = 512 MiB`.
- **Validation:** Stores cached `RecordHeader` metadata paired with `FileStamp` (`len`, `mtime`, `inode`). On startup, files whose `FileStamp` matches the catalog skip re-reading their 4 KiB headers; changed or missing files fall back cleanly to header validation.
- **Persistence:** Flushed atomically by `DiskStore::save_catalog()` during `close_gracefully` (and `Drop`).

---

## 4. Atomic Continuation Vault (`H3CONT01`)

Defined in [`src/session.rs`](../../src/session.rs):
- **Magic / Version:** `CONTINUATION_SNAPSHOT_MAGIC = b"H3CONT01"`, `CONTINUATION_SNAPSHOT_VERSION = 1`.
- **Bounds:** Enforces `DEFAULT_MAX_CONTINUATIONS = 1_024` and `DEFAULT_MAX_CONTINUATION_BYTES = 1 GiB` (configurable via `ContinuationStore::with_limits`).
- **Integrity:** Serializes the complete continuation DAG (`id`, `parent_id`, `ContinuationHeader`, prompt/output tokens, checkpoint linkage, and fingerprints), computes an IEEE CRC32 over the payload, writes to a sibling `.tmp`, `fsync`s, and renames atomically. Any bit flip, truncation, or version mismatch fails closed with `Error::Checksum` / `Error::InvalidInput`.
