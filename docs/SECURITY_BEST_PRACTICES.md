<!-- [LAYER: UI] -->
# Security Best Practices

Hardened security posture and threat mitigations built into `heav3ns-cache` (`HEAV3NS-CACHE`). For vulnerability disclosure procedures, see [`SECURITY.md`](../SECURITY.md).

---

## 1. Multi-Tenant Isolation (`cache_salt`)

- **Threat:** Cross-tenant timing or prompt-probing attacks discovering another user's system prompt or conversation history via KV prefix cache hit latency.
- **Control:** Always populate a cryptographically strong, per-tenant `cache_salt` in `ContinuationHeader` / `PrefixHistory`. Because `PrefixHistory` folds `cache_salt` into every 64-token `BLAKE2b-128` block digest ([`src/hash.rs`](../src/hash.rs)), distinct tenants never collide in GPU prefix trees, L1 `MemoryStore`, L2 `DiskStore`, or `SingleFlightCoordinator`.
- **Policy Guard:** Sensitive/ephemeral turns that must never touch host DRAM or NVMe MUST pass `PrefixCacheWritePolicy::GpuOnly` or `PrefixCacheWritePolicy::NoStore`.

---

## 2. Untrusted Disk & Codec Stream Defense (OOM DoS & Bit-Rot)

- **Threat:** Adversarial or corrupted `.ckpt`, `.catalog`, `H3CONT01`, `ZKV1`, or `GKV1` files supplying huge length prefixes (`u64::MAX`) to trigger instant OOM panics or returning corrupted KV tensors.
- **Controls:**
  1. **Pre-Allocation Bounds Checks (Passes 4–5):** `src/codec/zkv1.rs`, `src/codec/gkv1.rs`, `src/record.rs` (`CAT_MAX_BYTES = 512 MiB`), and `src/session.rs` (`DEFAULT_MAX_CONTINUATIONS = 1_024`, `DEFAULT_MAX_CONTINUATION_BYTES = 1 GiB`) validate magic bytes, version numbers, frequency tables, and declared payload lengths **before** allocating heap memory.
  2. **Fail-Closed Checksums:** Five `ChecksumDomain` checks (`Stored`, `Original`, `Header`, `Catalog`, `RawXxh3`) reject any silent bit flip or truncation via `Error::Checksum`.
  3. **Self-Healing Quarantine:** `scan_directory` renames corrupt or filename-swapped `.ckpt` files aside (`*.corrupt`) and cleans up failed `.tmp` writes without executing untrusted data.

---

## 3. Memory & DMA Safety (`DrainGuard<T>` & `CopyEngineGate`)

- **Threat:** Use-After-Free DMA corruption if host memory is unmapped while a GPU copy engine is still transferring, or memory corruption after a CUDA graph fault.
- **Controls:**
  1. `DrainGuard<T>` enforces **leak-over-UAF** semantics on unrecoverable drain failure during shutdown.
  2. `CopyEngineGate::poison(reason)` latches permanently fail-closed (`Error::Poisoned`) so no further DMA batch executes against a compromised copy context.
  3. `InMemoryKvBackend` enforces strict bounds validation on every read/write offset (Pass 4 hardening).

---

## 4. Filesystem & Repository Hygiene

- **Exclusive Locking:** `DirectoryLock::acquire` uses OS `flock` so concurrent processes cannot corrupt the same `DiskStore` directory.
- **Continuation ID Validation:** `validate_continuation_id` rejects empty, oversized, or control-character IDs before indexing or serialization.
- **Zero Secret Leakage in Docs:** [`bin/docs-check.mjs`](../bin/docs-check.mjs) (`DOC-SEC-001..005`, `DOC-LNK-004`) mechanically blocks API tokens, private keys, and local machine paths in CI.
