<!-- [LAYER: UI] -->
# PB-003: Disk `.ckpt` Corruption, `.catalog` Desync & Self-Healing Recovery

**Severity:** P2 — L2 Durability & Crash Recovery  
**Scope:** [`src/record.rs`](../../src/record.rs), [`src/tiered.rs`](../../src/tiered.rs), [`src/codec/mod.rs`](../../src/codec/mod.rs), [`docs/adr/ADR-0005`](../adr/ADR-0005-lossless-zkv1-gkv1-codecs-and-self-healing-ckpt-record-format.md)

---

## Triage at a glance

| Signal / Symptom | Telemetry or Error Surface | Likely Root Cause | Immediate First Check |
|---|---|---|---|
| Corrupt `.ckpt` discovered after host crash or power loss | `scan_directory` quarantines file to `*.ckpt.corrupt` | Truncated write, swapped file, bit-rot in payload, or bad `FLARECKP` header | List `*.ckpt.corrupt` and stray `*.tmp` files in the cache directory |
| Read fails with `Error::Checksum` / `Error::InvalidInput` on restore | `read_raw_record` / `DiskStore::fetch_batch_coalesced` error | `xxh3` / `CRC32` payload checksum mismatch or malformed `ZKV1`/`GKV1` stream | Inspect offending `<prefix_hex>.ckpt` size vs. `RecordHeader` metadata |
| Startup scan unusually slow on large SSD cache | `DiskStore::open` taking seconds instead of milliseconds | Missing or stale `FLRCAT01` `.catalog` file from ungraceful termination | Confirm `.catalog` presence and ensure `close_gracefully` runs on shutdown |
| Directory lock error on startup | `DirectoryLock::acquire` fails with `Io` / contention error | Another `DiskStore` process still holds `flock` on the directory | Check running processes holding the cache directory before retrying |
| Packed codec rejection (`GKV1` / `ZKV1`) | Decode returns `Error::Checksum` or `Error::InvalidInput` without OOM | Truncated rANS32 buffer or invalid header length rejected by bounds guard | Confirm file checksum; treat as corrupt media and let cache repopulate |

```mermaid
flowchart TD
    Start["Disk .ckpt / .catalog / Codec Error"] --> Q1{"DirectoryLock\ncontention?"}
    Q1 -- "Yes" --> Proc["Stop duplicate process holding flock"]
    Q1 -- "No" --> Q2{"*.ckpt.corrupt\nfiles present?"}
    Q2 -- "Yes" --> Quar["Sample up to 2 for forensics\nDelete remaining .corrupt & .tmp"]
    Q2 -- "No" --> Q3{"Multi-rank\ndeployment?"}
    Q3 -- "Yes" --> Agree["Intersect healthy prefixes via\nagree_sharded_records()"]
    Q3 -- "No" --> Verify["Reopen DiskStore::open()\n+ verify_invariants()"]
```

---

## Remediation steps

### 1. Inspect the cache directory without deleting valid records

Check for quarantined records, orphaned temporary files, and catalog metadata:

```bash
ls -la <cache_dir>/*.corrupt <cache_dir>/*.tmp <cache_dir>/.catalog 2>/dev/null || true
df -h <cache_dir>
```

> [!NOTE]
> `scan_directory` in [`src/record.rs`](../../src/record.rs) is **self-healing by design** (Pass 7): corrupt, truncated, header-invalid, or filename-mismatched `.ckpt` records are renamed aside rather than aborting `DiskStore::open`, while valid records and intact `.catalog` entries load normally.

### 2. Preserve forensic samples and clear quarantined space

If `*.ckpt.corrupt` files exist:
1. Copy up to 2 representative `.corrupt` files to an out-of-band forensic directory if investigating hardware/NVMe bit-rot.
2. Delete remaining `*.corrupt` and stale `*.tmp` files to reclaim disk quota before reopening or running budget sweeps.
3. Never rename a `.corrupt` file back to `.ckpt` — its `FLARECKP` header, `xxh3`, or `CRC32` digest has already failed verification.

### 3. Recover from `.catalog` desync or ungraceful shutdown

If a process crashed before `DiskStore::save_catalog()` ran on shutdown:
- Simply reopen `DiskStore::open(...)`. `scan_directory` validates every `.ckpt` file against `FileStamp` (`len`, `mtime`, `inode`), rebuilds the in-memory `Index<DiskRecord>`, and verifies `DiskStore::verify_invariants()`.
- On the next clean shutdown, invoke `engine.close_gracefully(...)` (which drains inflight DMA transfers and writes a fresh atomic `FLRCAT01` `.catalog`).

### 4. Verify multi-rank replication consistency (if tensor-parallel)

For multi-rank deployments using `agree_sharded_records`:
- If one rank's local `.ckpt` was quarantined while sibling ranks kept it, `agree_sharded_records` computes the strict intersection of healthy prefix keys across ranks and prunes asymmetric orphan entries so no rank attempts a mismatched partial restore.

### 5. Re-validate store invariants

After reopening `DiskStore` (or `CompositeStore`):

```rust
disk_store.verify_invariants()?;
```

If wrapped in `CompositeStore`, also run `composite.verify_subset_invariant()?` (see [PB-004](PB-004-composite-tier-spill-stall-enospc-backoff-and-subset-invariant-triage.md)).

---

## Verification

Run the crash-recovery, corrupt-header quarantine, codec malformed-stream defense, and multi-rank agreement tests:

```bash
cargo test self_healing
cargo test corrupt
cargo test rans
cargo test agree_sharded_records
```

Confirm after recovery:
- `DiskStore::open` completes with `Ok(...)` and zero panic/abort.
- `disk_store.verify_invariants()` returns `Ok(())`.
- `ls <cache_dir>/*.tmp` returns empty after graceful shutdown and `.catalog` is refreshed.
