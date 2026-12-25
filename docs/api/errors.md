<!-- [LAYER: UI] -->
# Error Taxonomy & Checksum Domains

Every fallible operation in `heav3ns-cache` returns `heav3ns_cache::Result<T>` (`std::result::Result<T, heav3ns_cache::Error>`), defined in [`src/types.rs`](../../src/types.rs). Error variants are deliberately coarse-grained by **remediation class** so callers and SRE playbooks can respond deterministically.

---

## 1. `heav3ns_cache::Error` Variants

| Variant | Constructor Helper | Trigger Conditions | Retryable? | Authoritative Playbook |
|---|---|---|---|---|
| `Error::InvalidInput(String)` | `Error::invalid(...)` | Invalid arguments, malformed `continuation_id`, token/prefix mismatch (`verify_exact_prefix`), bad geometry, invalid batch size, or malformed `ZKV1`/`GKV1` header parameters | No — fix caller input | [Knowledge Base FAQ](../knowledgebase/faq-and-edge-cases.md) |
| `Error::Capacity(String)` | `Error::capacity(...)` | Exhausted GPU KV pages, aliased snapshot slots, `SlabPool` DRAM slots, disk quota, or `ContinuationStore` entry/byte limits | Yes — after fence advance, reaping, eviction, or VMM demotion | [PB-001](../playbooks/PB-001-vram-exhaustion-aliased-snapshot-deadlock-and-gdsf-triage.md), [PB-004](../playbooks/PB-004-composite-tier-spill-stall-enospc-backoff-and-subset-invariant-triage.md) |
| `Error::State(String)` | `Error::state(...)` | Illegal state transition, optimistic CAS mismatch (`ContinuationStore::compare_and_swap`), double-settle, missing active session, or broken invariant detected by `verify_invariants()` / `verify_subset_invariant()` | Conditional — re-read state on CAS conflict; escalate on invariant violation | [PB-004](../playbooks/PB-004-composite-tier-spill-stall-enospc-backoff-and-subset-invariant-triage.md), [PB-005](../playbooks/PB-005-continuation-snapshot-tamper-cas-conflict-and-divergent-branch-reconciliation.md) |
| `Error::NotFound(String)` | `Error::not_found(...)` | Unknown `CheckpointId`, `SessionId`, `PrefixKey`, or absent continuation ID | No — verify lifecycle / lineage | [PB-005](../playbooks/PB-005-continuation-snapshot-tamper-cas-conflict-and-divergent-branch-reconciliation.md) |
| `Error::Poisoned(String)` | `Error::poisoned(...)` | `CopyEngineGate::poison(reason)` latched after an unrecoverable peer CUDA graph or DMA fault | **Never** — fail-closed; execute graceful shutdown & worker recycle | [PB-006](../playbooks/PB-006-dma-drain-timeout-copy-engine-poisoning-and-graceful-shutdown.md) |
| `Error::Timeout(String)` | `Error::timeout(...)` | `PEER_GRAPH_GATE_TIMEOUT` (120s) exceeded or single-flight / DMA drain wait expired | Conditional — inspect leader liveness / DMA drain before retry | [PB-002](../playbooks/PB-002-single-flight-leader-failover-suffix-stampede-and-stale-session-reaping.md), [PB-006](../playbooks/PB-006-dma-drain-timeout-copy-engine-poisoning-and-graceful-shutdown.md) |
| `Error::Checksum(ChecksumDomain)` | Direct variant | Bit-rot, truncation, or tampering detected via IEEE CRC32 or `xxh3` across `.ckpt`, `.catalog`, codec streams, or `H3CONT01` continuation vaults | No on same artifact — quarantine corrupt file and repopulate | [PB-003](../playbooks/PB-003-disk-ckpt-corruption-catalog-desync-and-self-healing-recovery.md), [PB-005](../playbooks/PB-005-continuation-snapshot-tamper-cas-conflict-and-divergent-branch-reconciliation.md) |
| `Error::Io(std::io::Error)` | `From<io::Error>` | Filesystem / OS errors (`ENOSPC`, `EACCES`, `flock` `DirectoryLock` contention, truncated file reads) | Conditional — `ENOSPC` activates `DiskStore` backoff automatically | [PB-003](../playbooks/PB-003-disk-ckpt-corruption-catalog-desync-and-self-healing-recovery.md), [PB-004](../playbooks/PB-004-composite-tier-spill-stall-enospc-backoff-and-subset-invariant-triage.md) |

---

## 2. `ChecksumDomain` Integrity Domains

Defined in [`src/types.rs`](../../src/types.rs):

| Domain Variant | Display Message | Protected Artifact / Layer |
|---|---|---|
| `ChecksumDomain::Stored` | `"stored CRC32 mismatch"` | Compressed / stored payload bytes in packed `.ckpt` (`v4`) records or `H3CONT01` continuation snapshots |
| `ChecksumDomain::Original` | `"original CRC32 mismatch"` | Decompressed / original KV tensor bytes after `ZKV1`/`GKV1` decoding |
| `ChecksumDomain::Header` | `"record header checksum mismatch"` | 4 KiB `FLARECKP` `RecordHeader` metadata block |
| `ChecksumDomain::Catalog` | `"catalog sidecar CRC32 mismatch"` | Fast-boot `FLRCAT01` `.catalog` sidecar file |
| `ChecksumDomain::RawXxh3` | `"raw xxh3 checksum mismatch"` | Uncompressed raw KV page planes in `.ckpt` (`v3`) records |
