<!-- [LAYER: UI] -->
# ADR-0002: Incremental 64-Token BLAKE2b-128 Prefix Hashing & $O(L/64)$ Bucket Indexing

## Status

**Accepted** — Implemented & Verified (`src/hash.rs`, `src/cache.rs`, `src/index.rs`; verified by `red_team_gpu_bucket_lookup_parity_against_linear_scan_and_scale` and `pass6_unoffered_intermediate_compaction_lineage_and_bucket_evict_branch_parity`).

## Context

Prefix caching across thousands of active checkpoints degrades catastrophically if lookups or branch evictions scan every cached node (`O(N)` per request). Simultaneously, multi-tenant agentic workloads require strict namespace isolation (`cache_salt`), canonical floating-point parameter hashing (`-0.0 == +0.0`, unified quiet `NaN`), and exact multimodal conditioning event binding without hashing the entire prompt from token 0 on every append.

## Decision

1. **Incremental 64-Token Chained BLAKE2b-128 Hashing** ([`src/hash.rs`](../../src/hash.rs)):
   - `PrefixHistory` partitions token streams into aligned 64-token (`HASH_BLOCK_TOKENS`) blocks using domain-separated BLAKE2b-128 (`flare-prefix-block-v1\0` / `flare-prefix-tail-v1\0`).
   - Root digest mixes model `identity`, canonicalized `core_parameters` via `canonical_f32_param`, and optional `cache_salt` so different tenants or sampling settings never alias.
   - Multimodal `ConditioningEvent { position, identity }` digests are bound strictly into the block/tail containing `position`.
2. **$O(L/64)$ Aligned-Bucket Indexing Across Both GPU & Host Trees** ([`src/cache.rs`](../../src/cache.rs), [`src/index.rs`](../../src/index.rs)):
   - Every checkpoint at `consumed_tokens` is indexed under `bucket_at(consumed_tokens)` (the 16-byte digest of the aligned 64-token block at or below `consumed_tokens`).
   - `PrefixCheckpointCache::lookup`, `PrefixCheckpointCache::lookup_below`, `PrefixCheckpointCache::evict_branch`, and `Index::lookup_below_with_readonly` probe only aligned boundaries along the query history (`O(L / 64)`), never scanning unrelated cache branches.
   - `PrefixCheckpointCache::verify_invariants()` enforces an exact bijection between `self.nodes` and `self.buckets` (zero orphaned IDs, zero empty bucket entries).

## Consequences

- **Positive**: Lookup and branch-eviction latency scales solely with prompt length (`L / 64`) rather than total cache cardinality, with bit-exact parity verified against brute-force linear scans across 240+ multi-tree checkpoints.
- **Trade-offs / Mitigations**: Unaligned checkpoints within the same 64-token block share a bucket vector (at most a handful of entries per block), resolved via exact `key_at(consumed_tokens)` equality.

## Verification

```bash
cargo test hash::tests
cargo test red_team_gpu_bucket_lookup_parity_against_linear_scan_and_scale
cargo test pass6_unoffered_intermediate_compaction_lineage_and_bucket_evict_branch_parity
```
