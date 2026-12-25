<!-- [LAYER: UI] -->
# Public API Surface (`heav3ns_cache` v0.1.0)

All primary types, traits, and helper functions are re-exported at the crate root in [`src/lib.rs`](../../src/lib.rs). The library is organized into 15 cohesive modules spanning 18 Rust source files (`src/lib.rs`, 14 root modules, and `src/codec/{mod,zkv1,gkv1}.rs`).

---

## 1. Crate Constants & Core Types (`src/types.rs`)

| Symbol | Value / Kind | Semantics |
|---|---|---|
| `HASH_BLOCK_TOKENS` | `const usize = 64` | Aligned token stride for incremental `BLAKE2b-128` prefix hashing |
| `BLOCK_BYTES` | `const u64 = 4096` | Alignment for `.ckpt` record planes, `SlabPool`, and Direct-I/O transfers |
| `WINDOW_PAGES` | `const usize = 64` | Maximum KV pages coalesced into one transfer window |
| `PrefixKey` | `{ consumed_tokens: u64, digest: [u8; 16] }` | Content-addressed exact-endpoint prefix identity |
| `PageId` / `SnapshotId` / `StateSlotId` | Strong `u32` newtypes | Physical GPU KV page, recurrent snapshot row, and state-pool slot IDs |
| `CheckpointId` / `Fence` | Strong `u64` newtypes | Logical GPU checkpoint ID and monotonic device completion fence |
| `RetentionRole` | `Endpoint (0) < Message (1) < Anchor (2)` | Retention priority hierarchy merged monotonically via `RetentionRole::merge` |
| `PrefixCacheWritePolicy` | Enum | Controls prefix cache write/offload admission policy per continuation |
| `KvCompression` | `Off`, `Cpu`, `Gpu` | Lossless KV compression mode at the VRAM-to-host boundary (`ZKV1` CPU / `GKV1` GPU) |
| `Tier` | `Gpu`, `Memory`, `Disk`, `Remote` | Identifies cache storage tier in the prefix-cache hierarchy |
| `Result<T>` | `std::result::Result<T, Error>` | Unified fallible result type across the entire crate |

---

## 2. Primary High-Level Entrypoint: `SharedKvCacheEngine` & `SessionLease` (`src/session.rs`)

For multi-threaded or multi-agent orchestrators, wrap `KvCacheEngine` via `.into_shared()` to obtain `SharedKvCacheEngine`:

| Method | Signature Summary | Guarantee |
|---|---|---|
| `SharedKvCacheEngine::admit_or_reuse_settled` | `(&self, SessionRequest) -> Result<SettledOrAdmitted>` | Atomic TOCTOU-free O(1) settled replay (`AlreadySettled`) or fresh/coalesced `Admitted(SessionLease)` |
| `SharedKvCacheEngine::admit` | `(&self, SessionRequest) -> Result<SessionLease>` | 4-stage admission: GPU prefix lookup (`O(L/64)` / `lookup_below`), L1/L2 host & inbound dedup, single-flight trunk/exact coalescing |
| `SessionLease::wait_until_ready` | `(&self, Duration) -> Result<WaitOutcome>` | Zero-spin `Condvar` wait until leader flushes/settles or fails over |
| `SessionLease::claim_remaining_prefill` | `(&self) -> Result<PostWaitDecision>` | Stage-2 hierarchical suffix election preventing post-trunk suffix stampedes |
| `SessionLease::wait_until_claimed` | `(&self, Duration) -> Result<Option<PostWaitDecision>>` | Composed zero-spin wait + Stage-2 suffix claim loop |
| `SessionLease::heartbeat` | `(&self) -> Result<()>` | Refreshes liveness timestamp so `reap_expired_sessions` never evicts active leaders |
| `SessionLease::flush` | `(&self, ...) -> Result<FlushOutcome>` | Publishes intermediate/trunk checkpoint and awakens coalesced followers |
| `SessionLease::settle` | `(self, TurnSettlementRequest) -> Result<TurnSettlement>` | Finalizes checkpoint, records `ContinuationRecord`, awakens followers, consumes lease |
| `SessionLease::abort` | `(self, discard_branch: bool) -> Result<AbortReport>` | Explicit abort with pin release and immediate follower leader-failover (also runs automatically on `Drop`) |
| `SharedKvCacheEngine::fork_session` | `(&self, ...) -> Result<SessionLease>` | Forks a speculative child session sharing parent prefix state |
| `SharedKvCacheEngine::reconcile_divergent_branches` | `(&self, winner, losers) -> Result<...>` | Multi-hop LCA (`find_common_ancestor`) bottom-up pruning of losing branches + winner `Anchor`/`offloadable` promotion |
| `SharedKvCacheEngine::reap_expired_sessions` | `(&self, max_idle: Duration) -> Result<Vec<AbortReport>>` | Reaps stalled sessions and triggers deterministic leader failover |
| `SharedKvCacheEngine::reconcile_and_settle` | `(&self, completed_fence: Fence) -> Result<FinalityReport>` | Advances fence, unmasks `junk_pages`, syncs host hints, verifies all invariants (`leaked_pages == 0`), appends `settlement_ledger` |
| `SharedKvCacheEngine::save_continuations` / `load_continuations` | `(&self, &Path) -> Result<usize>` | Atomic `.tmp -> rename` `H3CONT01` CRC32 persistence & fail-closed restore |
| `SharedKvCacheEngine::close_gracefully` | `(&self, ...) -> Result<...>` | Aborts live sessions, drains DMA transfers (`DrainGuard<T>`), persists `.catalog` & optional `H3CONT01` snapshot |

---

## 3. Subsystem Module Reference

| Module | Key Public Types & Functions |
|---|---|
| [`src/hash.rs`](../../src/hash.rs) | `PrefixHistory`, `ConditioningEvent`, `canonical_f32_param` |
| [`src/geometry.rs`](../../src/geometry.rs) | `CacheGeometry`, `CodecField`, `Layout`, `Plane`, `RankLayout`, `fingerprint`, `shard_fingerprint` |
| [`src/rates.rs`](../../src/rates.rs) | `Rate`, `Level`, `TierRanking`, `CopierWaitTracker`, `RestoreProfitability` |
| [`src/cache.rs`](../../src/cache.rs) | `PrefixCheckpointCache`, `Checkpoint`, `CheckpointCost`, `Lookup`, `Publication`, `PublishResult`, `StateSnapshot`, `CacheStats`, `EvictionReport`, `RetiredResources`, `ReclaimedResources`, `REUSE_PRIORITY_MULTIPLIER`, `FALLBACK_NS_PER_TOKEN` |
| [`src/reservation.rs`](../../src/reservation.rs) | `AliasedPagePool`, `SnapshotQuotePool`, `SnapshotQuote`, `CheckpointBudgeter`, `CheckpointAccounting`, `EvictionNoticeTracker`, `PlannedCut`, `PrefillBucket`, `RowPhase`, `RowSlotState`, `select_snapshots_with_limit`, `fill_freeable_page_prefix`, `freeable_snapshot_pages_for`, `page_pressure_victim_priority` |
| [`src/migration.rs`](../../src/migration.rs) | `KvMigrationController`, `KvMigrationQuantum`, `ActiveMigration`, `MigrationDirection`, `CopyDescriptor`, `SharedHostKvBacking`, `coalesce_descriptors`, `batch_end_with_limit`, `expand_kv_migration_quanta` |
| [`src/copy_gate.rs`](../../src/copy_gate.rs) | `CopyEngineGate`, `CopyGateStats`, `OffloadPriority`, `PeerGraphGuard`, `OffloadBatchGuard`, `GATED_BACKGROUND_BATCH_BYTES`, `PEER_GRAPH_GATE_TIMEOUT`, `MAX_PEER_STREAK_URGENT`, `MAX_PEER_STREAK_BACKGROUND` |
| [`src/index.rs`](../../src/index.rs) | `Index<R>`, `Node<R>`, `Match`, `Eviction`, `NodeEvent`, `NodeNotice`, `NodeNotices` |
| [`src/slab.rs`](../../src/slab.rs) | `SlabPool`, `Slot`, `RankPart`, `MemoryRegistrar`, `Registration`, `SplitMapping` |
| [`src/record.rs`](../../src/record.rs) | `RecordHeader`, `RankSizes`, `Replication`, `DirectoryLock`, `ScannedRecord`, `persist_catalog`, `read_file_window`, `read_raw_pages_range`, `scan_directory`, `write_raw_record_atomic`, `write_packed_record_atomic` |
| [`src/tiered.rs`](../../src/tiered.rs) | `HostStore`, `MemoryStore`, `DiskStore`, `CompositeStore`, `WindowCoalescer`, `InMemoryKvBackend`, `PageTransfer`, `HostHit`, `InboundTicket`, `PublishedCheckpoint`, `StoreStats`, `StoreOutcome`, `StoreEvent`, `StoreReason` |
| [`src/transfer.rs`](../../src/transfer.rs) | `AsyncTransferPipeline`, `AsyncTransferLimits`, `DrainGuard<T>`, `MultiRankBarrier`, `MultiRankReply`, `SliceLayout`, `RankSlice`, `SliceSums`, `WindowCoverage`, `WindowSpec`, `ExportChain`, `ExportNode`, `HostExportChain`, `HostExportRecord`, `ShardAgreement`, `ShardRecordSummary`, `ExpectedRecord`, `agree_sharded_records`, `build_export_chain`, `export_fits`, `host_chain_kept` |
| [`src/codec/mod.rs`](../../src/codec/mod.rs) | `ZKV1/v1` (`src/codec/zkv1.rs`) and `GKV1/v2` (`src/codec/gkv1.rs`) lossless KV compression/decompression (gated by the default `codec` Cargo feature) |
