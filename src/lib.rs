// SPDX-License-Identifier: Apache-2.0

//! **HEAV3NS-CACHE**: Distilled, generalized, hardware-agnostic KV-cache library.
//!
//! Salvaged, consolidated, and deeply hardened from NVIDIA Hyperflare / Flare into
//! a single self-contained crate covering the complete multi-tier KV-cache lifecycle:
//!
//! - [`hash`]: Incremental 64-token BLAKE2b-128 prefix hashing with conditioning events & `cache_salt`
//! - [`cache`]: Immutable GPU prefix checkpoint tree with offload-aware GDSF eviction, single-child compaction, VMM migration, & `verify_invariants()`
//! - [`reservation`]: Aliased page/snapshot reservation, exact union-minimizing alias selection, read-only [`SnapshotQuotePool`], work-budgeted cut planning, & eviction notices
//! - [`migration`]: Two-tier VMM KV page migration, peer shared-host D2H elision, & contiguous DMA descriptor coalescing
//! - [`copy_gate`]: Priority-aware Copy Engine gate isolating urgent H2D restores from background D2H captures
//! - [`rates`]: 3-sample median transfer rate estimator with exponential recovery & restore profitability
//! - [`codec`]: Lossless `ZKV1/v1` (64-pivot f32 matrix predictor + Zstd) & `GKV1/v2` (32-way rANS + CUDA source)
//! - [`index`], [`slab`], [`record`], [`tiered`]: Host tree index, slab pool, `.ckpt` v3/v4 + `.catalog`, [`WindowCoalescer`], and [`MemoryStore`]/[`DiskStore`]/[`CompositeStore`]
//! - [`transfer`]: Multi-rank [`SliceLayout`] gather/scatter, [`WindowCoverage`], formal [`AsyncTransferPipeline`] (`AsyncTransfer.tla`), [`MultiRankBarrier`] (`OffloadTransfer.tla`), and [`ExportChain`] / [`export_fits`]
//! - [`session`]: Transactional [`ContinuationStore`] (with optimistic CAS), anti-duplicate-work [`SingleFlightCoordinator`], unified [`KvCacheEngine`], thread-safe [`SharedKvCacheEngine`], panic-safe RAII [`SessionLease`], and divergent-branch reconciliation finality
//!
//! # Quickstart (Thread-Safe RAII Single-Flight Bridge & Finality)
//!
//! ```rust
//! use heav3ns_cache::{
//!     AdmissionDecision, ContinuationHeader, Fence, KvCacheEngine, PrefixCacheWritePolicy,
//!     RetentionRole, SessionRequest, TurnSettlementRequest,
//! };
//!
//! let shared = KvCacheEngine::new([7u8; 32], 32, 16, vec![0..0; 8])
//!     .unwrap()
//!     .into_shared();
//! let header = ContinuationHeader::new(
//!     "model-v1",
//!     b"system: concise assistant",
//!     [("temperature".to_owned(), 0.0_f32)],
//!     None,
//!     PrefixCacheWritePolicy::Default,
//! );
//! let prompt: Vec<u32> = (1..=64).collect();
//!
//! // Concurrent identical prompts deduplicate automatically: 1 Leader, 1 Follower.
//! let lease1 = shared.admit(SessionRequest::new(header.clone(), prompt.clone())).unwrap();
//! let lease2 = shared.admit(SessionRequest::new(header, prompt)).unwrap();
//!
//! assert!(matches!(lease1.decision(), AdmissionDecision::PrefillAsLeader { .. }));
//! assert!(matches!(lease2.decision(), AdmissionDecision::JoinedPrefillLeader { .. }));
//!
//! let sid1 = lease1.session_id();
//! let settled = lease1
//!     .settle(
//!         TurnSettlementRequest::new(sid1)
//!             .with_role(RetentionRole::Anchor)
//!             .with_prefill_ns(2_000_000)
//!             .with_continuation_id("turn-1"),
//!     )
//!     .unwrap();
//! assert_eq!(settled.awakened_followers, vec![lease2.session_id()]);
//!
//! // Dropping lease2 automatically releases its session pins without leaking!
//! drop(lease2);
//!
//! // Reconcile fences and verify all formal TLA+ & KV page-conservation invariants.
//! let finality = shared.reconcile_and_settle(Fence(1)).unwrap();
//! assert!(finality.invariants_ok);
//! assert_eq!(finality.leaked_pages, 0);
//! ```

pub mod cache;
pub mod codec;
pub mod copy_gate;
pub mod geometry;
pub mod hash;
pub mod index;
pub mod migration;
pub mod rates;
pub mod record;
pub mod reservation;
pub mod session;
pub mod slab;
pub mod tiered;
pub mod transfer;
pub mod types;

pub use cache::{
    CacheStats, Checkpoint, CheckpointCost, CompletionUpdate, EvictionReport, EvictionTarget,
    FALLBACK_NS_PER_TOKEN, Lookup, PrefixCheckpointCache, Publication, PublishResult,
    REUSE_PRIORITY_MULTIPLIER, ReclaimStep, Reclaimable, ReclaimedResources, RetiredResources,
    StateSnapshot,
};
pub use copy_gate::{
    CopyEngineGate, CopyGateStats, GATED_BACKGROUND_BATCH_BYTES, OffloadBatchGuard,
    OffloadPriority, PeerGraphGuard,
};
pub use geometry::{
    CacheGeometry, CodecField, Layout, Plane, RankLayout, fingerprint, shard_fingerprint,
};
pub use hash::{ConditioningEvent, PrefixHistory, canonical_f32_param};
pub use index::{Eviction, Index, Match, Node, NodeEvent, NodeNotice, NodeNotices};
pub use migration::{
    ActiveMigration, CopyDescriptor, KvMigrationController, KvMigrationQuantum, MigrationDirection,
    SharedHostKvBacking, batch_end_with_limit, coalesce_descriptors, expand_kv_migration_quanta,
};
pub use rates::{CopierWaitTracker, Level, Rate, RestoreProfitability, TierRanking};
pub use record::{
    DirectoryLock, RankSizes, RecordHeader, Replication, ScannedRecord, persist_catalog,
    read_file_window, read_raw_pages_range,
};
pub use reservation::{
    AliasedPagePool, CheckpointAccounting, CheckpointBudgeter, EvictionNoticeTracker, PlannedCut,
    PrefillBucket, RowPhase, RowSlotState, SnapshotQuote, SnapshotQuotePool,
    fill_freeable_page_prefix, freeable_snapshot_pages_for, page_pressure_victim_priority,
    select_snapshots_with_limit,
};
pub use session::{
    AbortReport, AdmissionDecision, ContinuationHeader, ContinuationRecord, ContinuationStore,
    DEFAULT_MAX_CONTINUATION_BYTES, DEFAULT_MAX_CONTINUATIONS, EngineTelemetry, FinalityReport,
    FlightId, FlightKey, FlushOutcome, InboundFlight, KvCacheEngine, NewContinuation,
    PostWaitDecision, PrefillDecision, PrefillFailover, PrefillSettlement,
    ReconciliationAuditEntry, SessionContextView, SessionId, SessionLease, SessionPhaseView,
    SessionRequest, SettledOrAdmitted, SharedKvCacheEngine, SingleFlightCoordinator,
    TurnSettlement, TurnSettlementRequest, WaitOutcome, validate_continuation_id,
    verify_exact_prefix,
};
pub use slab::{MemoryRegistrar, RankPart, Registration, SlabPool, Slot, SplitMapping};
pub use tiered::{
    CompositeStore, DiskStore, HostHit, HostStore, InMemoryKvBackend, InboundTicket, MemoryStore,
    PageTransfer, PublishedCheckpoint, StoreEvent, StoreOutcome, StoreReason, StoreStats,
    WindowCoalescer,
};
pub use transfer::{
    AsyncTransferLimits, AsyncTransferPipeline, DrainGuard, ExpectedRecord, ExportChain,
    ExportNode, HostExportChain, HostExportRecord, MultiRankBarrier, MultiRankReply, RankSlice,
    ShardAgreement, ShardRecordSummary, SliceLayout, SliceSums, TransferPhase, WindowCoverage,
    WindowSpec, agree_sharded_records, build_export_chain, export_fits, host_chain_kept,
};
pub use types::{
    BLOCK_BYTES, CheckpointId, ChecksumDomain, Error, Fence, HASH_BLOCK_TOKENS, History,
    KvCompression, PageId, PrefixCacheWritePolicy, PrefixKey, Result, RetentionRank, RetentionRole,
    SnapshotId, StateSlotId, Tier, WINDOW_PAGES,
};
