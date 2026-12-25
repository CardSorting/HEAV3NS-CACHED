// SPDX-License-Identifier: Apache-2.0

//! Session/Continuation Context Bridge, Anti-Duplicate-Work Single-Flight Coordinator,
//! and Unified [`KvCacheEngine`] Orchestrator.
//!
//! This module closes the gap between low-level GPU/host KV-cache mechanics and
//! multi-session agentic inference workloads:
//! - **[`ContinuationStore`]**: Bounded LRU turn-boundary continuation store with
//!   `Arc`-shared token/conditioning storage (zero deep-cloning across forks),
//!   fail-closed exact-prefix + header-fingerprint verification, and live-child /
//!   active-session pinning so trunk continuations cannot be evicted out from under
//!   running worker forks.
//! - **[`SingleFlightCoordinator`]**: Two-layer deduplication bridge eliminating
//!   duplicate or triple work across concurrent sessions:
//!   1. **Prefill Fan-Out Deduplication**: Concurrent identical prompts elect one
//!      `Leader` and attach siblings as `Follower`s, with automatic leader failover
//!      if the leader aborts.
//!   2. **Inbound Restore Single-Flight**: Concurrent GPU misses hitting the same
//!      host/disk prefix (including diverging prompts sharing a common trunk) share
//!      one page/snapshot allocation and one DMA transfer, with full resource
//!      rollback on failure and safe per-waiter cancellation.
//! - **[`KvCacheEngine`]**: Singular orchestrator unifying [`PrefixCheckpointCache`],
//!   [`AliasedPagePool`], [`CheckpointBudgeter`], [`EvictionNoticeTracker`],
//!   [`KvMigrationController`], [`CopyEngineGate`], [`ContinuationStore`],
//!   [`SingleFlightCoordinator`], and any [`HostStore`] under an explicit
//!   **Reconciliation, Settlement, and Finality** barrier ([`KvCacheEngine::reconcile_and_settle`])
//!   that prunes runaway intermediate side-leaves and audits formal TLA+ and
//!   page-conservation invariants.

use std::collections::{BTreeSet, HashMap, HashSet, VecDeque};
use std::fs::{self, File};
use std::io::Write;
use std::ops::Range;
use std::path::Path;
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use blake2::{Blake2b512, Digest};

use crate::cache::{
    CacheStats, CheckpointCost, EvictionReport, EvictionTarget, FALLBACK_NS_PER_TOKEN,
    PrefixCheckpointCache, Publication, PublishResult, StateSnapshot,
};
use crate::copy_gate::CopyEngineGate;
use crate::hash::{ConditioningEvent, PrefixHistory, canonical_f32_param};
use crate::migration::KvMigrationController;
use crate::rates::{RestoreProfitability, TierRanking};
use crate::reservation::{
    AliasedPagePool, CheckpointBudgeter, EvictionNoticeTracker, PlannedCut, RowPhase,
    SnapshotQuotePool,
};
use crate::tiered::{
    HostStore, InboundTicket, MAX_PUBLISHED_ANCESTORS, PublishedCheckpoint, StoreEvent,
    StoreOutcome, StoreStats,
};
use crate::transfer::{ExportChain, build_export_chain, export_fits as check_export_fits};
use crate::types::{
    CheckpointId, ChecksumDomain, Error, Fence, PageId, PrefixCacheWritePolicy, PrefixKey, Result,
    RetentionRole, SnapshotId, StateSlotId, Tier,
};

const CONTINUATION_SNAPSHOT_MAGIC: &[u8; 8] = b"H3CONT01";
const CONTINUATION_SNAPSHOT_VERSION: u32 = 1;

/// Default maximum number of continuation records retained in memory.
pub const DEFAULT_MAX_CONTINUATIONS: usize = 1_024;

/// Default maximum estimated byte footprint retained in [`ContinuationStore`] (1 GiB).
pub const DEFAULT_MAX_CONTINUATION_BYTES: usize = 1024 * 1024 * 1024;

/// Unique identifier for a live inference/agent session managed by [`KvCacheEngine`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct SessionId(pub u64);

/// Unique identifier for a deduplicated single-flight prefill execution.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct FlightId(pub u64);

/// Deduplication key for concurrent prompt prefill fan-out.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct FlightKey {
    pub prefix: PrefixKey,
    pub header_fingerprint: [u8; 32],
}

// ============================================================================
// Transactional Continuation Header, Record, Verification, & Bounded Store
// ============================================================================

/// Static context header binding a continuation to its model, static prompt/tool
/// configuration, core parameters, cache salt, and cache write policy.
#[derive(Clone, Debug, PartialEq)]
pub struct ContinuationHeader {
    pub model_id: String,
    /// Domain-separated BLAKE2b-256 fingerprint over static header fields
    /// (system prompt, tool declarations, template options, core parameters, salt).
    pub prefix_fingerprint: [u8; 32],
    pub core_parameters: Vec<(String, f32)>,
    pub cache_salt: Option<String>,
    pub write_policy: PrefixCacheWritePolicy,
}

impl ContinuationHeader {
    /// Construct a [`ContinuationHeader`] with canonicalized core parameters and a
    /// deterministic BLAKE2b-256 `prefix_fingerprint`.
    pub fn new(
        model_id: impl Into<String>,
        static_context_bytes: &[u8],
        core_parameters: impl IntoIterator<Item = (String, f32)>,
        cache_salt: Option<String>,
        write_policy: PrefixCacheWritePolicy,
    ) -> Self {
        let model_id = model_id.into();
        let canonical_params: Vec<(String, f32)> = core_parameters
            .into_iter()
            .map(|(k, v)| (k, canonical_f32_param(v)))
            .collect();
        let salt = cache_salt.filter(|s| !s.is_empty());
        let prefix_fingerprint = Self::compute_fingerprint(
            &model_id,
            static_context_bytes,
            &canonical_params,
            salt.as_deref(),
        );
        Self {
            model_id,
            prefix_fingerprint,
            core_parameters: canonical_params,
            cache_salt: salt,
            write_policy,
        }
    }

    /// Compute a canonical 32-byte prefix header fingerprint.
    pub fn compute_fingerprint(
        model_id: &str,
        static_context_bytes: &[u8],
        core_parameters: &[(String, f32)],
        cache_salt: Option<&str>,
    ) -> [u8; 32] {
        let mut hasher = Blake2b512::new();
        hasher.update(b"heav3ns-continuation-header-v1\0");
        hasher.update((model_id.len() as u64).to_le_bytes());
        hasher.update(model_id.as_bytes());
        hasher.update((static_context_bytes.len() as u64).to_le_bytes());
        hasher.update(static_context_bytes);
        hasher.update((core_parameters.len() as u64).to_le_bytes());
        for (name, val) in core_parameters {
            hasher.update((name.len() as u64).to_le_bytes());
            hasher.update(name.as_bytes());
            hasher.update(canonical_f32_param(*val).to_bits().to_le_bytes());
        }
        if let Some(salt) = cache_salt.filter(|s| !s.is_empty()) {
            hasher.update([1u8]);
            hasher.update((salt.len() as u64).to_le_bytes());
            hasher.update(salt.as_bytes());
        } else {
            hasher.update([0u8]);
        }
        let digest = hasher.finalize();
        let mut out = [0u8; 32];
        out.copy_from_slice(&digest[..32]);
        out
    }

    /// Return `true` when two headers describe the exact same model, static prefix,
    /// core parameters, and cache salt (write policy may differ across child forks).
    pub fn matches_prefix_header(&self, other: &Self) -> bool {
        if self.model_id != other.model_id
            || self.prefix_fingerprint != other.prefix_fingerprint
            || self.cache_salt != other.cache_salt
            || self.core_parameters.len() != other.core_parameters.len()
        {
            return false;
        }
        self.core_parameters
            .iter()
            .zip(other.core_parameters.iter())
            .all(|((k1, v1), (k2, v2))| {
                k1 == k2 && canonical_f32_param(*v1).to_bits() == canonical_f32_param(*v2).to_bits()
            })
    }
}

/// Immutable turn-boundary continuation snapshot stored in [`ContinuationStore`].
#[derive(Clone, Debug)]
pub struct ContinuationRecord {
    pub continuation_id: String,
    pub parent_continuation_id: Option<String>,
    pub header: ContinuationHeader,
    pub consumed_tokens: u64,
    pub prefix_key: PrefixKey,
    pub checkpoint_id: Option<CheckpointId>,
    /// Exact prompt token IDs from the turn/prefill that created this continuation.
    pub prompt_tokens: Arc<Vec<u32>>,
    /// Exact generated token IDs appended during the turn (empty for pure prefill).
    pub generated_tokens: Arc<Vec<u32>>,
    /// Multimodal conditioning digests bound at prompt token offsets.
    pub conditioning: Arc<Vec<ConditioningEvent>>,
    /// Closed-message prefix boundary inside `prompt_tokens + generated_tokens`
    /// prior to any trailing open header/reasoning tag.
    pub prefix_boundary_tokens: usize,
    pub created_unix_ms: u64,
    pub revision: u64,
}

impl ContinuationRecord {
    /// Total tokens across `prompt_tokens` and `generated_tokens`.
    pub fn total_token_count(&self) -> usize {
        self.prompt_tokens.len() + self.generated_tokens.len()
    }

    /// Zero-copy indexed access across `prompt_tokens` followed by `generated_tokens`.
    pub fn token_at(&self, index: usize) -> Option<u32> {
        if index < self.prompt_tokens.len() {
            Some(self.prompt_tokens[index])
        } else {
            self.generated_tokens
                .get(index - self.prompt_tokens.len())
                .copied()
        }
    }

    /// Materialize the contiguous token sequence (`prompt_tokens ++ generated_tokens`).
    pub fn combined_tokens(&self) -> Vec<u32> {
        let mut out = Vec::with_capacity(self.total_token_count());
        out.extend_from_slice(&self.prompt_tokens);
        out.extend_from_slice(&self.generated_tokens);
        out
    }
}

/// Input parameters for inserting or updating a continuation record.
#[derive(Clone, Debug)]
pub struct NewContinuation {
    pub continuation_id: String,
    pub parent_continuation_id: Option<String>,
    pub header: ContinuationHeader,
    pub consumed_tokens: u64,
    pub prefix_key: PrefixKey,
    pub checkpoint_id: Option<CheckpointId>,
    pub prompt_tokens: Arc<Vec<u32>>,
    pub generated_tokens: Arc<Vec<u32>>,
    pub conditioning: Arc<Vec<ConditioningEvent>>,
    pub prefix_boundary_tokens: usize,
}

/// Validate a continuation identifier (`1..=128` ASCII `[A-Za-z0-9_-]`).
pub fn validate_continuation_id(id: &str) -> Result<()> {
    if id.is_empty()
        || id.len() > 128
        || !id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
    {
        return Err(Error::invalid(format!("invalid continuation ID {id:?}")));
    }
    Ok(())
}

/// Strict fail-closed verification that a candidate prompt and header extend `parent`
/// without any token, conditioning, parameter, salt, or header divergence.
pub fn verify_exact_prefix(
    parent: &ContinuationRecord,
    candidate_tokens: &[u32],
    candidate_conditioning: &[ConditioningEvent],
    candidate_header: &ContinuationHeader,
) -> Result<()> {
    if !parent.header.matches_prefix_header(candidate_header) {
        return Err(Error::state(format!(
            "continuation {:?} header mismatch (model, static prefix fingerprint, core parameters, or cache salt diverged)",
            parent.continuation_id
        )));
    }
    let check_len = parent.prefix_boundary_tokens.min(parent.total_token_count());
    if candidate_tokens.len() < check_len {
        return Err(Error::state(format!(
            "continuation {:?} prefix truncated: candidate has {} tokens, parent boundary requires at least {}",
            parent.continuation_id,
            candidate_tokens.len(),
            check_len
        )));
    }
    for (idx, &cand) in candidate_tokens[..check_len].iter().enumerate() {
        let expected = parent.token_at(idx).unwrap();
        if cand != expected {
            return Err(Error::state(format!(
                "continuation {:?} prefix diverged at token offset {idx} (expected {expected}, got {cand})",
                parent.continuation_id
            )));
        }
    }
    let boundary_u64 = check_len as u64;
    let parent_ev = parent
        .conditioning
        .iter()
        .take_while(|e| e.position < boundary_u64);
    let cand_ev = candidate_conditioning
        .iter()
        .take_while(|e| e.position < boundary_u64);
    if !parent_ev.eq(cand_ev) {
        return Err(Error::state(format!(
            "continuation {:?} multimodal conditioning events diverged prior to boundary {check_len}",
            parent.continuation_id
        )));
    }
    Ok(())
}

struct ContinuationEntry {
    record: Arc<ContinuationRecord>,
    estimated_bytes: usize,
    access_tick: u64,
}

struct ContinuationStoreInner {
    entries: HashMap<String, ContinuationEntry>,
    by_prefix: HashMap<(PrefixKey, [u8; 32]), Vec<String>>,
    by_prompt_digest: HashMap<[u8; 32], Vec<String>>,
    lru: BTreeSet<(u64, String)>,
    active_children: HashMap<String, usize>,
    pins: HashMap<String, usize>,
    total_bytes: usize,
    next_tick: u64,
    next_revision: u64,
    max_entries: usize,
    max_bytes: usize,
}

fn compute_prompt_digest(
    header_fingerprint: [u8; 32],
    prompt_tokens: &[u32],
    conditioning: &[ConditioningEvent],
) -> [u8; 32] {
    let mut hasher = Blake2b512::new();
    hasher.update(b"heav3ns-settled-prompt-v1\0");
    hasher.update(header_fingerprint);
    hasher.update((prompt_tokens.len() as u64).to_le_bytes());
    for &t in prompt_tokens {
        hasher.update(t.to_le_bytes());
    }
    hasher.update((conditioning.len() as u64).to_le_bytes());
    for ev in conditioning {
        hasher.update(ev.position.to_le_bytes());
        hasher.update(ev.identity);
    }
    let digest = hasher.finalize();
    let mut out = [0u8; 32];
    out.copy_from_slice(&digest[..32]);
    out
}

impl ContinuationStoreInner {
    fn index_prefix(&mut self, rec: &ContinuationRecord) {
        let key = (rec.prefix_key, rec.header.prefix_fingerprint);
        let ids = self.by_prefix.entry(key).or_default();
        if !ids.iter().any(|s| s == &rec.continuation_id) {
            ids.push(rec.continuation_id.clone());
        }
        let pd = compute_prompt_digest(
            rec.header.prefix_fingerprint,
            &rec.prompt_tokens,
            &rec.conditioning,
        );
        let pids = self.by_prompt_digest.entry(pd).or_default();
        if !pids.iter().any(|s| s == &rec.continuation_id) {
            pids.push(rec.continuation_id.clone());
        }
    }

    fn unindex_prefix(&mut self, rec: &ContinuationRecord) {
        let key = (rec.prefix_key, rec.header.prefix_fingerprint);
        if let Some(ids) = self.by_prefix.get_mut(&key) {
            ids.retain(|s| s != &rec.continuation_id);
            if ids.is_empty() {
                self.by_prefix.remove(&key);
            }
        }
        let pd = compute_prompt_digest(
            rec.header.prefix_fingerprint,
            &rec.prompt_tokens,
            &rec.conditioning,
        );
        if let Some(pids) = self.by_prompt_digest.get_mut(&pd) {
            pids.retain(|s| s != &rec.continuation_id);
            if pids.is_empty() {
                self.by_prompt_digest.remove(&pd);
            }
        }
    }

    fn alloc_tick(&mut self) -> u64 {
        let tick = self.next_tick;
        self.next_tick = self.next_tick.wrapping_add(1);
        tick
    }

    fn is_protected(&self, id: &str) -> bool {
        self.active_children.get(id).copied().unwrap_or(0) > 0
            || self.pins.get(id).copied().unwrap_or(0) > 0
    }

    fn dec_parent_child(&mut self, parent_id: &str) {
        if let Some(count) = self.active_children.get_mut(parent_id) {
            *count = count.saturating_sub(1);
            if *count == 0 {
                self.active_children.remove(parent_id);
            }
        }
    }

    fn evict_oldest_unpinned(&mut self) -> bool {
        let victim = self
            .lru
            .iter()
            .find(|(_, id)| !self.is_protected(id))
            .cloned();
        let Some((tick, oldest)) = victim else {
            return false;
        };
        self.lru.remove(&(tick, oldest.clone()));
        if let Some(removed) = self.entries.remove(&oldest) {
            self.total_bytes = self.total_bytes.saturating_sub(removed.estimated_bytes);
            self.unindex_prefix(&removed.record);
            if let Some(parent_id) = &removed.record.parent_continuation_id {
                self.dec_parent_child(parent_id);
            }
            return true;
        }
        false
    }
}

/// Thread-safe bounded LRU continuation store with parent-child pin protection.
pub struct ContinuationStore {
    inner: Mutex<ContinuationStoreInner>,
}

impl Default for ContinuationStore {
    fn default() -> Self {
        Self::with_limits(DEFAULT_MAX_CONTINUATIONS, DEFAULT_MAX_CONTINUATION_BYTES)
    }
}

impl ContinuationStore {
    pub fn with_limits(max_entries: usize, max_bytes: usize) -> Self {
        Self {
            inner: Mutex::new(ContinuationStoreInner {
                entries: HashMap::new(),
                by_prefix: HashMap::new(),
                by_prompt_digest: HashMap::new(),
                lru: BTreeSet::new(),
                active_children: HashMap::new(),
                pins: HashMap::new(),
                total_bytes: 0,
                next_tick: 1,
                next_revision: 1,
                max_entries,
                max_bytes,
            }),
        }
    }

    pub fn put(&self, input: NewContinuation) -> Result<Arc<ContinuationRecord>> {
        self.put_checked(None, input)
    }

    /// Optimistic compare-and-swap update: succeeds ONLY if `input.continuation_id` does not
    /// exist (when `expected_revision == None`) or currently has exact `revision == expected`
    /// (when `expected_revision == Some(expected)`), preventing silent lost updates across
    /// concurrent agents reconciling shared context handles.
    pub fn compare_and_swap(
        &self,
        expected_revision: Option<u64>,
        input: NewContinuation,
    ) -> Result<Arc<ContinuationRecord>> {
        self.put_checked(Some(expected_revision), input)
    }

    fn put_checked(
        &self,
        cas: Option<Option<u64>>,
        input: NewContinuation,
    ) -> Result<Arc<ContinuationRecord>> {
        validate_continuation_id(&input.continuation_id)?;
        if input.parent_continuation_id.as_deref() == Some(input.continuation_id.as_str()) {
            return Err(Error::invalid(format!(
                "continuation {:?} cannot reference itself as parent",
                input.continuation_id
            )));
        }
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(parent_id) = input.parent_continuation_id.as_deref() {
            // Prevent multi-hop cycles when updating an existing continuation's parent link.
            let mut cursor = Some(parent_id);
            let mut hops = 0usize;
            let limit = inner.entries.len() + 1;
            while let Some(curr) = cursor {
                if curr == input.continuation_id {
                    return Err(Error::invalid(format!(
                        "continuation {:?} parent link {:?} would form a lineage cycle",
                        input.continuation_id, parent_id
                    )));
                }
                hops += 1;
                if hops > limit {
                    break;
                }
                cursor = inner
                    .entries
                    .get(curr)
                    .and_then(|e| e.record.parent_continuation_id.as_deref());
            }
        }
        if let Some(expected_rev) = cas {
            let current_rev = inner
                .entries
                .get(&input.continuation_id)
                .map(|e| e.record.revision);
            if current_rev != expected_rev {
                return Err(Error::state(format!(
                    "continuation {:?} CAS mismatch: expected revision {:?}, found {:?}",
                    input.continuation_id, expected_rev, current_rev
                )));
            }
        }
        let revision = inner.next_revision;
        let record = Arc::new(ContinuationRecord {
            continuation_id: input.continuation_id,
            parent_continuation_id: input.parent_continuation_id,
            header: input.header,
            consumed_tokens: input.consumed_tokens,
            prefix_key: input.prefix_key,
            checkpoint_id: input.checkpoint_id,
            prompt_tokens: input.prompt_tokens,
            generated_tokens: input.generated_tokens,
            conditioning: input.conditioning,
            prefix_boundary_tokens: input.prefix_boundary_tokens,
            created_unix_ms: now_unix_ms(),
            revision,
        });
        let estimated_bytes = estimate_continuation_bytes(&record);
        if inner.max_entries == 0 || estimated_bytes > inner.max_bytes {
            return Err(Error::capacity(format!(
                "continuation record ({estimated_bytes} bytes) exceeds store limit ({} bytes)",
                inner.max_bytes
            )));
        }

        // Compute net bytes if replacing an existing record with the same ID.
        let existing_bytes = inner
            .entries
            .get(&record.continuation_id)
            .map_or(0, |e| e.estimated_bytes);
        let replacing = inner.entries.contains_key(&record.continuation_id);
        let needed_entry_slots = usize::from(!replacing);

        // Temporarily ensure we can free enough unpinned entries before mutating.
        while inner.entries.len() + needed_entry_slots > inner.max_entries
            || inner
                .total_bytes
                .saturating_sub(existing_bytes)
                .saturating_add(estimated_bytes)
                > inner.max_bytes
        {
            if !inner.evict_oldest_unpinned() {
                return Err(Error::capacity(
                    "continuation store exhausted: all retained entries are pinned by live sessions or child forks",
                ));
            }
        }

        if let Some(existing) = inner.entries.remove(&record.continuation_id) {
            inner
                .lru
                .remove(&(existing.access_tick, record.continuation_id.clone()));
            inner.total_bytes = inner.total_bytes.saturating_sub(existing.estimated_bytes);
            inner.unindex_prefix(&existing.record);
            if let Some(old_parent) = &existing.record.parent_continuation_id {
                inner.dec_parent_child(old_parent);
            }
        }

        if let Some(parent_id) = &record.parent_continuation_id
            && inner.entries.contains_key(parent_id)
        {
            *inner.active_children.entry(parent_id.clone()).or_insert(0) += 1;
        }
        inner.next_revision = inner.next_revision.wrapping_add(1);
        let access_tick = inner.alloc_tick();
        inner.total_bytes = inner.total_bytes.saturating_add(estimated_bytes);
        inner.index_prefix(&record);
        inner
            .lru
            .insert((access_tick, record.continuation_id.clone()));
        inner.entries.insert(
            record.continuation_id.clone(),
            ContinuationEntry {
                record: Arc::clone(&record),
                estimated_bytes,
                access_tick,
            },
        );
        Ok(record)
    }

    /// Fetch a continuation record and refresh its LRU recency.
    pub fn get(&self, id: &str) -> Option<Arc<ContinuationRecord>> {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let tick = inner.alloc_tick();
        let (old_tick, record) = {
            let entry = inner.entries.get_mut(id)?;
            let old_tick = entry.access_tick;
            entry.access_tick = tick;
            (old_tick, Arc::clone(&entry.record))
        };
        inner.lru.remove(&(old_tick, id.to_owned()));
        inner.lru.insert((tick, id.to_owned()));
        Some(record)
    }

    /// Inspect a continuation record without altering LRU order.
    pub fn peek(&self, id: &str) -> Option<Arc<ContinuationRecord>> {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner.entries.get(id).map(|e| Arc::clone(&e.record))
    }

    /// Pin an existing continuation so LRU eviction cannot reclaim it while a live
    /// session depends on it.
    pub fn pin(&self, id: &str) -> Result<()> {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if !inner.entries.contains_key(id) {
            return Err(Error::not_found(format!("unknown continuation {id:?}")));
        }
        *inner.pins.entry(id.to_owned()).or_insert(0) += 1;
        Ok(())
    }

    /// Release one active session pin on a continuation.
    pub fn unpin(&self, id: &str) {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(count) = inner.pins.get_mut(id) {
            *count = count.saturating_sub(1);
            if *count == 0 {
                inner.pins.remove(id);
            }
        }
    }

    pub fn active_children(&self, id: &str) -> usize {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner.active_children.get(id).copied().unwrap_or(0)
    }

    pub fn pin_count(&self, id: &str) -> usize {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner.pins.get(id).copied().unwrap_or(0)
    }

    /// Delete a continuation record if it has no live child forks or active session pins.
    pub fn delete(&self, id: &str) -> Result<Option<Arc<ContinuationRecord>>> {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if inner.is_protected(id) {
            return Err(Error::state(format!(
                "cannot delete continuation {id:?} while pinned or referenced by active child forks"
            )));
        }
        if let Some(removed) = inner.entries.remove(id) {
            inner.lru.remove(&(removed.access_tick, id.to_owned()));
            inner.total_bytes = inner.total_bytes.saturating_sub(removed.estimated_bytes);
            inner.unindex_prefix(&removed.record);
            if let Some(parent_id) = &removed.record.parent_continuation_id {
                inner.dec_parent_child(parent_id);
            }
            Ok(Some(removed.record))
        } else {
            Ok(None)
        }
    }

    /// O(1) secondary lookup returning all settled continuation records indexed at
    /// `(prefix_key, header_fingerprint)`, ordered from newest revision to oldest.
    pub fn find_by_prefix(
        &self,
        prefix_key: PrefixKey,
        header_fingerprint: [u8; 32],
    ) -> Vec<Arc<ContinuationRecord>> {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let Some(ids) = inner.by_prefix.get(&(prefix_key, header_fingerprint)) else {
            return Vec::new();
        };
        let mut out: Vec<Arc<ContinuationRecord>> = ids
            .iter()
            .filter_map(|id| inner.entries.get(id).map(|e| Arc::clone(&e.record)))
            .collect();
        out.sort_by(|a, b| b.revision.cmp(&a.revision));
        out
    }

    /// O(1) secondary lookup returning all settled continuation records whose input
    /// `(header_fingerprint, prompt_tokens, conditioning)` matches the supplied prompt
    /// (including turns that produced non-empty `generated_tokens`), newest revision first.
    pub fn find_by_prompt(
        &self,
        header: &ContinuationHeader,
        prompt_tokens: &[u32],
        conditioning: &[ConditioningEvent],
    ) -> Vec<Arc<ContinuationRecord>> {
        let pd = compute_prompt_digest(header.prefix_fingerprint, prompt_tokens, conditioning);
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let Some(ids) = inner.by_prompt_digest.get(&pd) else {
            return Vec::new();
        };
        let mut out: Vec<Arc<ContinuationRecord>> = ids
            .iter()
            .filter_map(|id| inner.entries.get(id).map(|e| Arc::clone(&e.record)))
            .filter(|rec| {
                rec.prompt_tokens.as_slice() == prompt_tokens
                    && rec.conditioning.as_slice() == conditioning
                    && rec.header.matches_prefix_header(header)
            })
            .collect();
        out.sort_by(|a, b| b.revision.cmp(&a.revision));
        out
    }

    pub fn len(&self) -> usize {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .entries
            .len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn total_bytes(&self) -> usize {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .total_bytes
    }

    /// Return the ancestor lineage chain from root to `id` (`[root, ..., id]`), guarded
    /// against cycles. Returns empty if `id` is not present.
    pub fn lineage(&self, id: &str) -> Vec<Arc<ContinuationRecord>> {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let mut chain = Vec::new();
        let mut seen = HashSet::new();
        let mut cursor = Some(id.to_owned());
        while let Some(curr) = cursor {
            if !seen.insert(curr.clone()) {
                break;
            }
            let Some(entry) = inner.entries.get(&curr) else {
                break;
            };
            let parent = entry.record.parent_continuation_id.clone();
            chain.push(Arc::clone(&entry.record));
            cursor = parent;
        }
        chain.reverse();
        chain
    }

    /// Return all direct child continuations referencing `parent_id`, sorted by ID.
    pub fn children_of(&self, parent_id: &str) -> Vec<Arc<ContinuationRecord>> {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let mut children: Vec<Arc<ContinuationRecord>> = inner
            .entries
            .values()
            .filter(|e| e.record.parent_continuation_id.as_deref() == Some(parent_id))
            .map(|e| Arc::clone(&e.record))
            .collect();
        children.sort_by(|a, b| a.continuation_id.cmp(&b.continuation_id));
        children
    }

    /// Find the deepest lowest common ancestor (LCA) shared by continuations `id_a` and `id_b`.
    pub fn find_common_ancestor(&self, id_a: &str, id_b: &str) -> Option<Arc<ContinuationRecord>> {
        let lin_a = self.lineage(id_a);
        let lin_b = self.lineage(id_b);
        if lin_a.is_empty() || lin_b.is_empty() {
            return None;
        }
        let anc_a: HashSet<&str> = lin_a
            .iter()
            .map(|r| r.continuation_id.as_str())
            .collect();
        lin_b
            .into_iter()
            .rev()
            .find(|r| anc_a.contains(r.continuation_id.as_str()))
    }

    /// Atomically persist all continuation records and their LRU ordering / revision state
    /// into a CRC32-verified binary snapshot file (`.tmp` + `sync_data` + `rename`).
    pub fn save_snapshot(&self, path: &Path) -> Result<usize> {
        let (next_revision, ordered_records) = {
            let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            let mut recs: Vec<Arc<ContinuationRecord>> = Vec::with_capacity(inner.entries.len());
            for (_, id) in &inner.lru {
                if let Some(entry) = inner.entries.get(id) {
                    recs.push(Arc::clone(&entry.record));
                }
            }
            (inner.next_revision, recs)
        };
        let count = u32::try_from(ordered_records.len())
            .map_err(|_| Error::capacity("too many continuations to serialize"))?;
        let mut buf = Vec::with_capacity(28 + ordered_records.len() * 128);
        buf.extend_from_slice(CONTINUATION_SNAPSHOT_MAGIC);
        buf.extend_from_slice(&CONTINUATION_SNAPSHOT_VERSION.to_le_bytes());
        buf.extend_from_slice(&next_revision.to_le_bytes());
        buf.extend_from_slice(&count.to_le_bytes());
        for rec in &ordered_records {
            encode_str(&mut buf, &rec.continuation_id)?;
            encode_opt_str(&mut buf, rec.parent_continuation_id.as_deref())?;
            encode_str(&mut buf, &rec.header.model_id)?;
            buf.extend_from_slice(&rec.header.prefix_fingerprint);
            let param_count = u32::try_from(rec.header.core_parameters.len())
                .map_err(|_| Error::capacity("too many core parameters"))?;
            buf.extend_from_slice(&param_count.to_le_bytes());
            for (k, v) in &rec.header.core_parameters {
                encode_str(&mut buf, k)?;
                buf.extend_from_slice(&canonical_f32_param(*v).to_bits().to_le_bytes());
            }
            encode_opt_str(&mut buf, rec.header.cache_salt.as_deref())?;
            let policy_byte = match rec.header.write_policy {
                PrefixCacheWritePolicy::Default => 0u8,
                PrefixCacheWritePolicy::GpuOnly => 1u8,
                PrefixCacheWritePolicy::NoStore => 2u8,
            };
            buf.push(policy_byte);
            buf.extend_from_slice(&rec.consumed_tokens.to_le_bytes());
            buf.extend_from_slice(&rec.prefix_key.consumed_tokens.to_le_bytes());
            buf.extend_from_slice(&rec.prefix_key.digest);
            let prompt_len = u32::try_from(rec.prompt_tokens.len())
                .map_err(|_| Error::capacity("prompt tokens exceed u32"))?;
            buf.extend_from_slice(&prompt_len.to_le_bytes());
            for &t in rec.prompt_tokens.iter() {
                buf.extend_from_slice(&t.to_le_bytes());
            }
            let gen_len = u32::try_from(rec.generated_tokens.len())
                .map_err(|_| Error::capacity("generated tokens exceed u32"))?;
            buf.extend_from_slice(&gen_len.to_le_bytes());
            for &t in rec.generated_tokens.iter() {
                buf.extend_from_slice(&t.to_le_bytes());
            }
            let cond_len = u32::try_from(rec.conditioning.len())
                .map_err(|_| Error::capacity("conditioning events exceed u32"))?;
            buf.extend_from_slice(&cond_len.to_le_bytes());
            for ev in rec.conditioning.iter() {
                buf.extend_from_slice(&ev.position.to_le_bytes());
                buf.extend_from_slice(&ev.identity);
            }
            buf.extend_from_slice(&(rec.prefix_boundary_tokens as u64).to_le_bytes());
            buf.extend_from_slice(&rec.created_unix_ms.to_le_bytes());
            buf.extend_from_slice(&rec.revision.to_le_bytes());
        }
        let crc = crc32fast::hash(&buf);
        buf.extend_from_slice(&crc.to_le_bytes());

        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
        {
            fs::create_dir_all(parent)?;
        }
        let tmp_name = format!(
            ".{}.tmp.{}.{}",
            path.file_name()
                .and_then(|n| n.to_str())
                .unwrap_or("continuations"),
            std::process::id(),
            now_unix_ms()
        );
        let tmp_path = path.with_file_name(tmp_name);
        let write_res = (|| -> Result<()> {
            let mut f = File::create(&tmp_path)?;
            f.write_all(&buf)?;
            f.sync_data()?;
            fs::rename(&tmp_path, path)?;
            Ok(())
        })();
        if write_res.is_err() {
            let _ = fs::remove_file(&tmp_path);
        }
        write_res?;
        Ok(ordered_records.len())
    }

    /// Load and verify a CRC32-authenticated continuation snapshot created by
    /// [`Self::save_snapshot`]. Fails closed with `Error::Checksum(ChecksumDomain::Stored)`
    /// on any bit-level corruption or truncation. Volatile GPU `checkpoint_id` handles are
    /// cleared on load while `prefix_key` seamlessly resumes against recovered host/disk tiers.
    pub fn load_snapshot(&self, path: &Path) -> Result<usize> {
        let bytes = fs::read(path)?;
        if bytes.len() < 28 {
            return Err(Error::Checksum(ChecksumDomain::Stored));
        }
        let (body, trailer) = bytes.split_at(bytes.len() - 4);
        let expected_crc = u32::from_le_bytes(trailer.try_into().unwrap());
        if crc32fast::hash(body) != expected_crc {
            return Err(Error::Checksum(ChecksumDomain::Stored));
        }
        let mut rd = SnapshotReader::new(body);
        let magic = rd.read_bytes(8)?;
        if magic != CONTINUATION_SNAPSHOT_MAGIC {
            return Err(Error::invalid("invalid continuation snapshot magic"));
        }
        let version = rd.read_u32()?;
        if version != CONTINUATION_SNAPSHOT_VERSION {
            return Err(Error::invalid(format!(
                "unsupported continuation snapshot version {version}"
            )));
        }
        let loaded_next_rev = rd.read_u64()?;
        let count = rd.read_u32()? as usize;

        let mut records: Vec<Arc<ContinuationRecord>> = Vec::with_capacity(count.min(4096));
        let mut seen_ids = HashSet::new();
        let mut max_rev = 0u64;
        for _ in 0..count {
            let continuation_id = rd.read_string()?;
            validate_continuation_id(&continuation_id)?;
            if !seen_ids.insert(continuation_id.clone()) {
                return Err(Error::invalid("duplicate continuation ID in snapshot"));
            }
            let parent_continuation_id = rd.read_opt_string()?;
            if let Some(pid) = &parent_continuation_id {
                validate_continuation_id(pid)?;
                if pid == &continuation_id {
                    return Err(Error::invalid("self-parent cycle in continuation snapshot"));
                }
            }
            let model_id = rd.read_string()?;
            let prefix_fingerprint: [u8; 32] = rd.read_bytes(32)?.try_into().unwrap();
            let param_count = rd.read_u32()? as usize;
            let mut core_parameters = Vec::with_capacity(param_count.min(256));
            for _ in 0..param_count {
                let k = rd.read_string()?;
                let v = canonical_f32_param(f32::from_bits(rd.read_u32()?));
                core_parameters.push((k, v));
            }
            let cache_salt = rd.read_opt_string()?;
            let write_policy = match rd.read_u8()? {
                0 => PrefixCacheWritePolicy::Default,
                1 => PrefixCacheWritePolicy::GpuOnly,
                2 => PrefixCacheWritePolicy::NoStore,
                other => {
                    return Err(Error::invalid(format!(
                        "invalid write policy discriminant {other} in continuation snapshot"
                    )));
                }
            };
            let header = ContinuationHeader {
                model_id,
                prefix_fingerprint,
                core_parameters,
                cache_salt,
                write_policy,
            };
            let consumed_tokens = rd.read_u64()?;
            let pk_tokens = rd.read_u64()?;
            let pk_digest: [u8; 16] = rd.read_bytes(16)?.try_into().unwrap();
            let prefix_key = PrefixKey {
                consumed_tokens: pk_tokens,
                digest: pk_digest,
            };
            let prompt_len = rd.read_u32()? as usize;
            let mut prompt_tokens = Vec::with_capacity(prompt_len.min(65536));
            for _ in 0..prompt_len {
                prompt_tokens.push(rd.read_u32()?);
            }
            let gen_len = rd.read_u32()? as usize;
            let mut generated_tokens = Vec::with_capacity(gen_len.min(65536));
            for _ in 0..gen_len {
                generated_tokens.push(rd.read_u32()?);
            }
            let cond_len = rd.read_u32()? as usize;
            let mut conditioning = Vec::with_capacity(cond_len.min(1024));
            for _ in 0..cond_len {
                let position = rd.read_u64()?;
                let identity: [u8; 32] = rd.read_bytes(32)?.try_into().unwrap();
                conditioning.push(ConditioningEvent { position, identity });
            }
            let prefix_boundary_tokens = usize::try_from(rd.read_u64()?)
                .map_err(|_| Error::invalid("prefix boundary exceeds usize"))?;
            let created_unix_ms = rd.read_u64()?;
            let revision = rd.read_u64()?;
            max_rev = max_rev.max(revision);
            records.push(Arc::new(ContinuationRecord {
                continuation_id,
                parent_continuation_id,
                header,
                consumed_tokens,
                prefix_key,
                checkpoint_id: None,
                prompt_tokens: Arc::new(prompt_tokens),
                generated_tokens: Arc::new(generated_tokens),
                conditioning: Arc::new(conditioning),
                prefix_boundary_tokens,
                created_unix_ms,
                revision,
            }));
        }
        if !rd.is_eof() {
            return Err(Error::invalid("trailing unparsed bytes in continuation snapshot"));
        }

        // Verify lineage graph across loaded records is strictly acyclic.
        let parent_map: HashMap<&str, Option<&str>> = records
            .iter()
            .map(|r| {
                (
                    r.continuation_id.as_str(),
                    r.parent_continuation_id.as_deref(),
                )
            })
            .collect();
        for rec in &records {
            let mut seen = HashSet::new();
            let mut cursor = Some(rec.continuation_id.as_str());
            while let Some(curr) = cursor {
                if !seen.insert(curr) {
                    return Err(Error::invalid(
                        "cycle detected in loaded continuation snapshot lineage",
                    ));
                }
                cursor = parent_map.get(curr).copied().flatten();
            }
        }

        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if !inner.pins.is_empty() {
            return Err(Error::state(
                "cannot load continuation snapshot while live sessions hold continuation pins",
            ));
        }
        let total_bytes: usize = records
            .iter()
            .map(|r| estimate_continuation_bytes(r))
            .sum();
        if records.len() > inner.max_entries || total_bytes > inner.max_bytes {
            return Err(Error::capacity(
                "continuation snapshot exceeds store entry or byte limits",
            ));
        }

        let loaded_count = records.len();
        inner.entries.clear();
        inner.by_prefix.clear();
        inner.by_prompt_digest.clear();
        inner.lru.clear();
        inner.active_children.clear();
        inner.total_bytes = 0;
        inner.next_tick = 1;
        inner.next_revision = loaded_next_rev.max(max_rev.saturating_add(1)).max(1);

        let present_ids: HashSet<String> = records
            .iter()
            .map(|r| r.continuation_id.clone())
            .collect();
        for rec in records {
            let est = estimate_continuation_bytes(&rec);
            let tick = inner.alloc_tick();
            if let Some(pid) = &rec.parent_continuation_id
                && present_ids.contains(pid)
            {
                *inner.active_children.entry(pid.clone()).or_insert(0) += 1;
            }
            inner.total_bytes = inner.total_bytes.saturating_add(est);
            inner.index_prefix(&rec);
            inner.lru.insert((tick, rec.continuation_id.clone()));
            inner.entries.insert(
                rec.continuation_id.clone(),
                ContinuationEntry {
                    record: rec,
                    estimated_bytes: est,
                    access_tick: tick,
                },
            );
        }
        Ok(loaded_count)
    }
}

fn encode_str(buf: &mut Vec<u8>, s: &str) -> Result<()> {
    let len = u32::try_from(s.len()).map_err(|_| Error::capacity("string exceeds u32 length"))?;
    buf.extend_from_slice(&len.to_le_bytes());
    buf.extend_from_slice(s.as_bytes());
    Ok(())
}

fn encode_opt_str(buf: &mut Vec<u8>, s: Option<&str>) -> Result<()> {
    match s {
        Some(val) => {
            buf.push(1u8);
            encode_str(buf, val)
        }
        None => {
            buf.push(0u8);
            Ok(())
        }
    }
}

struct SnapshotReader<'a> {
    data: &'a [u8],
    pos: usize,
}

impl<'a> SnapshotReader<'a> {
    fn new(data: &'a [u8]) -> Self {
        Self { data, pos: 0 }
    }

    fn is_eof(&self) -> bool {
        self.pos == self.data.len()
    }

    fn read_bytes(&mut self, len: usize) -> Result<&'a [u8]> {
        let end = self
            .pos
            .checked_add(len)
            .ok_or_else(|| Error::invalid("continuation snapshot offset overflow"))?;
        if end > self.data.len() {
            return Err(Error::invalid("unexpected EOF in continuation snapshot"));
        }
        let slice = &self.data[self.pos..end];
        self.pos = end;
        Ok(slice)
    }

    fn read_u8(&mut self) -> Result<u8> {
        Ok(self.read_bytes(1)?[0])
    }

    fn read_u32(&mut self) -> Result<u32> {
        Ok(u32::from_le_bytes(self.read_bytes(4)?.try_into().unwrap()))
    }

    fn read_u64(&mut self) -> Result<u64> {
        Ok(u64::from_le_bytes(self.read_bytes(8)?.try_into().unwrap()))
    }

    fn read_string(&mut self) -> Result<String> {
        let len = self.read_u32()? as usize;
        let raw = self.read_bytes(len)?;
        std::str::from_utf8(raw)
            .map(str::to_owned)
            .map_err(|_| Error::invalid("invalid UTF-8 string in continuation snapshot"))
    }

    fn read_opt_string(&mut self) -> Result<Option<String>> {
        match self.read_u8()? {
            0 => Ok(None),
            1 => Ok(Some(self.read_string()?)),
            other => Err(Error::invalid(format!(
                "invalid option tag {other} in continuation snapshot"
            ))),
        }
    }
}

fn now_unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .min(u128::from(u64::MAX)) as u64
}

fn estimate_continuation_bytes(record: &ContinuationRecord) -> usize {
    std::mem::size_of::<ContinuationRecord>()
        + record.continuation_id.len()
        + record
            .parent_continuation_id
            .as_ref()
            .map_or(0, String::len)
        + record.header.model_id.len()
        + record.header.cache_salt.as_ref().map_or(0, String::len)
        + record
            .header
            .core_parameters
            .iter()
            .map(|(k, _)| k.len() + 4)
            .sum::<usize>()
        + record.prompt_tokens.len() * std::mem::size_of::<u32>()
        + record.generated_tokens.len() * std::mem::size_of::<u32>()
        + record.conditioning.len() * std::mem::size_of::<ConditioningEvent>()
}

// ============================================================================
// Single-Flight Anti-Duplicate-Work Bridge
// ============================================================================

/// Outcome of acquiring a single-flight prefill slot.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PrefillDecision {
    /// This session owns the prefill execution and must publish the target checkpoint.
    Leader { flight_id: FlightId },
    /// Another session is already prefilling this exact context; await its settlement.
    Follower {
        flight_id: FlightId,
        leader: SessionId,
    },
    /// Session executes independently (e.g. `NoStore` policy with no active leader or 1-token prompt).
    Independent,
}

/// Outcome of settling a completed prefill leader flight.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PrefillSettlement {
    pub flight_id: FlightId,
    pub key: FlightKey,
    pub checkpoint: CheckpointId,
    pub followers: Vec<SessionId>,
}

/// Outcome of aborting a session that may participate in a prefill flight.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PrefillFailover {
    None,
    FollowerRemoved {
        flight_id: FlightId,
    },
    LeaderPromoted {
        flight_id: FlightId,
        key: FlightKey,
        new_leader: SessionId,
        remaining_followers: usize,
    },
    FlightDissolved {
        flight_id: FlightId,
        key: FlightKey,
        released_followers: Vec<SessionId>,
    },
}

struct PrefillFlight {
    id: FlightId,
    key: FlightKey,
    leader: SessionId,
    followers: VecDeque<(SessionId, PrefixCacheWritePolicy)>,
    is_trunk: bool,
}

/// Single-flight host-to-GPU inbound restore ticket shared across concurrent sessions
/// requesting the same host/disk prefix (`helios/src/scheduler.rs::Ticket`).
#[derive(Clone, Debug)]
pub struct InboundFlight {
    pub key: PrefixKey,
    pub parent: Option<CheckpointId>,
    pub pages: Vec<PageId>,
    pub snapshot: SnapshotId,
    pub history: PrefixHistory,
    pub waiters: Vec<(SessionId, bool)>,
    pub demand_epoch: u64,
    pub role: RetentionRole,
    pub preserve_boundary: bool,
    pub estimated_restore_ns: Option<u64>,
}

/// Coordinates exact-prompt prefill fan-out deduplication, shared-trunk prefix
/// coalescing across diverging sibling agents, and single-flight inbound host restores
/// so concurrent agents never perform duplicate or triple compute/DMA for shared context.
#[derive(Default)]
pub struct SingleFlightCoordinator {
    next_flight_id: u64,
    prefill_by_key: HashMap<FlightKey, FlightId>,
    prefill_flights: HashMap<FlightId, PrefillFlight>,
    session_prefill: HashMap<SessionId, Vec<FlightId>>,
    inbound_flights: HashMap<PrefixKey, InboundFlight>,
    session_inbound: HashMap<SessionId, PrefixKey>,
    prefill_dedup_hits: u64,
    trunk_dedup_hits: u64,
    inbound_dedup_hits: u64,
    leader_failovers: u64,
}

impl SingleFlightCoordinator {
    pub fn new() -> Self {
        Self {
            next_flight_id: 1,
            ..Self::default()
        }
    }

    fn bind_session_flight(&mut self, session: SessionId, flight_id: FlightId) {
        let list = self.session_prefill.entry(session).or_default();
        if !list.contains(&flight_id) {
            list.push(flight_id);
        }
    }

    fn unbind_session_flight(&mut self, session: SessionId, flight_id: FlightId) {
        if let Some(list) = self.session_prefill.get_mut(&session) {
            list.retain(|&id| id != flight_id);
            if list.is_empty() {
                self.session_prefill.remove(&session);
            }
        }
    }

    pub fn has_prefill_flight(&self, key: &FlightKey) -> Option<FlightId> {
        self.prefill_by_key.get(key).copied()
    }

    /// Join an existing prefill (or shared-trunk) flight if one is active for `key`.
    pub fn join_existing_prefill(
        &mut self,
        key: &FlightKey,
        session: SessionId,
        policy: PrefixCacheWritePolicy,
    ) -> Option<(FlightId, SessionId)> {
        let flight_id = *self.prefill_by_key.get(key)?;
        let (leader, is_trunk, already_member) = {
            let flight = self.prefill_flights.get(&flight_id)?;
            let member = flight.leader == session
                || flight.followers.iter().any(|&(s, _)| s == session);
            (flight.leader, flight.is_trunk, member)
        };
        if already_member {
            return Some((flight_id, leader));
        }
        self.prefill_flights
            .get_mut(&flight_id)
            .unwrap()
            .followers
            .push_back((session, policy));
        self.bind_session_flight(session, flight_id);
        self.prefill_dedup_hits += 1;
        if is_trunk {
            self.trunk_dedup_hits += 1;
        }
        Some((flight_id, leader))
    }

    /// Register a shared-trunk prefix flight (e.g. a large cold system prompt + tools
    /// trunk) so concurrent diverging sibling sessions sharing that prefix coalesce onto
    /// this leader's trunk capture instead of recomputing the trunk in parallel.
    pub fn register_trunk_prefill(
        &mut self,
        key: FlightKey,
        session: SessionId,
        policy: PrefixCacheWritePolicy,
    ) -> Option<FlightId> {
        if !policy.allows_gpu_checkpoints()
            || key.prefix.consumed_tokens < 2
            || self.prefill_by_key.contains_key(&key)
        {
            return None;
        }
        let flight_id = FlightId(self.next_flight_id.max(1));
        self.next_flight_id = flight_id.0 + 1;
        self.prefill_by_key.insert(key, flight_id);
        self.prefill_flights.insert(
            flight_id,
            PrefillFlight {
                id: flight_id,
                key,
                leader: session,
                followers: VecDeque::new(),
                is_trunk: true,
            },
        );
        self.bind_session_flight(session, flight_id);
        Some(flight_id)
    }

    /// Probe `explicit_boundary` and aligned 64-token prefix boundaries strictly between
    /// `(min_tokens_exclusive, max_tokens_exclusive)` for an active trunk flight, joining
    /// the deepest matching flight as a follower.
    #[allow(clippy::too_many_arguments)]
    pub fn join_matching_trunk(
        &mut self,
        history: &PrefixHistory,
        header_fingerprint: [u8; 32],
        min_tokens_exclusive: u64,
        max_tokens_exclusive: u64,
        explicit_boundary: Option<usize>,
        session: SessionId,
        policy: PrefixCacheWritePolicy,
    ) -> Option<(FlightId, SessionId, u64)> {
        if self.prefill_by_key.is_empty() || max_tokens_exclusive <= min_tokens_exclusive + 1 {
            return None;
        }
        // Check explicit shared trunk boundary first, then deepest aligned 64-token boundaries.
        let mut candidates: Vec<PrefixKey> = Vec::new();
        if let Some(b) = explicit_boundary {
            let b_u64 = b as u64;
            if b_u64 > min_tokens_exclusive
                && b_u64 < max_tokens_exclusive
                && let Some(k) = history.key_at(b_u64)
            {
                candidates.push(k);
            }
        }
        for &boundary in history.aligned_boundaries().iter().rev() {
            if boundary.consumed_tokens <= min_tokens_exclusive {
                break;
            }
            if boundary.consumed_tokens < max_tokens_exclusive
                && !candidates.contains(&boundary)
            {
                candidates.push(boundary);
            }
        }
        candidates.sort_unstable_by(|a, b| b.consumed_tokens.cmp(&a.consumed_tokens));
        for prefix in candidates {
            let key = FlightKey {
                prefix,
                header_fingerprint,
            };
            if let Some((flight_id, leader)) = self.join_existing_prefill(&key, session, policy) {
                if leader != session {
                    return Some((flight_id, leader, prefix.consumed_tokens));
                }
            }
        }
        None
    }

    /// Acquire a prefill slot for `key`: joins an existing flight as a follower, elects
    /// this session as leader when `policy.allows_gpu_checkpoints()` and `prompt_tokens >= 2`,
    /// or returns `Independent`.
    pub fn acquire_prefill(
        &mut self,
        key: FlightKey,
        session: SessionId,
        policy: PrefixCacheWritePolicy,
        prompt_tokens: usize,
    ) -> PrefillDecision {
        if let Some((flight_id, leader)) = self.join_existing_prefill(&key, session, policy) {
            return if leader == session {
                PrefillDecision::Leader { flight_id }
            } else {
                PrefillDecision::Follower { flight_id, leader }
            };
        }
        if !policy.allows_gpu_checkpoints() || prompt_tokens < 2 {
            return PrefillDecision::Independent;
        }
        let flight_id = FlightId(self.next_flight_id.max(1));
        self.next_flight_id = flight_id.0 + 1;
        self.prefill_by_key.insert(key, flight_id);
        self.prefill_flights.insert(
            flight_id,
            PrefillFlight {
                id: flight_id,
                key,
                leader: session,
                followers: VecDeque::new(),
                is_trunk: false,
            },
        );
        self.bind_session_flight(session, flight_id);
        PrefillDecision::Leader { flight_id }
    }

    /// Complete a prefill or trunk flight once its leader publishes `checkpoint`, returning
    /// every waiting follower session to restore directly from `checkpoint`.
    pub fn settle_prefill(
        &mut self,
        flight_id: FlightId,
        checkpoint: CheckpointId,
    ) -> Result<PrefillSettlement> {
        let flight = self
            .prefill_flights
            .remove(&flight_id)
            .ok_or_else(|| Error::not_found(format!("unknown prefill flight {}", flight_id.0)))?;
        self.prefill_by_key.remove(&flight.key);
        self.unbind_session_flight(flight.leader, flight_id);
        let mut followers = Vec::with_capacity(flight.followers.len());
        for (s, _) in flight.followers {
            self.unbind_session_flight(s, flight_id);
            followers.push(s);
        }
        Ok(PrefillSettlement {
            flight_id: flight.id,
            key: flight.key,
            checkpoint,
            followers,
        })
    }

    /// Remove `session` from EVERY active prefill or trunk flight it participates in.
    /// For any flight led by `session`, automatically promotes the first eligible follower
    /// (or dissolves cleanly) so siblings never deadlock.
    pub fn abort_prefill_session_all(&mut self, session: SessionId) -> Vec<PrefillFailover> {
        let Some(flight_ids) = self.session_prefill.remove(&session) else {
            return Vec::new();
        };
        let mut outcomes = Vec::with_capacity(flight_ids.len());
        for flight_id in flight_ids {
            let Some(mut flight) = self.prefill_flights.remove(&flight_id) else {
                continue;
            };
            if flight.leader != session {
                flight.followers.retain(|&(s, _)| s != session);
                self.prefill_flights.insert(flight_id, flight);
                outcomes.push(PrefillFailover::FollowerRemoved { flight_id });
                continue;
            }
            if let Some(pos) = flight
                .followers
                .iter()
                .position(|&(_, policy)| policy.allows_gpu_checkpoints())
            {
                let (new_leader, _) = flight.followers.remove(pos).unwrap();
                let remaining = flight.followers.len();
                let key = flight.key;
                flight.leader = new_leader;
                self.prefill_flights.insert(flight_id, flight);
                self.leader_failovers += 1;
                outcomes.push(PrefillFailover::LeaderPromoted {
                    flight_id,
                    key,
                    new_leader,
                    remaining_followers: remaining,
                });
            } else {
                self.prefill_by_key.remove(&flight.key);
                let released: Vec<SessionId> = flight
                    .followers
                    .into_iter()
                    .map(|(s, _)| {
                        self.unbind_session_flight(s, flight_id);
                        s
                    })
                    .collect();
                outcomes.push(PrefillFailover::FlightDissolved {
                    flight_id,
                    key: flight.key,
                    released_followers: released,
                });
            }
        }
        outcomes
    }

    /// Remove `session` from its primary prefill flight (convenience wrapper over [`Self::abort_prefill_session_all`]).
    pub fn abort_prefill_session(&mut self, session: SessionId) -> PrefillFailover {
        self.abort_prefill_session_all(session)
            .into_iter()
            .next()
            .unwrap_or(PrefillFailover::None)
    }

    pub fn has_inbound_flight(&self, key: &PrefixKey) -> bool {
        self.inbound_flights.contains_key(key)
    }

    /// Join the deepest active inbound host-to-GPU restore flight whose prefix matches
    /// `history` strictly above `min_tokens_exclusive` and at or below `max_tokens_inclusive`,
    /// avoiding redundant `HostStore::lookup` calls across concurrent sibling arrivals.
    #[allow(clippy::too_many_arguments)]
    pub fn join_matching_inbound(
        &mut self,
        history: &PrefixHistory,
        min_tokens_exclusive: u64,
        max_tokens_inclusive: u64,
        session: SessionId,
        fresh: bool,
        demand_epoch: u64,
        role: RetentionRole,
        preserve_boundary: bool,
    ) -> Option<PrefixKey> {
        if self.inbound_flights.is_empty() || max_tokens_inclusive <= min_tokens_exclusive {
            return None;
        }
        let mut best: Option<PrefixKey> = None;
        for &key in self.inbound_flights.keys() {
            if key.consumed_tokens > min_tokens_exclusive
                && key.consumed_tokens <= max_tokens_inclusive
                && history.key_at(key.consumed_tokens) == Some(key)
                && best.is_none_or(|b| key.consumed_tokens > b.consumed_tokens)
            {
                best = Some(key);
            }
        }
        let chosen = best?;
        self.join_inbound_flight(
            &chosen,
            session,
            fresh,
            demand_epoch,
            role,
            preserve_boundary,
        )
        .then_some(chosen)
    }

    /// Join an active inbound host-to-GPU restore flight for `key` if present.
    pub fn join_inbound_flight(
        &mut self,
        key: &PrefixKey,
        session: SessionId,
        fresh: bool,
        demand_epoch: u64,
        role: RetentionRole,
        preserve_boundary: bool,
    ) -> bool {
        let Some(flight) = self.inbound_flights.get_mut(key) else {
            return false;
        };
        if !flight.waiters.iter().any(|&(s, _)| s == session) {
            flight.waiters.push((session, fresh));
            self.session_inbound.insert(session, *key);
            self.inbound_dedup_hits += 1;
        }
        flight.demand_epoch = flight.demand_epoch.max(demand_epoch);
        flight.role = flight.role.max(role);
        flight.preserve_boundary |= preserve_boundary;
        true
    }

    /// Register a newly started inbound restore flight.
    pub fn register_inbound_flight(&mut self, flight: InboundFlight) -> Result<()> {
        if self.inbound_flights.contains_key(&flight.key) {
            return Err(Error::state(
                "duplicate inbound restore flight registered for the same prefix key",
            ));
        }
        for &(session, _) in &flight.waiters {
            self.session_inbound.insert(session, flight.key);
        }
        self.inbound_flights.insert(flight.key, flight);
        Ok(())
    }

    /// Remove `session` from its inbound flight's waiters while keeping the in-flight
    /// DMA ticket alive until completion or rollback.
    pub fn cancel_inbound_waiter(&mut self, session: SessionId) -> Option<PrefixKey> {
        let key = self.session_inbound.remove(&session)?;
        if let Some(flight) = self.inbound_flights.get_mut(&key) {
            flight.waiters.retain(|&(s, _)| s != session);
        }
        Some(key)
    }

    /// Remove and return the inbound flight for `key` upon DMA settlement.
    pub fn take_inbound_flight(&mut self, key: &PrefixKey) -> Option<InboundFlight> {
        let flight = self.inbound_flights.remove(key)?;
        for &(s, _) in &flight.waiters {
            self.session_inbound.remove(&s);
        }
        Some(flight)
    }

    pub fn prefill_flight_count(&self) -> usize {
        self.prefill_flights.len()
    }

    pub fn trunk_flight_count(&self) -> usize {
        self.prefill_flights.values().filter(|f| f.is_trunk).count()
    }

    pub fn inbound_flight_count(&self) -> usize {
        self.inbound_flights.len()
    }

    pub fn inbound_reserved_pages(&self) -> usize {
        self.inbound_flights.values().map(|f| f.pages.len()).sum()
    }

    pub fn prefill_dedup_hits(&self) -> u64 {
        self.prefill_dedup_hits
    }

    pub fn trunk_dedup_hits(&self) -> u64 {
        self.trunk_dedup_hits
    }

    pub fn inbound_dedup_hits(&self) -> u64 {
        self.inbound_dedup_hits
    }

    pub fn leader_failovers(&self) -> u64 {
        self.leader_failovers
    }
}

// ============================================================================
// Unified KvCacheEngine Orchestrator
// ============================================================================

/// Admission request for a new or continued agent session.
#[derive(Clone, Debug)]
pub struct SessionRequest {
    pub parent_continuation_id: Option<String>,
    /// Optional optimistic CAS revision guard on `parent_continuation_id`: fails closed
    /// with `Error::State` if the parent continuation has moved to a different revision.
    pub expected_parent_revision: Option<u64>,
    /// Optional shared-trunk prefix length (e.g. system prompt + tools / shared repo context)
    /// enabling cross-request shared-trunk coalescing across diverging sibling agents.
    pub shared_prefix_tokens: Option<usize>,
    pub header: ContinuationHeader,
    pub tokens: Vec<u32>,
    pub conditioning: Vec<ConditioningEvent>,
    pub role: RetentionRole,
    pub preserve_boundary: bool,
    /// When `true`, matches Helios/vLLM autoregressive decode-logit admission semantics by
    /// clamping GPU and HostStore prefix hits strictly below `tokens.len()` so at least one
    /// uncached tail token remains to produce first-token logits. Default: `false` (allows
    /// exact full-prompt GPU and HostStore hits).
    pub require_uncached_tail_token: bool,
}

impl SessionRequest {
    /// Construct a fresh [`SessionRequest`] with sensible defaults (`Anchor` role, no parent).
    pub fn new(header: ContinuationHeader, tokens: Vec<u32>) -> Self {
        Self {
            parent_continuation_id: None,
            expected_parent_revision: None,
            shared_prefix_tokens: None,
            header,
            tokens,
            conditioning: Vec::new(),
            role: RetentionRole::Anchor,
            preserve_boundary: false,
            require_uncached_tail_token: false,
        }
    }

    pub fn with_require_uncached_tail_token(mut self, require: bool) -> Self {
        self.require_uncached_tail_token = require;
        self
    }

    pub fn with_parent(mut self, continuation_id: impl Into<String>) -> Self {
        self.parent_continuation_id = Some(continuation_id.into());
        self
    }

    pub fn with_expected_revision(mut self, revision: u64) -> Self {
        self.expected_parent_revision = Some(revision);
        self
    }

    pub fn with_shared_prefix_tokens(mut self, tokens: usize) -> Self {
        self.shared_prefix_tokens = Some(tokens);
        self
    }

    pub fn with_conditioning(mut self, conditioning: Vec<ConditioningEvent>) -> Self {
        self.conditioning = conditioning;
        self
    }

    pub fn with_role(mut self, role: RetentionRole) -> Self {
        self.role = role;
        self
    }

    pub fn with_preserve_boundary(mut self, preserve: bool) -> Self {
        self.preserve_boundary = preserve;
        self
    }
}

/// Decision returned by [`KvCacheEngine::admit_session`].
#[derive(Clone, Debug, PartialEq)]
pub enum AdmissionDecision {
    /// Exact full-prompt GPU cache hit; session is pinned directly to `checkpoint`.
    GpuExactHit {
        session_id: SessionId,
        checkpoint: CheckpointId,
        pages: Vec<PageId>,
        snapshot: SnapshotId,
        reused_tokens: u64,
    },
    /// Deduplicated against an in-flight prefill leader for the identical full prompt/header.
    JoinedPrefillLeader {
        session_id: SessionId,
        flight_id: FlightId,
        leader: SessionId,
        gpu_prefix_tokens: u64,
    },
    /// Deduplicated against an in-flight **shared-trunk** leader computing a common prefix
    /// (e.g. cold system prompt + repo context) before diverging suffixes run in parallel.
    JoinedTrunkLeader {
        session_id: SessionId,
        flight_id: FlightId,
        leader: SessionId,
        trunk_tokens: u64,
        gpu_prefix_tokens: u64,
    },
    /// Deduplicated against an already in-flight host-to-GPU restore for `key`.
    JoinedInboundRestore {
        session_id: SessionId,
        key: PrefixKey,
        reused_tokens: u64,
    },
    /// Started a new single-flight host-to-GPU restore for `key`.
    StartedInboundRestore {
        session_id: SessionId,
        key: PrefixKey,
        ticket: InboundTicket,
        tier: Tier,
        estimated_seconds: f64,
    },
    /// Elected as single-flight prefill leader (optionally starting from a partial GPU hit).
    PrefillAsLeader {
        session_id: SessionId,
        flight_id: FlightId,
        gpu_checkpoint: Option<CheckpointId>,
        gpu_prefix_tokens: u64,
        gpu_pages: Vec<PageId>,
    },
    /// Isolated prefill (e.g. `NoStore` write ceiling with no active leader, or 1-token prompt).
    PrefillIsolated {
        session_id: SessionId,
        gpu_checkpoint: Option<CheckpointId>,
        gpu_prefix_tokens: u64,
        gpu_pages: Vec<PageId>,
    },
}

impl AdmissionDecision {
    pub fn session_id(&self) -> SessionId {
        match *self {
            Self::GpuExactHit { session_id, .. }
            | Self::JoinedPrefillLeader { session_id, .. }
            | Self::JoinedTrunkLeader { session_id, .. }
            | Self::JoinedInboundRestore { session_id, .. }
            | Self::StartedInboundRestore { session_id, .. }
            | Self::PrefillAsLeader { session_id, .. }
            | Self::PrefillIsolated { session_id, .. } => session_id,
        }
    }
}

/// Outcome of an incremental [`KvCacheEngine::flush_checkpoint`] call.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FlushOutcome {
    pub checkpoint: CheckpointId,
    pub ready: bool,
    pub consumed_tokens: u64,
    pub tail_pages: Vec<PageId>,
    pub snapshot: SnapshotId,
    pub pruned_side_leaves: usize,
    /// Shared-trunk followers immediately awakened by this trunk boundary flush.
    pub awakened_followers: Vec<SessionId>,
}

/// Input parameters for finalizing a completed turn via [`KvCacheEngine::settle_turn`].
#[derive(Clone, Debug)]
pub struct TurnSettlementRequest {
    pub session_id: SessionId,
    /// Optional generated tokens appended during this turn.
    pub generated_tokens: Vec<u32>,
    /// Final retention role for the turn-boundary checkpoint.
    pub role: RetentionRole,
    /// Measured prefill compute duration (nanoseconds) for GDSF eviction scoring.
    pub prefill_ns: u64,
    /// Optional fence at which the final GPU checkpoint becomes readable (defaults to current completed fence).
    pub ready_after: Option<Fence>,
    /// Optional continuation ID to persist in [`ContinuationStore`].
    pub new_continuation_id: Option<String>,
    /// Closed-message prefix boundary inside `prompt + generated` tokens (`None` defaults to full token length).
    pub prefix_boundary_tokens: Option<usize>,
    /// Whether to preserve this checkpoint boundary against single-child compaction.
    pub preserve_boundary: bool,
}

impl TurnSettlementRequest {
    /// Construct a [`TurnSettlementRequest`] with sensible defaults (`Anchor` role, zero extra tokens).
    pub fn new(session_id: SessionId) -> Self {
        Self {
            session_id,
            generated_tokens: Vec::new(),
            role: RetentionRole::Anchor,
            prefill_ns: 0,
            ready_after: None,
            new_continuation_id: None,
            prefix_boundary_tokens: None,
            preserve_boundary: false,
        }
    }

    pub fn with_generated(mut self, generated_tokens: Vec<u32>) -> Self {
        self.generated_tokens = generated_tokens;
        self
    }

    pub fn with_role(mut self, role: RetentionRole) -> Self {
        self.role = role;
        self
    }

    pub fn with_prefill_ns(mut self, prefill_ns: u64) -> Self {
        self.prefill_ns = prefill_ns;
        self
    }

    pub fn with_ready_after(mut self, fence: Fence) -> Self {
        self.ready_after = Some(fence);
        self
    }

    pub fn with_continuation_id(mut self, id: impl Into<String>) -> Self {
        self.new_continuation_id = Some(id.into());
        self
    }

    pub fn with_prefix_boundary(mut self, tokens: usize) -> Self {
        self.prefix_boundary_tokens = Some(tokens);
        self
    }

    pub fn with_preserve_boundary(mut self, preserve: bool) -> Self {
        self.preserve_boundary = preserve;
        self
    }
}

/// Immutable audit record appended to [`KvCacheEngine::settlement_ledger`] when competing
/// agent branches are reconciled into canonical finality.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReconciliationAuditEntry {
    pub sequence: u64,
    pub winner_continuation_id: String,
    pub winner_checkpoint: Option<CheckpointId>,
    pub pruned_continuations: Vec<String>,
    pub retired_pages: usize,
    pub retired_snapshots: usize,
    pub promoted_offloadable: bool,
}

/// Result returned by [`KvCacheEngine::settle_turn`].
#[derive(Clone, Debug)]
pub struct TurnSettlement {
    pub session_id: SessionId,
    pub checkpoint: Option<CheckpointId>,
    pub checkpoint_ready: bool,
    pub consumed_tokens: u64,
    pub awakened_followers: Vec<SessionId>,
    pub pruned_side_leaves: usize,
    pub offload_outcome: Option<StoreOutcome>,
    pub continuation: Option<Arc<ContinuationRecord>>,
}

/// Result returned by [`KvCacheEngine::abort_session`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AbortReport {
    pub session_id: SessionId,
    pub failover: PrefillFailover,
    pub secondary_failovers: Vec<PrefillFailover>,
    pub retired_pages: usize,
    pub retired_snapshots: usize,
}

/// Outcome of [`SessionLease::wait_until_ready`], providing zero-CPU-spin blocking
/// synchronization across concurrent threads sharing a [`SharedKvCacheEngine`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WaitOutcome {
    /// Upstream prefill, trunk, or inbound flight completed (or session was already active).
    Ready { checkpoint: Option<CheckpointId> },
    /// Upstream leader aborted or crashed; this session was automatically promoted to Leader.
    PromotedToLeader {
        flight_id: FlightId,
        trunk_tokens: Option<u64>,
        gpu_checkpoint: Option<CheckpointId>,
    },
    /// Timeout elapsed while the upstream flight is still in progress.
    TimedOut,
}

/// Outcome of [`KvCacheEngine::claim_post_wait_execution`] / [`SessionLease::claim_remaining_prefill`]
/// after waking from a shared-trunk or partial inbound-restore flight, closing post-wait
/// suffix stampedes via true multi-stage hierarchical single-flight deduplication.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PostWaitDecision {
    /// Full prompt is already resident and pinned on GPU; zero remaining prefill needed.
    ReadyExact {
        checkpoint: CheckpointId,
        consumed_tokens: u64,
    },
    /// Coalesced onto another sibling's active suffix (or deeper sub-trunk) flight; wait again.
    JoinedFlight {
        flight_id: FlightId,
        leader: SessionId,
        trunk_tokens: Option<u64>,
    },
    /// Elected as the single-flight Leader for the remaining suffix (or promoted trunk flight)
    /// starting from `checkpoint`.
    ExecuteAsLeader {
        flight_id: FlightId,
        trunk_tokens: Option<u64>,
        checkpoint: Option<CheckpointId>,
        consumed_tokens: u64,
    },
    /// Execute remaining suffix independently (e.g. `NoStore` write ceiling).
    ExecuteIsolated {
        checkpoint: Option<CheckpointId>,
        consumed_tokens: u64,
    },
}

/// Industry-standard point-in-time telemetry snapshot across all [`KvCacheEngine`] tiers.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct EngineTelemetry {
    pub gpu_cache: CacheStats,
    pub free_pages: usize,
    pub free_writable_pages: usize,
    pub allocated_kv_pages: usize,
    pub free_snapshots: usize,
    pub active_sessions: usize,
    pub active_prefill_flights: usize,
    pub active_trunk_flights: usize,
    pub active_inbound_flights: usize,
    pub gpu_exact_hits: u64,
    pub gpu_partial_hits: u64,
    pub gpu_misses: u64,
    pub gpu_hit_rate: f64,
    pub prefill_dedup_hits: u64,
    pub trunk_dedup_hits: u64,
    pub inbound_dedup_hits: u64,
    pub leader_failovers: u64,
    pub tokens_saved_gpu: u64,
    pub tokens_saved_dedup: u64,
    pub tokens_saved_host: u64,
    pub total_settled_turns: u64,
    pub total_aborted_sessions: u64,
    pub total_reaped_sessions: u64,
    pub total_side_leaves_pruned: u64,
    pub total_reconciliations: u64,
    pub compactions_forwarded: u64,
    pub host_restores_skipped_unprofitable: u64,
    pub continuations_count: usize,
    pub continuations_bytes: usize,
    pub host_store: Option<StoreStats>,
}

/// Public read-only lifecycle phase of a live session in [`SessionContextView`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SessionPhaseView {
    Active,
    WaitingPrefill(FlightId),
    WaitingInbound(PrefixKey),
}

/// Read-only observability view of a live session's context bindings and single-flight state.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SessionContextView {
    pub session_id: SessionId,
    pub phase: SessionPhaseView,
    pub parent_continuation_id: Option<String>,
    pub pinned_checkpoint: Option<CheckpointId>,
    pub pinned_tokens: u64,
    pub prompt_tokens: u64,
    pub pending_checkpoint: Option<CheckpointId>,
    pub leading_flight: Option<FlightId>,
    pub leading_trunk_flight: Option<(FlightId, u64)>,
    pub idle_duration: Duration,
}

/// Authoritative finality & invariant audit returned by [`KvCacheEngine::reconcile_and_settle`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FinalityReport {
    pub completed_fence: Fence,
    pub published_checkpoints: Vec<CheckpointId>,
    pub reclaimed_pages: usize,
    pub reclaimed_snapshots: usize,
    pub settled_inbound_ok: usize,
    pub settled_inbound_failed: usize,
    pub awakened_inbound_sessions: Vec<SessionId>,
    pub failed_inbound_sessions: Vec<SessionId>,
    pub settled_host_stores: usize,
    pub active_sessions: usize,
    pub active_prefill_flights: usize,
    pub active_inbound_flights: usize,
    pub prefill_dedup_hits: u64,
    pub inbound_dedup_hits: u64,
    pub side_leaves_pruned: u64,
    pub leaked_pages: usize,
    pub host_invariants_ok: bool,
    pub invariants_ok: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SessionPhase {
    Active,
    WaitingPrefill(FlightId),
    WaitingInbound(PrefixKey),
}

struct LiveSession {
    id: SessionId,
    parent_continuation_id: Option<String>,
    header: ContinuationHeader,
    history: PrefixHistory,
    conditioning: Vec<ConditioningEvent>,
    shared_prefix_tokens: Option<usize>,
    retain_boundary_tokens: u64,
    pinned_checkpoint: Option<CheckpointId>,
    /// Checkpoint published by a settled prefill leader at a future fence, awaiting readiness.
    pending_checkpoint: Option<CheckpointId>,
    /// Async-fence checkpoint published by this session's own `flush_checkpoint`, awaiting readiness.
    pending_own_checkpoint: Option<CheckpointId>,
    /// Flight led by this session for its full prompt (if any).
    leading_flight: Option<FlightId>,
    /// Shared-trunk prefix flight led by this session `(flight_id, trunk_tokens)` (if any).
    leading_trunk_flight: Option<(FlightId, u64)>,
    phase: SessionPhase,
    /// Intermediate flush histories eligible for eager branch pruning once superseded.
    intermediate_flushes: Vec<PrefixHistory>,
    /// Intermediate flush checkpoint IDs eligible for eager compaction/eviction once superseded.
    intermediate_flush_ids: Vec<CheckpointId>,
    demand_epoch: u64,
    last_heartbeat: Instant,
}

struct InFlightStore {
    key: PrefixKey,
}

/// Unified, hardware-agnostic KV-cache orchestrator combining GPU prefix tree,
/// aliased reservation pool, work-budgeted cut planner, VMM migration, copy gate,
/// transactional continuations, single-flight anti-duplicate bridge, and tiered host offload.
pub struct KvCacheEngine {
    identity: [u8; 32],
    page_tokens: usize,
    cache: PrefixCheckpointCache,
    pool: AliasedPagePool,
    budgeter: CheckpointBudgeter,
    notices: EvictionNoticeTracker,
    migration: KvMigrationController,
    copy_gate: Arc<CopyEngineGate>,
    continuations: ContinuationStore,
    single_flight: SingleFlightCoordinator,
    tier_ranking: TierRanking,
    host_store: Option<Box<dyn HostStore>>,
    sessions: HashMap<SessionId, LiveSession>,
    in_flight_stores: HashMap<CheckpointId, InFlightStore>,
    deferred_offloads: VecDeque<(CheckpointId, RetentionRole, u64)>,
    offered_checkpoints: HashSet<CheckpointId>,
    offered_keys: HashSet<PrefixKey>,
    next_session_id: u64,
    next_capture_owner: u64,
    completed_fence: Fence,
    total_settled_turns: u64,
    total_aborted_sessions: u64,
    total_reaped_sessions: u64,
    total_side_leaves_pruned: u64,
    compactions_forwarded: u64,
    host_restores_skipped_unprofitable: u64,
    restore_profitability_ns_per_token: Option<u64>,
    gpu_exact_hits: u64,
    gpu_partial_hits: u64,
    gpu_misses: u64,
    tokens_saved_gpu: u64,
    tokens_saved_dedup: u64,
    tokens_saved_host: u64,
    reconciliation_seq: u64,
    settlement_ledger: VecDeque<ReconciliationAuditEntry>,
}

impl KvCacheEngine {
    pub fn new(
        identity: [u8; 32],
        page_capacity: u32,
        page_tokens: usize,
        snapshot_pages: Vec<Range<u32>>,
    ) -> Result<Self> {
        let snap_cap = u32::try_from(snapshot_pages.len())
            .map_err(|_| Error::invalid("snapshot capacity exceeds u32"))?;
        let cache = PrefixCheckpointCache::new(identity, page_capacity, snap_cap, page_tokens)?;
        let pool = AliasedPagePool::new(page_capacity as usize, page_capacity as usize, snapshot_pages);
        Ok(Self {
            identity,
            page_tokens,
            cache,
            pool,
            budgeter: CheckpointBudgeter::default(),
            notices: EvictionNoticeTracker::new(4096),
            migration: KvMigrationController::new(),
            copy_gate: Arc::new(CopyEngineGate::new()),
            continuations: ContinuationStore::default(),
            single_flight: SingleFlightCoordinator::new(),
            tier_ranking: TierRanking::default(),
            host_store: None,
            sessions: HashMap::new(),
            in_flight_stores: HashMap::new(),
            deferred_offloads: VecDeque::new(),
            offered_checkpoints: HashSet::new(),
            offered_keys: HashSet::new(),
            next_session_id: 1,
            next_capture_owner: 1 << 32,
            completed_fence: Fence(0),
            total_settled_turns: 0,
            total_aborted_sessions: 0,
            total_reaped_sessions: 0,
            total_side_leaves_pruned: 0,
            compactions_forwarded: 0,
            host_restores_skipped_unprofitable: 0,
            restore_profitability_ns_per_token: None,
            gpu_exact_hits: 0,
            gpu_partial_hits: 0,
            gpu_misses: 0,
            tokens_saved_gpu: 0,
            tokens_saved_dedup: 0,
            tokens_saved_host: 0,
            reconciliation_seq: 0,
            settlement_ledger: VecDeque::new(),
        })
    }

    pub fn with_writable_limit(mut self, writable_limit: usize) -> Self {
        let cap = self.pool.page_capacity();
        let ranges = self.pool.snapshot_pages().to_vec();
        self.pool = AliasedPagePool::new(cap, writable_limit, ranges);
        self
    }

    pub fn with_pool(mut self, pool: AliasedPagePool) -> Result<Self> {
        if pool.page_capacity() != self.cache.page_capacity() as usize
            || pool.snapshot_capacity() != self.cache.snapshot_capacity() as usize
        {
            return Err(Error::invalid("pool dimensions must match cache capacities"));
        }
        self.pool = pool;
        Ok(self)
    }

    pub fn with_host_store(mut self, store: Box<dyn HostStore>) -> Self {
        self.host_store = Some(store);
        self
    }

    pub fn with_continuation_limits(mut self, max_entries: usize, max_bytes: usize) -> Self {
        self.continuations = ContinuationStore::with_limits(max_entries, max_bytes);
        self
    }

    pub fn with_budgeter(mut self, budgeter: CheckpointBudgeter) -> Self {
        self.budgeter = budgeter;
        self
    }

    pub fn with_copy_gate(mut self, gate: Arc<CopyEngineGate>) -> Self {
        self.copy_gate = gate;
        self
    }

    /// Enable the Stage-4 [`RestoreProfitability`] gate: skips slow host/disk restores whose
    /// `estimated_seconds >= 0.5 * (saved_tokens * prefill_ns_per_token * 1e-9)` so cold I/O
    /// never delays requests that GPU prefill can recompute faster.
    pub fn with_restore_profitability_ns_per_token(mut self, prefill_ns_per_token: u64) -> Self {
        self.restore_profitability_ns_per_token = Some(prefill_ns_per_token.max(1));
        self
    }

    /// Enable the Stage-4 [`RestoreProfitability`] gate using [`FALLBACK_NS_PER_TOKEN`].
    pub fn with_default_restore_profitability(self) -> Self {
        self.with_restore_profitability_ns_per_token(FALLBACK_NS_PER_TOKEN)
    }

    pub fn identity(&self) -> [u8; 32] {
        self.identity
    }

    pub fn page_tokens(&self) -> usize {
        self.page_tokens
    }

    pub fn cache(&self) -> &PrefixCheckpointCache {
        &self.cache
    }

    pub fn cache_mut(&mut self) -> &mut PrefixCheckpointCache {
        &mut self.cache
    }

    pub fn pool(&self) -> &AliasedPagePool {
        &self.pool
    }

    pub fn pool_mut(&mut self) -> &mut AliasedPagePool {
        &mut self.pool
    }

    pub fn budgeter(&self) -> &CheckpointBudgeter {
        &self.budgeter
    }

    pub fn notices(&self) -> &EvictionNoticeTracker {
        &self.notices
    }

    pub fn migration(&self) -> &KvMigrationController {
        &self.migration
    }

    pub fn migration_mut(&mut self) -> &mut KvMigrationController {
        &mut self.migration
    }

    pub fn copy_gate(&self) -> &Arc<CopyEngineGate> {
        &self.copy_gate
    }

    pub fn continuations(&self) -> &ContinuationStore {
        &self.continuations
    }

    pub fn single_flight(&self) -> &SingleFlightCoordinator {
        &self.single_flight
    }

    pub fn tier_ranking(&self) -> &TierRanking {
        &self.tier_ranking
    }

    pub fn host_store(&self) -> Option<&dyn HostStore> {
        self.host_store.as_deref()
    }

    pub fn host_store_mut(&mut self) -> Option<&mut (dyn HostStore + '_)> {
        match self.host_store.as_deref_mut() {
            Some(s) => Some(s),
            None => None,
        }
    }

    pub fn active_session_count(&self) -> usize {
        self.sessions.len()
    }

    pub fn total_settled_turns(&self) -> u64 {
        self.total_settled_turns
    }

    pub fn total_aborted_sessions(&self) -> u64 {
        self.total_aborted_sessions
    }

    pub fn total_side_leaves_pruned(&self) -> u64 {
        self.total_side_leaves_pruned
    }

    pub fn settlement_ledger(&self) -> &VecDeque<ReconciliationAuditEntry> {
        &self.settlement_ledger
    }

    /// Capture an industry-standard point-in-time [`EngineTelemetry`] snapshot across
    /// GPU cache, aliased pool, single-flight deduplication, continuations, and host store.
    pub fn telemetry(&self) -> EngineTelemetry {
        let total_lookups = self.gpu_exact_hits + self.gpu_partial_hits + self.gpu_misses;
        let gpu_hit_rate = if total_lookups == 0 {
            0.0
        } else {
            (self.gpu_exact_hits + self.gpu_partial_hits) as f64 / total_lookups as f64
        };
        EngineTelemetry {
            gpu_cache: self.cache.stats(),
            free_pages: self.pool.free_page_count(),
            free_writable_pages: self.pool.free_writable_page_count(),
            allocated_kv_pages: self.pool.allocated_kv_page_count(),
            free_snapshots: self.pool.free_snapshot_count(),
            active_sessions: self.sessions.len(),
            active_prefill_flights: self.single_flight.prefill_flight_count(),
            active_trunk_flights: self.single_flight.trunk_flight_count(),
            active_inbound_flights: self.single_flight.inbound_flight_count(),
            gpu_exact_hits: self.gpu_exact_hits,
            gpu_partial_hits: self.gpu_partial_hits,
            gpu_misses: self.gpu_misses,
            gpu_hit_rate,
            prefill_dedup_hits: self.single_flight.prefill_dedup_hits(),
            trunk_dedup_hits: self.single_flight.trunk_dedup_hits(),
            inbound_dedup_hits: self.single_flight.inbound_dedup_hits(),
            leader_failovers: self.single_flight.leader_failovers(),
            tokens_saved_gpu: self.tokens_saved_gpu,
            tokens_saved_dedup: self.tokens_saved_dedup,
            tokens_saved_host: self.tokens_saved_host,
            total_settled_turns: self.total_settled_turns,
            total_aborted_sessions: self.total_aborted_sessions,
            total_reaped_sessions: self.total_reaped_sessions,
            total_side_leaves_pruned: self.total_side_leaves_pruned,
            total_reconciliations: self.reconciliation_seq,
            compactions_forwarded: self.compactions_forwarded,
            host_restores_skipped_unprofitable: self.host_restores_skipped_unprofitable,
            continuations_count: self.continuations.len(),
            continuations_bytes: self.continuations.total_bytes(),
            host_store: self.host_store.as_ref().map(|s| s.stats()),
        }
    }

    /// Build a trimmed GPU export chain starting at `begin_tokens` (`helios/src/scheduler/sharing.rs`).
    pub fn export_chain(
        &self,
        id: CheckpointId,
        begin_tokens: u64,
        want_row: bool,
    ) -> Option<ExportChain> {
        build_export_chain(&self.cache, id, begin_tokens, want_row)
    }

    /// Read-only headroom admission check verifying whether pinning `id` for export still
    /// leaves `(need_pages, need_snapshots)` across free, retiring, and reclaimable storage.
    pub fn export_fits(&self, id: CheckpointId, need_pages: usize, need_snapshots: usize) -> bool {
        check_export_fits(&self.cache, &self.pool, id, need_pages, need_snapshots)
    }

    /// Refresh a live session's liveness heartbeat so [`Self::reap_expired_sessions`] knows it is active.
    pub fn heartbeat(&mut self, session_id: SessionId) -> Result<()> {
        let s = self
            .sessions
            .get_mut(&session_id)
            .ok_or_else(|| Error::not_found(format!("unknown session {}", session_id.0)))?;
        s.last_heartbeat = Instant::now();
        Ok(())
    }

    /// Reap every live session whose `last_heartbeat` exceeds `max_idle`, automatically
    /// triggering prefill leader failover, releasing GPU & continuation pins, and pruning
    /// uncommitted worker branches to prevent silent agent crashes from leaking VRAM or
    /// deadlocking followers.
    pub fn reap_expired_sessions(&mut self, max_idle: Duration) -> Result<Vec<AbortReport>> {
        let now = Instant::now();
        let expired: Vec<SessionId> = self
            .sessions
            .values()
            .filter(|s| now.saturating_duration_since(s.last_heartbeat) >= max_idle)
            .map(|s| s.id)
            .collect();
        let mut reports = Vec::with_capacity(expired.len());
        for sid in expired {
            if self.sessions.contains_key(&sid) {
                reports.push(self.abort_session(sid, true)?);
                self.total_reaped_sessions += 1;
            }
        }
        Ok(reports)
    }

    /// Knowledge reconciliation & divergent-branch finality:
    /// atomically promotes `winner_continuation_id`'s branch (upgrading `GpuOnly -> Default`
    /// offloadable + `RetentionRole::Anchor` + `preserve_boundary` and offering it to any
    /// attached [`HostStore`]), prunes every losing branch's unpinned GPU checkpoints
    /// strictly past the shared trunk (preserving trunk & winner without bumping GDSF `L`),
    /// deletes the losing continuations cleanly, and appends an immutable
    /// [`ReconciliationAuditEntry`] to [`Self::settlement_ledger`].
    pub fn reconcile_divergent_branches(
        &mut self,
        winner_continuation_id: &str,
        loser_continuation_ids: &[&str],
        promote_winner_to_anchor: bool,
        prune_loser_gpu_branches: bool,
    ) -> Result<ReconciliationAuditEntry> {
        let winner = self
            .continuations
            .get(winner_continuation_id)
            .ok_or_else(|| {
                Error::not_found(format!(
                    "unknown winner continuation {winner_continuation_id:?}"
                ))
            })?;
        let mut promoted_offloadable = false;
        let winner_cp = winner.checkpoint_id.filter(|id| self.cache.checkpoint(*id).is_ok());

        // 1. Protect winner checkpoint while pruning losers and promote winner monotonically.
        let mut pinned_winner = false;
        if let Some(cp_id) = winner_cp {
            if self.cache.checkpoint(cp_id)?.ready() {
                self.cache.pin(cp_id)?;
                pinned_winner = true;
            }
            if promote_winner_to_anchor {
                let epoch = self.cache.new_use_epoch()?;
                self.cache.promote(cp_id, RetentionRole::Anchor, epoch)?;
                self.cache.preserve_boundary(cp_id)?;
            }
            if !self.cache.checkpoint(cp_id)?.offloadable() {
                self.cache.mark_offloadable(cp_id)?;
                promoted_offloadable = true;
            }
        }

        // 2. Collect unique loser continuations with multi-hop LCA trunk boundaries and sort
        // deepest leaves first so nested losing subtrees delete cleanly bottom-up!
        let mut loser_plan: Vec<(String, usize, u64)> = Vec::new();
        let mut seen_losers = HashSet::new();
        for &loser_id in loser_continuation_ids {
            if loser_id == winner_continuation_id || !seen_losers.insert(loser_id) {
                continue;
            }
            let Some(loser) = self.continuations.peek(loser_id) else {
                continue;
            };
            let depth = self.continuations.lineage(loser_id).len();
            let trunk_boundary = self
                .continuations
                .find_common_ancestor(winner_continuation_id, loser_id)
                .or_else(|| {
                    loser
                        .parent_continuation_id
                        .as_deref()
                        .and_then(|pid| self.continuations.peek(pid))
                })
                .map_or(0, |anc| anc.consumed_tokens);
            loser_plan.push((loser_id.to_owned(), depth, trunk_boundary));
        }
        loser_plan.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));

        let mut retired_pages = 0usize;
        let mut retired_snapshots = 0usize;
        let mut pruned_continuations = Vec::new();
        for (loser_id, _, trunk_boundary) in loser_plan {
            let Some(loser) = self.continuations.peek(&loser_id) else {
                continue;
            };
            if prune_loser_gpu_branches {
                let full_tokens = loser.combined_tokens();
                if let Ok(hist) =
                    self.build_history(&loser.header, &full_tokens, &loser.conditioning)
                    && let Ok(report) = self.cache.evict_branch(&[hist], trunk_boundary)
                {
                    retired_pages += report.pages_scheduled;
                    retired_snapshots += report.snapshots_scheduled;
                    self.total_side_leaves_pruned += report.retired.len() as u64;
                    self.retire_eviction_report(&report)?;
                }
            }
            if self.continuations.delete(&loser_id)?.is_some() {
                pruned_continuations.push(loser_id);
            }
        }

        if pinned_winner && let Some(cp_id) = winner_cp {
            self.cache.unpin(cp_id)?;
        }

        // 3. Offer promoted winner checkpoint to attached HostStore if newly offloadable.
        if let Some(cp_id) = winner_cp {
            let role = if promote_winner_to_anchor {
                RetentionRole::Anchor
            } else {
                self.cache
                    .checkpoint(cp_id)
                    .map_or(RetentionRole::Endpoint, |n| n.role())
            };
            let prefill_ns = self.cache.checkpoint(cp_id).map_or(0, |n| n.prefill_ns());
            let _ = self.offer_to_host_store(cp_id, role, prefill_ns)?;
        }

        self.reconciliation_seq += 1;
        let entry = ReconciliationAuditEntry {
            sequence: self.reconciliation_seq,
            winner_continuation_id: winner_continuation_id.to_owned(),
            winner_checkpoint: winner_cp,
            pruned_continuations,
            retired_pages,
            retired_snapshots,
            promoted_offloadable,
        };
        if self.settlement_ledger.len() >= 1024 {
            self.settlement_ledger.pop_front();
        }
        self.settlement_ledger.push_back(entry.clone());
        Ok(entry)
    }

    /// Return the currently pinned GPU checkpoint for `session_id` (if any).
    pub fn session_checkpoint(&self, session_id: SessionId) -> Option<CheckpointId> {
        self.sessions.get(&session_id).and_then(|s| s.pinned_checkpoint)
    }

    /// Return whether `session_id` is currently waiting on a prefill leader or inbound restore.
    pub fn session_is_waiting(&self, session_id: SessionId) -> bool {
        self.sessions
            .get(&session_id)
            .is_some_and(|s| s.phase != SessionPhase::Active)
    }

    /// Inspect a live session's context bindings, pinned GPU checkpoint, and active
    /// single-flight leadership/wait state in O(1).
    pub fn inspect_session(&self, session_id: SessionId) -> Option<SessionContextView> {
        let s = self.sessions.get(&session_id)?;
        let pinned_tokens = s
            .pinned_checkpoint
            .and_then(|id| self.cache.checkpoint(id).ok())
            .map_or(0, |n| n.prefix().consumed_tokens);
        let phase = match s.phase {
            SessionPhase::Active => SessionPhaseView::Active,
            SessionPhase::WaitingPrefill(fid) => SessionPhaseView::WaitingPrefill(fid),
            SessionPhase::WaitingInbound(key) => SessionPhaseView::WaitingInbound(key),
        };
        Some(SessionContextView {
            session_id: s.id,
            phase,
            parent_continuation_id: s.parent_continuation_id.clone(),
            pinned_checkpoint: s.pinned_checkpoint,
            pinned_tokens,
            prompt_tokens: s.history.token_count(),
            pending_checkpoint: s.pending_checkpoint.or(s.pending_own_checkpoint),
            leading_flight: s.leading_flight,
            leading_trunk_flight: s.leading_trunk_flight,
            idle_duration: s.last_heartbeat.elapsed(),
        })
    }

    /// Build a read-only [`SnapshotQuotePool`] simulator reflecting the live GPU cache and
    /// aliased page pool for zero-mutation multi-lane headroom simulation.
    pub fn snapshot_quote_pool(&self) -> SnapshotQuotePool {
        SnapshotQuotePool::from_pool_and_cache(&self.pool, &self.cache)
    }

    /// Plan work-budgeted checkpoint cuts for a live session using the engine's
    /// [`CheckpointBudgeter`], automatically supplying its exact resident GPU prefix length
    /// and single-flight fan-out leadership status.
    #[allow(clippy::too_many_arguments)]
    pub fn plan_session_cuts(
        &self,
        session_id: SessionId,
        message_boundaries: &[usize],
        baseline_prefill_ns: u64,
        snapshot_copy_ns: u64,
        has_open_reasoning: bool,
        defer_uneconomical_anchor: bool,
        split_overhead_ns: impl Fn(usize, usize, usize) -> u64,
    ) -> Result<Vec<PlannedCut>> {
        let s = self
            .sessions
            .get(&session_id)
            .ok_or_else(|| Error::not_found(format!("unknown session {}", session_id.0)))?;
        let resident_tokens = s
            .pinned_checkpoint
            .and_then(|id| self.cache.checkpoint(id).ok())
            .map_or(0, |n| n.prefix().consumed_tokens) as usize;
        let prompt_tokens = s.history.token_count() as usize;
        let is_fanout_leader = s.leading_flight.is_some() || s.leading_trunk_flight.is_some();
        Ok(self.budgeter.plan_cuts(
            resident_tokens,
            prompt_tokens,
            message_boundaries,
            baseline_prefill_ns,
            snapshot_copy_ns,
            is_fanout_leader,
            defer_uneconomical_anchor,
            has_open_reasoning,
            split_overhead_ns,
        ))
    }

    /// Select idle device-resident checkpoints eligible for two-tier VMM demotion,
    /// automatically excluding `exclude_session`'s active pinned checkpoint lineage.
    pub fn select_demotable_checkpoints(
        &self,
        device_pages: u32,
        exclude_session: Option<SessionId>,
    ) -> Vec<CheckpointId> {
        let exclude_leaf = exclude_session.and_then(|sid| self.session_checkpoint(sid));
        self.cache
            .demotable_device_checkpoints_excluding(device_pages, exclude_leaf)
    }

    /// Atomically commit a two-tier VMM page migration (`old -> new`) for `checkpoint`,
    /// updating [`PrefixCheckpointCache::remap_tail_pages`] and keeping [`AliasedPagePool`]
    /// physical page conservation 100% synchronized.
    pub fn commit_page_migration(
        &mut self,
        checkpoint: CheckpointId,
        swaps: &[(PageId, PageId)],
    ) -> Result<()> {
        if swaps.is_empty() {
            return Ok(());
        }
        // Validate every destination page is free in the pool before mutating cache.
        let mut acquired = Vec::with_capacity(swaps.len());
        for &(_, dst) in swaps {
            if !self.pool.allocate_specific_page(dst) {
                for p in acquired {
                    self.pool.release_page(p, false);
                }
                return Err(Error::capacity(format!(
                    "VMM migration destination page {} is not free in pool",
                    dst.0
                )));
            }
            acquired.push(dst);
        }
        if let Err(err) = self.cache.remap_tail_pages(checkpoint, swaps) {
            for p in acquired {
                self.pool.release_page(p, false);
            }
            return Err(err);
        }
        for &(src, _) in swaps {
            self.pool.release_page(src, true);
        }
        Ok(())
    }

    /// Persist all continuation records atomically into a CRC32-authenticated snapshot file.
    pub fn save_continuations(&self, path: &Path) -> Result<usize> {
        self.continuations.save_snapshot(path)
    }

    /// Load a CRC32-authenticated continuation snapshot created by [`Self::save_continuations`].
    pub fn load_continuations(&self, path: &Path) -> Result<usize> {
        self.continuations.load_snapshot(path)
    }

    /// O(1) idempotency & post-settlement replay lookup: checks whether ANY prior turn has
    /// already settled the exact `(header, tokens, conditioning)` prompt, returning the newest
    /// matching [`ContinuationRecord`] after full exact-token and conditioning verification
    /// (zero false positives, eliminating duplicate prefill AND duplicate decode across retries).
    pub fn find_settled_continuation(
        &self,
        header: &ContinuationHeader,
        tokens: &[u32],
        conditioning: &[ConditioningEvent],
    ) -> Result<Option<Arc<ContinuationRecord>>> {
        if tokens.is_empty() {
            return Ok(None);
        }
        Ok(self
            .continuations
            .find_by_prompt(header, tokens, conditioning)
            .into_iter()
            .next())
    }

    /// Graceful, verified shutdown barrier: optionally aborts remaining live sessions,
    /// reconciles all fences and pending host transfers up to `final_fence`, closes any
    /// attached [`HostStore`] (flushing shutdown drains and persisting `.catalog`), and
    /// returns the authoritative final [`FinalityReport`].
    pub fn close_gracefully(
        &mut self,
        final_fence: Fence,
        force_abort_sessions: bool,
    ) -> Result<FinalityReport> {
        if !self.sessions.is_empty() {
            if !force_abort_sessions {
                return Err(Error::state(format!(
                    "cannot close KvCacheEngine gracefully while {} live session(s) remain active",
                    self.sessions.len()
                )));
            }
            let live_ids: Vec<SessionId> = self.sessions.keys().copied().collect();
            for sid in live_ids {
                if self.sessions.contains_key(&sid) {
                    let _ = self.abort_session(sid, true)?;
                }
            }
        }
        let _ = self.reconcile_and_settle(final_fence)?;
        if let Some(store) = self.host_store.as_mut() {
            store.close()?;
        }
        self.reconcile_and_settle(final_fence)
    }

    /// Second-stage hierarchical single-flight barrier after waking from a shared-trunk
    /// or partial inbound-restore flight: eliminates post-wait suffix stampedes across
    /// siblings that share the same diverging suffix by checking (1) exact/deeper GPU hit,
    /// (2) existing exact-prompt suffix flight, (3) deeper active sub-trunk flight, or
    /// (4) electing one Leader for the remaining suffix!
    pub fn claim_post_wait_execution(&mut self, session_id: SessionId) -> Result<PostWaitDecision> {
        let (
            policy,
            history,
            header_fp,
            shared_prefix_tokens,
            current_pin,
            leading_flight,
            leading_trunk_flight,
            epoch,
        ) = {
            let s = self
                .sessions
                .get(&session_id)
                .ok_or_else(|| Error::not_found(format!("unknown session {}", session_id.0)))?;
            if s.phase != SessionPhase::Active
                || s.pending_checkpoint.is_some()
                || s.pending_own_checkpoint.is_some()
            {
                return Err(Error::state(
                    "session is still waiting on an upstream flight or fence",
                ));
            }
            (
                s.header.write_policy,
                s.history.clone(),
                s.header.prefix_fingerprint,
                s.shared_prefix_tokens,
                s.pinned_checkpoint,
                s.leading_flight,
                s.leading_trunk_flight,
                s.demand_epoch,
            )
        };
        let prompt_len = history.token_count();
        let mut pinned_cp = current_pin;
        let mut pinned_tokens = pinned_cp
            .and_then(|id| self.cache.checkpoint(id).ok())
            .map_or(0, |n| n.prefix().consumed_tokens);

        if let Some((trunk_fid, trunk_toks)) = leading_trunk_flight
            && pinned_tokens < trunk_toks
        {
            return Ok(PostWaitDecision::ExecuteAsLeader {
                flight_id: trunk_fid,
                trunk_tokens: Some(trunk_toks),
                checkpoint: pinned_cp,
                consumed_tokens: pinned_tokens,
            });
        }
        if let Some(flight_id) = leading_flight {
            return Ok(PostWaitDecision::ExecuteAsLeader {
                flight_id,
                trunk_tokens: None,
                checkpoint: pinned_cp,
                consumed_tokens: pinned_tokens,
            });
        }
        if let Some(cp) = pinned_cp
            && pinned_tokens >= prompt_len
        {
            return Ok(PostWaitDecision::ReadyExact {
                checkpoint: cp,
                consumed_tokens: pinned_tokens,
            });
        }

        // 1. Re-probe GPU cache for an exact hit or a deeper partial hit published while waiting.
        let lookup = self.cache.lookup(&history)?;
        if let Some(cp_id) = lookup.checkpoint
            && lookup.consumed_tokens > pinned_tokens
        {
            self.cache.pin(cp_id)?;
            self.cache.touch_hit(cp_id, epoch)?;
            if let Some(old) = pinned_cp {
                let _ = self.cache.unpin(old);
            }
            pinned_cp = Some(cp_id);
            let delta = lookup.consumed_tokens - pinned_tokens;
            pinned_tokens = lookup.consumed_tokens;
            self.tokens_saved_gpu += delta;
            if let Some(s) = self.sessions.get_mut(&session_id) {
                s.pinned_checkpoint = Some(cp_id);
                s.last_heartbeat = Instant::now();
            }
            if pinned_tokens >= prompt_len {
                self.gpu_exact_hits += 1;
                return Ok(PostWaitDecision::ReadyExact {
                    checkpoint: cp_id,
                    consumed_tokens: pinned_tokens,
                });
            }
        }

        let target_key = history
            .key_at(prompt_len)
            .ok_or_else(|| Error::state("missing target prefix key"))?;
        let flight_key = FlightKey {
            prefix: target_key,
            header_fingerprint: header_fp,
        };

        // 2. Join existing exact-prompt suffix flight if another sibling already claimed it.
        if let Some((flight_id, leader)) =
            self.single_flight
                .join_existing_prefill(&flight_key, session_id, policy)
            && leader != session_id
        {
            if let Some(old) = self
                .sessions
                .get_mut(&session_id)
                .and_then(|s| s.pinned_checkpoint.take())
            {
                let _ = self.cache.unpin(old);
            }
            if let Some(s) = self.sessions.get_mut(&session_id) {
                s.phase = SessionPhase::WaitingPrefill(flight_id);
                s.last_heartbeat = Instant::now();
            }
            self.tokens_saved_dedup += prompt_len.saturating_sub(pinned_tokens);
            return Ok(PostWaitDecision::JoinedFlight {
                flight_id,
                leader,
                trunk_tokens: None,
            });
        }

        // 3. Join any deeper active sub-trunk flight strictly between `(pinned_tokens, prompt_len)`.
        if let Some((flight_id, leader, trunk_tokens)) = self.single_flight.join_matching_trunk(
            &history,
            header_fp,
            pinned_tokens,
            prompt_len,
            shared_prefix_tokens,
            session_id,
            policy,
        ) {
            if let Some(old) = self
                .sessions
                .get_mut(&session_id)
                .and_then(|s| s.pinned_checkpoint.take())
            {
                let _ = self.cache.unpin(old);
            }
            if let Some(s) = self.sessions.get_mut(&session_id) {
                s.phase = SessionPhase::WaitingPrefill(flight_id);
                s.last_heartbeat = Instant::now();
            }
            self.tokens_saved_dedup += trunk_tokens.saturating_sub(pinned_tokens);
            return Ok(PostWaitDecision::JoinedFlight {
                flight_id,
                leader,
                trunk_tokens: Some(trunk_tokens),
            });
        }

        // 4. Elect this session as Leader for the remaining suffix (or Independent under NoStore).
        match self.single_flight.acquire_prefill(
            flight_key,
            session_id,
            policy,
            prompt_len as usize,
        ) {
            PrefillDecision::Leader { flight_id } => {
                // If caller declared an unreached shared-trunk boundary strictly above
                // `pinned_tokens`, also register it so concurrent diverging siblings coalesce!
                let registered_trunk = shared_prefix_tokens.and_then(|boundary| {
                    let b_u64 = boundary as u64;
                    if b_u64 > pinned_tokens
                        && b_u64 < prompt_len
                        && let Some(tk) = history.key_at(b_u64)
                    {
                        self.single_flight
                            .register_trunk_prefill(
                                FlightKey {
                                    prefix: tk,
                                    header_fingerprint: header_fp,
                                },
                                session_id,
                                policy,
                            )
                            .map(|fid| (fid, b_u64))
                    } else {
                        None
                    }
                });
                if let Some(s) = self.sessions.get_mut(&session_id) {
                    s.leading_flight = Some(flight_id);
                    if s.leading_trunk_flight.is_none() {
                        s.leading_trunk_flight = registered_trunk;
                    }
                    s.last_heartbeat = Instant::now();
                }
                Ok(PostWaitDecision::ExecuteAsLeader {
                    flight_id,
                    trunk_tokens: registered_trunk.map(|(_, tok)| tok),
                    checkpoint: pinned_cp,
                    consumed_tokens: pinned_tokens,
                })
            }
            PrefillDecision::Follower { flight_id, leader } => {
                if let Some(old) = self
                    .sessions
                    .get_mut(&session_id)
                    .and_then(|s| s.pinned_checkpoint.take())
                {
                    let _ = self.cache.unpin(old);
                }
                if let Some(s) = self.sessions.get_mut(&session_id) {
                    s.phase = SessionPhase::WaitingPrefill(flight_id);
                    s.last_heartbeat = Instant::now();
                }
                self.tokens_saved_dedup += prompt_len.saturating_sub(pinned_tokens);
                Ok(PostWaitDecision::JoinedFlight {
                    flight_id,
                    leader,
                    trunk_tokens: None,
                })
            }
            PrefillDecision::Independent => Ok(PostWaitDecision::ExecuteIsolated {
                checkpoint: pinned_cp,
                consumed_tokens: pinned_tokens,
            }),
        }
    }

    fn alloc_session_id(&mut self) -> SessionId {
        let id = SessionId(self.next_session_id);
        self.next_session_id += 1;
        id
    }

    fn alloc_capture_owner(&mut self) -> u64 {
        let id = self.next_capture_owner;
        self.next_capture_owner += 1;
        id
    }

    fn build_history(
        &self,
        header: &ContinuationHeader,
        tokens: &[u32],
        conditioning: &[ConditioningEvent],
    ) -> Result<PrefixHistory> {
        let mut history = PrefixHistory::with_core_parameters_and_salt(
            self.identity,
            header.core_parameters.iter().map(|(k, v)| (k.as_str(), *v)),
            header.cache_salt.as_deref(),
        );
        history.append(tokens, conditioning)?;
        Ok(history)
    }

    fn retire_eviction_report(&mut self, report: &EvictionReport) -> Result<()> {
        self.notices
            .record_evictions(&self.cache, report, &self.offered_checkpoints);
        // Forward transitive GPU linear-compaction lineage to any attached HostStore so
        // CompositeStore suppresses false fork-deduplication spills on linear compactions.
        if let Some(store) = self.host_store.as_mut() {
            let mut retired_heir: HashMap<CheckpointId, CheckpointId> = HashMap::new();
            for retired in &report.retired {
                if let Some(heir) = retired.heir {
                    retired_heir.insert(retired.checkpoint, heir);
                }
            }
            for retired in &report.retired {
                if let Some(mut survivor) = retired.heir {
                    while let Some(&next) = retired_heir.get(&survivor) {
                        survivor = next;
                    }
                    if let Ok(heir_node) = self.cache.checkpoint(survivor) {
                        store.on_compacted(heir_node.prefix(), retired.key);
                        self.compactions_forwarded += 1;
                    }
                }
            }
        }
        for retired in &report.retired {
            self.offered_checkpoints.remove(&retired.checkpoint);
            if !self.in_flight_stores.contains_key(&retired.checkpoint) {
                self.offered_keys.remove(&retired.key);
            }
            self.deferred_offloads
                .retain(|&(cp_id, _, _)| cp_id != retired.checkpoint);
            if let Some(state) = self.pool.row_state(retired.snapshot) {
                match state.phase {
                    RowPhase::Published => {
                        self.pool
                            .evict_published(retired.snapshot, retired.retire_after)?;
                    }
                    RowPhase::Copying => {
                        self.pool
                            .retire_copying(retired.snapshot, retired.retire_after)?;
                    }
                    RowPhase::Mandatory => {
                        self.pool.release_mandatory(retired.snapshot)?;
                    }
                    _ => {}
                }
            }
        }
        // Immediately reclaim any retired resources whose retire_after <= completed_fence.
        let update = self.cache.advance_completed(self.completed_fence)?;
        for page in update.reusable.pages {
            self.pool.release_page(page, false);
        }
        let _ = self.pool.advance_completed(self.completed_fence)?;
        Ok(())
    }

    fn ensure_capacity_for(&mut self, need_pages: usize, need_snapshots: usize) -> Result<bool> {
        let mut guard_iters = 0usize;
        while !self
            .pool
            .can_allocate_kv_and_snapshot(need_pages, need_snapshots)
            && guard_iters <= self.cache.snapshot_capacity() as usize + 1
        {
            guard_iters += 1;
            let page_deficit = need_pages
                .saturating_sub(self.pool.free_writable_page_count())
                .max(usize::from(
                    self.pool.free_snapshot_count() >= need_snapshots && need_pages > 0,
                ));
            let snap_deficit = need_snapshots
                .saturating_sub(self.pool.free_snapshot_count())
                .max(usize::from(
                    need_snapshots > 0 && !self.pool.can_allocate_kv_and_snapshot(need_pages, need_snapshots),
                ));
            let report = self.cache.evict(EvictionTarget {
                pages: page_deficit,
                snapshots: snap_deficit,
            });
            if report.retired.is_empty() {
                break;
            }
            self.retire_eviction_report(&report)?;
        }
        Ok(self
            .pool
            .can_allocate_kv_and_snapshot(need_pages, need_snapshots))
    }

    /// Admit a session through the 5-stage anti-duplicate context bridge:
    /// 1. Exact GPU cache hit
    /// 2. Existing single-flight inbound restore for the exact prefix
    /// 3. Existing single-flight prefill leader for `(target_key, header_fingerprint)`
    /// 4. HostStore lookup -> join existing inbound restore OR start one single-flight restore
    /// 5. Partial GPU hit + elect prefill leader (or isolated prefill)
    pub fn admit_session(&mut self, req: SessionRequest) -> Result<AdmissionDecision> {
        if req.tokens.is_empty() {
            return Err(Error::invalid("session prompt tokens cannot be empty"));
        }
        let mut retain_boundary_tokens = 0u64;
        if let Some(parent_id) = &req.parent_continuation_id {
            let parent = self.continuations.get(parent_id).ok_or_else(|| {
                Error::not_found(format!("unknown parent continuation {parent_id:?}"))
            })?;
            if let Some(expected_rev) = req.expected_parent_revision
                && parent.revision != expected_rev
            {
                return Err(Error::state(format!(
                    "parent continuation {parent_id:?} revision mismatch: expected {expected_rev}, found {}",
                    parent.revision
                )));
            }
            verify_exact_prefix(&parent, &req.tokens, &req.conditioning, &req.header)?;
            self.continuations.pin(parent_id)?;
            retain_boundary_tokens = parent.consumed_tokens;
        }

        let res = self.admit_session_inner(&req, retain_boundary_tokens);
        if res.is_err()
            && let Some(parent_id) = &req.parent_continuation_id
        {
            self.continuations.unpin(parent_id);
        }
        res
    }

    fn admit_session_inner(
        &mut self,
        req: &SessionRequest,
        retain_boundary_tokens: u64,
    ) -> Result<AdmissionDecision> {
        let history = self.build_history(&req.header, &req.tokens, &req.conditioning)?;
        let prompt_len = req.tokens.len() as u64;
        let target_key = history
            .key_at(prompt_len)
            .ok_or_else(|| Error::state("missing target prefix key"))?;
        let epoch = self.cache.new_use_epoch()?;
        let session_id = self.alloc_session_id();
        let gpu_before = if req.require_uncached_tail_token {
            prompt_len
        } else {
            u64::MAX
        };
        let lookup = self.cache.lookup_below(&history, gpu_before)?;

        // Stage 1: Exact GPU hit (when `require_uncached_tail_token == false`).
        if !req.require_uncached_tail_token
            && let Some(cp_id) = lookup.checkpoint
            && lookup.consumed_tokens == prompt_len
        {
            self.cache.pin(cp_id)?;
            self.cache.touch_hit(cp_id, epoch)?;
            self.gpu_exact_hits += 1;
            self.tokens_saved_gpu += prompt_len;
            let snapshot = lookup.snapshot.unwrap();
            self.sessions.insert(
                session_id,
                LiveSession {
                    id: session_id,
                    parent_continuation_id: req.parent_continuation_id.clone(),
                    header: req.header.clone(),
                    history,
                    conditioning: req.conditioning.clone(),
                    shared_prefix_tokens: req.shared_prefix_tokens,
                    retain_boundary_tokens,
                    pinned_checkpoint: Some(cp_id),
                    pending_checkpoint: None,
                    pending_own_checkpoint: None,
                    leading_flight: None,
                    leading_trunk_flight: None,
                    phase: SessionPhase::Active,
                    intermediate_flushes: Vec::new(),
                    intermediate_flush_ids: Vec::new(),
                    demand_epoch: epoch,
                    last_heartbeat: Instant::now(),
                },
            );
            return Ok(AdmissionDecision::GpuExactHit {
                session_id,
                checkpoint: cp_id,
                pages: lookup.pages,
                snapshot,
                reused_tokens: prompt_len,
            });
        }
        if lookup.checkpoint.is_some() {
            self.gpu_partial_hits += 1;
            self.tokens_saved_gpu += lookup.consumed_tokens;
        } else {
            self.gpu_misses += 1;
        }

        // Stage 2: Existing inbound restore flight (exact prompt OR deeper shared trunk),
        // coalescing immediately without touching HostStore::lookup!
        let host_max_inclusive = if req.require_uncached_tail_token {
            prompt_len.saturating_sub(1)
        } else {
            prompt_len
        };
        if req.header.write_policy.allows_gpu_checkpoints()
            && let Some(matched_key) = self.single_flight.join_matching_inbound(
                &history,
                lookup.consumed_tokens,
                host_max_inclusive,
                session_id,
                true,
                epoch,
                req.role,
                req.preserve_boundary,
            )
        {
            self.tokens_saved_host +=
                matched_key.consumed_tokens.saturating_sub(lookup.consumed_tokens);
            self.sessions.insert(
                session_id,
                LiveSession {
                    id: session_id,
                    parent_continuation_id: req.parent_continuation_id.clone(),
                    header: req.header.clone(),
                    history,
                    conditioning: req.conditioning.clone(),
                    shared_prefix_tokens: req.shared_prefix_tokens,
                    retain_boundary_tokens,
                    pinned_checkpoint: None,
                    pending_checkpoint: None,
                    pending_own_checkpoint: None,
                    leading_flight: None,
                    leading_trunk_flight: None,
                    phase: SessionPhase::WaitingInbound(matched_key),
                    intermediate_flushes: Vec::new(),
                    intermediate_flush_ids: Vec::new(),
                    demand_epoch: epoch,
                    last_heartbeat: Instant::now(),
                },
            );
            return Ok(AdmissionDecision::JoinedInboundRestore {
                session_id,
                key: matched_key,
                reused_tokens: matched_key.consumed_tokens,
            });
        }

        // Stage 3a: Existing exact-prompt prefill leader for identical `(target_key, header_fingerprint)`.
        let flight_key = FlightKey {
            prefix: target_key,
            header_fingerprint: req.header.prefix_fingerprint,
        };
        if let Some((flight_id, leader)) =
            self.single_flight
                .join_existing_prefill(&flight_key, session_id, req.header.write_policy)
        {
            self.tokens_saved_dedup += prompt_len.saturating_sub(lookup.consumed_tokens);
            self.sessions.insert(
                session_id,
                LiveSession {
                    id: session_id,
                    parent_continuation_id: req.parent_continuation_id.clone(),
                    header: req.header.clone(),
                    history,
                    conditioning: req.conditioning.clone(),
                    shared_prefix_tokens: req.shared_prefix_tokens,
                    retain_boundary_tokens,
                    pinned_checkpoint: None,
                    pending_checkpoint: None,
                    pending_own_checkpoint: None,
                    leading_flight: None,
                    leading_trunk_flight: None,
                    phase: SessionPhase::WaitingPrefill(flight_id),
                    intermediate_flushes: Vec::new(),
                    intermediate_flush_ids: Vec::new(),
                    demand_epoch: epoch,
                    last_heartbeat: Instant::now(),
                },
            );
            return Ok(AdmissionDecision::JoinedPrefillLeader {
                session_id,
                flight_id,
                leader,
                gpu_prefix_tokens: lookup.consumed_tokens,
            });
        }

        // Stage 3b: Shared-Trunk Coalescing! Coalesce diverging sibling prompts sharing an
        // in-flight cold trunk prefix (explicit `shared_prefix_tokens` OR aligned 64-token boundaries).
        if let Some((flight_id, leader, trunk_tokens)) = self.single_flight.join_matching_trunk(
            &history,
            req.header.prefix_fingerprint,
            lookup.consumed_tokens,
            prompt_len,
            req.shared_prefix_tokens,
            session_id,
            req.header.write_policy,
        ) {
            self.tokens_saved_dedup += trunk_tokens.saturating_sub(lookup.consumed_tokens);
            self.sessions.insert(
                session_id,
                LiveSession {
                    id: session_id,
                    parent_continuation_id: req.parent_continuation_id.clone(),
                    header: req.header.clone(),
                    history,
                    conditioning: req.conditioning.clone(),
                    shared_prefix_tokens: req.shared_prefix_tokens,
                    retain_boundary_tokens,
                    pinned_checkpoint: None,
                    pending_checkpoint: None,
                    pending_own_checkpoint: None,
                    leading_flight: None,
                    leading_trunk_flight: None,
                    phase: SessionPhase::WaitingPrefill(flight_id),
                    intermediate_flushes: Vec::new(),
                    intermediate_flush_ids: Vec::new(),
                    demand_epoch: epoch,
                    last_heartbeat: Instant::now(),
                },
            );
            return Ok(AdmissionDecision::JoinedTrunkLeader {
                session_id,
                flight_id,
                leader,
                trunk_tokens,
                gpu_prefix_tokens: lookup.consumed_tokens,
            });
        }

        // Stage 4: HostStore lookup + RestoreProfitability gate + single-flight inbound restore.
        let host_before = host_max_inclusive.saturating_add(1);
        if req.header.write_policy.allows_gpu_checkpoints()
            && let Some(hit) = self
                .host_store
                .as_mut()
                .and_then(|s| s.lookup(&history, lookup.consumed_tokens, host_before))
        {
            let profitable = match self.restore_profitability_ns_per_token {
                Some(ns_per_tok) => {
                    let saved_toks = hit.consumed_tokens.saturating_sub(lookup.consumed_tokens);
                    let saved_prefill_sec = (saved_toks as f64) * (ns_per_tok as f64) * 1e-9;
                    RestoreProfitability::worth_restore(hit.estimated_seconds, saved_prefill_sec)
                }
                None => true,
            };
            if !profitable {
                self.host_restores_skipped_unprofitable += 1;
            } else if self.single_flight.join_inbound_flight(
                &hit.key,
                session_id,
                true,
                epoch,
                req.role,
                req.preserve_boundary,
            ) {
                self.tokens_saved_host += hit.consumed_tokens.saturating_sub(lookup.consumed_tokens);
                self.sessions.insert(
                    session_id,
                    LiveSession {
                        id: session_id,
                        parent_continuation_id: req.parent_continuation_id.clone(),
                        header: req.header.clone(),
                        history,
                        conditioning: req.conditioning.clone(),
                        shared_prefix_tokens: req.shared_prefix_tokens,
                        retain_boundary_tokens,
                        pinned_checkpoint: None,
                        pending_checkpoint: None,
                        pending_own_checkpoint: None,
                        leading_flight: None,
                        leading_trunk_flight: None,
                        phase: SessionPhase::WaitingInbound(hit.key),
                        intermediate_flushes: Vec::new(),
                        intermediate_flush_ids: Vec::new(),
                        demand_epoch: epoch,
                        last_heartbeat: Instant::now(),
                    },
                );
                return Ok(AdmissionDecision::JoinedInboundRestore {
                    session_id,
                    key: hit.key,
                    reused_tokens: hit.consumed_tokens,
                });
            } else {
                // Start a brand-new single-flight inbound restore if pool has (or can evict)
                // alias-compatible capacity: reserve snapshot FIRST preserving `hit.pages`,
                // then allocate writable KV pages so KV allocation never poisons snapshot aliases!
                let can_fetch = self
                    .host_store
                    .as_ref()
                    .is_some_and(|s| s.can_fetch(&hit));
                if can_fetch && self.ensure_capacity_for(hit.pages, 1)? {
                    let snap = self
                        .pool
                        .allocate_inbound_snapshot_preserving_pages(hit.pages);
                    let pages = snap
                        .as_ref()
                        .and_then(|_| self.pool.allocate_writable_pages(hit.pages));
                    match (pages, snap) {
                        (Some(pages), Some(snapshot)) => {
                            if let Some(parent_cp) = lookup.checkpoint {
                                self.cache.pin(parent_cp)?;
                            }
                            let ticket = InboundTicket {
                                key: hit.key,
                                pages: pages.clone(),
                                slot: StateSlotId(snapshot.0),
                            };
                            let tier = hit.tier;
                            let estimated_seconds = hit.estimated_seconds;
                            let est_ns = (estimated_seconds * 1e9) as u64;
                            let fetch_res = self
                                .host_store
                                .as_mut()
                                .unwrap()
                                .fetch(hit.clone(), ticket.clone());
                            if let Err(err) = fetch_res {
                                // Atomic rollback on fetch failure: zero leaked pages, snapshots, or pins!
                                for p in pages {
                                    self.pool.release_page(p, false);
                                }
                                let _ = self.pool.release_mandatory(snapshot);
                                if let Some(parent_cp) = lookup.checkpoint {
                                    let _ = self.cache.unpin(parent_cp);
                                }
                                return Err(err);
                            }
                            self.single_flight.register_inbound_flight(InboundFlight {
                                key: hit.key,
                                parent: lookup.checkpoint,
                                pages,
                                snapshot,
                                history: history.clone(),
                                waiters: vec![(session_id, true)],
                                demand_epoch: epoch,
                                role: req.role,
                                preserve_boundary: req.preserve_boundary,
                                estimated_restore_ns: Some(est_ns.max(1)),
                            })?;
                            self.tokens_saved_host +=
                                hit.consumed_tokens.saturating_sub(lookup.consumed_tokens);
                            self.sessions.insert(
                                session_id,
                                LiveSession {
                                    id: session_id,
                                    parent_continuation_id: req.parent_continuation_id.clone(),
                                    header: req.header.clone(),
                                    history,
                                    conditioning: req.conditioning.clone(),
                                    shared_prefix_tokens: req.shared_prefix_tokens,
                                    retain_boundary_tokens,
                                    pinned_checkpoint: None,
                                    pending_checkpoint: None,
                                    pending_own_checkpoint: None,
                                    leading_flight: None,
                                    leading_trunk_flight: None,
                                    phase: SessionPhase::WaitingInbound(hit.key),
                                    intermediate_flushes: Vec::new(),
                                    intermediate_flush_ids: Vec::new(),
                                    demand_epoch: epoch,
                                    last_heartbeat: Instant::now(),
                                },
                            );
                            return Ok(AdmissionDecision::StartedInboundRestore {
                                session_id,
                                key: hit.key,
                                ticket,
                                tier,
                                estimated_seconds,
                            });
                        }
                        (Some(pages), None) => {
                            for p in pages {
                                self.pool.release_page(p, false);
                            }
                        }
                        (None, Some(snapshot)) => {
                            let _ = self.pool.release_mandatory(snapshot);
                        }
                        (None, None) => {}
                    }
                }
            }
        }

        // Stage 5: Partial GPU hit (if any) + elect single-flight prefill leader (or isolated).
        if let Some(cp_id) = lookup.checkpoint {
            self.cache.pin(cp_id)?;
            self.cache.touch_hit(cp_id, epoch)?;
        }
        let decision = self.single_flight.acquire_prefill(
            flight_key,
            session_id,
            req.header.write_policy,
            req.tokens.len(),
        );
        let leading_flight = match decision {
            PrefillDecision::Leader { flight_id } => Some(flight_id),
            _ => None,
        };
        // Also register a shared-trunk prefix flight if caller declared a shared trunk boundary
        // strictly between the GPU hit and prompt end!
        let leading_trunk_flight = req.shared_prefix_tokens.and_then(|boundary| {
            let b_u64 = boundary as u64;
            if b_u64 > lookup.consumed_tokens
                && b_u64 < prompt_len
                && let Some(trunk_key) = history.key_at(b_u64)
            {
                self.single_flight
                    .register_trunk_prefill(
                        FlightKey {
                            prefix: trunk_key,
                            header_fingerprint: req.header.prefix_fingerprint,
                        },
                        session_id,
                        req.header.write_policy,
                    )
                    .map(|fid| (fid, b_u64))
            } else {
                None
            }
        });
        self.sessions.insert(
            session_id,
            LiveSession {
                id: session_id,
                parent_continuation_id: req.parent_continuation_id.clone(),
                header: req.header.clone(),
                history,
                conditioning: req.conditioning.clone(),
                shared_prefix_tokens: req.shared_prefix_tokens,
                retain_boundary_tokens,
                pinned_checkpoint: lookup.checkpoint,
                pending_checkpoint: None,
                pending_own_checkpoint: None,
                leading_flight,
                leading_trunk_flight,
                phase: SessionPhase::Active,
                intermediate_flushes: Vec::new(),
                intermediate_flush_ids: Vec::new(),
                demand_epoch: epoch,
                last_heartbeat: Instant::now(),
            },
        );
        Ok(match decision {
            PrefillDecision::Leader { flight_id } => AdmissionDecision::PrefillAsLeader {
                session_id,
                flight_id,
                gpu_checkpoint: lookup.checkpoint,
                gpu_prefix_tokens: lookup.consumed_tokens,
                gpu_pages: lookup.pages,
            },
            PrefillDecision::Follower { flight_id, leader } => {
                AdmissionDecision::JoinedPrefillLeader {
                    session_id,
                    flight_id,
                    leader,
                    gpu_prefix_tokens: lookup.consumed_tokens,
                }
            }
            PrefillDecision::Independent => AdmissionDecision::PrefillIsolated {
                session_id,
                gpu_checkpoint: lookup.checkpoint,
                gpu_prefix_tokens: lookup.consumed_tokens,
                gpu_pages: lookup.pages,
            },
        })
    }

    /// Zero-duplication session fork: creates a child continuation sharing the parent's
    /// `Arc`-backed tokens & conditioning, pinning the parent against LRU eviction, and
    /// optionally isolating the child with a stricter write ceiling (e.g. `GpuOnly`).
    pub fn fork_session(
        &mut self,
        parent_continuation_id: &str,
        child_continuation_id: &str,
        child_write_policy: PrefixCacheWritePolicy,
    ) -> Result<Arc<ContinuationRecord>> {
        let parent = self
            .continuations
            .get(parent_continuation_id)
            .ok_or_else(|| {
                Error::not_found(format!(
                    "cannot fork unknown continuation {parent_continuation_id:?}"
                ))
            })?;
        let mut child_header = parent.header.clone();
        child_header.write_policy = child_write_policy;
        self.continuations.put(NewContinuation {
            continuation_id: child_continuation_id.to_owned(),
            parent_continuation_id: Some(parent_continuation_id.to_owned()),
            header: child_header,
            consumed_tokens: parent.consumed_tokens,
            prefix_key: parent.prefix_key,
            checkpoint_id: parent.checkpoint_id,
            prompt_tokens: Arc::clone(&parent.prompt_tokens),
            generated_tokens: Arc::clone(&parent.generated_tokens),
            conditioning: Arc::clone(&parent.conditioning),
            prefix_boundary_tokens: parent.prefix_boundary_tokens,
        })
    }

    /// Publish an incremental intermediate flush checkpoint for a live session while
    /// eagerly pruning superseded intermediate side-leaves to prevent runaway context leaks.
    pub fn flush_checkpoint(
        &mut self,
        session_id: SessionId,
        consumed_tokens: u64,
        role: RetentionRole,
        prefill_ns: u64,
        ready_after: Option<Fence>,
    ) -> Result<FlushOutcome> {
        let (policy, history, parent_cp, retain_boundary, epoch, prev_flushes, prev_flush_ids) = {
            let s = self
                .sessions
                .get(&session_id)
                .ok_or_else(|| Error::not_found(format!("unknown session {}", session_id.0)))?;
            if s.phase != SessionPhase::Active {
                return Err(Error::state(
                    "cannot flush checkpoint while session is waiting on a single-flight dependency",
                ));
            }
            if s.pending_own_checkpoint.is_some() {
                return Err(Error::state(
                    "previous async flush checkpoint is still awaiting fence completion",
                ));
            }
            (
                s.header.write_policy,
                s.history.clone(),
                s.pinned_checkpoint,
                s.retain_boundary_tokens,
                s.demand_epoch,
                s.intermediate_flushes.clone(),
                s.intermediate_flush_ids.clone(),
            )
        };
        if !policy.allows_gpu_checkpoints() {
            return Err(Error::state(
                "session write policy NoStore prohibits GPU checkpoint publication",
            ));
        }
        let target_fence = ready_after.unwrap_or(self.completed_fence);
        let (cp_id, ready, tail_pages, snapshot) = self.publish_session_checkpoint(
            &history,
            parent_cp,
            consumed_tokens,
            role,
            epoch,
            prefill_ns,
            target_fence,
            policy.allows_host_offload(),
            false,
        )?;

        // Update session's pinned checkpoint atomically (if ready).
        if ready {
            self.cache.pin(cp_id)?;
            if let Some(old) = parent_cp {
                self.cache.unpin(old)?;
            }
        }
        // Eagerly compact or prune superseded intermediate flush checkpoints strictly above `retain_boundary`.
        let pruned_side_leaves = self.prune_intermediate_flushes(
            &prev_flush_ids,
            &prev_flushes,
            Some(cp_id),
            retain_boundary,
        )?;

        let mut flush_hist = PrefixHistory::with_core_parameters_and_salt(
            self.identity,
            self.sessions[&session_id]
                .header
                .core_parameters
                .iter()
                .map(|(k, v)| (k.as_str(), *v)),
            self.sessions[&session_id].header.cache_salt.as_deref(),
        );
        let tok_end = consumed_tokens as usize;
        let evs: Vec<ConditioningEvent> = self.sessions[&session_id]
            .conditioning
            .iter()
            .copied()
            .filter(|e| e.position < consumed_tokens)
            .collect();
        flush_hist.append(&history.tokens()[..tok_end], &evs)?;

        // If this flush completes a led shared-trunk flight, IMMEDIATELY settle it so
        // waiting diverging sibling sessions wake up pinned to `cp_id` right now!
        let mut awakened_followers = Vec::new();
        let matched_trunk = self
            .sessions
            .get(&session_id)
            .and_then(|s| s.leading_trunk_flight)
            .filter(|&(_, trunk_toks)| trunk_toks == consumed_tokens);
        if let Some((trunk_fid, _)) = matched_trunk {
            self.sessions.get_mut(&session_id).unwrap().leading_trunk_flight = None;
            if let Ok(settlement) = self.single_flight.settle_prefill(trunk_fid, cp_id) {
                for follower_id in settlement.followers {
                    if let Some(follower) = self.sessions.get_mut(&follower_id) {
                        follower.phase = SessionPhase::Active;
                        follower.last_heartbeat = Instant::now();
                        if ready {
                            if self.cache.pin(cp_id).is_ok() {
                                let _ = self.cache.touch_hit(cp_id, follower.demand_epoch);
                                if let Some(old) = follower.pinned_checkpoint.replace(cp_id) {
                                    let _ = self.cache.unpin(old);
                                }
                            }
                        } else {
                            follower.pending_checkpoint = Some(cp_id);
                        }
                        awakened_followers.push(follower_id);
                    }
                }
            }
        }

        let s = self.sessions.get_mut(&session_id).unwrap();
        s.last_heartbeat = Instant::now();
        if ready {
            s.pinned_checkpoint = Some(cp_id);
        } else {
            s.pending_own_checkpoint = Some(cp_id);
        }
        s.intermediate_flushes.clear();
        s.intermediate_flushes.push(flush_hist);
        s.intermediate_flush_ids.clear();
        // Do not eagerly prune a checkpoint that just became a shared trunk for siblings!
        if consumed_tokens > retain_boundary && matched_trunk.is_none() {
            s.intermediate_flush_ids.push(cp_id);
        }

        Ok(FlushOutcome {
            checkpoint: cp_id,
            ready,
            consumed_tokens,
            tail_pages,
            snapshot,
            pruned_side_leaves,
            awakened_followers,
        })
    }

    fn prune_intermediate_flushes(
        &mut self,
        flush_ids: &[CheckpointId],
        flush_histories: &[PrefixHistory],
        keep_id: Option<CheckpointId>,
        retain_boundary: u64,
    ) -> Result<usize> {
        let mut pruned = 0usize;
        // 1. Compact linear interior intermediate checkpoints (or retire dead leaves) by ID.
        for &old_id in flush_ids {
            if Some(old_id) == keep_id {
                continue;
            }
            let eligible = self.cache.checkpoint(old_id).ok().is_some_and(|n| {
                n.ready()
                    && n.prefix().consumed_tokens > retain_boundary
                    && !n.preserves_boundary()
                    && ((n.pin_count() == 0 && n.child_count() == 0)
                        || (n.direct_pins() == 0 && n.child_count() == 1))
            });
            if eligible && let Ok(retired) = self.cache.evict_checkpoint(old_id) {
                let report = EvictionReport {
                    pages_scheduled: retired.pages.len(),
                    snapshots_scheduled: 1,
                    retired: vec![retired],
                };
                self.retire_eviction_report(&report)?;
                self.total_side_leaves_pruned += 1;
                pruned += 1;
            }
        }
        // 2. Also prune any remaining unpinned side-leaves matching recorded flush histories.
        if !flush_histories.is_empty() {
            let report = self.cache.evict_branch(flush_histories, retain_boundary)?;
            let count = report.retired.len();
            if count > 0 {
                self.retire_eviction_report(&report)?;
                self.total_side_leaves_pruned += count as u64;
                pruned += count;
            }
        }
        Ok(pruned)
    }

    #[allow(clippy::too_many_arguments)]
    fn publish_session_checkpoint(
        &mut self,
        history: &PrefixHistory,
        parent: Option<CheckpointId>,
        consumed_tokens: u64,
        role: RetentionRole,
        use_epoch: u64,
        prefill_ns: u64,
        ready_after: Fence,
        offloadable: bool,
        preserve_boundary: bool,
    ) -> Result<(CheckpointId, bool, Vec<PageId>, SnapshotId)> {
        let prefix = history
            .key_at(consumed_tokens)
            .ok_or_else(|| Error::invalid("consumed_tokens outside session history"))?;
        // Fast path: checkpoint already exists in cache — promote offloadable & role without allocating!
        if let Some(existing_id) = self.cache.ready_by_prefix(&prefix) {
            self.cache.promote(existing_id, role, use_epoch)?;
            if offloadable {
                self.cache.mark_offloadable(existing_id)?;
            }
            if preserve_boundary {
                self.cache.preserve_boundary(existing_id)?;
            }
            let node = self.cache.checkpoint(existing_id)?;
            return Ok((
                existing_id,
                node.ready(),
                node.tail_pages().to_vec(),
                node.snapshot(),
            ));
        }

        let parent_tokens = parent
            .and_then(|id| self.cache.checkpoint(id).ok())
            .map_or(0, |n| n.prefix().consumed_tokens);
        if consumed_tokens <= parent_tokens {
            if let Some(pid) = parent {
                let node = self.cache.checkpoint(pid)?;
                return Ok((pid, node.ready(), node.tail_pages().to_vec(), node.snapshot()));
            }
            return Err(Error::invalid("consumed_tokens must be positive"));
        }
        let need_pages = (consumed_tokens / self.page_tokens as u64
            - parent_tokens / self.page_tokens as u64) as usize;
        if !self.ensure_capacity_for(need_pages, 1)? {
            return Err(Error::capacity(
                "insufficient free pages or snapshots to publish checkpoint",
            ));
        }
        // Allocate the alias-minimizing snapshot FIRST while guaranteeing `need_pages` free
        // writable KV pages remain, then allocate writable KV pages avoiding free snapshot aliases!
        let owner = self.alloc_capture_owner();
        let snapshot = self
            .pool
            .allocate_snapshot_preserving_pages(owner, ready_after, need_pages)
            .ok_or_else(|| Error::capacity("failed to allocate capture snapshot"))?;
        let Some(tail_pages) = self.pool.allocate_writable_pages(need_pages) else {
            if ready_after <= self.completed_fence {
                let _ = self.pool.evict_published(snapshot, self.completed_fence);
                let _ = self.pool.advance_completed(self.completed_fence);
            } else {
                let _ = self.pool.retire_copying(snapshot, ready_after);
            }
            return Err(Error::capacity("failed to allocate tail pages"));
        };
        let snapshot_backing_pages = self
            .pool
            .snapshot_pages()
            .get(snapshot.0 as usize)
            .map_or(0, |r| r.len());
        let proposal = Publication {
            parent,
            consumed_tokens,
            tail_pages: tail_pages.clone(),
            snapshot: StateSnapshot {
                id: snapshot,
                consumed_tokens,
            },
            ready_after,
        };
        let cost = CheckpointCost {
            prefill_ns,
            snapshot_backing_pages,
            host_restore_ns: None,
        };
        match self.cache.publish_with_retention_cost_and_offloadable(
            history,
            &proposal,
            role,
            use_epoch,
            true,
            cost,
            offloadable,
        ) {
            Ok(PublishResult::Created { id, ready }) => {
                if preserve_boundary {
                    self.cache.preserve_boundary(id)?;
                }
                Ok((id, ready, tail_pages, snapshot))
            }
            Ok(PublishResult::Existing { id, ready }) => {
                // Free unused resources immediately if an unready duplicate already existed.
                for p in tail_pages {
                    self.pool.release_page(p, false);
                }
                if ready_after <= self.completed_fence {
                    let _ = self.pool.evict_published(snapshot, self.completed_fence);
                    let _ = self.pool.advance_completed(self.completed_fence);
                } else {
                    let _ = self.pool.retire_copying(snapshot, ready_after);
                }
                if preserve_boundary {
                    self.cache.preserve_boundary(id)?;
                }
                let node = self.cache.checkpoint(id)?;
                Ok((id, ready, node.tail_pages().to_vec(), node.snapshot()))
            }
            Err(err) => {
                for p in tail_pages {
                    self.pool.release_page(p, false);
                }
                if ready_after <= self.completed_fence {
                    let _ = self.pool.evict_published(snapshot, self.completed_fence);
                    let _ = self.pool.advance_completed(self.completed_fence);
                } else {
                    let _ = self.pool.retire_copying(snapshot, ready_after);
                }
                Err(err)
            }
        }
    }

    fn offer_to_host_store(
        &mut self,
        cp_id: CheckpointId,
        role: RetentionRole,
        prefill_ns: u64,
    ) -> Result<Option<StoreOutcome>> {
        if self.host_store.is_none() || self.offered_checkpoints.contains(&cp_id) {
            return Ok(None);
        }
        let node = match self.cache.checkpoint(cp_id) {
            Ok(n) => n,
            Err(_) => return Ok(None),
        };
        if !node.offloadable() {
            return Ok(None);
        }
        if !node.ready() {
            self.deferred_offloads.push_back((cp_id, role, prefill_ns));
            return Ok(None);
        }
        let key = node.prefix();
        if self.offered_keys.contains(&key) {
            return Ok(None);
        }
        let bucket = node.bucket();
        let slot = StateSlotId(node.snapshot().0);
        let tail_pages = node.tail_pages().len();
        let chain_pages = self.cache.page_chain(cp_id)?;
        let mut ancestors: Vec<PrefixKey> = self
            .cache
            .chain(cp_id)?
            .into_iter()
            .skip(1)
            .filter_map(|id| self.cache.checkpoint(id).ok().map(|n| n.prefix()))
            .collect();
        ancestors.extend(self.notices.compacted_ancestors_for(
            &self.cache,
            cp_id,
            &self.offered_checkpoints,
        ));
        ancestors.sort_unstable_by(|a, b| b.consumed_tokens.cmp(&a.consumed_tokens));
        ancestors.dedup();
        ancestors.truncate(MAX_PUBLISHED_ANCESTORS);

        let published = PublishedCheckpoint {
            capture_role: role,
            id: cp_id,
            key,
            ancestors,
            bucket,
            chain_pages,
            tail_pages,
            slot,
            prefill_saved_ns: prefill_ns,
        };
        // Hold a GPU pin across the outbound copy-out until `StoreEvent::Stored` reconciles.
        self.cache.pin(cp_id)?;
        let outcome = match self.host_store.as_mut().unwrap().store(&published) {
            Ok(out) => out,
            Err(err) => {
                let _ = self.cache.unpin(cp_id);
                return Err(err);
            }
        };
        match outcome {
            StoreOutcome::Queued => {
                self.offered_checkpoints.insert(cp_id);
                self.offered_keys.insert(key);
                self.in_flight_stores.insert(cp_id, InFlightStore { key });
            }
            StoreOutcome::Present => {
                self.offered_checkpoints.insert(cp_id);
                self.offered_keys.insert(key);
                self.cache.unpin(cp_id)?;
            }
            StoreOutcome::Retry(_) | StoreOutcome::Oversize | StoreOutcome::Unprofitable => {
                self.cache.unpin(cp_id)?;
            }
        }
        Ok(Some(outcome))
    }

    /// Finalize a completed turn: publish turn-boundary checkpoint, prune superseded
    /// intermediate flush side-leaves, awaken any single-flight prefill followers, commit
    /// the continuation record, offer offloadable checkpoints to [`HostStore`], and release
    /// session pins cleanly.
    pub fn settle_turn(&mut self, req: TurnSettlementRequest) -> Result<TurnSettlement> {
        {
            let s = self
                .sessions
                .get(&req.session_id)
                .ok_or_else(|| Error::not_found(format!("unknown session {}", req.session_id.0)))?;
            if s.phase != SessionPhase::Active {
                return Err(Error::state(
                    "cannot settle turn while session is still waiting on prefill leader or inbound restore",
                ));
            }
        }
        let mut session = self.sessions.remove(&req.session_id).unwrap();
        let prompt_tokens = session.history.tokens().to_vec();
        let prompt_len = prompt_tokens.len() as u64;
        if !req.generated_tokens.is_empty()
            && let Err(err) = session.history.append(&req.generated_tokens, &[])
        {
            self.sessions.insert(req.session_id, session);
            return Err(err);
        }
        let consumed_tokens = session.history.token_count();
        let target_fence = req.ready_after.unwrap_or(self.completed_fence);

        // If this session leads an unsettled shared-trunk flight, publish the exact trunk
        // boundary checkpoint FIRST so trunk followers receive ONLY the shared trunk!
        let mut parent_for_final = session.pinned_checkpoint;
        let mut trunk_cp_for_flight: Option<(FlightId, CheckpointId, bool)> = None;
        if let Some((trunk_fid, trunk_toks)) = session.leading_trunk_flight
            && session.header.write_policy.allows_gpu_checkpoints()
        {
            match self.publish_session_checkpoint(
                &session.history,
                parent_for_final,
                trunk_toks,
                RetentionRole::Anchor,
                session.demand_epoch,
                req.prefill_ns,
                target_fence,
                session.header.write_policy.allows_host_offload(),
                true,
            ) {
                Ok((id, ready, _, _)) => {
                    trunk_cp_for_flight = Some((trunk_fid, id, ready));
                    if ready {
                        parent_for_final = Some(id);
                    }
                }
                Err(err) => {
                    if let Ok(rebuilt) = self.build_history(
                        &session.header,
                        &prompt_tokens,
                        &session.conditioning,
                    ) {
                        session.history = rebuilt;
                    }
                    self.sessions.insert(req.session_id, session);
                    return Err(err);
                }
            }
        }

        // If this session leads an exact-prompt prefill fan-out flight AND also generated
        // decode tokens, publish the exact prompt-end checkpoint before decode tokens!
        let mut leader_prompt_cp: Option<(CheckpointId, bool)> = None;
        if session.leading_flight.is_some()
            && !req.generated_tokens.is_empty()
            && session.header.write_policy.allows_gpu_checkpoints()
        {
            match self.publish_session_checkpoint(
                &session.history,
                parent_for_final,
                prompt_len,
                RetentionRole::Endpoint,
                session.demand_epoch,
                req.prefill_ns,
                target_fence,
                session.header.write_policy.allows_host_offload(),
                false,
            ) {
                Ok((id, ready, _, _)) => {
                    leader_prompt_cp = Some((id, ready));
                    if ready {
                        parent_for_final = Some(id);
                    }
                }
                Err(err) => {
                    if let Ok(rebuilt) = self.build_history(
                        &session.header,
                        &prompt_tokens,
                        &session.conditioning,
                    ) {
                        session.history = rebuilt;
                    }
                    self.sessions.insert(req.session_id, session);
                    return Err(err);
                }
            }
        }

        let (final_cp, cp_ready) = if session.header.write_policy.allows_gpu_checkpoints() {
            match self.publish_session_checkpoint(
                &session.history,
                parent_for_final,
                consumed_tokens,
                req.role,
                session.demand_epoch,
                req.prefill_ns,
                target_fence,
                session.header.write_policy.allows_host_offload(),
                req.preserve_boundary,
            ) {
                Ok((id, ready, _, _)) => (Some(id), ready),
                Err(err) => {
                    // Restore session cleanly if publication failed (e.g. out of capacity).
                    if !req.generated_tokens.is_empty()
                        && let Ok(rebuilt) = self.build_history(
                            &session.header,
                            &prompt_tokens,
                            &session.conditioning,
                        )
                    {
                        session.history = rebuilt;
                    }
                    self.sessions.insert(req.session_id, session);
                    return Err(err);
                }
            }
        } else {
            (session.pinned_checkpoint, true)
        };

        // Release session's active checkpoint pin before pruning superseded intermediate flushes.
        if let Some(old_pin) = session.pinned_checkpoint {
            let _ = self.cache.unpin(old_pin);
        }

        // Prune intermediate flush side-leaves strictly past `retain_boundary_tokens`.
        // Temporarily pin `final_cp` (if ready) so pruning never retires the freshly settled leaf!
        let mut temp_pin = false;
        if let Some(cp_id) = final_cp
            && cp_ready
            && self.cache.pin(cp_id).is_ok()
        {
            temp_pin = true;
        }
        let pruned_side_leaves = self.prune_intermediate_flushes(
            &session.intermediate_flush_ids,
            &session.intermediate_flushes,
            final_cp,
            session.retain_boundary_tokens,
        )?;
        if temp_pin && let Some(cp_id) = final_cp {
            let _ = self.cache.unpin(cp_id);
        }

        // Settle any shared-trunk flight and exact-prompt prefill flight!
        let mut awakened_followers = Vec::new();
        if let Some((trunk_fid, trunk_cp_id, trunk_ready)) = trunk_cp_for_flight
            && let Ok(settlement) = self.single_flight.settle_prefill(trunk_fid, trunk_cp_id)
        {
            for follower_id in settlement.followers {
                if let Some(follower) = self.sessions.get_mut(&follower_id) {
                    follower.phase = SessionPhase::Active;
                    follower.last_heartbeat = Instant::now();
                    if trunk_ready {
                        if self.cache.pin(trunk_cp_id).is_ok() {
                            let _ = self.cache.touch_hit(trunk_cp_id, follower.demand_epoch);
                            if let Some(old) = follower.pinned_checkpoint.replace(trunk_cp_id) {
                                let _ = self.cache.unpin(old);
                            }
                        }
                    } else {
                        follower.pending_checkpoint = Some(trunk_cp_id);
                    }
                    awakened_followers.push(follower_id);
                }
            }
        }
        if let Some(flight_id) = session.leading_flight {
            let flight_target = leader_prompt_cp.or_else(|| final_cp.map(|id| (id, cp_ready)));
            if let Some((cp_id, ready)) = flight_target {
                if let Ok(settlement) = self.single_flight.settle_prefill(flight_id, cp_id) {
                    for follower_id in settlement.followers {
                        if let Some(follower) = self.sessions.get_mut(&follower_id) {
                            follower.phase = SessionPhase::Active;
                            follower.last_heartbeat = Instant::now();
                            if ready {
                                if self.cache.pin(cp_id).is_ok() {
                                    let _ = self.cache.touch_hit(cp_id, follower.demand_epoch);
                                    if let Some(old) = follower.pinned_checkpoint.replace(cp_id) {
                                        let _ = self.cache.unpin(old);
                                    }
                                }
                            } else {
                                follower.pending_checkpoint = Some(cp_id);
                            }
                            awakened_followers.push(follower_id);
                        }
                    }
                }
            } else {
                let _ = self.single_flight.abort_prefill_session_all(session.id);
            }
        }

        // Persist turn-boundary continuation if requested.
        // If advancing a continuation ID in place (`cid == session.parent_continuation_id`),
        // preserve the continuation's original parent link rather than creating a self-loop!
        let continuation = if let Some(cid) = req.new_continuation_id {
            let prefix_key = session
                .history
                .key_at(consumed_tokens)
                .ok_or_else(|| Error::state("missing prefix key at settled token boundary"))?;
            let boundary = req
                .prefix_boundary_tokens
                .unwrap_or(consumed_tokens as usize)
                .min(consumed_tokens as usize);
            let parent_for_record = if session.parent_continuation_id.as_deref() == Some(cid.as_str())
            {
                self.continuations
                    .peek(&cid)
                    .and_then(|old| old.parent_continuation_id.clone())
            } else {
                session.parent_continuation_id.clone()
            };
            Some(self.continuations.put(NewContinuation {
                continuation_id: cid,
                parent_continuation_id: parent_for_record,
                header: session.header.clone(),
                consumed_tokens,
                prefix_key,
                checkpoint_id: final_cp,
                prompt_tokens: Arc::new(prompt_tokens),
                generated_tokens: Arc::new(req.generated_tokens),
                conditioning: Arc::new(session.conditioning),
                prefix_boundary_tokens: boundary,
            })?)
        } else {
            None
        };

        // Release parent continuation pin now that this turn is settled (any new child continuation holds its own parent link!).
        if let Some(parent_id) = &session.parent_continuation_id {
            self.continuations.unpin(parent_id);
        }

        // Offer offloadable checkpoint to attached HostStore.
        let offload_outcome = if let Some(cp_id) = final_cp {
            self.offer_to_host_store(cp_id, req.role, req.prefill_ns)?
        } else {
            None
        };

        self.total_settled_turns += 1;
        Ok(TurnSettlement {
            session_id: req.session_id,
            checkpoint: final_cp,
            checkpoint_ready: cp_ready,
            consumed_tokens,
            awakened_followers,
            pruned_side_leaves,
            offload_outcome,
            continuation,
        })
    }

    /// Atomically abort a live session: fails over any led prefill flight to the next
    /// eligible follower (preventing deadlocks), unregisters inbound waiters, cancels
    /// uncommitted reservation guards, unpins GPU checkpoints, optionally discards the
    /// aborted branch strictly past its parent trunk (without inflating GDSF clock `L`!),
    /// and releases parent continuation pins.
    pub fn abort_session(
        &mut self,
        session_id: SessionId,
        discard_branch: bool,
    ) -> Result<AbortReport> {
        let session = self
            .sessions
            .remove(&session_id)
            .ok_or_else(|| Error::not_found(format!("unknown session {}", session_id.0)))?;

        // 1. Prefill & shared-trunk flight failover or follower detachment.
        // CRITICAL: For BOTH `LeaderPromoted` AND `FlightDissolved`, immediately look up &
        // pin the deepest ready GPU ancestor so resumed sessions inherit the GPU trunk with
        // ZERO duplicate prefill or page allocation!
        let mut all_failovers = self.single_flight.abort_prefill_session_all(session_id);
        for fo in &all_failovers {
            match fo {
                PrefillFailover::LeaderPromoted {
                    flight_id,
                    key,
                    new_leader,
                    ..
                } => {
                    if let Some((history, epoch, prompt_len)) = self.sessions.get(new_leader).map(|s| {
                        (s.history.clone(), s.demand_epoch, s.history.token_count())
                    }) {
                        let promoted_parent =
                            self.cache.lookup(&history).ok().and_then(|l| l.checkpoint);
                        if let Some(cp_id) = promoted_parent
                            && self.cache.pin(cp_id).is_ok()
                        {
                            let _ = self.cache.touch_hit(cp_id, epoch);
                            if let Some(promoted) = self.sessions.get_mut(new_leader)
                                && let Some(old) = promoted.pinned_checkpoint.replace(cp_id)
                            {
                                let _ = self.cache.unpin(old);
                            }
                        }
                        if let Some(promoted) = self.sessions.get_mut(new_leader) {
                            promoted.phase = SessionPhase::Active;
                            promoted.last_heartbeat = Instant::now();
                            if key.prefix.consumed_tokens < prompt_len {
                                promoted.leading_trunk_flight =
                                    Some((*flight_id, key.prefix.consumed_tokens));
                            } else {
                                promoted.leading_flight = Some(*flight_id);
                            }
                        }
                    }
                }
                PrefillFailover::FlightDissolved {
                    released_followers, ..
                } => {
                    for &fid in released_followers {
                        if let Some((history, epoch)) = self
                            .sessions
                            .get(&fid)
                            .map(|s| (s.history.clone(), s.demand_epoch))
                        {
                            let parent_cp =
                                self.cache.lookup(&history).ok().and_then(|l| l.checkpoint);
                            if let Some(cp_id) = parent_cp
                                && self.cache.pin(cp_id).is_ok()
                            {
                                let _ = self.cache.touch_hit(cp_id, epoch);
                                if let Some(s) = self.sessions.get_mut(&fid)
                                    && let Some(old) = s.pinned_checkpoint.replace(cp_id)
                                {
                                    let _ = self.cache.unpin(old);
                                }
                            }
                            if let Some(s) = self.sessions.get_mut(&fid) {
                                s.phase = SessionPhase::Active;
                                s.last_heartbeat = Instant::now();
                            }
                        }
                    }
                }
                _ => {}
            }
        }
        let failover = if all_failovers.is_empty() {
            PrefillFailover::None
        } else {
            all_failovers.remove(0)
        };
        let secondary_failovers = all_failovers;

        // 2. Detach from any inbound restore flight (keeps DMA alive for siblings/clean rollback).
        let _ = self.single_flight.cancel_inbound_waiter(session_id);

        // 3. Cancel uncommitted reservation guards owned by this session.
        self.pool.cancel_owner(session_id.0);

        // 4. Release active GPU checkpoint pin.
        if let Some(cp_id) = session.pinned_checkpoint {
            let _ = self.cache.unpin(cp_id);
        }

        // 5. Optionally prune worker-private checkpoints (both ready & pending async flushes!)
        // strictly past `retain_boundary_tokens`.
        let mut retired_pages = 0usize;
        let mut retired_snapshots = 0usize;
        if discard_branch {
            if let Some(pending_id) = session.pending_own_checkpoint
                && let Ok(retired) = self.cache.cancel_publication(pending_id)
            {
                retired_pages += retired.pages.len();
                retired_snapshots += 1;
                let report = EvictionReport {
                    pages_scheduled: retired.pages.len(),
                    snapshots_scheduled: 1,
                    retired: vec![retired],
                };
                self.retire_eviction_report(&report)?;
                self.total_side_leaves_pruned += 1;
            }
            let mut histories = session.intermediate_flushes;
            histories.push(session.history);
            let report = self
                .cache
                .evict_branch(&histories, session.retain_boundary_tokens)?;
            retired_pages += report.pages_scheduled;
            retired_snapshots += report.snapshots_scheduled;
            self.retire_eviction_report(&report)?;
            self.total_side_leaves_pruned += report.retired.len() as u64;
        }

        // 6. Release parent continuation pin.
        if let Some(parent_id) = &session.parent_continuation_id {
            self.continuations.unpin(parent_id);
        }

        self.total_aborted_sessions += 1;
        Ok(AbortReport {
            session_id,
            failover,
            secondary_failovers,
            retired_pages,
            retired_snapshots,
        })
    }

    fn settle_inbound_restore(
        &mut self,
        key: PrefixKey,
        success: bool,
    ) -> Result<(bool, Vec<SessionId>)> {
        let Some(flight) = self.single_flight.take_inbound_flight(&key) else {
            return Ok((false, Vec::new()));
        };
        if !success {
            return self.rollback_inbound_flight(flight);
        }
        let proposal = Publication {
            parent: flight.parent,
            consumed_tokens: key.consumed_tokens,
            tail_pages: flight.pages.clone(),
            snapshot: StateSnapshot {
                id: flight.snapshot,
                consumed_tokens: key.consumed_tokens,
            },
            ready_after: self.completed_fence,
        };
        let snapshot_backing_pages = self
            .pool
            .snapshot_pages()
            .get(flight.snapshot.0 as usize)
            .map_or(0, |r| r.len());
        let cost = CheckpointCost {
            prefill_ns: 0,
            snapshot_backing_pages,
            host_restore_ns: flight.estimated_restore_ns,
        };
        let has_fresh_waiter = flight.waiters.iter().any(|&(_, fresh)| fresh);
        let pub_res = match self.cache.publish_with_retention_and_cost(
            &flight.history,
            &proposal,
            flight.role,
            flight.demand_epoch,
            has_fresh_waiter,
            cost,
        ) {
            Ok(res) => res,
            Err(_) => return self.rollback_inbound_flight(flight),
        };
        let (cp_id, ready) = match pub_res {
            PublishResult::Created { id, ready } => {
                self.pool.mark_mandatory_published(flight.snapshot)?;
                (id, ready)
            }
            PublishResult::Existing { id, ready } => {
                for p in &flight.pages {
                    self.pool.release_page(*p, false);
                }
                self.pool.release_mandatory(flight.snapshot)?;
                (id, ready)
            }
        };
        if flight.preserve_boundary {
            self.cache.preserve_boundary(cp_id)?;
        }
        if let Some(parent_cp) = flight.parent {
            self.cache.unpin(parent_cp)?;
        }
        if !ready {
            let mut failed = Vec::new();
            for (sid, _) in flight.waiters {
                if let Some(s) = self.sessions.get_mut(&sid) {
                    s.phase = SessionPhase::Active;
                    failed.push(sid);
                }
            }
            return Ok((false, failed));
        }
        if matches!(pub_res, PublishResult::Created { .. }) {
            if has_fresh_waiter {
                self.cache.touch_hit(cp_id, flight.demand_epoch)?;
            } else {
                self.cache.touch(cp_id, flight.demand_epoch)?;
            }
        }
        self.offered_checkpoints.insert(cp_id);
        self.offered_keys.insert(key);
        let mut awakened = Vec::new();
        for (sid, _) in flight.waiters {
            if let Some(s) = self.sessions.get_mut(&sid) {
                self.cache.pin(cp_id)?;
                if let Some(old) = s.pinned_checkpoint.replace(cp_id) {
                    let _ = self.cache.unpin(old);
                }
                s.phase = SessionPhase::Active;
                awakened.push(sid);
            }
        }
        Ok((true, awakened))
    }

    fn rollback_inbound_flight(&mut self, flight: InboundFlight) -> Result<(bool, Vec<SessionId>)> {
        for p in flight.pages {
            self.pool.release_page(p, false);
        }
        self.pool.release_mandatory(flight.snapshot)?;
        // Preserve any already-resident GPU parent checkpoint for every waiting session
        // before releasing the flight's own parent pin so waiters degrade smoothly to GPU prefix!
        let parent_ready = flight
            .parent
            .filter(|&pid| self.cache.checkpoint(pid).is_ok_and(|n| n.ready()));
        let mut failed = Vec::new();
        for (sid, _) in flight.waiters {
            if let Some(s) = self.sessions.get_mut(&sid) {
                if let Some(parent_cp) = parent_ready
                    && self.cache.pin(parent_cp).is_ok()
                {
                    let _ = self.cache.touch_hit(parent_cp, s.demand_epoch);
                    if let Some(old) = s.pinned_checkpoint.replace(parent_cp) {
                        let _ = self.cache.unpin(old);
                    }
                }
                s.phase = SessionPhase::Active;
                s.last_heartbeat = Instant::now();
                failed.push(sid);
            }
        }
        if let Some(parent_cp) = flight.parent {
            self.cache.unpin(parent_cp)?;
        }
        Ok((false, failed))
    }

    /// Authoritative **Reconciliation, Settlement, and Finality** pass across all
    /// subsystems: advances GPU completion fences, reconciles all host store events,
    /// settles completed inbound restores and outbound copy-out pins, activates deferred
    /// offloads, and audits all formal invariants plus exact KV page conservation.
    pub fn reconcile_and_settle(&mut self, completed_fence: Fence) -> Result<FinalityReport> {
        if completed_fence < self.completed_fence {
            return Err(Error::state(
                "reconciliation fence must not move backwards",
            ));
        }
        self.completed_fence = completed_fence;

        // 1. Advance completion fences on cache and aliased pool.
        let update = self.cache.advance_completed(completed_fence)?;
        let reclaimed_snaps = self.pool.advance_completed(completed_fence)?;
        let reclaimed_pages = update.reusable.pages.len();
        for page in update.reusable.pages {
            self.pool.release_page(page, false);
        }

        // 2. Promote newly ready snapshots from Copying -> Published and pin waiting followers.
        for &cp_id in &update.published {
            if let Ok(node) = self.cache.checkpoint(cp_id) {
                let snap = node.snapshot();
                if self
                    .pool
                    .row_state(snap)
                    .is_some_and(|st| st.phase == RowPhase::Copying)
                {
                    self.pool.publish(snap)?;
                }
            }
            for s in self.sessions.values_mut() {
                if s.pending_checkpoint == Some(cp_id) {
                    self.cache.pin(cp_id)?;
                    self.cache.touch_hit(cp_id, s.demand_epoch)?;
                    if let Some(old) = s.pinned_checkpoint {
                        let _ = self.cache.unpin(old);
                    }
                    s.pinned_checkpoint = Some(cp_id);
                    s.pending_checkpoint = None;
                }
                if s.pending_own_checkpoint == Some(cp_id) {
                    self.cache.pin(cp_id)?;
                    if let Some(old) = s.pinned_checkpoint {
                        let _ = self.cache.unpin(old);
                    }
                    s.pinned_checkpoint = Some(cp_id);
                    s.pending_own_checkpoint = None;
                }
            }
        }

        // 3. Flush deferred offloads whose checkpoints are now GPU-ready.
        let deferred: Vec<_> = self.deferred_offloads.drain(..).collect();
        for (cp_id, role, prefill_ns) in deferred {
            let _ = self.offer_to_host_store(cp_id, role, prefill_ns);
        }

        // 4. Poll and reconcile HostStore events (Stored, Deferred, Fetched).
        let mut events = Vec::new();
        let inbound_rate = if let Some(store) = self.host_store.as_mut() {
            store.poll(&mut events)?;
            store.stats().inbound_rate.max(1.0)
        } else {
            1.0
        };
        let mut settled_host_stores = 0usize;
        let mut settled_inbound_ok = 0usize;
        let mut settled_inbound_failed = 0usize;
        let mut awakened_inbound_sessions = Vec::new();
        let mut failed_inbound_sessions = Vec::new();

        for ev in events {
            match ev {
                StoreEvent::Stored {
                    checkpoint,
                    key,
                    result,
                } => {
                    if self.in_flight_stores.remove(&checkpoint).is_some() {
                        let _ = self.cache.unpin(checkpoint);
                    }
                    match result {
                        Ok(bytes) => {
                            let est_ns = ((bytes as f64 / inbound_rate) * 1e9) as u64;
                            self.cache
                                .set_host_restore_ns(checkpoint, Some(est_ns.max(1)));
                            settled_host_stores += 1;
                        }
                        Err(_) => {
                            self.offered_checkpoints.remove(&checkpoint);
                            self.offered_keys.remove(&key);
                        }
                    }
                }
                StoreEvent::Deferred { checkpoint, .. } => {
                    if let Some(info) = self.in_flight_stores.remove(&checkpoint) {
                        let _ = self.cache.unpin(checkpoint);
                        self.offered_keys.remove(&info.key);
                    }
                    self.offered_checkpoints.remove(&checkpoint);
                }
                StoreEvent::Fetched { key, result } => {
                    let (ok, sessions) = self.settle_inbound_restore(key, result.is_ok())?;
                    if ok {
                        settled_inbound_ok += 1;
                        awakened_inbound_sessions.extend(sessions);
                    } else {
                        settled_inbound_failed += 1;
                        failed_inbound_sessions.extend(sessions);
                    }
                }
            }
        }

        // 5. Full-stack formal invariant audit (GPU cache + aliased pool + attached HostStore
        //    + exact physical KV page conservation).
        let cache_ok = self.cache.verify_invariants().is_ok();
        let pool_ok = self.pool.verify_invariants().is_ok();
        let host_invariants_ok = self
            .host_store
            .as_ref()
            .is_none_or(|s| s.verify_invariants().is_ok());
        let allocated_kv = self.pool.allocated_kv_page_count();
        let accounted_kv =
            self.cache.stats().owned_pages + self.single_flight.inbound_reserved_pages();
        let leaked_pages = allocated_kv.abs_diff(accounted_kv);
        let invariants_ok = cache_ok && pool_ok && host_invariants_ok && leaked_pages == 0;

        Ok(FinalityReport {
            completed_fence,
            published_checkpoints: update.published,
            reclaimed_pages,
            reclaimed_snapshots: reclaimed_snaps.len(),
            settled_inbound_ok,
            settled_inbound_failed,
            awakened_inbound_sessions,
            failed_inbound_sessions,
            settled_host_stores,
            active_sessions: self.sessions.len(),
            active_prefill_flights: self.single_flight.prefill_flight_count(),
            active_inbound_flights: self.single_flight.inbound_flight_count(),
            prefill_dedup_hits: self.single_flight.prefill_dedup_hits(),
            inbound_dedup_hits: self.single_flight.inbound_dedup_hits(),
            side_leaves_pruned: self.total_side_leaves_pruned,
            leaked_pages,
            host_invariants_ok,
            invariants_ok,
        })
    }

    /// Wrap this orchestrator in a thread-safe, clonable [`SharedKvCacheEngine`] handle
    /// providing RAII [`SessionLease`] guards for concurrent multi-agent runtimes.
    pub fn into_shared(self) -> SharedKvCacheEngine {
        SharedKvCacheEngine::new(self)
    }
}

// ============================================================================
// Thread-Safe Ergonomic Handle, Zero-Spin Condvar Waiter, & RAII SessionLease
// ============================================================================

struct SharedEngineInner {
    engine: Mutex<KvCacheEngine>,
    ready_cv: Condvar,
}

/// Clonable, `Send + Sync` thread-safe handle over [`KvCacheEngine`] for concurrent
/// multi-agent runtimes, issuing panic-safe RAII [`SessionLease`] guards with zero-spin
/// `Condvar`-backed single-flight wakeups ([`SessionLease::wait_until_ready`]).
#[derive(Clone)]
pub struct SharedKvCacheEngine {
    inner: Arc<SharedEngineInner>,
}

impl SharedKvCacheEngine {
    pub fn new(engine: KvCacheEngine) -> Self {
        Self {
            inner: Arc::new(SharedEngineInner {
                engine: Mutex::new(engine),
                ready_cv: Condvar::new(),
            }),
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, KvCacheEngine> {
        self.inner
            .engine
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Run a scoped inspection or mutation closure against the underlying [`KvCacheEngine`].
    pub fn with_engine<R>(&self, f: impl FnOnce(&mut KvCacheEngine) -> R) -> R {
        let mut guard = self.lock();
        f(&mut guard)
    }

    /// Capture a point-in-time [`EngineTelemetry`] snapshot.
    pub fn telemetry(&self) -> EngineTelemetry {
        self.lock().telemetry()
    }

    /// Admit a session and return an RAII [`SessionLease`] that automatically aborts,
    /// fails over any led prefill/trunk flight, notifies waiting siblings, releases pins,
    /// and prunes uncommitted branches if dropped without explicit settlement.
    pub fn admit(&self, req: SessionRequest) -> Result<SessionLease> {
        let decision = self.lock().admit_session(req)?;
        let session_id = decision.session_id();
        Ok(SessionLease {
            engine: self.clone(),
            session_id,
            decision,
            discard_on_drop: true,
            active: true,
        })
    }

    /// O(1) exact settled-continuation lookup (verified against prompt tokens, header,
    /// and conditioning) for idempotent retry deduplication.
    pub fn find_settled_continuation(
        &self,
        header: &ContinuationHeader,
        tokens: &[u32],
        conditioning: &[ConditioningEvent],
    ) -> Result<Option<Arc<ContinuationRecord>>> {
        self.lock()
            .find_settled_continuation(header, tokens, conditioning)
    }

    /// Atomic TOCTOU-free idempotent admission bridge: under one engine lock, returns
    /// [`SettledOrAdmitted::AlreadySettled`] if an exact matching continuation has already
    /// been settled (zero duplicate prefill AND zero duplicate decode on async retries), or
    /// admits a live RAII [`SessionLease`] via the full 5-stage single-flight cascade.
    pub fn admit_or_reuse_settled(&self, req: SessionRequest) -> Result<SettledOrAdmitted> {
        let mut guard = self.lock();
        if let Some(settled) =
            guard.find_settled_continuation(&req.header, &req.tokens, &req.conditioning)?
        {
            return Ok(SettledOrAdmitted::AlreadySettled(settled));
        }
        let decision = guard.admit_session(req)?;
        let session_id = decision.session_id();
        Ok(SettledOrAdmitted::Admitted(SessionLease {
            engine: self.clone(),
            session_id,
            decision,
            discard_on_drop: true,
            active: true,
        }))
    }

    pub fn close_gracefully(
        &self,
        final_fence: Fence,
        force_abort_sessions: bool,
    ) -> Result<FinalityReport> {
        let res = self
            .lock()
            .close_gracefully(final_fence, force_abort_sessions);
        self.inner.ready_cv.notify_all();
        res
    }

    pub fn fork_session(
        &self,
        parent_continuation_id: &str,
        child_continuation_id: &str,
        child_write_policy: PrefixCacheWritePolicy,
    ) -> Result<Arc<ContinuationRecord>> {
        self.lock()
            .fork_session(parent_continuation_id, child_continuation_id, child_write_policy)
    }

    pub fn reconcile_divergent_branches(
        &self,
        winner_continuation_id: &str,
        loser_continuation_ids: &[&str],
        promote_winner_to_anchor: bool,
        prune_loser_gpu_branches: bool,
    ) -> Result<ReconciliationAuditEntry> {
        let res = self.lock().reconcile_divergent_branches(
            winner_continuation_id,
            loser_continuation_ids,
            promote_winner_to_anchor,
            prune_loser_gpu_branches,
        );
        self.inner.ready_cv.notify_all();
        res
    }

    pub fn reap_expired_sessions(&self, max_idle: Duration) -> Result<Vec<AbortReport>> {
        let res = self.lock().reap_expired_sessions(max_idle);
        self.inner.ready_cv.notify_all();
        res
    }

    pub fn reconcile_and_settle(&self, completed_fence: Fence) -> Result<FinalityReport> {
        let res = self.lock().reconcile_and_settle(completed_fence);
        self.inner.ready_cv.notify_all();
        res
    }

    pub fn inspect_session(&self, session_id: SessionId) -> Option<SessionContextView> {
        self.lock().inspect_session(session_id)
    }

    pub fn snapshot_quote_pool(&self) -> SnapshotQuotePool {
        self.lock().snapshot_quote_pool()
    }

    pub fn save_continuations(&self, path: &Path) -> Result<usize> {
        self.lock().save_continuations(path)
    }

    pub fn load_continuations(&self, path: &Path) -> Result<usize> {
        self.lock().load_continuations(path)
    }
}

/// Result of [`SharedKvCacheEngine::admit_or_reuse_settled`]: either an already-settled
/// exact matching continuation (preventing duplicate prefill and decode on retries) or a
/// freshly admitted RAII [`SessionLease`].
pub enum SettledOrAdmitted {
    AlreadySettled(Arc<ContinuationRecord>),
    Admitted(SessionLease),
}

/// Panic-safe, `?`-safe RAII lease representing one live session on [`SharedKvCacheEngine`].
///
/// Dropping a `SessionLease` without calling [`Self::settle`] or [`Self::abort`]
/// automatically invokes `abort_session(self.session_id, self.discard_on_drop)` and
/// wakes all waiting single-flight followers via `Condvar::notify_all`.
pub struct SessionLease {
    engine: SharedKvCacheEngine,
    session_id: SessionId,
    decision: AdmissionDecision,
    discard_on_drop: bool,
    active: bool,
}

impl SessionLease {
    pub fn decision(&self) -> &AdmissionDecision {
        &self.decision
    }

    pub fn session_id(&self) -> SessionId {
        self.session_id
    }

    pub fn is_waiting(&self) -> bool {
        self.engine.lock().session_is_waiting(self.session_id)
    }

    pub fn checkpoint(&self) -> Option<CheckpointId> {
        self.engine.lock().session_checkpoint(self.session_id)
    }

    /// Inspect this lease's live context bindings and single-flight status in O(1).
    pub fn inspect(&self) -> Option<SessionContextView> {
        self.engine.inspect_session(self.session_id)
    }

    /// Control whether dropping this lease implicitly prunes uncommitted branch checkpoints
    /// strictly past its parent continuation boundary (default: `true`).
    pub fn set_discard_on_drop(&mut self, discard: bool) {
        self.discard_on_drop = discard;
    }

    pub fn heartbeat(&self) -> Result<()> {
        self.engine.lock().heartbeat(self.session_id)
    }

    /// Block with ZERO CPU spin on the engine's condition variable until this session's
    /// upstream single-flight dependency (exact prefill leader, shared-trunk leader, or
    /// inbound host restore) completes, fails over to promote this session as Leader, or
    /// `timeout` elapses.
    pub fn wait_until_ready(&self, timeout: Duration) -> Result<WaitOutcome> {
        let deadline = Instant::now() + timeout;
        let mut guard = self.engine.lock();
        loop {
            let s = guard.sessions.get(&self.session_id).ok_or_else(|| {
                Error::not_found(format!("session {} no longer exists", self.session_id.0))
            })?;
            if s.phase == SessionPhase::Active && s.pending_checkpoint.is_none() {
                if let Some((fid, tok)) = s.leading_trunk_flight {
                    return Ok(WaitOutcome::PromotedToLeader {
                        flight_id: fid,
                        trunk_tokens: Some(tok),
                        gpu_checkpoint: s.pinned_checkpoint,
                    });
                }
                if let Some(fid) = s.leading_flight {
                    return Ok(WaitOutcome::PromotedToLeader {
                        flight_id: fid,
                        trunk_tokens: None,
                        gpu_checkpoint: s.pinned_checkpoint,
                    });
                }
                return Ok(WaitOutcome::Ready {
                    checkpoint: s.pinned_checkpoint,
                });
            }
            let now = Instant::now();
            if now >= deadline {
                return Ok(WaitOutcome::TimedOut);
            }
            let (next_guard, _) = self
                .engine
                .inner
                .ready_cv
                .wait_timeout(guard, deadline - now)
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard = next_guard;
        }
    }

    /// Run the second-stage hierarchical single-flight barrier after waking from a
    /// shared-trunk or partial inbound-restore flight, preventing post-wait suffix stampedes.
    pub fn claim_remaining_prefill(&self) -> Result<PostWaitDecision> {
        self.engine.lock().claim_post_wait_execution(self.session_id)
    }

    /// Unified multi-stage hierarchical wait-and-claim loop (`Trunk -> Sub-Trunk -> Exact Prompt`):
    /// sleeps with zero CPU spin until the upstream flight completes, runs the post-wait suffix
    /// single-flight barrier, automatically keeps sleeping if another sibling claimed the
    /// identical suffix first, and returns `Ok(Some(decision))` once this session either has an
    /// exact GPU hit (`ReadyExact`) or owns the single-flight leader slot (`ExecuteAsLeader` /
    /// `ExecuteIsolated`). Returns `Ok(None)` if `timeout` elapses first.
    pub fn wait_until_claimed(&self, timeout: Duration) -> Result<Option<PostWaitDecision>> {
        let deadline = Instant::now() + timeout;
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            match self.wait_until_ready(remaining)? {
                WaitOutcome::TimedOut => return Ok(None),
                WaitOutcome::PromotedToLeader {
                    flight_id,
                    trunk_tokens,
                    gpu_checkpoint,
                } => {
                    let consumed_tokens = {
                        let guard = self.engine.lock();
                        gpu_checkpoint
                            .and_then(|cp| guard.cache.checkpoint(cp).ok())
                            .map_or(0, |n| n.prefix().consumed_tokens)
                    };
                    return Ok(Some(PostWaitDecision::ExecuteAsLeader {
                        flight_id,
                        trunk_tokens,
                        checkpoint: gpu_checkpoint,
                        consumed_tokens,
                    }));
                }
                WaitOutcome::Ready { .. } => match self.claim_remaining_prefill()? {
                    PostWaitDecision::JoinedFlight { .. } => {
                        if Instant::now() >= deadline {
                            return Ok(None);
                        }
                    }
                    final_decision => return Ok(Some(final_decision)),
                },
            }
        }
    }

    pub fn flush(
        &self,
        consumed_tokens: u64,
        role: RetentionRole,
        prefill_ns: u64,
        ready_after: Option<Fence>,
    ) -> Result<FlushOutcome> {
        let res = self.engine.lock().flush_checkpoint(
            self.session_id,
            consumed_tokens,
            role,
            prefill_ns,
            ready_after,
        );
        self.engine.inner.ready_cv.notify_all();
        res
    }

    /// Consume the lease and settle the turn into finality, notifying any awakened followers.
    /// If settlement fails, the session is aborted cleanly on drop rather than leaking.
    pub fn settle(mut self, mut req: TurnSettlementRequest) -> Result<TurnSettlement> {
        req.session_id = self.session_id;
        let res = self.engine.lock().settle_turn(req);
        if res.is_ok() {
            self.active = false;
        }
        self.engine.inner.ready_cv.notify_all();
        res
    }

    /// Explicitly abort this session, disarm the RAII drop guard, and wake waiting followers.
    pub fn abort(mut self, discard_branch: bool) -> Result<AbortReport> {
        self.active = false;
        let res = self
            .engine
            .lock()
            .abort_session(self.session_id, discard_branch);
        self.engine.inner.ready_cv.notify_all();
        res
    }
}

impl Drop for SessionLease {
    fn drop(&mut self) {
        if self.active {
            self.active = false;
            let _ = self
                .engine
                .lock()
                .abort_session(self.session_id, self.discard_on_drop);
            self.engine.inner.ready_cv.notify_all();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_header(salt: Option<&str>, policy: PrefixCacheWritePolicy) -> ContinuationHeader {
        ContinuationHeader::new(
            "llama-test",
            b"system: you are helpful\ntools: [search]",
            [("temperature".to_owned(), -0.0_f32)],
            salt.map(str::to_owned),
            policy,
        )
    }

    #[test]
    fn continuation_store_protects_pinned_parents_and_fails_closed_on_divergence() {
        let store = ContinuationStore::with_limits(2, DEFAULT_MAX_CONTINUATION_BYTES);
        let h = sample_header(None, PrefixCacheWritePolicy::Default);
        let parent = store
            .put(NewContinuation {
                continuation_id: "trunk-1".into(),
                parent_continuation_id: None,
                header: h.clone(),
                consumed_tokens: 4,
                prefix_key: PrefixKey {
                    consumed_tokens: 4,
                    digest: [1; 16],
                },
                checkpoint_id: Some(CheckpointId::new(1)),
                prompt_tokens: Arc::new(vec![10, 20, 30, 40]),
                generated_tokens: Arc::new(Vec::new()),
                conditioning: Arc::new(Vec::new()),
                prefix_boundary_tokens: 4,
            })
            .unwrap();

        // Child fork pins trunk-1 via active_children!
        let _child = store
            .put(NewContinuation {
                continuation_id: "worker-1".into(),
                parent_continuation_id: Some("trunk-1".into()),
                header: h.clone(),
                consumed_tokens: 6,
                prefix_key: PrefixKey {
                    consumed_tokens: 6,
                    digest: [2; 16],
                },
                checkpoint_id: Some(CheckpointId::new(2)),
                prompt_tokens: Arc::new(vec![10, 20, 30, 40, 50, 60]),
                generated_tokens: Arc::new(Vec::new()),
                conditioning: Arc::new(Vec::new()),
                prefix_boundary_tokens: 6,
            })
            .unwrap();
        assert_eq!(store.active_children("trunk-1"), 1);
        // Deleting trunk-1 while worker-1 exists fails closed!
        assert!(store.delete("trunk-1").is_err());

        // Inserting a 3rd entry evicts unpinned worker-1 (NOT pinned trunk-1)!
        let _other = store
            .put(NewContinuation {
                continuation_id: "other-1".into(),
                parent_continuation_id: None,
                header: h.clone(),
                consumed_tokens: 4,
                prefix_key: PrefixKey {
                    consumed_tokens: 4,
                    digest: [3; 16],
                },
                checkpoint_id: None,
                prompt_tokens: Arc::new(vec![9, 8, 7, 6]),
                generated_tokens: Arc::new(Vec::new()),
                conditioning: Arc::new(Vec::new()),
                prefix_boundary_tokens: 4,
            })
            .unwrap();
        assert!(store.peek("trunk-1").is_some());
        assert!(store.peek("worker-1").is_none());
        assert_eq!(store.active_children("trunk-1"), 0);

        // Exact prefix verification succeeds on exact extension and fails closed on 1-token flip.
        assert!(verify_exact_prefix(&parent, &[10, 20, 30, 40, 99], &[], &h).is_ok());
        assert!(verify_exact_prefix(&parent, &[10, 20, 31, 40, 99], &[], &h).is_err());
        let salted = sample_header(Some("tenant-b"), PrefixCacheWritePolicy::Default);
        assert!(verify_exact_prefix(&parent, &[10, 20, 30, 40, 99], &[], &salted).is_err());
    }

    #[test]
    fn single_flight_deduplicates_prefill_and_promotes_follower_on_leader_abort() {
        let mut sf = SingleFlightCoordinator::new();
        let key = FlightKey {
            prefix: PrefixKey {
                consumed_tokens: 128,
                digest: [7; 16],
            },
            header_fingerprint: [9; 32],
        };
        let d1 = sf.acquire_prefill(key, SessionId(1), PrefixCacheWritePolicy::Default, 128);
        let d2 = sf.acquire_prefill(key, SessionId(2), PrefixCacheWritePolicy::Default, 128);
        let d3 = sf.acquire_prefill(key, SessionId(3), PrefixCacheWritePolicy::GpuOnly, 128);
        assert!(matches!(d1, PrefillDecision::Leader { .. }));
        assert!(matches!(
            d2,
            PrefillDecision::Follower {
                leader: SessionId(1),
                ..
            }
        ));
        assert!(matches!(
            d3,
            PrefillDecision::Follower {
                leader: SessionId(1),
                ..
            }
        ));
        assert_eq!(sf.prefill_dedup_hits(), 2);

        // Leader aborts -> Session 2 automatically promoted to leader!
        let failover = sf.abort_prefill_session(SessionId(1));
        let flight_id = match failover {
            PrefillFailover::LeaderPromoted {
                flight_id,
                new_leader,
                remaining_followers,
                ..
            } => {
                assert_eq!(new_leader, SessionId(2));
                assert_eq!(remaining_followers, 1);
                flight_id
            }
            other => panic!("expected leader promotion, got {other:?}"),
        };
        assert_eq!(sf.leader_failovers(), 1);
        let settled = sf.settle_prefill(flight_id, CheckpointId::new(42)).unwrap();
        assert_eq!(settled.followers, vec![SessionId(3)]);
        assert_eq!(sf.prefill_flight_count(), 0);
    }
}
