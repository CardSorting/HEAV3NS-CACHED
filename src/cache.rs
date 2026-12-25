// SPDX-License-Identifier: Apache-2.0

//! Immutable GPU prefix checkpoint metadata with explicit fence readiness,
//! offload-aware GDSF eviction, single-child ancestor compaction, and two-tier
//! device/host VMM page migration tracking.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::ops::ControlFlow;

use crate::hash::PrefixHistory;
use crate::types::{
    CheckpointId, Error, Fence, PageId, PrefixKey, Result, RetentionRank, RetentionRole,
    SnapshotId,
};

/// Reuse priority multiplier for cross-request reused checkpoints in GDSF
/// eviction ordering (`f = 4` for reused entries, `1` for un-reused entries).
pub const REUSE_PRIORITY_MULTIPLIER: u128 = 4;

/// Cold-start prefill cost fallback (8,000 tokens/s = 125,000 ns/token) used
/// when a checkpoint is published before prefill graphs have been measured.
pub const FALLBACK_NS_PER_TOKEN: u64 = 125_000;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StateSnapshot {
    pub id: SnapshotId,
    pub consumed_tokens: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Publication {
    pub parent: Option<CheckpointId>,
    pub consumed_tokens: u64,
    pub tail_pages: Vec<PageId>,
    pub snapshot: StateSnapshot,
    pub ready_after: Fence,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PublishResult {
    Created { id: CheckpointId, ready: bool },
    Existing { id: CheckpointId, ready: bool },
}

impl PublishResult {
    pub fn id(self) -> CheckpointId {
        match self {
            Self::Created { id, .. } | Self::Existing { id, .. } => id,
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CheckpointCost {
    pub prefill_ns: u64,
    pub snapshot_backing_pages: usize,
    pub host_restore_ns: Option<u64>,
}

#[derive(Clone, Debug)]
pub struct Checkpoint {
    id: CheckpointId,
    parent: Option<CheckpointId>,
    prefix: PrefixKey,
    bucket: [u8; 16],
    tail_pages: Vec<PageId>,
    snapshot: SnapshotId,
    ready_after: Fence,
    ready: bool,
    last_use: Fence,
    child_count: usize,
    only_child: Option<CheckpointId>,
    direct_pins: u64,
    pins: u64,
    accessed: u64,
    role: RetentionRole,
    preserve_boundary: bool,
    reused: bool,
    prefill_ns: u64,
    snapshot_backing_pages: usize,
    host_restore_ns: Option<u64>,
    clock_base_l: u128,
    offloadable: bool,
}

impl Checkpoint {
    pub fn retention_rank(&self) -> RetentionRank {
        RetentionRank {
            use_epoch: self.accessed,
            role: self.role,
            consumed_tokens: self.prefix.consumed_tokens,
        }
    }

    pub fn id(&self) -> CheckpointId {
        self.id
    }
    pub fn parent(&self) -> Option<CheckpointId> {
        self.parent
    }
    pub fn prefix(&self) -> PrefixKey {
        self.prefix
    }
    pub fn bucket(&self) -> [u8; 16] {
        self.bucket
    }
    pub fn tail_pages(&self) -> &[PageId] {
        &self.tail_pages
    }
    pub fn snapshot(&self) -> SnapshotId {
        self.snapshot
    }
    pub fn ready(&self) -> bool {
        self.ready
    }
    pub fn pin_count(&self) -> u64 {
        self.pins
    }
    pub fn direct_pins(&self) -> u64 {
        self.direct_pins
    }
    pub fn child_count(&self) -> usize {
        self.child_count
    }
    pub fn only_child(&self) -> Option<CheckpointId> {
        self.only_child
    }
    pub fn role(&self) -> RetentionRole {
        self.role
    }
    pub fn accessed(&self) -> u64 {
        self.accessed
    }
    pub fn reused(&self) -> bool {
        self.reused
    }
    pub fn prefill_ns(&self) -> u64 {
        self.prefill_ns
    }
    pub fn host_restore_ns(&self) -> Option<u64> {
        self.host_restore_ns
    }
    pub fn preserves_boundary(&self) -> bool {
        self.preserve_boundary
    }
    pub fn ready_after_fence(&self) -> Fence {
        self.ready_after
    }
    pub fn last_use_fence(&self) -> Fence {
        self.last_use
    }
    pub fn last_write_fence(&self) -> Fence {
        self.last_use.max(self.ready_after)
    }
    pub fn offloadable(&self) -> bool {
        self.offloadable
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Lookup {
    pub checkpoint: Option<CheckpointId>,
    pub consumed_tokens: u64,
    pub pages: Vec<PageId>,
    pub snapshot: Option<SnapshotId>,
}

/// Logically evicted resources, which are not yet permission to reuse storage.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RetiredResources {
    pub checkpoint: CheckpointId,
    pub key: PrefixKey,
    /// The single child that took this checkpoint's pages when it was compacted.
    pub heir: Option<CheckpointId>,
    pub pages: Vec<PageId>,
    pub snapshot: SnapshotId,
    pub retire_after: Fence,
}

/// Storage that eviction could retire, as projected by `reclaimable_if_pinned`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Reclaimable {
    pub pages: Vec<PageId>,
    pub snapshots: Vec<SnapshotId>,
}

/// One release reported by `PrefixCheckpointCache::walk_reclaimable`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReclaimStep<'a> {
    Snapshot(SnapshotId),
    Pages(&'a [PageId]),
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ReclaimedResources {
    pub pages: Vec<PageId>,
    pub snapshots: Vec<SnapshotId>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CompletionUpdate {
    pub published: Vec<CheckpointId>,
    pub reusable: ReclaimedResources,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct EvictionTarget {
    pub pages: usize,
    pub snapshots: usize,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct EvictionReport {
    pub retired: Vec<RetiredResources>,
    pub pages_scheduled: usize,
    pub snapshots_scheduled: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CacheStats {
    pub published_checkpoints: usize,
    pub pending_checkpoints: usize,
    pub cached_pages: usize,
    pub pinned_cached_pages: usize,
    pub idle_cached_pages: usize,
    pub retired_pages: usize,
    pub retired_snapshots: usize,
    pub owned_pages: usize,
    pub owned_snapshots: usize,
}

/// CPU cache policy over externally allocated device/host KV storage.
#[derive(Clone)]
pub struct PrefixCheckpointCache {
    identity: [u8; 32],
    page_tokens: usize,
    page_capacity: u32,
    snapshot_capacity: u32,
    nodes: BTreeMap<CheckpointId, Checkpoint>,
    prefixes: HashMap<PrefixKey, CheckpointId>,
    buckets: HashMap<[u8; 16], Vec<CheckpointId>>,
    owned_pages: HashSet<PageId>,
    owned_snapshots: HashSet<SnapshotId>,
    retirement: Vec<RetiredResources>,
    completed: Fence,
    next_id: u64,
    clock: u64,
    ready_checkpoints: usize,
    unready_checkpoints: usize,
    tail_pages: usize,
    ready_tail_pages: usize,
    pinned_tail_pages: usize,
    direct_pinned_checkpoints: usize,
    inflation_l: u128,
}

impl PrefixCheckpointCache {
    pub fn new(
        identity: [u8; 32],
        page_capacity: u32,
        snapshot_capacity: u32,
        page_tokens: usize,
    ) -> Result<Self> {
        if page_tokens == 0 {
            return Err("physical cache pages require a positive token capacity".into());
        }
        Ok(Self {
            identity,
            page_tokens,
            page_capacity,
            snapshot_capacity,
            nodes: BTreeMap::new(),
            prefixes: HashMap::new(),
            buckets: HashMap::new(),
            owned_pages: HashSet::new(),
            owned_snapshots: HashSet::new(),
            retirement: Vec::new(),
            completed: Fence(0),
            next_id: 1,
            clock: 0,
            ready_checkpoints: 0,
            unready_checkpoints: 0,
            tail_pages: 0,
            ready_tail_pages: 0,
            pinned_tail_pages: 0,
            direct_pinned_checkpoints: 0,
            inflation_l: 0,
        })
    }

    pub fn identity(&self) -> [u8; 32] {
        self.identity
    }

    pub fn page_tokens(&self) -> usize {
        self.page_tokens
    }

    pub fn page_capacity(&self) -> u32 {
        self.page_capacity
    }

    pub fn snapshot_capacity(&self) -> u32 {
        self.snapshot_capacity
    }

    pub fn inflation_clock(&self) -> u128 {
        self.inflation_l
    }

    fn count(&mut self, node: &Checkpoint) {
        debug_assert_eq!(node.pins, 0);
        if node.ready {
            self.ready_checkpoints += 1;
            self.ready_tail_pages += node.tail_pages.len();
        } else {
            self.unready_checkpoints += 1;
        }
        self.tail_pages += node.tail_pages.len();
    }

    fn uncount(&mut self, node: &Checkpoint) {
        debug_assert_eq!(node.direct_pins, 0, "retired pinned checkpoint");
        if node.ready {
            self.ready_checkpoints -= 1;
            self.ready_tail_pages -= node.tail_pages.len();
        } else {
            self.unready_checkpoints -= 1;
        }
        self.tail_pages -= node.tail_pages.len();
    }

    pub fn completed(&self) -> Fence {
        self.completed
    }

    pub fn checkpoint(&self, id: CheckpointId) -> Result<&Checkpoint> {
        self.nodes
            .get(&id)
            .ok_or_else(|| Error::state(format!("unknown or retired checkpoint {}", id.value())))
    }

    pub fn checkpoints(&self) -> impl Iterator<Item = &Checkpoint> {
        self.nodes.values()
    }

    pub fn has_pins(&self) -> bool {
        self.direct_pinned_checkpoints != 0
    }

    pub fn single_child(&self, id: CheckpointId) -> Option<CheckpointId> {
        let node = self.nodes.get(&id)?;
        node.only_child
    }

    pub fn ready_by_prefix(&self, prefix: &PrefixKey) -> Option<CheckpointId> {
        let id = *self.prefixes.get(prefix)?;
        self.nodes[&id].ready.then_some(id)
    }

    pub fn chain(&self, id: CheckpointId) -> Result<Vec<CheckpointId>> {
        let mut chain = Vec::new();
        let mut next = Some(id);
        while let Some(id) = next {
            let checkpoint = self.checkpoint(id)?;
            chain.push(id);
            next = checkpoint.parent;
        }
        Ok(chain)
    }

    fn history_matches(&self, history: &PrefixHistory) -> Result<()> {
        if history.identity() != self.identity {
            return Err("prefix history belongs to a different model/recipe identity".into());
        }
        Ok(())
    }

    pub fn publish(
        &mut self,
        history: &PrefixHistory,
        proposal: &Publication,
    ) -> Result<PublishResult> {
        self.publish_with_retention(history, proposal, RetentionRole::Endpoint, 0)
    }

    pub fn new_use_epoch(&mut self) -> Result<u64> {
        self.clock = self
            .clock
            .checked_add(1)
            .ok_or("cache demand epoch exhausted")?;
        Ok(self.clock)
    }

    fn is_protected(&self, node: &Checkpoint) -> bool {
        node.reused
    }

    fn node_span_tokens(&self, node: &Checkpoint) -> u64 {
        let parent_tokens = node
            .parent
            .and_then(|parent| self.nodes.get(&parent))
            .map_or(0, |parent| parent.prefix.consumed_tokens);
        node.prefix.consumed_tokens.saturating_sub(parent_tokens)
    }

    fn effective_prefill_ns(&self, node: &Checkpoint) -> u64 {
        if node.prefill_ns > 0 {
            node.prefill_ns
        } else {
            self.node_span_tokens(node)
                .saturating_mul(FALLBACK_NS_PER_TOKEN)
        }
    }

    fn miss_cost_ns(&self, node: &Checkpoint, role_preserving: bool) -> u64 {
        if role_preserving {
            return 0;
        }
        let prefill = self.effective_prefill_ns(node);
        match node.host_restore_ns {
            Some(restore_ns) => prefill.min(restore_ns),
            None => prefill,
        }
    }

    fn freed_pages(node: &Checkpoint, freeable_snapshot_pages: Option<usize>) -> u64 {
        let snap = freeable_snapshot_pages.unwrap_or(node.snapshot_backing_pages);
        if node.child_count == 0 {
            node.tail_pages.len().saturating_add(snap).max(1) as u64
        } else {
            snap.max(1) as u64
        }
    }

    /// GDSF eviction priority (ns per freed VRAM page, smallest evicted first).
    pub fn gdsf_priority(
        &self,
        node: &Checkpoint,
        role_preserving: bool,
        freeable_snapshot_pages: Option<usize>,
    ) -> u128 {
        let miss = self.miss_cost_ns(node, role_preserving);
        if miss == 0 {
            return 0;
        }
        let mult = if node.reused {
            REUSE_PRIORITY_MULTIPLIER
        } else {
            1
        };
        let freed = u128::from(Self::freed_pages(node, freeable_snapshot_pages));
        let density = u128::from(miss).saturating_mul(mult) / freed;
        node.clock_base_l.saturating_add(density)
    }

    pub fn eviction_key(&self, node: &Checkpoint) -> (u128, RetentionRank, CheckpointId) {
        let role_preserving = self.is_role_preserving(node);
        (
            self.gdsf_priority(node, role_preserving, None),
            node.retention_rank(),
            node.id,
        )
    }

    pub fn set_host_restore_ns(&mut self, id: CheckpointId, restore_ns: Option<u64>) {
        if let Some(node) = self.nodes.get_mut(&id) {
            node.host_restore_ns = restore_ns;
        }
    }

    pub fn clear_host_restore_hints(&mut self) {
        for node in self.nodes.values_mut() {
            node.host_restore_ns = None;
        }
    }

    fn mark_reused(&mut self, id: CheckpointId) {
        let node = self.nodes.get_mut(&id).unwrap();
        node.reused = true;
    }

    pub fn touch(&mut self, id: CheckpointId, use_epoch: u64) -> Result<()> {
        self.checkpoint(id)?;
        let base_l = self.inflation_l;
        let node = self.nodes.get_mut(&id).unwrap();
        node.accessed = node.accessed.max(use_epoch);
        node.clock_base_l = node.clock_base_l.max(base_l);
        Ok(())
    }

    pub fn touch_hit(&mut self, id: CheckpointId, use_epoch: u64) -> Result<()> {
        self.touch(id, use_epoch)?;
        self.mark_reused(id);
        Ok(())
    }

    pub fn promote(&mut self, id: CheckpointId, role: RetentionRole, use_epoch: u64) -> Result<()> {
        self.touch(id, use_epoch)?;
        let node = self.nodes.get_mut(&id).unwrap();
        node.role = node.role.max(role);
        Ok(())
    }

    pub fn preserve_boundary(&mut self, id: CheckpointId) -> Result<()> {
        self.checkpoint(id)?;
        self.nodes.get_mut(&id).unwrap().preserve_boundary = true;
        Ok(())
    }

    pub fn mark_offloadable(&mut self, id: CheckpointId) -> Result<()> {
        for ancestor in self.chain(id)? {
            self.nodes.get_mut(&ancestor).unwrap().offloadable = true;
        }
        Ok(())
    }

    pub fn publish_with_retention(
        &mut self,
        history: &PrefixHistory,
        proposal: &Publication,
        role: RetentionRole,
        use_epoch: u64,
    ) -> Result<PublishResult> {
        self.publish_with_retention_and_cost(
            history,
            proposal,
            role,
            use_epoch,
            true,
            CheckpointCost::default(),
        )
    }

    pub fn publish_with_retention_and_cost(
        &mut self,
        history: &PrefixHistory,
        proposal: &Publication,
        role: RetentionRole,
        use_epoch: u64,
        record_existing_hit: bool,
        cost: CheckpointCost,
    ) -> Result<PublishResult> {
        self.publish_with_retention_cost_and_offloadable(
            history,
            proposal,
            role,
            use_epoch,
            record_existing_hit,
            cost,
            true,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn publish_with_retention_cost_and_offloadable(
        &mut self,
        history: &PrefixHistory,
        proposal: &Publication,
        role: RetentionRole,
        use_epoch: u64,
        record_existing_hit: bool,
        cost: CheckpointCost,
        offloadable: bool,
    ) -> Result<PublishResult> {
        self.history_matches(history)?;
        let prefix = history.key_at(proposal.consumed_tokens).ok_or(
            "checkpoint endpoint must be an existing nonempty prefix in the supplied history",
        )?;
        let bucket = history.bucket_at(proposal.consumed_tokens).ok_or(
            "checkpoint endpoint has no aligned hash-block boundary in the supplied history",
        )?;
        if proposal.consumed_tokens == 0
            || proposal.snapshot.consumed_tokens != proposal.consumed_tokens
        {
            return Err(
                "snapshot consumed-token length must exactly equal the checkpoint endpoint".into(),
            );
        }
        let parent_chain = match proposal.parent {
            Some(id) => self.chain(id)?,
            None => Vec::new(),
        };
        let parent_len = if let Some(id) = proposal.parent {
            let parent = self.checkpoint(id)?;
            if !parent.ready {
                return Err("checkpoint parent is not GPU-ready".into());
            }
            if history.key_at(parent.prefix.consumed_tokens) != Some(parent.prefix) {
                return Err("checkpoint parent does not match the supplied prefix history".into());
            }
            parent.prefix.consumed_tokens
        } else {
            0
        };
        let tail_tokens = proposal
            .consumed_tokens
            .checked_sub(parent_len)
            .ok_or("checkpoint endpoint precedes its parent")?;
        if tail_tokens == 0
            || proposal.consumed_tokens / self.page_tokens as u64
                - parent_len / self.page_tokens as u64
                != proposal.tail_pages.len() as u64
        {
            return Err(
                "checkpoint must extend its parent and transfer exactly the additional complete pages"
                    .into(),
            );
        }
        let mut candidate_pages = HashSet::new();
        for page in &proposal.tail_pages {
            if page.0 >= self.page_capacity
                || self.owned_pages.contains(page)
                || !candidate_pages.insert(*page)
            {
                return Err(Error::capacity(
                    "checkpoint tail pages are out of capacity, duplicated, or already owned",
                ));
            }
        }
        if proposal.snapshot.id.0 >= self.snapshot_capacity
            || self.owned_snapshots.contains(&proposal.snapshot.id)
        {
            return Err(Error::capacity(
                "checkpoint snapshot is out of capacity or already owned",
            ));
        }
        if let Some(id) = self.prefixes.get(&prefix).copied() {
            let existing = self.nodes.get_mut(&id).unwrap();
            existing.role = existing.role.max(role);
            existing.prefill_ns = existing.prefill_ns.max(cost.prefill_ns);
            if let Some(restore_ns) = cost.host_restore_ns {
                existing.host_restore_ns = Some(
                    existing
                        .host_restore_ns
                        .map_or(restore_ns, |prev| prev.min(restore_ns)),
                );
            }
            let ready = existing.ready;
            if offloadable {
                self.mark_offloadable(id)?;
            }
            if record_existing_hit {
                self.touch_hit(id, use_epoch)?;
            } else {
                self.touch(id, use_epoch)?;
            }
            for ancestor in parent_chain {
                let node = self.nodes.get_mut(&ancestor).unwrap();
                node.last_use = node.last_use.max(proposal.ready_after);
                if offloadable {
                    node.offloadable = true;
                }
            }
            return Ok(PublishResult::Existing { id, ready });
        }
        let inherited_reuse = proposal.parent.is_some_and(|parent_id| {
            let parent = &self.nodes[&parent_id];
            self.is_protected(parent) && parent_len.saturating_mul(2) >= tail_tokens
        });
        let next_id = self
            .next_id
            .checked_add(1)
            .ok_or("checkpoint ID counter exhausted")?;
        let id = CheckpointId::new(self.next_id);
        let ready = proposal.ready_after <= self.completed;
        let node = Checkpoint {
            id,
            parent: proposal.parent,
            prefix,
            bucket,
            tail_pages: proposal.tail_pages.clone(),
            snapshot: proposal.snapshot.id,
            ready_after: proposal.ready_after,
            ready,
            last_use: proposal.ready_after,
            child_count: 0,
            only_child: None,
            direct_pins: 0,
            pins: 0,
            accessed: use_epoch,
            role,
            preserve_boundary: false,
            reused: inherited_reuse,
            prefill_ns: cost.prefill_ns,
            snapshot_backing_pages: cost.snapshot_backing_pages,
            host_restore_ns: cost.host_restore_ns,
            clock_base_l: self.inflation_l,
            offloadable,
        };
        self.next_id = next_id;
        self.owned_pages.extend(candidate_pages);
        self.owned_snapshots.insert(proposal.snapshot.id);
        if let Some(parent) = proposal.parent {
            let parent_node = self.nodes.get_mut(&parent).unwrap();
            parent_node.child_count += 1;
            parent_node.only_child = if parent_node.child_count == 1 {
                Some(id)
            } else {
                None
            };
        }
        for ancestor in parent_chain {
            let node = self.nodes.get_mut(&ancestor).unwrap();
            node.last_use = node.last_use.max(proposal.ready_after);
            if offloadable {
                node.offloadable = true;
            }
        }
        self.prefixes.insert(prefix, id);
        self.buckets.entry(bucket).or_default().push(id);
        self.count(&node);
        self.nodes.insert(id, node);
        Ok(PublishResult::Created { id, ready })
    }

    fn remove_from_bucket(&mut self, bucket: [u8; 16], id: CheckpointId) {
        if let Some(ids) = self.buckets.get_mut(&bucket) {
            ids.retain(|&x| x != id);
            if ids.is_empty() {
                self.buckets.remove(&bucket);
            }
        }
    }

    /// Deepest GPU-ready checkpoint matching `history` in O(prompt_tokens / 64)
    /// aligned-bucket probes (rather than O(total_checkpoints) full tree scan).
    pub fn lookup(&self, history: &PrefixHistory) -> Result<Lookup> {
        self.lookup_below(history, u64::MAX)
    }

    /// Deepest GPU-ready checkpoint matching `history` with `consumed_tokens < before_tokens`
    /// in O(prompt_tokens / 64) aligned-bucket probes. Pass `before_tokens = prompt_len`
    /// when autoregressive decoding requires at least one uncached tail token for logits.
    pub fn lookup_below(&self, history: &PrefixHistory, before_tokens: u64) -> Result<Lookup> {
        self.history_matches(history)?;
        let max_tokens = history.token_count().min(before_tokens.saturating_sub(1));
        if self.buckets.is_empty() || max_tokens == 0 {
            return Ok(Lookup::default());
        }
        let Some(root) = history.key_at(0) else {
            return Ok(Lookup::default());
        };
        let mut selected: Option<CheckpointId> = None;
        for boundary in history
            .aligned_boundaries()
            .iter()
            .rev()
            .filter(|b| b.consumed_tokens <= max_tokens)
            .chain(std::iter::once(&root))
        {
            let Some(ids) = self.buckets.get(&boundary.digest) else {
                continue;
            };
            let best_in_bucket = ids
                .iter()
                .filter_map(|id| self.nodes.get(id))
                .filter(|node| {
                    node.ready
                        && node.prefix.consumed_tokens <= max_tokens
                        && history.key_at(node.prefix.consumed_tokens) == Some(node.prefix)
                })
                .max_by_key(|node| node.prefix.consumed_tokens)
                .map(|node| node.id);
            if best_in_bucket.is_some() {
                selected = best_in_bucket;
                break;
            }
        }
        match selected {
            None => Ok(Lookup::default()),
            Some(id) => {
                let node = &self.nodes[&id];
                Ok(Lookup {
                    checkpoint: Some(id),
                    consumed_tokens: node.prefix.consumed_tokens,
                    pages: self.page_chain(id)?,
                    snapshot: Some(node.snapshot),
                })
            }
        }
    }

    pub fn page_chain(&self, id: CheckpointId) -> Result<Vec<PageId>> {
        let mut pages = Vec::new();
        for ancestor in self.chain(id)?.into_iter().rev() {
            pages.extend_from_slice(&self.nodes[&ancestor].tail_pages);
        }
        Ok(pages)
    }

    pub fn pin(&mut self, id: CheckpointId) -> Result<()> {
        if !self.checkpoint(id)?.ready {
            return Err("cannot pin a checkpoint before GPU readiness".into());
        }
        let chain = self.chain(id)?;
        if self.nodes[&id].direct_pins == u64::MAX
            || chain.iter().any(|id| self.nodes[id].pins == u64::MAX)
        {
            return Err("checkpoint reference count exhausted".into());
        }
        let node = self.nodes.get_mut(&id).unwrap();
        if node.direct_pins == 0 {
            self.direct_pinned_checkpoints += 1;
        }
        node.direct_pins += 1;
        for ancestor in chain {
            let ancestor_node = self.nodes.get_mut(&ancestor).unwrap();
            if ancestor_node.pins == 0 {
                self.pinned_tail_pages += ancestor_node.tail_pages.len();
            }
            ancestor_node.pins += 1;
        }
        Ok(())
    }

    pub fn unpin(&mut self, id: CheckpointId) -> Result<()> {
        if self.checkpoint(id)?.direct_pins == 0 {
            return Err("checkpoint has no direct pin to release".into());
        }
        let chain = self.chain(id)?;
        let node = self.nodes.get_mut(&id).unwrap();
        node.direct_pins -= 1;
        if node.direct_pins == 0 {
            self.direct_pinned_checkpoints -= 1;
        }
        for ancestor in chain {
            let ancestor_node = self.nodes.get_mut(&ancestor).unwrap();
            ancestor_node.pins -= 1;
            if ancestor_node.pins == 0 {
                self.pinned_tail_pages -= ancestor_node.tail_pages.len();
            }
        }
        Ok(())
    }

    pub fn mark_used(&mut self, id: CheckpointId, through: Fence) -> Result<()> {
        if !self.checkpoint(id)?.ready {
            return Err("cannot use a checkpoint before GPU readiness".into());
        }
        for ancestor in self.chain(id)? {
            let node = self.nodes.get_mut(&ancestor).unwrap();
            node.last_use = node.last_use.max(through);
        }
        Ok(())
    }

    fn demotion_excluded(&self, exclude_leaf: Option<CheckpointId>) -> HashSet<CheckpointId> {
        exclude_leaf
            .and_then(|leaf| self.chain(leaf).ok())
            .map(|chain| chain.into_iter().collect())
            .unwrap_or_default()
    }

    fn demotion_eligible(
        &self,
        node: &Checkpoint,
        device_pages: u32,
        excluded: &HashSet<CheckpointId>,
    ) -> bool {
        node.ready
            && node.pins == 0
            && node.last_use <= self.completed
            && !excluded.contains(&node.id)
            && node.tail_pages.iter().any(|p| p.0 < device_pages)
    }

    fn demotion_subtree_state(&self) -> (HashMap<CheckpointId, u64>, HashMap<CheckpointId, bool>) {
        let mut subtree_accessed: HashMap<CheckpointId, u64> =
            HashMap::with_capacity(self.nodes.len());
        let mut subtree_protected: HashMap<CheckpointId, bool> =
            HashMap::with_capacity(self.nodes.len());
        for node in self.nodes.values().rev() {
            let acc = subtree_accessed
                .get(&node.id)
                .copied()
                .unwrap_or(0)
                .max(node.accessed);
            subtree_accessed.insert(node.id, acc);
            let prot = subtree_protected
                .get(&node.id)
                .copied()
                .unwrap_or(false)
                || self.is_protected(node);
            subtree_protected.insert(node.id, prot);
            if let Some(parent) = node.parent {
                debug_assert!(parent < node.id);
                let p_acc = subtree_accessed.entry(parent).or_insert(0);
                *p_acc = (*p_acc).max(acc);
                let p_prot = subtree_protected.entry(parent).or_insert(false);
                *p_prot |= prot;
            }
        }
        (subtree_accessed, subtree_protected)
    }

    fn demotion_key(
        node: &Checkpoint,
        subtree_accessed: &HashMap<CheckpointId, u64>,
        subtree_protected: &HashMap<CheckpointId, bool>,
    ) -> (bool, u64, bool, RetentionRole, CheckpointId) {
        (
            subtree_protected.get(&node.id).copied().unwrap_or(false),
            subtree_accessed.get(&node.id).copied().unwrap_or(node.accessed),
            node.child_count > 0,
            node.role,
            node.id,
        )
    }

    pub fn demotable_device_checkpoints_excluding(
        &self,
        device_pages: u32,
        exclude_leaf: Option<CheckpointId>,
    ) -> Vec<CheckpointId> {
        let excluded = self.demotion_excluded(exclude_leaf);
        let eligible: Vec<&Checkpoint> = self
            .nodes
            .values()
            .filter(|node| self.demotion_eligible(node, device_pages, &excluded))
            .collect();
        if eligible.is_empty() {
            return Vec::new();
        }
        let (subtree_accessed, subtree_protected) = self.demotion_subtree_state();
        let mut candidates: Vec<_> = eligible
            .into_iter()
            .map(|node| {
                (
                    Self::demotion_key(node, &subtree_accessed, &subtree_protected),
                    node.id,
                )
            })
            .collect();
        candidates.sort_unstable_by_key(|&(key, _)| key);
        candidates.into_iter().map(|(_, id)| id).collect()
    }

    pub fn demotable_device_checkpoint_excluding(
        &self,
        device_pages: u32,
        exclude_leaf: Option<CheckpointId>,
    ) -> Option<CheckpointId> {
        let excluded = self.demotion_excluded(exclude_leaf);
        let eligible = |node: &&Checkpoint| self.demotion_eligible(node, device_pages, &excluded);
        if !self.nodes.values().any(|node| eligible(&node)) {
            return None;
        }
        let (subtree_accessed, subtree_protected) = self.demotion_subtree_state();
        self.nodes
            .values()
            .filter(eligible)
            .min_by_key(|node| Self::demotion_key(node, &subtree_accessed, &subtree_protected))
            .map(|node| node.id)
    }

    pub fn promotable_host_checkpoints(
        &self,
        leaf: CheckpointId,
        device_pages: u32,
    ) -> Vec<CheckpointId> {
        let Ok(mut chain) = self.chain(leaf) else {
            return Vec::new();
        };
        chain.retain(|id| {
            let node = &self.nodes[id];
            node.ready
                && node.pins == 0
                && node.last_use <= self.completed
                && node.tail_pages.iter().any(|p| p.0 >= device_pages)
        });
        chain.reverse();
        chain
    }

    pub fn promotable_host_page_count(&self, leaf: CheckpointId, device_pages: u32) -> usize {
        let Ok(chain) = self.chain(leaf) else {
            return 0;
        };
        chain
            .into_iter()
            .filter_map(|id| {
                let node = &self.nodes[&id];
                (node.ready && node.pins == 0 && node.last_use <= self.completed)
                    .then(|| node.tail_pages.iter().filter(|p| p.0 >= device_pages).count())
            })
            .sum()
    }

    pub fn remap_tail_pages(
        &mut self,
        id: CheckpointId,
        swaps: &[(PageId, PageId)],
    ) -> Result<()> {
        if swaps.is_empty() {
            return Ok(());
        }
        let node = self.checkpoint(id)?;
        if !node.ready || node.pins != 0 || node.last_use > self.completed {
            return Err("cannot remap pages of an active, pinned, or unreadied checkpoint".into());
        }
        let mut mapping = HashMap::with_capacity(swaps.len());
        let mut destinations = HashSet::with_capacity(swaps.len());
        for &(old, new) in swaps {
            if old == new || new.0 >= self.page_capacity {
                return Err("invalid page migration destination".into());
            }
            if mapping.insert(old, new).is_some() || !destinations.insert(new) {
                return Err("duplicate source or destination page in migration".into());
            }
            if !self.owned_pages.contains(&old) || self.owned_pages.contains(&new) {
                return Err("page migration violates cache ownership".into());
            }
        }
        let node = self.nodes.get_mut(&id).unwrap();
        let matched = node
            .tail_pages
            .iter()
            .filter(|page| mapping.contains_key(page))
            .count();
        if matched != swaps.len() {
            return Err("page migration source does not belong to target checkpoint".into());
        }
        for page in &mut node.tail_pages {
            if let Some(&new) = mapping.get(page) {
                self.owned_pages.remove(page);
                self.owned_pages.insert(new);
                *page = new;
            }
        }
        Ok(())
    }

    fn retire_leaf(&mut self, id: CheckpointId) -> RetiredResources {
        self.retire_leaf_with_only_child(id, None, None)
    }

    fn retire_leaf_with_only_child(
        &mut self,
        id: CheckpointId,
        known_only_child: Option<Option<CheckpointId>>,
        freeable_snapshot_pages: Option<usize>,
    ) -> RetiredResources {
        self.retire_leaf_inner(id, known_only_child, freeable_snapshot_pages, true)
    }

    fn retire_leaf_inner(
        &mut self,
        id: CheckpointId,
        known_only_child: Option<Option<CheckpointId>>,
        freeable_snapshot_pages: Option<usize>,
        advance_inflation: bool,
    ) -> RetiredResources {
        let leaf_priority = if advance_inflation {
            self.nodes
                .get(&id)
                .filter(|node| node.ready)
                .map(|node| self.gdsf_priority(node, false, freeable_snapshot_pages))
                .unwrap_or(0)
        } else {
            0
        };
        let node = self.nodes.remove(&id).unwrap();
        self.uncount(&node);
        if advance_inflation && node.ready && leaf_priority > 0 {
            self.inflation_l = self.inflation_l.max(leaf_priority);
        }
        self.prefixes.remove(&node.prefix);
        self.remove_from_bucket(node.bucket, id);
        if let Some(parent) = node.parent {
            let new_count = {
                let parent_node = self.nodes.get_mut(&parent).unwrap();
                parent_node.child_count -= 1;
                parent_node.child_count
            };
            let only_child = if let Some(known) = known_only_child {
                known
            } else if new_count == 1 {
                self.nodes
                    .values()
                    .find(|child| child.parent == Some(parent))
                    .map(|child| child.id)
            } else {
                None
            };
            self.nodes.get_mut(&parent).unwrap().only_child = only_child;
        }
        let retired = RetiredResources {
            checkpoint: id,
            key: node.prefix,
            heir: None,
            pages: node.tail_pages,
            snapshot: node.snapshot,
            retire_after: node.last_use.max(node.ready_after),
        };
        self.retirement.push(retired.clone());
        retired
    }

    fn compact_ancestor(&mut self, id: CheckpointId) -> RetiredResources {
        self.compact_ancestor_with_freeable_snapshot_pages(id, None)
    }

    fn compact_ancestor_with_freeable_snapshot_pages(
        &mut self,
        id: CheckpointId,
        freeable_snapshot_pages: Option<usize>,
    ) -> RetiredResources {
        let (compaction_priority, node_eff_prefill_ns, child_eff_prefill_ns) = {
            let node = &self.nodes[&id];
            let role_preserving = self.is_role_preserving(node);
            let prio = if node.ready {
                self.gdsf_priority(node, role_preserving, freeable_snapshot_pages)
            } else {
                0
            };
            let heir = node
                .only_child
                .expect("single-child ancestor must track its heir");
            (
                prio,
                self.effective_prefill_ns(node),
                self.effective_prefill_ns(&self.nodes[&heir]),
            )
        };
        let node = self.nodes.remove(&id).unwrap();
        let moved_pages = node.tail_pages.len();
        let moved_prefill_ns = node.prefill_ns;
        let moved_unoffloaded_pages = moved_pages > 0 && node.host_restore_ns.is_none();
        self.uncount(&node);
        self.tail_pages += moved_pages;
        let (heir, child_ready) = {
            let heir = node
                .only_child
                .expect("single-child ancestor must track its heir");
            let child = self.nodes.get_mut(&heir).unwrap();
            debug_assert_eq!(child.parent, Some(id));
            debug_assert_eq!(node.direct_pins, 0);
            debug_assert_eq!(node.child_count, 1);
            debug_assert_eq!(node.pins, child.pins);
            let mut pages = node.tail_pages;
            pages.append(&mut child.tail_pages);
            child.tail_pages = pages;
            child.parent = node.parent;
            if child.prefill_ns > 0 || moved_prefill_ns > 0 {
                child.prefill_ns = child_eff_prefill_ns.saturating_add(node_eff_prefill_ns);
            }
            if moved_unoffloaded_pages {
                child.host_restore_ns = None;
            }
            child.last_use = child.last_use.max(node.last_use).max(node.ready_after);
            (heir, child.ready)
        };
        if let Some(parent) = node.parent {
            let parent_node = self.nodes.get_mut(&parent).unwrap();
            if parent_node.only_child == Some(id) {
                parent_node.only_child = Some(heir);
            }
        }
        if child_ready {
            self.ready_tail_pages += moved_pages;
        }
        if node.ready && compaction_priority > 0 {
            self.inflation_l = self.inflation_l.max(compaction_priority);
        }
        self.prefixes.remove(&node.prefix);
        self.remove_from_bucket(node.bucket, id);
        let retired = RetiredResources {
            checkpoint: id,
            key: node.prefix,
            heir: Some(heir),
            pages: Vec::new(),
            snapshot: node.snapshot,
            retire_after: node.last_use.max(node.ready_after),
        };
        self.retirement.push(retired.clone());
        retired
    }

    pub fn cancel_publication(&mut self, id: CheckpointId) -> Result<RetiredResources> {
        let node = self.checkpoint(id)?;
        if node.ready || node.pins != 0 || node.child_count != 0 {
            return Err(
                "only an unpublished, unreferenced leaf publication can be cancelled".into(),
            );
        }
        Ok(self.retire_leaf(id))
    }

    fn eviction_candidates(&self) -> impl Iterator<Item = &Checkpoint> {
        self.nodes.values().filter(|node| {
            node.ready
                && ((node.pins == 0 && node.child_count == 0)
                    || (node.direct_pins == 0 && node.child_count == 1))
        })
    }

    fn age_discounted_protected_cost_ns(&self, node: &Checkpoint, rank: RetentionRank) -> u64 {
        let miss = self.miss_cost_ns(node, false);
        if miss == 0 {
            return 0;
        }
        let age = rank.use_epoch.saturating_sub(node.accessed);
        miss / age.saturating_add(1)
    }

    pub fn is_role_preserving(&self, node: &Checkpoint) -> bool {
        !node.preserve_boundary
            && node.child_count != 0
            && (node.role == RetentionRole::Endpoint
                || node
                    .only_child
                    .and_then(|child_id| self.nodes.get(&child_id))
                    .is_some_and(|child| child.role >= node.role))
    }

    fn eligible_eviction_candidates(
        &self,
        below: Option<RetentionRank>,
        immediate: bool,
        protected_cost_budget_ns: Option<u64>,
        track_role_preserving: bool,
    ) -> impl Iterator<Item = (&Checkpoint, u64, bool)> {
        self.eviction_candidates()
            .filter(move |node| {
                below.is_none_or(|rank| {
                    (node.retention_rank(), node.id.value()) < (rank, self.next_id)
                })
            })
            .filter(move |node| !immediate || node.last_use.max(node.ready_after) <= self.completed)
            .filter_map(move |node| {
                let role_preserving = track_role_preserving && self.is_role_preserving(node);
                let cost = match (below, protected_cost_budget_ns) {
                    (Some(rank), Some(budget_ns)) => {
                        let cost_ns = if role_preserving
                            || (node.child_count == 0
                                && node.role == RetentionRole::Endpoint
                                && node.parent.is_some())
                        {
                            0
                        } else {
                            self.age_discounted_protected_cost_ns(node, rank)
                        };
                        if cost_ns > budget_ns {
                            return None;
                        }
                        cost_ns
                    }
                    _ => 0,
                };
                Some((node, cost, role_preserving))
            })
    }

    pub fn evictable_snapshots(
        &self,
        below: Option<RetentionRank>,
        immediate: bool,
        protected_cost_budget_ns: Option<u64>,
    ) -> impl Iterator<Item = SnapshotId> {
        let track_role_preserving = below.is_some() && protected_cost_budget_ns.is_some();
        self.eligible_eviction_candidates(
            below,
            immediate,
            protected_cost_budget_ns,
            track_role_preserving,
        )
        .map(|(node, _, _)| node.snapshot)
    }

    pub fn eviction_candidate_with_priority<K: Ord>(
        &self,
        below: Option<RetentionRank>,
        immediate: bool,
        protected_cost_budget_ns: Option<u64>,
        mut priority: impl FnMut(&Checkpoint, bool, bool) -> K,
    ) -> Option<(CheckpointId, u64)> {
        self.eligible_eviction_candidates(below, immediate, protected_cost_budget_ns, true)
            .min_by_key(|(node, cost, role_preserving)| {
                let spends_protected_budget = protected_cost_budget_ns.is_some() && *cost > 0;
                (
                    priority(node, *role_preserving, spends_protected_budget),
                    node.retention_rank(),
                    node.id,
                )
            })
            .map(|(node, cost, _)| (node.id, cost))
    }

    pub fn eviction_candidate_within_budget(
        &self,
        below: Option<RetentionRank>,
        immediate: bool,
        protected_cost_budget_ns: Option<u64>,
    ) -> Option<(CheckpointId, u64)> {
        self.eviction_candidate_with_priority(
            below,
            immediate,
            protected_cost_budget_ns,
            |node, role_preserving, spends_protected_budget| {
                (
                    spends_protected_budget,
                    self.gdsf_priority(node, role_preserving, None),
                )
            },
        )
    }

    pub fn eviction_candidate(
        &self,
        below: Option<RetentionRank>,
        immediate: bool,
    ) -> Option<CheckpointId> {
        self.eviction_candidate_within_budget(below, immediate, None)
            .map(|(id, _)| id)
    }

    pub fn evict_checkpoint(&mut self, id: CheckpointId) -> Result<RetiredResources> {
        self.evict_checkpoint_with_freeable_snapshot_pages(id, None)
    }

    pub fn evict_checkpoint_with_freeable_snapshot_pages(
        &mut self,
        id: CheckpointId,
        freeable_snapshot_pages: Option<usize>,
    ) -> Result<RetiredResources> {
        if !self.eviction_candidates().any(|node| node.id == id) {
            return Err("checkpoint is pinned or required by cache branches".into());
        }
        Ok(if self.nodes[&id].child_count == 0 {
            self.retire_leaf_with_only_child(id, None, freeable_snapshot_pages)
        } else {
            self.compact_ancestor_with_freeable_snapshot_pages(id, freeable_snapshot_pages)
        })
    }

    pub fn evict(&mut self, target: EvictionTarget) -> EvictionReport {
        let mut report = EvictionReport::default();
        while report.pages_scheduled < target.pages || report.snapshots_scheduled < target.snapshots
        {
            let need_pages = report.pages_scheduled < target.pages;
            let id = if need_pages {
                self.eviction_candidate_with_priority(
                    None,
                    false,
                    None,
                    |node, role_preserving, spends_protected_budget| {
                        let can_free_page = (node.child_count == 0 && !node.tail_pages.is_empty())
                            || node.snapshot_backing_pages > 0;
                        (
                            !can_free_page,
                            spends_protected_budget,
                            self.gdsf_priority(node, role_preserving, None),
                        )
                    },
                )
                .map(|(id, _)| id)
            } else {
                self.eviction_candidate(None, false)
            };
            let Some(id) = id else {
                break;
            };
            let snap_backing = self.nodes[&id].snapshot_backing_pages;
            let retired = self.evict_checkpoint(id).unwrap();
            report.pages_scheduled += retired.pages.len();
            report.snapshots_scheduled += 1;
            report.retired.push(retired);
            // If an aliased snapshot row was retired, stop so an external aliased pool
            // can observe how many aliased pages actually became unblocked.
            if target.pages != 0 && snap_backing > 0 && report.snapshots_scheduled >= target.snapshots
            {
                break;
            }
        }
        report
    }

    /// Audit all `specs/CacheOwnership.tla` and internal accounting invariants.
    pub fn verify_invariants(&self) -> Result<()> {
        let mut seen_pages = HashSet::new();
        let mut seen_snaps = HashSet::new();
        let mut ready_cnt = 0usize;
        let mut unready_cnt = 0usize;
        let mut tail_cnt = 0usize;
        let mut ready_tail_cnt = 0usize;
        let mut pinned_tail_cnt = 0usize;
        let mut direct_pinned_cnt = 0usize;

        for (&id, node) in &self.nodes {
            if node.id != id {
                return Err(Error::state("node id key mismatch"));
            }
            if let Some(parent) = node.parent {
                if !self.nodes.contains_key(&parent) {
                    return Err(Error::state("PendingParentProtection violated: missing parent"));
                }
                if parent >= id {
                    return Err(Error::state("parent id must be strictly smaller than child id"));
                }
            }
            let actual_children: Vec<CheckpointId> = self
                .nodes
                .values()
                .filter(|c| c.parent == Some(id))
                .map(|c| c.id)
                .collect();
            if actual_children.len() != node.child_count {
                return Err(Error::state("child_count drifted from tree"));
            }
            let expected_only = (actual_children.len() == 1).then(|| actual_children[0]);
            if node.only_child != expected_only {
                return Err(Error::state("only_child drifted from tree"));
            }
            if !seen_snaps.insert(node.snapshot) {
                return Err(Error::state("duplicate snapshot ownership in live nodes"));
            }
            for &p in &node.tail_pages {
                if !seen_pages.insert(p) {
                    return Err(Error::state("DisjointPageOwnership violated in live nodes"));
                }
            }
            if node.ready {
                ready_cnt += 1;
                ready_tail_cnt += node.tail_pages.len();
            } else {
                unready_cnt += 1;
            }
            tail_cnt += node.tail_pages.len();
            if node.pins > 0 {
                pinned_tail_cnt += node.tail_pages.len();
            }
            if node.direct_pins > 0 {
                direct_pinned_cnt += 1;
            }
        }
        for rec in &self.retirement {
            if !seen_snaps.insert(rec.snapshot) {
                return Err(Error::state("duplicate snapshot ownership in retirement"));
            }
            for &p in &rec.pages {
                if !seen_pages.insert(p) {
                    return Err(Error::state("DisjointPageOwnership violated in retirement"));
                }
            }
        }
        if seen_pages != self.owned_pages || seen_snaps != self.owned_snapshots {
            return Err(Error::state("owned_pages/owned_snapshots set drifted"));
        }
        let mut bucket_total = 0usize;
        for (&bucket, ids) in &self.buckets {
            if ids.is_empty() {
                return Err(Error::state("empty bucket retained in buckets index"));
            }
            for &id in ids {
                let node = self
                    .nodes
                    .get(&id)
                    .ok_or_else(|| Error::state("bucket references missing checkpoint"))?;
                if node.bucket != bucket {
                    return Err(Error::state("checkpoint bucket index mismatch"));
                }
                bucket_total += 1;
            }
        }
        if bucket_total != self.nodes.len() {
            return Err(Error::state("buckets index count drifted from nodes map"));
        }
        if (
            ready_cnt,
            unready_cnt,
            tail_cnt,
            ready_tail_cnt,
            pinned_tail_cnt,
            direct_pinned_cnt,
        ) != (
            self.ready_checkpoints,
            self.unready_checkpoints,
            self.tail_pages,
            self.ready_tail_pages,
            self.pinned_tail_pages,
            self.direct_pinned_checkpoints,
        ) {
            return Err(Error::state("O(1) cache stat counters drifted"));
        }
        Ok(())
    }

    pub fn evict_all_unpinned(&mut self) -> EvictionReport {
        let mut report = EvictionReport::default();
        if self.nodes.is_empty() {
            return report;
        }
        let mut children: HashMap<CheckpointId, Vec<CheckpointId>> = HashMap::new();
        let mut worklist: Vec<CheckpointId> = Vec::new();
        for node in self.nodes.values() {
            if let Some(parent) = node.parent {
                children.entry(parent).or_default().push(node.id);
            }
            if node.ready
                && ((node.pins == 0 && node.child_count == 0)
                    || (node.direct_pins == 0 && node.child_count == 1))
            {
                worklist.push(node.id);
            }
        }
        while let Some(id) = worklist.pop() {
            let Some((ready, pins, direct_pins, child_count, parent)) =
                self.nodes.get(&id).map(|node| {
                    (
                        node.ready,
                        node.pins,
                        node.direct_pins,
                        node.child_count,
                        node.parent,
                    )
                })
            else {
                continue;
            };
            if !ready {
                continue;
            }
            let retired = if pins == 0 && child_count == 0 {
                let only_child = if let Some(parent_id) = parent {
                    let list = children.entry(parent_id).or_default();
                    if let Some(pos) = list.iter().position(|&c| c == id) {
                        list.swap_remove(pos);
                    }
                    Some(if list.len() == 1 { Some(list[0]) } else { None })
                } else {
                    None
                };
                children.remove(&id);
                let retired = self.retire_leaf_with_only_child(id, only_child, None);
                if let Some(parent_id) = parent {
                    worklist.push(parent_id);
                }
                retired
            } else if direct_pins == 0 && child_count == 1 {
                let retired = self.compact_ancestor(id);
                let heir = retired.heir.expect("compact_ancestor must report heir");
                children.remove(&id);
                if let Some(parent_id) = parent {
                    let list = children.entry(parent_id).or_default();
                    if let Some(slot) = list.iter_mut().find(|c| **c == id) {
                        *slot = heir;
                    }
                    worklist.push(parent_id);
                }
                worklist.push(heir);
                retired
            } else {
                continue;
            };
            report.pages_scheduled += retired.pages.len();
            report.snapshots_scheduled += 1;
            report.retired.push(retired);
        }
        report
    }

    pub fn evict_branch(
        &mut self,
        histories: &[PrefixHistory],
        retain_up_to_tokens: u64,
    ) -> Result<EvictionReport> {
        for history in histories {
            self.history_matches(history)?;
        }
        let mut report = EvictionReport::default();
        if self.nodes.is_empty() || histories.is_empty() {
            return Ok(report);
        }
        let mut in_branch: HashSet<CheckpointId> = HashSet::new();
        let block = crate::types::HASH_BLOCK_TOKENS as u64;
        for history in histories {
            if history.token_count() <= retain_up_to_tokens {
                continue;
            }
            let Some(root) = history.key_at(0) else {
                continue;
            };
            for boundary in history
                .aligned_boundaries()
                .iter()
                .rev()
                .chain(std::iter::once(&root))
                .take_while(|b| b.consumed_tokens + block > retain_up_to_tokens)
            {
                let Some(ids) = self.buckets.get(&boundary.digest) else {
                    continue;
                };
                for &id in ids {
                    if let Some(node) = self.nodes.get(&id)
                        && node.prefix.consumed_tokens > retain_up_to_tokens
                        && node.prefix.consumed_tokens <= history.token_count()
                        && history.key_at(node.prefix.consumed_tokens) == Some(node.prefix)
                    {
                        in_branch.insert(id);
                    }
                }
            }
        }
        if in_branch.is_empty() {
            return Ok(report);
        }
        let affected_parents: HashSet<CheckpointId> = in_branch
            .iter()
            .filter_map(|id| self.nodes.get(id).and_then(|node| node.parent))
            .collect();
        let mut children: HashMap<CheckpointId, Vec<CheckpointId>> =
            HashMap::with_capacity(affected_parents.len());
        if !affected_parents.is_empty() {
            for node in self.nodes.values() {
                if let Some(parent) = node.parent
                    && affected_parents.contains(&parent)
                {
                    children.entry(parent).or_default().push(node.id);
                }
            }
        }
        let mut worklist: Vec<CheckpointId> = in_branch
            .iter()
            .copied()
            .filter(|id| {
                self.nodes
                    .get(id)
                    .is_some_and(|node| node.ready && node.pins == 0 && node.child_count == 0)
            })
            .collect();
        while let Some(id) = worklist.pop() {
            let Some((ready, pins, child_count, parent)) = self
                .nodes
                .get(&id)
                .map(|node| (node.ready, node.pins, node.child_count, node.parent))
            else {
                continue;
            };
            if !ready || pins != 0 || child_count != 0 || !in_branch.contains(&id) {
                continue;
            }
            let only_child = if let Some(parent_id) = parent {
                let list = children.entry(parent_id).or_default();
                if let Some(pos) = list.iter().position(|&c| c == id) {
                    list.swap_remove(pos);
                }
                Some(if list.len() == 1 { Some(list[0]) } else { None })
            } else {
                None
            };
            children.remove(&id);
            let retired = self.retire_leaf_inner(id, only_child, None, false);
            if let Some(parent_id) = parent
                && in_branch.contains(&parent_id)
            {
                worklist.push(parent_id);
            }
            report.pages_scheduled += retired.pages.len();
            report.snapshots_scheduled += 1;
            report.retired.push(retired);
        }
        Ok(report)
    }

    pub fn reclaimable_if_pinned(&self, id: CheckpointId) -> Result<Reclaimable> {
        Ok(self.reclaimable(&self.chain(id)?))
    }

    pub fn reclaimable(&self, chain: &[CheckpointId]) -> Reclaimable {
        let mut out = Reclaimable::default();
        let _ = self.walk_chain_reclaimable(chain, |step| {
            match step {
                ReclaimStep::Snapshot(id) => out.snapshots.push(id),
                ReclaimStep::Pages(pages) => out.pages.extend_from_slice(pages),
            }
            ControlFlow::Continue(())
        });
        out
    }

    pub fn walk_reclaimable<'a>(
        &'a self,
        pinned: Option<CheckpointId>,
        visit: impl FnMut(ReclaimStep<'a>) -> ControlFlow<()>,
    ) -> Result<ControlFlow<()>> {
        let chain = match pinned {
            Some(id) => self.chain(id)?,
            None => Vec::new(),
        };
        Ok(self.walk_chain_reclaimable(&chain, visit))
    }

    fn walk_chain_reclaimable<'a>(
        &'a self,
        chain: &[CheckpointId],
        mut visit: impl FnMut(ReclaimStep<'a>) -> ControlFlow<()>,
    ) -> ControlFlow<()> {
        debug_assert!(chain.windows(2).all(|pair| pair[0] > pair[1]));
        let mut chain_cursor = chain.iter().peekable();
        let direct =
            |node: &Checkpoint| node.direct_pins + u64::from(chain.first() == Some(&node.id));
        let mut live: HashMap<CheckpointId, usize> = HashMap::new();
        for node in self.nodes.values().rev() {
            if !node.ready {
                continue;
            }
            while chain_cursor.next_if(|&&id| id > node.id).is_some() {}
            let in_chain = chain_cursor.next_if(|&&id| id == node.id).is_some();
            let pinned = node.pins + u64::from(in_chain);
            let children = live.get(&node.id).copied().unwrap_or(node.child_count);
            if pinned == 0 && children == 0 {
                visit(ReclaimStep::Snapshot(node.snapshot))?;
                visit(ReclaimStep::Pages(&node.tail_pages))?;
                if let Some(up) = node.parent {
                    debug_assert!(up < node.id);
                    *live.entry(up).or_insert(self.nodes[&up].child_count) -= 1;
                }
            } else if direct(node) == 0 && children == 1 {
                visit(ReclaimStep::Snapshot(node.snapshot))?;
            }
        }
        ControlFlow::Continue(())
    }

    pub fn pending_retirement(&self) -> &[RetiredResources] {
        &self.retirement
    }

    pub fn advance_completed(&mut self, completed: Fence) -> Result<CompletionUpdate> {
        if completed < self.completed {
            return Err("completed GPU fence must not move backwards".into());
        }
        self.completed = completed;
        let mut update = CompletionUpdate::default();
        for node in self.nodes.values_mut() {
            if !node.ready && node.ready_after <= completed {
                node.ready = true;
                self.ready_tail_pages += node.tail_pages.len();
                update.published.push(node.id);
            }
        }
        self.unready_checkpoints -= update.published.len();
        self.ready_checkpoints += update.published.len();
        self.retirement.retain(|record| {
            if record.retire_after > completed {
                return true;
            }
            for page in &record.pages {
                self.owned_pages.remove(page);
            }
            self.owned_snapshots.remove(&record.snapshot);
            update.reusable.pages.extend_from_slice(&record.pages);
            update.reusable.snapshots.push(record.snapshot);
            false
        });
        Ok(update)
    }

    pub fn is_empty(&self) -> bool {
        self.ready_checkpoints == 0
            && self.unready_checkpoints == 0
            && self.owned_pages.is_empty()
            && self.owned_snapshots.is_empty()
            && self.retirement.is_empty()
    }

    pub fn stats(&self) -> CacheStats {
        debug_assert!(self.pinned_tail_pages <= self.tail_pages);
        CacheStats {
            published_checkpoints: self.ready_checkpoints,
            pending_checkpoints: self.unready_checkpoints,
            cached_pages: self.tail_pages,
            pinned_cached_pages: self.pinned_tail_pages,
            idle_cached_pages: self.tail_pages.saturating_sub(self.pinned_tail_pages),
            retired_pages: self
                .retirement
                .iter()
                .map(|record| record.pages.len())
                .sum(),
            retired_snapshots: self.retirement.len(),
            owned_pages: self.owned_pages.len(),
            owned_snapshots: self.owned_snapshots.len(),
        }
    }
}
