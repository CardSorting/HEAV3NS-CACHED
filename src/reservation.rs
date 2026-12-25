// SPDX-License-Identifier: Apache-2.0

//! Aliased page/snapshot reservation, exact union-minimizing snapshot selection,
//! read-only multi-lane eviction simulation (`SnapshotQuotePool`), work-budgeted
//! checkpoint cut planning, and eviction/compaction notice tracking
//! (`specs/CheckpointReservation.tla`, `specs/ReclaimedPageMasking.tla`).

use std::collections::{BTreeSet, HashMap, HashSet};
use std::ops::Range;

use crate::cache::{
    Checkpoint, EvictionReport, EvictionTarget, PrefixCheckpointCache, ReclaimedResources,
};
use crate::types::{
    CheckpointId, Error, Fence, PageId, PrefixKey, Result, RetentionRank, RetentionRole,
    SnapshotId,
};

/// Lifecycle phase of a snapshot row (`specs/CheckpointReservation.tla`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum RowPhase {
    #[default]
    Free,
    Guard,
    Armed,
    Copying,
    Published,
    Retired,
    Mandatory,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RowSlotState {
    pub phase: RowPhase,
    pub owner: u64,
    pub fence: Fence,
    pub last_use: Fence,
}

/// Exact union-minimizing snapshot selector for `count == 1`, `count == 2`
/// (`|A| + |B| - |A ∩ B|` over overlapping alias spans), and greedy feasible
/// witness for `count > 2`, strictly rejecting any candidate whose alias range
/// overlaps an active KV page (`!backing[p] && protected_refs[p] == 0`).
pub fn select_snapshots_with_limit(
    backing: &[bool],
    protected_refs: &[u32],
    ranges: &[Range<u32>],
    candidates: &BTreeSet<SnapshotId>,
    keep_pages: usize,
    count: usize,
    writable_limit: usize,
) -> Option<Vec<SnapshotId>> {
    let limit = writable_limit.min(backing.len());
    let available = backing[..limit].iter().filter(|free| **free).count();
    if available < keep_pages {
        return None;
    }
    if count == 0 {
        return Some(Vec::new());
    }
    if candidates.len() < count {
        return None;
    }
    let budget = available - keep_pages;
    let mut free = vec![0u32; backing.len() + 1];
    let mut blocked = vec![0u32; backing.len() + 1];
    for page in 0..backing.len() {
        free[page + 1] = free[page] + u32::from(page < limit && backing[page]);
        blocked[page + 1] = blocked[page] + u32::from(!backing[page] && protected_refs[page] == 0);
    }
    let span = |sum: &[u32], r: &Range<u32>| {
        let s = (r.start as usize).min(backing.len());
        let e = (r.end as usize).min(backing.len());
        if s >= e { 0 } else { (sum[e] - sum[s]) as usize }
    };
    let candidates: Vec<(SnapshotId, Range<u32>, usize)> = candidates
        .iter()
        .filter_map(|&id| {
            let range = ranges.get(id.0 as usize).cloned().unwrap_or(0..0);
            (span(&blocked, &range) == 0).then(|| {
                let cost = span(&free, &range);
                (id, range, cost)
            })
        })
        .collect();
    if candidates.len() < count {
        return None;
    }
    if count == 1 {
        let mut best: Option<(usize, SnapshotId)> = None;
        for &(id, _, cost) in &candidates {
            if best.is_some_and(|(best_cost, _)| cost >= best_cost) || cost > budget {
                continue;
            }
            best = Some((cost, id));
            if cost == 0 {
                break;
            }
        }
        return best.map(|(_, id)| vec![id]);
    }
    if count > 2 {
        let mut selected = BTreeSet::<SnapshotId>::new();
        let mut excluded = vec![false; backing.len()];
        let mut excluded_pages = 0usize;
        let mut open = free.clone();
        for _ in 0..count {
            let (id, range, _) = candidates
                .iter()
                .filter(|(id, _, _)| !selected.contains(id))
                .min_by_key(|(id, range, _)| (span(&open, range), *id))?;
            for page in range.clone() {
                if (page as usize) < limit && backing[page as usize] && !excluded[page as usize] {
                    excluded[page as usize] = true;
                    excluded_pages += 1;
                }
            }
            if excluded_pages > budget {
                return None;
            }
            selected.insert(*id);
            for page in 0..backing.len() {
                open[page + 1] =
                    open[page] + u32::from(page < limit && backing[page] && !excluded[page]);
            }
        }
        return Some(selected.into_iter().collect());
    }

    // Exact optimal pair minimization for `count == 2`: |A| + |B| - |A ∩ B|.
    let pair_cost = |a: usize, b: usize| {
        let (_, range_a, cost_a) = &candidates[a];
        let (_, range_b, cost_b) = &candidates[b];
        let (lo, hi) = (
            range_a.start.max(range_b.start),
            range_a.end.min(range_b.end),
        );
        let shared = if lo < hi { span(&free, &(lo..hi)) } else { 0 };
        cost_a + cost_b - shared
    };
    let mut best: Option<(usize, usize, usize)> = None;
    let consider = |u: usize, v: usize, best: &mut Option<(usize, usize, usize)>| {
        let (a, b) = (u.min(v), u.max(v));
        let union = pair_cost(a, b);
        if union <= budget && best.is_none_or(|(cost, ba, bb)| (union, a, b) < (cost, ba, bb)) {
            *best = Some((union, a, b));
        }
    };
    let (mut first, mut second) = (0usize, 1usize);
    if (candidates[1].2, 1usize) < (candidates[0].2, 0usize) {
        std::mem::swap(&mut first, &mut second);
    }
    for idx in 2..candidates.len() {
        let key = (candidates[idx].2, idx);
        if key < (candidates[first].2, first) {
            second = first;
            first = idx;
        } else if key < (candidates[second].2, second) {
            second = idx;
        }
    }
    consider(first, second, &mut best);
    if best.is_some_and(|(cost, _, _)| cost == 0) {
        return best.map(|(_, a, b)| vec![candidates[a].0, candidates[b].0]);
    }
    let mut by_start: Vec<usize> = (0..candidates.len())
        .filter(|&idx| candidates[idx].1.start < candidates[idx].1.end)
        .collect();
    by_start.sort_by_key(|&idx| (candidates[idx].1.start, idx));
    for (pos, &u) in by_start.iter().enumerate() {
        let (_, range_u, cost_u) = &candidates[u];
        if *cost_u > budget
            || best.is_some_and(|(cost, ba, bb)| {
                *cost_u > cost || (*cost_u == cost && (ba, bb) == (0, 1))
            })
        {
            continue;
        }
        for &v in &by_start[pos + 1..] {
            let (_, range_v, cost_v) = &candidates[v];
            if range_v.start >= range_u.end {
                break;
            }
            let (a, b) = (u.min(v), u.max(v));
            let lower = (*cost_u).max(*cost_v);
            if lower > budget
                || best.is_some_and(|(cost, ba, bb)| (lower, a, b) >= (cost, ba, bb))
            {
                continue;
            }
            consider(a, b, &mut best);
        }
        if best.is_some_and(|(cost, _, _)| cost == 0) {
            break;
        }
    }
    best.map(|(_, a, b)| vec![candidates[a].0, candidates[b].0])
}

/// Populate prefix sum of pages having zero non-evictable (blocked) snapshot owners so
/// [`page_pressure_victim_priority`] computes exact freeable snapshot pages in O(1).
#[allow(clippy::too_many_arguments)]
pub fn fill_freeable_page_prefix(
    scratch: &mut Vec<i32>,
    snapshot_pages: &[Range<u32>],
    page_snapshot_refs: &[u32],
    total_owned_snapshots: usize,
    evictable_count: usize,
    evictable_snapshots: impl IntoIterator<Item = SnapshotId>,
    retiring_count: usize,
    retiring_snapshots: impl IntoIterator<Item = SnapshotId>,
) -> bool {
    if evictable_count.saturating_add(retiring_count) >= total_owned_snapshots {
        return false;
    }
    let num_pages = page_snapshot_refs.len();
    scratch.clear();
    scratch.resize(num_pages + 1, 0);
    for snapshot in evictable_snapshots.into_iter().chain(retiring_snapshots) {
        if let Some(range) = snapshot_pages.get(snapshot.0 as usize)
            && range.start < range.end
        {
            let s = (range.start as usize).min(num_pages);
            let e = (range.end as usize).min(num_pages);
            if s < e {
                scratch[s] += 1;
                scratch[e] -= 1;
            }
        }
    }
    let mut unblocked_refs = 0i32;
    let mut freeable_count = 0i32;
    for (page, &total_refs) in page_snapshot_refs.iter().enumerate() {
        unblocked_refs += scratch[page];
        scratch[page] = freeable_count;
        if total_refs as i32 <= unblocked_refs {
            freeable_count += 1;
        }
    }
    scratch[num_pages] = freeable_count;
    true
}

pub fn freeable_snapshot_pages_for(
    snapshot_pages: &[Range<u32>],
    freeable_prefix: Option<&[i32]>,
    writable_page_limit: u32,
    snapshot: SnapshotId,
) -> usize {
    snapshot_pages
        .get(snapshot.0 as usize)
        .map_or(0usize, |range| {
            let start = range.start.min(writable_page_limit);
            let end = range.end.min(writable_page_limit);
            if start >= end {
                0
            } else if let Some(prefix) = freeable_prefix {
                (prefix[end as usize] - prefix[start as usize]).max(0) as usize
            } else {
                (end - start) as usize
            }
        })
}

pub fn page_pressure_victim_priority(
    cache: &PrefixCheckpointCache,
    snapshot_pages: &[Range<u32>],
    freeable_prefix: Option<&[i32]>,
    writable_page_limit: u32,
    node: &Checkpoint,
    role_preserving_compaction: bool,
    spends_protected_budget: bool,
) -> (bool, bool, u128) {
    let freeable_snap = freeable_snapshot_pages_for(
        snapshot_pages,
        freeable_prefix,
        writable_page_limit,
        node.snapshot(),
    );
    let can_free_page = (node.child_count() == 0
        && node.tail_pages().iter().any(|p| p.0 < writable_page_limit))
        || freeable_snap > 0;
    let priority = cache.gdsf_priority(node, role_preserving_compaction, Some(freeable_snap));
    (!can_free_page, spends_protected_budget, priority)
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SnapshotQuote {
    pub snapshots: Vec<SnapshotId>,
    pub victims: Vec<CheckpointId>,
    pub planned_rows: usize,
    pub witness: Vec<SnapshotId>,
    pub keep_pages: usize,
    pub rank: RetentionRank,
    pub protected_cost_budget_ns: Option<u64>,
}

/// Read-only multi-lane snapshot-pool simulator matching `helios/src/scheduler/cache_memory.rs`.
#[derive(Clone)]
pub struct SnapshotQuotePool {
    cache: PrefixCheckpointCache,
    snapshot_pages: Vec<Range<u32>>,
    backing: Vec<bool>,
    available_pages: usize,
    free_snapshots: BTreeSet<SnapshotId>,
    refs: Vec<u32>,
    writable_limit: usize,
    completed: Fence,
}

impl SnapshotQuotePool {
    pub fn from_pool_and_cache(pool: &AliasedPagePool, cache: &PrefixCheckpointCache) -> Self {
        Self {
            cache: cache.clone(),
            snapshot_pages: pool.snapshot_pages.clone(),
            backing: pool.backing.clone(),
            available_pages: pool.free_writable_page_count(),
            free_snapshots: pool.free_snapshots.clone(),
            refs: pool.page_snapshot_refs.clone(),
            writable_limit: pool.writable_limit,
            completed: pool.completed.max(cache.completed()),
        }
    }

    pub fn free_snapshot_count(&self) -> usize {
        self.free_snapshots.len()
    }

    pub fn quote_snapshots(
        &self,
        rows: usize,
        keep_pages: usize,
        rank: RetentionRank,
    ) -> Option<SnapshotQuote> {
        self.quote_snapshots_preserving_with_budget(rows, rows, keep_pages, rank, None)
    }

    pub fn quote_snapshots_preserving_with_budget(
        &self,
        rows: usize,
        planned_rows: usize,
        keep_pages: usize,
        rank: RetentionRank,
        protected_cost_budget_ns: Option<u64>,
    ) -> Option<SnapshotQuote> {
        if rows > planned_rows {
            return None;
        }
        if rows == planned_rows {
            return self.quote_or_simulate(rows, keep_pages, rank, protected_cost_budget_ns, None);
        }
        let future = self.quote_or_simulate(
            planned_rows,
            keep_pages,
            rank,
            protected_cost_budget_ns,
            None,
        )?;
        let candidates: BTreeSet<SnapshotId> = future.snapshots.iter().copied().collect();
        let mut current = self.quote_or_simulate(
            rows,
            keep_pages,
            rank,
            protected_cost_budget_ns,
            Some(&candidates),
        )?;
        current.planned_rows = planned_rows;
        current.witness = future.snapshots;
        Some(current)
    }

    fn try_select_immediate(
        &self,
        rows: usize,
        keep_pages: usize,
        rank: RetentionRank,
        protected_cost_budget_ns: Option<u64>,
        allowed: Option<&BTreeSet<SnapshotId>>,
    ) -> Option<SnapshotQuote> {
        let candidates: Option<BTreeSet<SnapshotId>> =
            allowed.map(|a| self.free_snapshots.intersection(a).copied().collect());
        let active = candidates.as_ref().unwrap_or(&self.free_snapshots);
        if self.available_pages < keep_pages || active.len() < rows {
            return None;
        }
        let snapshots = select_snapshots_with_limit(
            &self.backing,
            &self.refs,
            &self.snapshot_pages,
            active,
            keep_pages,
            rows,
            self.writable_limit,
        )?;
        Some(SnapshotQuote {
            witness: snapshots.clone(),
            snapshots,
            victims: Vec::new(),
            planned_rows: rows,
            keep_pages,
            rank,
            protected_cost_budget_ns,
        })
    }

    fn quote_or_simulate(
        &self,
        rows: usize,
        keep_pages: usize,
        rank: RetentionRank,
        protected_cost_budget_ns: Option<u64>,
        allowed: Option<&BTreeSet<SnapshotId>>,
    ) -> Option<SnapshotQuote> {
        if let Some(quote) =
            self.try_select_immediate(rows, keep_pages, rank, protected_cost_budget_ns, allowed)
        {
            return Some(quote);
        }
        self.cache
            .evictable_snapshots(Some(rank), true, protected_cost_budget_ns)
            .next()?;
        self.clone()
            .simulate_quote(rows, keep_pages, rank, protected_cost_budget_ns, allowed)
    }

    fn simulate_quote(
        mut self,
        rows: usize,
        keep_pages: usize,
        rank: RetentionRank,
        protected_cost_budget_ns: Option<u64>,
        allowed: Option<&BTreeSet<SnapshotId>>,
    ) -> Option<SnapshotQuote> {
        let mut victims = Vec::new();
        let mut remaining_budget = protected_cost_budget_ns;
        let mut scratch = Vec::new();
        let total_snaps = self.snapshot_pages.len();
        loop {
            let page_pressure = !self.snapshot_pages.is_empty() && self.available_pages < keep_pages;
            let (id, spent) = if page_pressure {
                let evictable_count = self
                    .cache
                    .evictable_snapshots(Some(rank), true, remaining_budget)
                    .count();
                if evictable_count == 0 {
                    return None;
                }
                let total_owned = total_snaps.saturating_sub(self.free_snapshots.len());
                let has_prefix = fill_freeable_page_prefix(
                    &mut scratch,
                    &self.snapshot_pages,
                    &self.refs,
                    total_owned,
                    evictable_count,
                    self.cache
                        .evictable_snapshots(Some(rank), true, remaining_budget),
                    0,
                    std::iter::empty(),
                );
                let prefix = has_prefix.then_some(scratch.as_slice());
                let wl = self.writable_limit as u32;
                self.cache.eviction_candidate_with_priority(
                    Some(rank),
                    true,
                    remaining_budget,
                    |node, role_preserving, spends_protected_budget| {
                        page_pressure_victim_priority(
                            &self.cache,
                            &self.snapshot_pages,
                            prefix,
                            wl,
                            node,
                            role_preserving,
                            spends_protected_budget,
                        )
                    },
                )?
            } else {
                self.cache
                    .eviction_candidate_within_budget(Some(rank), true, remaining_budget)?
            };
            if let Some(budget) = remaining_budget.as_mut() {
                *budget = budget.saturating_sub(spent);
            }
            self.cache.evict_checkpoint(id).ok()?;
            victims.push(id);
            let update = self.cache.advance_completed(self.completed).ok()?;
            self.release_reusable(update.reusable);
            if let Some(mut quote) = self.try_select_immediate(
                rows,
                keep_pages,
                rank,
                protected_cost_budget_ns,
                allowed,
            ) {
                quote.victims = victims;
                return Some(quote);
            }
        }
    }

    pub fn apply_quote(&mut self, quote: &SnapshotQuote) {
        for &id in &quote.victims {
            let _ = self.cache.evict_checkpoint(id);
        }
        if let Ok(update) = self.cache.advance_completed(self.completed) {
            self.release_reusable(update.reusable);
        }
        for &id in &quote.snapshots {
            self.free_snapshots.remove(&id);
            if let Some(range) = self.snapshot_pages.get(id.0 as usize) {
                for page in range.clone() {
                    if let Some(slot) = self.backing.get_mut(page as usize)
                        && *slot
                    {
                        *slot = false;
                        if (page as usize) < self.writable_limit {
                            self.available_pages -= 1;
                        }
                    }
                    if let Some(r) = self.refs.get_mut(page as usize) {
                        *r += 1;
                    }
                }
            }
        }
    }

    fn release_reusable(&mut self, reusable: ReclaimedResources) {
        for page in reusable.pages {
            if let Some(slot) = self.backing.get_mut(page.0 as usize)
                && !*slot
                && self.refs[page.0 as usize] == 0
            {
                *slot = true;
                if (page.0 as usize) < self.writable_limit {
                    self.available_pages += 1;
                }
            }
        }
        for snapshot in reusable.snapshots {
            self.free_snapshots.insert(snapshot);
            if let Some(range) = self.snapshot_pages.get(snapshot.0 as usize) {
                for page in range.clone() {
                    if let Some(r) = self.refs.get_mut(page as usize)
                        && *r > 0
                    {
                        *r -= 1;
                        if *r == 0
                            && let Some(slot) = self.backing.get_mut(page as usize)
                            && !*slot
                        {
                            *slot = true;
                            if (page as usize) < self.writable_limit {
                                self.available_pages += 1;
                            }
                        }
                    }
                }
            }
        }
    }
}

/// Mutually exclusive allocator for KV pages, aliased snapshot rows, and reclaimed-page
/// masking state (`specs/CheckpointReservation.tla` & `specs/ReclaimedPageMasking.tla`).
#[derive(Clone, Debug)]
pub struct AliasedPagePool {
    page_capacity: usize,
    writable_limit: usize,
    snapshot_pages: Vec<Range<u32>>,
    free_pages: BTreeSet<PageId>,
    backing: Vec<bool>,
    page_snapshot_refs: Vec<u32>,
    junk_pages: Vec<bool>,
    rows: Vec<RowSlotState>,
    free_snapshots: BTreeSet<SnapshotId>,
    completed: Fence,
    submitted: Fence,
    deferred_owners: HashSet<u64>,
}

impl AliasedPagePool {
    pub fn new(
        page_capacity: usize,
        writable_limit: usize,
        snapshot_pages: Vec<Range<u32>>,
    ) -> Self {
        let writable_limit = writable_limit.min(page_capacity);
        let free_pages = (0..page_capacity as u32).map(PageId).collect();
        let free_snapshots = (0..snapshot_pages.len() as u32).map(SnapshotId).collect();
        let rows = vec![RowSlotState::default(); snapshot_pages.len()];
        Self {
            page_capacity,
            writable_limit,
            snapshot_pages,
            free_pages,
            backing: vec![true; page_capacity],
            page_snapshot_refs: vec![0; page_capacity],
            junk_pages: vec![false; page_capacity],
            rows,
            free_snapshots,
            completed: Fence(0),
            submitted: Fence(0),
            deferred_owners: HashSet::new(),
        }
    }

    pub fn page_capacity(&self) -> usize {
        self.page_capacity
    }

    pub fn writable_limit(&self) -> usize {
        self.writable_limit
    }

    pub fn snapshot_capacity(&self) -> usize {
        self.rows.len()
    }

    pub fn snapshot_pages(&self) -> &[Range<u32>] {
        &self.snapshot_pages
    }

    pub fn completed(&self) -> Fence {
        self.completed
    }

    pub fn submitted(&self) -> Fence {
        self.submitted
    }

    pub fn free_writable_page_count(&self) -> usize {
        self.backing[..self.writable_limit]
            .iter()
            .filter(|&&b| b)
            .count()
    }

    pub fn free_page_count(&self) -> usize {
        self.free_pages.len()
    }

    /// Number of physical pages currently allocated exclusively as KV pages
    /// (neither free nor backed by an active aliased snapshot row).
    pub fn allocated_kv_page_count(&self) -> usize {
        self.backing
            .iter()
            .zip(self.page_snapshot_refs.iter())
            .filter(|&(&free, &refs)| !free && refs == 0)
            .count()
    }

    pub fn free_snapshot_count(&self) -> usize {
        self.free_snapshots.len()
    }

    pub fn page_needs_masking(&self, page: PageId) -> bool {
        self.junk_pages.get(page.0 as usize).copied().unwrap_or(false)
    }

    pub fn mark_page_full_written(&mut self, page: PageId) {
        if let Some(j) = self.junk_pages.get_mut(page.0 as usize) {
            *j = false;
        }
    }

    pub fn allocate_page(&mut self) -> Option<PageId> {
        let page = self.free_pages.iter().copied().next()?;
        self.free_pages.remove(&page);
        self.backing[page.0 as usize] = false;
        Some(page)
    }

    /// Allocate one specific physical page `page` (e.g. a host-tier VMM migration target
    /// `page.0 >= device_pages`) if it is currently free and unaliased.
    pub fn allocate_specific_page(&mut self, page: PageId) -> bool {
        let idx = page.0 as usize;
        if idx >= self.page_capacity || !self.backing[idx] || self.page_snapshot_refs[idx] > 0 {
            return false;
        }
        self.free_pages.remove(&page);
        self.backing[idx] = false;
        true
    }

    pub fn allocate_writable_page(&mut self) -> Option<PageId> {
        let page = self
            .free_pages
            .iter()
            .copied()
            .find(|p| (p.0 as usize) < self.writable_limit)?;
        self.free_pages.remove(&page);
        self.backing[page.0 as usize] = false;
        Some(page)
    }

    pub fn allocate_pages(&mut self, count: usize) -> Option<Vec<PageId>> {
        if self.free_pages.len() < count {
            return None;
        }
        let pages: Vec<PageId> = self.free_pages.iter().copied().take(count).collect();
        for &p in &pages {
            self.free_pages.remove(&p);
            self.backing[p.0 as usize] = false;
        }
        Some(pages)
    }

    /// Allocate `count` free writable KV pages (`< writable_limit`), prioritizing pages
    /// NOT aliased by any currently free snapshot so KV pages do not unnecessarily block
    /// future snapshot reservations.
    pub fn allocate_writable_pages(&mut self, count: usize) -> Option<Vec<PageId>> {
        if count == 0 {
            return Some(Vec::new());
        }
        if self.free_writable_page_count() < count {
            return None;
        }
        // Mark pages covered by any currently free snapshot range so unaliased pages are picked first.
        let mut free_snap_aliased = vec![false; self.writable_limit];
        for &snap in &self.free_snapshots {
            if let Some(range) = self.snapshot_pages.get(snap.0 as usize) {
                for p in range.clone() {
                    if (p as usize) < self.writable_limit {
                        free_snap_aliased[p as usize] = true;
                    }
                }
            }
        }
        let mut pages = Vec::with_capacity(count);
        for &p in &self.free_pages {
            let idx = p.0 as usize;
            if idx < self.writable_limit && !free_snap_aliased[idx] {
                pages.push(p);
                if pages.len() == count {
                    break;
                }
            }
        }
        if pages.len() < count {
            for &p in &self.free_pages {
                let idx = p.0 as usize;
                if idx < self.writable_limit && free_snap_aliased[idx] {
                    pages.push(p);
                    if pages.len() == count {
                        break;
                    }
                }
            }
        }
        if pages.len() < count {
            return None;
        }
        for &p in &pages {
            self.free_pages.remove(&p);
            self.backing[p.0 as usize] = false;
        }
        Some(pages)
    }

    /// Exact alias-aware admission check: returns `true` iff `need_snapshots` non-KV-blocked
    /// free snapshots can be reserved simultaneously while still leaving at least `need_pages`
    /// free writable pages (`< writable_limit`).
    pub fn can_allocate_kv_and_snapshot(&self, need_pages: usize, need_snapshots: usize) -> bool {
        if need_snapshots == 0 {
            return self.free_writable_page_count() >= need_pages;
        }
        select_snapshots_with_limit(
            &self.backing,
            &self.page_snapshot_refs,
            &self.snapshot_pages,
            &self.free_snapshots,
            need_pages,
            need_snapshots,
            self.writable_limit,
        )
        .is_some()
    }

    pub fn release_page(&mut self, page: PageId, full_overwritten: bool) {
        let idx = page.0 as usize;
        if idx >= self.page_capacity {
            return;
        }
        if full_overwritten {
            self.junk_pages[idx] = false;
        }
        if self.page_snapshot_refs[idx] == 0 && self.free_pages.insert(page) {
            self.backing[idx] = true;
        }
    }

    fn alias_blocked_by_kv(&self, snap: SnapshotId) -> bool {
        if let Some(range) = self.snapshot_pages.get(snap.0 as usize) {
            for p in range.clone() {
                let idx = p as usize;
                if idx < self.page_capacity && !self.backing[idx] && self.page_snapshot_refs[idx] == 0
                {
                    return true;
                }
            }
        }
        false
    }

    fn acquire_snapshot_alias(&mut self, snap: SnapshotId) {
        if let Some(range) = self.snapshot_pages.get(snap.0 as usize) {
            for p in range.clone() {
                let idx = p as usize;
                if idx < self.page_capacity {
                    self.page_snapshot_refs[idx] += 1;
                    self.backing[idx] = false;
                    self.free_pages.remove(&PageId(p));
                }
            }
        }
    }

    fn release_snapshot_alias(&mut self, snap: SnapshotId) {
        if let Some(range) = self.snapshot_pages.get(snap.0 as usize) {
            for p in range.clone() {
                let idx = p as usize;
                if idx < self.page_capacity && self.page_snapshot_refs[idx] > 0 {
                    self.page_snapshot_refs[idx] -= 1;
                    if self.page_snapshot_refs[idx] == 0 {
                        // Returned without zeroing: mark junk so readers clamp to valid tokens.
                        self.junk_pages[idx] = true;
                        self.backing[idx] = true;
                        self.free_pages.insert(PageId(p));
                    }
                }
            }
        }
    }

    fn owner_has_guard(&self, owner: u64) -> bool {
        self.rows
            .iter()
            .any(|r| r.owner == owner && r.phase == RowPhase::Guard)
    }

    fn owner_has_capture(&self, owner: u64) -> bool {
        self.rows
            .iter()
            .any(|r| r.owner == owner && matches!(r.phase, RowPhase::Armed | RowPhase::Copying))
    }

    pub fn reserve_guard(&mut self, owner: u64, snap: SnapshotId) -> Result<()> {
        if owner == 0 || self.owner_has_guard(owner) {
            return Err(Error::state("owner invalid or already holds a guard"));
        }
        if self.alias_blocked_by_kv(snap) {
            return Err(Error::capacity("snapshot alias range is occupied by live KV pages"));
        }
        let row = self
            .rows
            .get_mut(snap.0 as usize)
            .ok_or_else(|| Error::invalid("snapshot id out of range"))?;
        if row.phase != RowPhase::Free {
            return Err(Error::state("snapshot row is not free for guard"));
        }
        self.free_snapshots.remove(&snap);
        *row = RowSlotState {
            phase: RowPhase::Guard,
            owner,
            fence: Fence(0),
            last_use: row.last_use,
        };
        self.acquire_snapshot_alias(snap);
        Ok(())
    }

    pub fn release_guard(&mut self, snap: SnapshotId) -> Result<()> {
        let row = self
            .rows
            .get_mut(snap.0 as usize)
            .ok_or_else(|| Error::invalid("snapshot id out of range"))?;
        if row.phase != RowPhase::Guard {
            return Err(Error::state("snapshot row is not a Guard"));
        }
        *row = RowSlotState {
            last_use: row.last_use,
            ..RowSlotState::default()
        };
        self.free_snapshots.insert(snap);
        self.release_snapshot_alias(snap);
        Ok(())
    }

    pub fn arm_guard(&mut self, owner: u64, snap: SnapshotId) -> Result<()> {
        if self.deferred_owners.contains(&owner) || self.owner_has_capture(owner) {
            return Err(Error::state("deferred owner or owner already has active capture"));
        }
        let row = self
            .rows
            .get_mut(snap.0 as usize)
            .ok_or_else(|| Error::invalid("snapshot id out of range"))?;
        if row.phase != RowPhase::Guard || row.owner != owner {
            return Err(Error::state("snapshot row is not an owned guard"));
        }
        row.phase = RowPhase::Armed;
        Ok(())
    }

    pub fn reserve_extra(&mut self, owner: u64, snap: SnapshotId) -> Result<()> {
        if owner == 0 || self.deferred_owners.contains(&owner) || self.owner_has_capture(owner) {
            return Err(Error::state(
                "owner invalid, deferred, or already has active capture",
            ));
        }
        if self.alias_blocked_by_kv(snap) {
            return Err(Error::capacity("snapshot alias range is occupied by live KV pages"));
        }
        let row = self
            .rows
            .get_mut(snap.0 as usize)
            .ok_or_else(|| Error::invalid("snapshot id out of range"))?;
        if row.phase != RowPhase::Free {
            return Err(Error::state("snapshot row is not free"));
        }
        self.free_snapshots.remove(&snap);
        *row = RowSlotState {
            phase: RowPhase::Armed,
            owner,
            fence: Fence(0),
            last_use: row.last_use,
        };
        self.acquire_snapshot_alias(snap);
        Ok(())
    }

    pub fn allocate_snapshot_for_inbound(&mut self) -> Option<SnapshotId> {
        self.allocate_inbound_snapshot_preserving_pages(0)
    }

    /// Allocate a free non-KV-blocked mandatory snapshot for an inbound restore using the
    /// exact alias-minimizing selector while guaranteeing at least `keep_pages` free writable
    /// KV pages remain available after the snapshot's alias pages are reserved.
    pub fn allocate_inbound_snapshot_preserving_pages(
        &mut self,
        keep_pages: usize,
    ) -> Option<SnapshotId> {
        let chosen = select_snapshots_with_limit(
            &self.backing,
            &self.page_snapshot_refs,
            &self.snapshot_pages,
            &self.free_snapshots,
            keep_pages,
            1,
            self.writable_limit,
        )?
        .into_iter()
        .next()?;
        self.mandatory_allocate(chosen).ok()?;
        Some(chosen)
    }

    /// Allocate a free non-KV-blocked snapshot row directly for a capture copy that
    /// completes at `ready_after`. Transitions immediately to `Published` if
    /// `ready_after <= completed`, or to `Copying` (owned by `capture_owner`) until
    /// `publish(snap)` is called once `completed >= ready_after`.
    pub fn allocate_snapshot_for_capture(
        &mut self,
        capture_owner: u64,
        ready_after: Fence,
    ) -> Option<SnapshotId> {
        self.allocate_snapshot_preserving_pages(capture_owner, ready_after, 0)
    }

    /// Alias-preserving capture snapshot allocation: picks the minimum-alias-cost free
    /// non-KV-blocked snapshot that leaves at least `keep_pages` free writable KV pages.
    pub fn allocate_snapshot_preserving_pages(
        &mut self,
        capture_owner: u64,
        ready_after: Fence,
        keep_pages: usize,
    ) -> Option<SnapshotId> {
        if capture_owner == 0
            || self.deferred_owners.contains(&capture_owner)
            || self.owner_has_capture(capture_owner)
        {
            return None;
        }
        let chosen = select_snapshots_with_limit(
            &self.backing,
            &self.page_snapshot_refs,
            &self.snapshot_pages,
            &self.free_snapshots,
            keep_pages,
            1,
            self.writable_limit,
        )?
        .into_iter()
        .next()?;
        self.free_snapshots.remove(&chosen);
        let row = &mut self.rows[chosen.0 as usize];
        let phase = if ready_after <= self.completed {
            RowPhase::Published
        } else {
            self.submitted = self.submitted.max(ready_after);
            RowPhase::Copying
        };
        *row = RowSlotState {
            phase,
            owner: if phase == RowPhase::Copying {
                capture_owner
            } else {
                0
            },
            fence: ready_after,
            last_use: row.last_use.max(ready_after),
        };
        self.acquire_snapshot_alias(chosen);
        Some(chosen)
    }

    /// Retire an in-flight `Copying` snapshot (e.g., when a pending checkpoint is cancelled)
    /// so its alias remains protected until `retire_after` completes.
    pub fn retire_copying(&mut self, snap: SnapshotId, retire_after: Fence) -> Result<()> {
        let row = self
            .rows
            .get_mut(snap.0 as usize)
            .ok_or_else(|| Error::invalid("snapshot id out of range"))?;
        if row.phase != RowPhase::Copying {
            return Err(Error::state("snapshot row is not Copying"));
        }
        row.phase = RowPhase::Retired;
        row.owner = 0;
        row.fence = row.fence.max(retire_after);
        row.last_use = row.last_use.max(retire_after);
        Ok(())
    }

    pub fn mandatory_allocate(&mut self, snap: SnapshotId) -> Result<()> {
        let was_guard = self
            .rows
            .get(snap.0 as usize)
            .is_some_and(|r| r.phase == RowPhase::Guard);
        if !was_guard && self.alias_blocked_by_kv(snap) {
            return Err(Error::capacity("snapshot alias range is occupied by live KV pages"));
        }
        let row = self
            .rows
            .get_mut(snap.0 as usize)
            .ok_or_else(|| Error::invalid("snapshot id out of range"))?;
        if !matches!(row.phase, RowPhase::Free | RowPhase::Guard) {
            return Err(Error::state("mandatory allocation requires Free or Guard row"));
        }
        self.free_snapshots.remove(&snap);
        *row = RowSlotState {
            phase: RowPhase::Mandatory,
            owner: 0,
            fence: Fence(0),
            last_use: row.last_use,
        };
        if !was_guard {
            self.acquire_snapshot_alias(snap);
        }
        Ok(())
    }

    pub fn release_mandatory(&mut self, snap: SnapshotId) -> Result<()> {
        let row = self
            .rows
            .get_mut(snap.0 as usize)
            .ok_or_else(|| Error::invalid("snapshot id out of range"))?;
        if row.phase != RowPhase::Mandatory {
            return Err(Error::state("snapshot row is not Mandatory"));
        }
        *row = RowSlotState {
            last_use: row.last_use,
            ..RowSlotState::default()
        };
        self.free_snapshots.insert(snap);
        self.release_snapshot_alias(snap);
        Ok(())
    }

    pub fn mark_mandatory_published(&mut self, snap: SnapshotId) -> Result<()> {
        let row = self
            .rows
            .get_mut(snap.0 as usize)
            .ok_or_else(|| Error::invalid("snapshot id out of range"))?;
        if row.phase != RowPhase::Mandatory {
            return Err(Error::state("snapshot row is not Mandatory"));
        }
        row.phase = RowPhase::Published;
        row.fence = self.completed;
        row.last_use = self.completed;
        Ok(())
    }

    pub fn defer_owner(&mut self, owner: u64) -> Result<Fence> {
        if owner == 0 || self.owner_has_capture(owner) {
            return Err(Error::state("cannot defer owner with active capture"));
        }
        self.submitted = Fence(self.submitted.0 + 1);
        self.deferred_owners.insert(owner);
        Ok(self.submitted)
    }

    pub fn complete_deferred(&mut self, owner: u64) {
        self.deferred_owners.remove(&owner);
    }

    pub fn produce(&mut self, snap: SnapshotId) -> Result<Fence> {
        let row = self
            .rows
            .get_mut(snap.0 as usize)
            .ok_or_else(|| Error::invalid("snapshot id out of range"))?;
        if row.phase != RowPhase::Armed || row.fence != Fence(0) {
            return Err(Error::state("snapshot row must be Armed with fence 0"));
        }
        self.submitted = Fence(self.submitted.0 + 1);
        row.fence = self.submitted;
        row.last_use = self.submitted;
        Ok(self.submitted)
    }

    pub fn start_copy(&mut self, snap: SnapshotId) -> Result<Fence> {
        let row = self
            .rows
            .get_mut(snap.0 as usize)
            .ok_or_else(|| Error::invalid("snapshot id out of range"))?;
        if row.phase != RowPhase::Armed
            || self.deferred_owners.contains(&row.owner)
            || row.fence == Fence(0)
            || row.fence > self.completed
        {
            return Err(Error::state("snapshot row not ready to start copy"));
        }
        self.submitted = Fence(self.submitted.0 + 1);
        row.phase = RowPhase::Copying;
        row.fence = self.submitted;
        row.last_use = self.submitted;
        Ok(self.submitted)
    }

    pub fn publish(&mut self, snap: SnapshotId) -> Result<()> {
        let row = self
            .rows
            .get_mut(snap.0 as usize)
            .ok_or_else(|| Error::invalid("snapshot id out of range"))?;
        if row.phase != RowPhase::Copying || row.fence > self.completed {
            return Err(Error::state("copying snapshot fence has not completed"));
        }
        row.phase = RowPhase::Published;
        Ok(())
    }

    pub fn evict_published(&mut self, snap: SnapshotId, retire_after: Fence) -> Result<()> {
        let row = self
            .rows
            .get_mut(snap.0 as usize)
            .ok_or_else(|| Error::invalid("snapshot id out of range"))?;
        if row.phase != RowPhase::Published {
            return Err(Error::state("cannot evict non-Published snapshot row"));
        }
        row.phase = RowPhase::Retired;
        row.fence = row.fence.max(retire_after);
        row.last_use = row.last_use.max(retire_after);
        Ok(())
    }

    pub fn cancel_owner(&mut self, owner: u64) {
        self.deferred_owners.remove(&owner);
        let mut to_free = Vec::new();
        for (idx, row) in self.rows.iter_mut().enumerate() {
            if row.owner == owner {
                match row.phase {
                    RowPhase::Guard => {
                        *row = RowSlotState {
                            last_use: row.last_use,
                            ..RowSlotState::default()
                        };
                        to_free.push(SnapshotId(idx as u32));
                    }
                    RowPhase::Armed | RowPhase::Copying => {
                        row.phase = RowPhase::Retired;
                        row.owner = 0;
                    }
                    _ => {}
                }
            }
        }
        for snap in to_free {
            self.free_snapshots.insert(snap);
            self.release_snapshot_alias(snap);
        }
    }

    pub fn advance_completed(&mut self, completed: Fence) -> Result<Vec<SnapshotId>> {
        if completed < self.completed {
            return Err(Error::state("completed fence cannot move backwards"));
        }
        self.completed = completed;
        let mut reclaimed = Vec::new();
        for (idx, row) in self.rows.iter_mut().enumerate() {
            if row.phase == RowPhase::Retired && row.fence <= completed {
                *row = RowSlotState {
                    last_use: row.last_use,
                    ..RowSlotState::default()
                };
                let snap = SnapshotId(idx as u32);
                self.free_snapshots.insert(snap);
                reclaimed.push(snap);
            }
        }
        for &snap in &reclaimed {
            self.release_snapshot_alias(snap);
        }
        Ok(reclaimed)
    }

    pub fn quote_snapshots(
        &self,
        rows: usize,
        keep_pages: usize,
        rank: RetentionRank,
        protected_cost_budget_ns: Option<u64>,
    ) -> Option<SnapshotQuote> {
        let snapshots = select_snapshots_with_limit(
            &self.backing,
            &self.page_snapshot_refs,
            &self.snapshot_pages,
            &self.free_snapshots,
            keep_pages,
            rows,
            self.writable_limit,
        )?;
        Some(SnapshotQuote {
            witness: snapshots.clone(),
            snapshots,
            victims: Vec::new(),
            planned_rows: rows,
            keep_pages,
            rank,
            protected_cost_budget_ns,
        })
    }

    pub fn row_state(&self, snap: SnapshotId) -> Option<RowSlotState> {
        self.rows.get(snap.0 as usize).copied()
    }

    /// Audit all `specs/CheckpointReservation.tla` and `specs/ReclaimedPageMasking.tla` invariants.
    pub fn verify_invariants(&self) -> Result<()> {
        let mut guards_by_owner: HashMap<u64, usize> = HashMap::new();
        let mut captures_by_owner: HashMap<u64, usize> = HashMap::new();
        let mut expected_refs = vec![0u32; self.page_capacity];

        for (idx, row) in self.rows.iter().enumerate() {
            let snap = SnapshotId(idx as u32);
            let is_free = row.phase == RowPhase::Free;
            if is_free != self.free_snapshots.contains(&snap) {
                return Err(Error::state("free_snapshots disagreed with row phase"));
            }
            if row.phase == RowPhase::Guard {
                if row.fence != Fence(0) {
                    return Err(Error::state("GuardsHaveNoGPUUse violated"));
                }
                *guards_by_owner.entry(row.owner).or_insert(0) += 1;
            }
            if matches!(row.phase, RowPhase::Armed | RowPhase::Copying) {
                *captures_by_owner.entry(row.owner).or_insert(0) += 1;
            }
            if row.last_use > self.completed
                && !matches!(
                    row.phase,
                    RowPhase::Armed | RowPhase::Copying | RowPhase::Retired
                )
            {
                return Err(Error::state("OutstandingUseRetainsRow violated"));
            }
            if row.phase == RowPhase::Published && row.fence > self.completed {
                return Err(Error::state("PublicationWaitsForCopy violated"));
            }
            if !is_free {
                for p in self.snapshot_pages[idx].clone() {
                    if (p as usize) < self.page_capacity {
                        expected_refs[p as usize] += 1;
                    }
                }
            }
        }
        if guards_by_owner.values().any(|&c| c > 1) || captures_by_owner.values().any(|&c| c > 1) {
            return Err(Error::state("OneGuardAndCapturePerRequest violated"));
        }
        if expected_refs != self.page_snapshot_refs {
            return Err(Error::state("page_snapshot_refs drifted from active rows"));
        }
        for p in 0..self.page_capacity {
            let pid = PageId(p as u32);
            if self.backing[p] != self.free_pages.contains(&pid) {
                return Err(Error::state("backing array disagreed with free_pages"));
            }
            if self.page_snapshot_refs[p] > 0 && self.backing[p] {
                return Err(Error::state("aliased page simultaneously marked free"));
            }
        }
        Ok(())
    }
}

/// Prefill timing bucket for work-budgeted checkpoint cut planning.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PrefillBucket {
    pub capacity: usize,
    pub non_terminal_ns: Option<u64>,
    pub terminal_ns: Option<u64>,
}

/// Per-request checkpoint work accounting across prefill, decode, and preemption.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CheckpointAccounting {
    pub demand_epoch: u64,
    pub initial_prefill_ns: Option<u64>,
    pub productive_decode_ns: u64,
    pub extra_spent_ns: u64,
    pub reserved_ns: u64,
    pub fallback_spent_work: u64,
}

impl CheckpointAccounting {
    pub fn reserve_copy(&mut self, cost: u64) {
        self.reserved_ns = self.reserved_ns.saturating_add(cost);
    }

    pub fn refund_copy(&mut self, cost: u64) {
        self.reserved_ns = self.reserved_ns.saturating_sub(cost);
    }
}

/// Candidate cut planned by [`CheckpointBudgeter::plan_cuts`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PlannedCut {
    pub endpoint: usize,
    pub role: RetentionRole,
    pub split_ns: u64,
    pub copy_ns: u64,
    pub preserve_boundary: bool,
}

/// Work-budgeted checkpoint cut planner (`extra_work_fraction`, default `0.05`).
#[derive(Clone, Debug)]
pub struct CheckpointBudgeter {
    pub extra_work_fraction: f64,
}

impl Default for CheckpointBudgeter {
    fn default() -> Self {
        Self {
            extra_work_fraction: 0.05,
        }
    }
}

impl CheckpointBudgeter {
    pub fn allowance(&self, work: u64) -> u64 {
        ((work as f64) * self.extra_work_fraction)
            .floor()
            .min(u64::MAX as f64) as u64
    }

    pub fn unmeasured_interval_work(
        catalog: &[PrefillBucket],
        left: usize,
        right: usize,
    ) -> Option<u64> {
        let len = right.saturating_sub(left);
        if len == 0 {
            return Some(0);
        }
        let min_cap = catalog.first()?.capacity as u64;
        let max_cap = catalog.last()?.capacity;
        if max_cap == 0 {
            return None;
        }
        let full = (len / max_cap) as u64;
        let rem = len % max_cap;
        let mut total = full.checked_mul(min_cap.checked_add(max_cap as u64)?)?;
        if rem > 0 {
            let tail_cap = catalog
                .iter()
                .find(|entry| entry.capacity >= rem)
                .map_or(max_cap, |entry| entry.capacity) as u64;
            total = total.checked_add(min_cap.checked_add(tail_cap)?)?;
        }
        Some(total)
    }

    /// Conservative measured-duration lower bound for `[left, right)` across `catalog`.
    pub fn measured_interval_lower_bound_ns(
        catalog: &[PrefillBucket],
        left: usize,
        right: usize,
    ) -> Option<u64> {
        let len = right.saturating_sub(left);
        if len == 0 {
            return Some(0);
        }
        let max_cap = catalog.last()?.capacity;
        if max_cap == 0 {
            return None;
        }
        let chunk_lb = |size: usize| -> Option<u64> {
            let target_cap = catalog
                .iter()
                .find(|e| e.capacity >= size)
                .map_or(max_cap, |e| e.capacity);
            let min_ns = |e: &PrefillBucket| match (e.non_terminal_ns, e.terminal_ns) {
                (Some(a), Some(b)) => Some(a.min(b)),
                (Some(a), None) | (None, Some(a)) => Some(a),
                (None, None) => None,
            };
            let lo = catalog
                .iter()
                .filter(|e| e.capacity <= target_cap)
                .filter_map(min_ns)
                .max();
            let hi = catalog
                .iter()
                .filter(|e| e.capacity >= target_cap)
                .filter_map(min_ns)
                .min();
            match (lo, hi) {
                (Some(l), Some(h)) => Some(l.min(h)),
                (Some(l), None) => Some(l),
                (None, _) => None,
            }
        };
        let full = len / max_cap;
        let rem = len % max_cap;
        let mut total = 0u64;
        let mut any = false;
        if full > 0
            && let Some(ns) = chunk_lb(max_cap)
        {
            total = total.saturating_add(ns.saturating_mul(full as u64));
            any = true;
        }
        if rem > 0
            && let Some(ns) = chunk_lb(rem)
        {
            total = total.saturating_add(ns);
            any = true;
        }
        any.then_some(total)
    }

    /// Exact integer check `(used_work / avail_work) + (used_ns / avail_ns) <= 1`.
    pub fn fallback_budget_fits(
        used_work: u64,
        avail_work: u64,
        used_ns: u64,
        avail_ns: u64,
    ) -> bool {
        if used_work > avail_work || used_ns > avail_ns {
            return false;
        }
        if used_work == 0 || used_ns == 0 {
            return true;
        }
        let lhs = u128::from(used_work) * u128::from(avail_ns);
        let rhs = u128::from(used_ns) * u128::from(avail_work);
        let cap = u128::from(avail_work) * u128::from(avail_ns);
        lhs.checked_add(rhs).is_some_and(|sum| sum <= cap)
    }

    pub fn anchor_split_affordable(&self, budget_base: u64, split_ns: u64, spent_ns: u64) -> bool {
        split_ns == 0 || spent_ns.saturating_add(split_ns) <= self.allowance(budget_base)
    }

    /// Plan the conversation anchor and optional interior message cuts within the
    /// work allowance, honoring open-reasoning interior anchor preservation,
    /// `defer_uneconomical_anchor`, and shared-prompt fan-out leader prompt-end capture.
    #[allow(clippy::too_many_arguments)]
    pub fn plan_cuts(
        &self,
        resident_tokens: usize,
        prompt_tokens: usize,
        message_boundaries: &[usize],
        baseline_prefill_ns: u64,
        snapshot_copy_ns: u64,
        open_reasoning: bool,
        defer_uneconomical_anchor: bool,
        is_fanout_leader: bool,
        split_overhead_ns: impl Fn(usize, usize, usize) -> u64,
    ) -> Vec<PlannedCut> {
        if prompt_tokens <= resident_tokens {
            return Vec::new();
        }
        let mut eligible: Vec<usize> = message_boundaries
            .iter()
            .copied()
            .filter(|&b| b > resident_tokens && b < prompt_tokens)
            .collect();
        eligible.sort_unstable();
        eligible.dedup();

        let allowance_ns = self.allowance(baseline_prefill_ns);
        let mut spent_ns = 0u64;
        let mut cuts = Vec::new();

        // 1. Select primary conversation anchor.
        let mut anchor = prompt_tokens;
        let mut anchor_preserve = false;
        if let Some(&last_msg) = eligible.last() {
            let split_ns = split_overhead_ns(resident_tokens, last_msg, prompt_tokens);
            if self.extra_work_fraction > 0.0 && open_reasoning {
                anchor = last_msg;
                anchor_preserve = true;
            } else if defer_uneconomical_anchor
                && split_ns > 0
                && baseline_prefill_ns < split_ns.saturating_add(snapshot_copy_ns)
            {
                anchor = prompt_tokens;
            } else if self.anchor_split_affordable(baseline_prefill_ns, split_ns, spent_ns) {
                anchor = last_msg;
                spent_ns = spent_ns.saturating_add(split_ns);
            }
        }
        cuts.push(PlannedCut {
            endpoint: anchor,
            role: RetentionRole::Anchor,
            split_ns: 0,
            copy_ns: 0,
            preserve_boundary: anchor_preserve,
        });

        // 2. Shared-prompt fan-out leader always requires a zero-charged prompt-end Endpoint.
        if is_fanout_leader && anchor < prompt_tokens {
            cuts.push(PlannedCut {
                endpoint: prompt_tokens,
                role: RetentionRole::Endpoint,
                split_ns: 0,
                copy_ns: 0,
                preserve_boundary: false,
            });
        }

        // 3. Earlier complete-message boundaries compete in reverse order within remaining allowance.
        let mut right_bound = anchor;
        for &msg_end in eligible.iter().rev() {
            if msg_end >= anchor {
                continue;
            }
            let split_ns = split_overhead_ns(resident_tokens, msg_end, right_bound);
            let cost = split_ns.saturating_add(snapshot_copy_ns);
            if spent_ns.saturating_add(cost) <= allowance_ns {
                spent_ns = spent_ns.saturating_add(cost);
                cuts.push(PlannedCut {
                    endpoint: msg_end,
                    role: RetentionRole::Message,
                    split_ns,
                    copy_ns: snapshot_copy_ns,
                    preserve_boundary: false,
                });
                right_bound = msg_end;
            }
        }
        cuts.sort_unstable_by_key(|c| c.endpoint);
        cuts
    }
}

/// Tracks compaction lineage and eviction notices for attached host stores.
#[derive(Debug, Default)]
pub struct EvictionNoticeTracker {
    compacted_ancestors: HashMap<CheckpointId, Vec<PrefixKey>>,
    evictions: Vec<(PrefixKey, Option<CheckpointId>)>,
    evictions_lost: bool,
    max_notices: usize,
}

impl EvictionNoticeTracker {
    pub fn new(max_notices: usize) -> Self {
        Self {
            compacted_ancestors: HashMap::new(),
            evictions: Vec::new(),
            evictions_lost: false,
            max_notices: max_notices.max(1),
        }
    }

    pub fn record_evictions(
        &mut self,
        cache: &PrefixCheckpointCache,
        report: &EvictionReport,
        offered: &HashSet<CheckpointId>,
    ) {
        let mut retired_heir = HashMap::new();
        for retired in &report.retired {
            if let Some(heir) = retired.heir {
                retired_heir.insert(retired.checkpoint, heir);
            }
        }
        for retired in &report.retired {
            let mut inherited = self
                .compacted_ancestors
                .remove(&retired.checkpoint)
                .unwrap_or_default();
            if offered.contains(&retired.checkpoint) {
                inherited.push(retired.key);
            }
            if !inherited.is_empty()
                && let Some(mut survivor) = retired.heir
            {
                while let Some(&next) = retired_heir.get(&survivor) {
                    survivor = next;
                }
                if cache.checkpoint(survivor).is_ok() {
                    let entry = self.compacted_ancestors.entry(survivor).or_default();
                    entry.extend(inherited);
                    entry.sort_unstable_by(|a, b| b.consumed_tokens.cmp(&a.consumed_tokens));
                    entry.dedup();
                    if entry.len() > 256 {
                        entry.truncate(256);
                        self.evictions_lost = true;
                    }
                }
            }
            if self.evictions.len() >= self.max_notices {
                self.evictions.remove(0);
                self.evictions_lost = true;
            }
            self.evictions.push((retired.key, retired.heir));
        }
    }

    pub fn compacted_ancestors(&self, id: CheckpointId) -> &[PrefixKey] {
        self.compacted_ancestors
            .get(&id)
            .map_or(&[], Vec::as_slice)
    }

    /// Offered ancestors compacted into `id` OR into any un-offered GPU ancestor between
    /// `id` and its nearest offered GPU ancestor, in descending token order (full parity
    /// with `helios/src/scheduler/sharing.rs::compacted_ancestors`).
    pub fn compacted_ancestors_for(
        &self,
        cache: &PrefixCheckpointCache,
        id: CheckpointId,
        offered: &HashSet<CheckpointId>,
    ) -> Vec<PrefixKey> {
        let mut out = Vec::new();
        let mut cursor = Some(id);
        let mut first = true;
        while let Some(node_id) = cursor {
            if !first && offered.contains(&node_id) {
                break;
            }
            first = false;
            if let Some(keys) = self.compacted_ancestors.get(&node_id) {
                out.extend_from_slice(keys);
            }
            cursor = cache.checkpoint(node_id).ok().and_then(|n| n.parent());
        }
        out.sort_unstable_by(|a, b| b.consumed_tokens.cmp(&a.consumed_tokens));
        out.dedup();
        out
    }

    pub fn take_evictions(&mut self) -> Vec<(PrefixKey, Option<CheckpointId>)> {
        std::mem::take(&mut self.evictions)
    }

    pub fn take_evictions_lost(&mut self) -> bool {
        std::mem::take(&mut self.evictions_lost)
    }

    pub fn evict_with_notices(
        &mut self,
        cache: &mut PrefixCheckpointCache,
        target: EvictionTarget,
        offered: &HashSet<CheckpointId>,
    ) -> EvictionReport {
        let report = cache.evict(target);
        self.record_evictions(cache, &report, offered);
        report
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exact_two_alias_selection_beats_greedy_and_rejects_kv_blocked_aliases() {
        // Pages 0..6 are free; page 6 is occupied by KV (backing=false, refs=0).
        // Snap 0 aliases [0..2] (cost 2), Snap 1 aliases [1..3] (cost 2, overlaps 0 -> union cost 3!),
        // Snap 2 aliases [3..5] (cost 2, disjoint -> union cost 4), Snap 3 aliases [5..7] (blocked by KV page 6!).
        let backing = vec![true, true, true, true, true, true, false];
        let refs = vec![0; 7];
        let ranges = vec![0..2, 1..3, 3..5, 5..7];
        let cands: BTreeSet<SnapshotId> = (0..4).map(SnapshotId).collect();
        // Keep 3 writable pages out of 6 free -> budget = 3. Only pair (0, 1) has union cost 3!
        let picked = select_snapshots_with_limit(&backing, &refs, &ranges, &cands, 3, 2, 7).unwrap();
        assert_eq!(picked, vec![SnapshotId(0), SnapshotId(1)]);

        // Snap 3 must NEVER be selected even for count=1 when only Snap 3 is candidate.
        let blocked_only: BTreeSet<SnapshotId> = [SnapshotId(3)].into_iter().collect();
        assert!(select_snapshots_with_limit(&backing, &refs, &ranges, &blocked_only, 0, 1, 7).is_none());
    }

    #[test]
    fn aliased_pool_enforces_guard_arm_publish_and_reclaimed_masking() {
        let mut pool = AliasedPagePool::new(4, 4, vec![1..2, 2..3]);
        pool.verify_invariants().unwrap();
        pool.reserve_guard(10, SnapshotId(0)).unwrap();
        assert_eq!(pool.free_writable_page_count(), 3);
        pool.arm_guard(10, SnapshotId(0)).unwrap();
        let f1 = pool.produce(SnapshotId(0)).unwrap();
        pool.advance_completed(f1).unwrap();
        let f2 = pool.start_copy(SnapshotId(0)).unwrap();
        assert!(pool.publish(SnapshotId(0)).is_err());
        pool.advance_completed(f2).unwrap();
        pool.publish(SnapshotId(0)).unwrap();
        pool.verify_invariants().unwrap();

        pool.reserve_guard(20, SnapshotId(1)).unwrap();
        assert!(!pool.page_needs_masking(PageId(2)));
        pool.cancel_owner(20);
        assert!(pool.page_needs_masking(PageId(2)));
        pool.mark_page_full_written(PageId(2));
        assert!(!pool.page_needs_masking(PageId(2)));
        pool.verify_invariants().unwrap();
    }

    #[test]
    fn fallback_budget_fits_and_cut_planner() {
        assert!(CheckpointBudgeter::fallback_budget_fits(50, 100, 50, 100));
        assert!(!CheckpointBudgeter::fallback_budget_fits(51, 100, 50, 100));
        let b = CheckpointBudgeter::default();
        let cuts = b.plan_cuts(
            0,
            1000,
            &[300, 700],
            100_000_000,
            1_000_000,
            true,
            false,
            true,
            |_, _, _| 500_000,
        );
        // Preserves open-reasoning anchor at 700, adds fan-out leader Endpoint at 1000, plus earlier Message at 300.
        assert_eq!(cuts.len(), 3);
        assert_eq!(cuts[0].endpoint, 300);
        assert_eq!(cuts[1].endpoint, 700);
        assert!(cuts[1].preserve_boundary);
        assert_eq!(cuts[2].endpoint, 1000);
    }
}
