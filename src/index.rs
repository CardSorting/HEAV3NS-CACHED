// SPDX-License-Identifier: Apache-2.0

//! In-memory tree of host records keyed by exact-endpoint `PrefixKey` with
//! 64-token aligned bucket indexing, pinning, guarded LRU eviction, row thinning,
//! and rate-limited expiry sweeps (full parity with `selene/src/shared/index.rs`).

use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime};

use crate::types::{Error, HASH_BLOCK_TOKENS, History, PrefixKey, Result, RetentionRole};

pub const MAX_CHAIN_NODES: usize = 256;

#[derive(Clone, Debug)]
pub struct Node<L> {
    pub key: PrefixKey,
    pub parent: Option<PrefixKey>,
    pub published_ancestors: Vec<PrefixKey>,
    pub chain_depth: usize,
    pub bucket: [u8; 16],
    pub tail_pages: usize,
    pub row: bool,
    pub ready: bool,
    pub prefill_saved_ns: u64,
    pub location: L,
    children: Vec<PrefixKey>,
    ready_children: u32,
    pins: u32,
    accessed: u64,
    pub last_used: SystemTime,
}

impl<L> Node<L> {
    pub fn children(&self) -> u32 {
        self.children.len() as u32
    }

    pub fn child_keys(&self) -> &[PrefixKey] {
        &self.children
    }

    pub fn ready_children(&self) -> u32 {
        self.ready_children
    }

    pub fn pins(&self) -> u32 {
        self.pins
    }

    pub fn pinned(&self) -> bool {
        self.pins > 0
    }

    pub fn accessed(&self) -> u64 {
        self.accessed
    }

    pub fn prefill_saved_ns(&self) -> u64 {
        self.prefill_saved_ns
    }
}

/// A chain of records that restores the endpoint `key` on top of a resident
/// checkpoint at `resident_tokens`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Match {
    pub key: PrefixKey,
    pub consumed_tokens: u64,
    pub resident_tokens: u64,
    /// Nodes whose pages the restore reads, ascending; the last owns the row.
    pub nodes: Vec<PrefixKey>,
    /// Leading pages of the first node's tail that the resident checkpoint already holds.
    pub skip_pages: usize,
    /// Pages the restore writes.
    pub pages: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NodeEvent {
    Ready,
    Gone,
    RowDropped,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NodeNotice {
    pub event: NodeEvent,
    pub key: PrefixKey,
    pub parent: Option<PrefixKey>,
    pub bucket: [u8; 16],
    pub tail_pages: usize,
    pub row: bool,
}

pub type NodeNotices = Arc<Mutex<Vec<NodeNotice>>>;

#[derive(Debug)]
pub enum Eviction<L> {
    Leaves(Vec<Node<L>>),
    Compacted(PrefixKey),
}

pub struct Index<L> {
    page_tokens: u64,
    nodes: HashMap<PrefixKey, Node<L>>,
    buckets: HashMap<[u8; 16], Vec<PrefixKey>>,
    clock: u64,
    order: BTreeSet<(u64, PrefixKey)>,
    pub max_age: Duration,
    swept: Option<Instant>,
    notices: Option<NodeNotices>,
}

impl<L> Index<L> {
    pub fn new(page_tokens: u64) -> Self {
        Self {
            page_tokens,
            nodes: HashMap::new(),
            buckets: HashMap::new(),
            clock: 0,
            order: BTreeSet::new(),
            max_age: Duration::ZERO,
            swept: None,
            notices: None,
        }
    }

    pub fn observe(&mut self, sink: NodeNotices) {
        self.notices = Some(sink);
    }

    pub fn ready_notices(&self) -> Vec<NodeNotice> {
        self.nodes
            .values()
            .filter(|node| node.ready)
            .map(|node| Self::notice(NodeEvent::Ready, node))
            .collect()
    }

    fn notice(event: NodeEvent, node: &Node<L>) -> NodeNotice {
        NodeNotice {
            event,
            key: node.key,
            parent: node.parent,
            bucket: node.bucket,
            tail_pages: node.tail_pages,
            row: node.row,
        }
    }

    fn notify(&self, event: NodeEvent, node: &Node<L>) {
        if let Some(sink) = &self.notices {
            sink.lock().unwrap().push(Self::notice(event, node));
        }
    }

    pub fn set_ready(&mut self, key: &PrefixKey, ready: bool) -> Result<()> {
        let node = self
            .nodes
            .get_mut(key)
            .ok_or_else(|| Error::not_found("cannot change readiness of unindexed host record"))?;
        if node.ready != ready {
            node.ready = ready;
            if let Some(parent) = node.parent {
                let parent = self.nodes.get_mut(&parent).unwrap();
                if ready {
                    parent.ready_children += 1;
                } else {
                    parent.ready_children -= 1;
                }
            }
            let node = &self.nodes[key];
            self.notify(
                if ready {
                    NodeEvent::Ready
                } else {
                    NodeEvent::Gone
                },
                node,
            );
        }
        Ok(())
    }

    pub fn reparent_to_root(&mut self, key: &PrefixKey, tail_pages: usize) {
        let (old_parent, was_ready) = self
            .nodes
            .get(key)
            .map(|node| (node.parent, node.ready))
            .unwrap_or((None, false));
        if let Some(parent_key) = old_parent
            && let Some(parent) = self.nodes.get_mut(&parent_key)
        {
            parent.children.retain(|child| child != key);
            if was_ready {
                parent.ready_children = parent.ready_children.saturating_sub(1);
            }
        }
        let mut stack = Vec::new();
        if let Some(node) = self.nodes.get_mut(key) {
            node.parent = None;
            node.tail_pages = tail_pages;
            node.chain_depth = 1;
            for &child in &node.children {
                stack.push((child, 2usize));
            }
        }
        while let Some((child_key, depth)) = stack.pop() {
            if let Some(child) = self.nodes.get_mut(&child_key) {
                child.chain_depth = depth;
                for &grandchild in &child.children {
                    stack.push((grandchild, depth + 1));
                }
            }
        }
    }

    pub fn drop_row(&mut self, key: &PrefixKey) {
        if let Some(node) = self.nodes.get_mut(key)
            && node.row
        {
            node.row = false;
            let node = &self.nodes[key];
            self.notify(NodeEvent::RowDropped, node);
        }
    }

    /// A non-fork Endpoint can replay from a row on its own branch within this page.
    pub fn covered_endpoint(
        &self,
        key: PrefixKey,
        mut parent: Option<PrefixKey>,
        role: RetentionRole,
        children: u32,
        readable: impl Fn(&Node<L>) -> bool,
    ) -> bool {
        if role != RetentionRole::Endpoint || children > 1 {
            return false;
        }
        while let Some(node) = parent.and_then(|p| self.node(&p)) {
            if node.key.consumed_tokens / self.page_tokens != key.consumed_tokens / self.page_tokens
            {
                break;
            }
            if node.row && readable(node) {
                return true;
            }
            parent = node.parent;
        }
        false
    }

    pub fn page_tokens(&self) -> u64 {
        self.page_tokens
    }
    pub fn len(&self) -> usize {
        self.nodes.len()
    }
    pub fn is_empty(&self) -> bool {
        self.nodes.is_empty()
    }
    pub fn contains(&self, key: &PrefixKey) -> bool {
        self.nodes.contains_key(key)
    }
    pub fn node(&self, key: &PrefixKey) -> Option<&Node<L>> {
        self.nodes.get(key)
    }
    pub fn node_mut(&mut self, key: &PrefixKey) -> Option<&mut Node<L>> {
        self.nodes.get_mut(key)
    }

    pub fn set_prefill_saved_ns(&mut self, key: &PrefixKey, prefill_saved_ns: u64) {
        if let Some(node) = self.nodes.get_mut(key) {
            node.prefill_saved_ns = prefill_saved_ns;
        }
    }

    pub fn set_published_ancestors(
        &mut self,
        key: &PrefixKey,
        parent: Option<PrefixKey>,
        ancestors: &[PrefixKey],
    ) {
        let Some(node) = self.node_mut(key) else {
            return;
        };
        let kept = &mut node.published_ancestors;
        kept.clear();
        let mut below = key.consumed_tokens;
        for &ancestor in ancestors {
            if parent.is_some_and(|p| ancestor.consumed_tokens <= p.consumed_tokens) {
                break;
            }
            if ancestor.consumed_tokens < below {
                kept.push(ancestor);
                below = ancestor.consumed_tokens;
            }
        }
    }

    pub fn ancestor_keys(&self, key: &PrefixKey) -> Vec<PrefixKey> {
        let mut keys = Vec::new();
        let mut node = self.node(key);
        while let Some(current) = node {
            let candidates = current.published_ancestors.iter().chain(&current.parent);
            keys.extend(candidates.take(MAX_CHAIN_NODES - keys.len()).copied());
            if keys.len() == MAX_CHAIN_NODES {
                break;
            }
            node = current.parent.and_then(|parent| self.node(&parent));
        }
        keys
    }

    pub fn row_redundant(&self, key: &PrefixKey, ready_only: bool) -> bool {
        self.node(key).is_some_and(|node| {
            node.parent.is_some()
                && if ready_only {
                    node.ready_children == 1
                } else {
                    node.children() == 1
                }
        })
    }

    /// True if an unbranched suffix below `key` contains a node satisfying `has_row`.
    pub fn has_row_below(&self, key: &PrefixKey, has_row: impl Fn(&Node<L>) -> bool) -> bool {
        let Some(mut node) = self.nodes.get(key) else {
            return false;
        };
        while let [child] = node.children.as_slice() {
            node = &self.nodes[child];
            if has_row(node) {
                return true;
            }
        }
        false
    }

    pub fn thinning_order(
        &self,
        queued: &mut HashSet<PrefixKey>,
    ) -> impl Iterator<Item = PrefixKey> + use<L> {
        let mut ordered: Vec<_> = std::mem::take(queued)
            .into_iter()
            .filter_map(|key| self.node(&key).map(|node| (node.accessed(), key)))
            .collect();
        ordered.sort_unstable();
        ordered.into_iter().map(|(_, key)| key)
    }

    pub fn nodes(&self) -> impl Iterator<Item = &Node<L>> {
        self.nodes.values()
    }

    pub fn ordered(&self) -> impl Iterator<Item = &Node<L>> {
        self.order.iter().map(|(_, key)| &self.nodes[key])
    }

    fn tick(&mut self) -> u64 {
        self.clock += 1;
        self.clock
    }

    /// Insert a node whose `parent` (if present) is already indexed.
    #[allow(clippy::too_many_arguments)]
    pub fn insert(
        &mut self,
        key: PrefixKey,
        parent: Option<PrefixKey>,
        bucket: [u8; 16],
        tail_pages: usize,
        row: bool,
        ready: bool,
        location: L,
    ) -> Result<()> {
        if key.consumed_tokens == 0 || self.nodes.contains_key(&key) {
            return Err(Error::invalid("host record key is empty or already indexed"));
        }
        let (parent_tokens, chain_depth) = match parent {
            Some(parent) => {
                let node = self
                    .nodes
                    .get_mut(&parent)
                    .ok_or_else(|| Error::not_found("host record parent is not indexed"))?;
                node.children.push(key);
                (parent.consumed_tokens, node.chain_depth + 1)
            }
            None => (0, 1),
        };
        if key.consumed_tokens <= parent_tokens
            || key.consumed_tokens / self.page_tokens - parent_tokens / self.page_tokens
                != tail_pages as u64
        {
            if let Some(parent) = parent {
                self.nodes.get_mut(&parent).unwrap().children.pop();
            }
            return Err(Error::invalid(
                "host record must extend its parent by exactly its tail pages",
            ));
        }
        self.insert_raw(
            key,
            parent,
            chain_depth,
            bucket,
            tail_pages,
            row,
            ready,
            location,
        )
    }

    /// Insert a flat delta record (used by `CompositeStore`'s flat DRAM cache where
    /// the parent link lives in the disk index while RAM stores only `tail_pages`).
    #[allow(clippy::too_many_arguments)]
    pub fn insert_flat_delta(
        &mut self,
        key: PrefixKey,
        bucket: [u8; 16],
        tail_pages: usize,
        row: bool,
        ready: bool,
        location: L,
    ) -> Result<()> {
        if key.consumed_tokens == 0 || self.nodes.contains_key(&key) {
            return Err(Error::invalid("host record key is empty or already indexed"));
        }
        self.insert_raw(key, None, 1, bucket, tail_pages, row, ready, location)
    }

    #[allow(clippy::too_many_arguments)]
    fn insert_raw(
        &mut self,
        key: PrefixKey,
        parent: Option<PrefixKey>,
        chain_depth: usize,
        bucket: [u8; 16],
        tail_pages: usize,
        row: bool,
        ready: bool,
        location: L,
    ) -> Result<()> {
        let accessed = self.tick();
        if ready && let Some(parent) = parent {
            self.nodes.get_mut(&parent).unwrap().ready_children += 1;
        }
        self.order.insert((accessed, key));
        let last_used = if self.max_age.is_zero() {
            SystemTime::UNIX_EPOCH
        } else {
            SystemTime::now()
        };
        self.buckets.entry(bucket).or_default().push(key);
        self.nodes.insert(
            key,
            Node {
                key,
                parent,
                published_ancestors: Vec::new(),
                chain_depth,
                bucket,
                tail_pages,
                row,
                ready,
                prefill_saved_ns: 0,
                location,
                children: Vec::new(),
                ready_children: 0,
                pins: 0,
                accessed,
                last_used,
            },
        );
        self.touch_ancestors(&key);
        if ready {
            self.notify(NodeEvent::Ready, &self.nodes[&key]);
        }
        Ok(())
    }

    pub fn access(&mut self, key: &PrefixKey) {
        let tick = self.tick();
        self.access_at(key, tick);
    }

    pub fn access_at(&mut self, key: &PrefixKey, tick: u64) {
        self.clock = self.clock.max(tick);
        if let Some(node) = self.nodes.get_mut(key) {
            self.order.remove(&(node.accessed, *key));
            node.accessed = tick;
            self.order.insert((tick, *key));
        }
    }

    pub fn touch(&mut self, key: &PrefixKey) {
        self.access(key);
        self.touch_ancestors(key);
    }

    pub fn touch_ancestors(&mut self, key: &PrefixKey) {
        let tick = self.tick();
        self.visit_ancestors_at(key, tick, |_| {});
    }

    pub fn visit_ancestors_at(
        &mut self,
        key: &PrefixKey,
        tick: u64,
        mut visit: impl FnMut(&mut L),
    ) {
        self.clock = self.clock.max(tick);
        let now = (!self.max_age.is_zero()).then(SystemTime::now);
        let mut cursor = Some(*key);
        while let Some(current) = cursor {
            let Some(node) = self.nodes.get_mut(&current) else {
                break;
            };
            if node.accessed != tick {
                self.order.remove(&(node.accessed, current));
                node.accessed = tick;
                self.order.insert((tick, current));
            }
            if let Some(now) = now {
                node.last_used = now;
            }
            visit(&mut node.location);
            cursor = node.parent;
        }
    }

    pub fn pin(&mut self, key: &PrefixKey) -> Result<()> {
        let node = self
            .nodes
            .get_mut(key)
            .ok_or_else(|| Error::not_found("cannot pin an unindexed host record"))?;
        node.pins = node
            .pins
            .checked_add(1)
            .ok_or_else(|| Error::capacity("host record pin count exhausted"))?;
        Ok(())
    }

    pub fn unpin(&mut self, key: &PrefixKey) -> Result<()> {
        let node = self
            .nodes
            .get_mut(key)
            .ok_or_else(|| Error::not_found("cannot unpin an unindexed host record"))?;
        node.pins = node
            .pins
            .checked_sub(1)
            .ok_or_else(|| Error::state("host record has no pin to release"))?;
        Ok(())
    }

    pub fn pin_chain(&mut self, key: &PrefixKey) -> Result<()> {
        let mut chain = Vec::new();
        let mut cursor = Some(*key);
        while let Some(k) = cursor {
            let node = self
                .nodes
                .get(&k)
                .ok_or_else(|| Error::not_found("cannot pin missing host record"))?;
            if node.pins == u32::MAX {
                return Err(Error::capacity("host record pin count exhausted"));
            }
            chain.push(k);
            cursor = node.parent;
        }
        for k in chain {
            self.nodes.get_mut(&k).unwrap().pins += 1;
        }
        Ok(())
    }

    pub fn unpin_chain(&mut self, key: &PrefixKey) {
        let mut cursor = Some(*key);
        while let Some(k) = cursor {
            let Some(node) = self.nodes.get_mut(&k) else {
                break;
            };
            node.pins = node.pins.saturating_sub(1);
            cursor = node.parent;
        }
    }

    /// True if `key` has a row and every node along its ancestor chain to root is complete.
    pub fn complete(&self, key: &PrefixKey) -> bool {
        self.complete_with(key, &|node| node.ready)
    }

    pub fn complete_with(&self, key: &PrefixKey, usable: &impl Fn(&Node<L>) -> bool) -> bool {
        let Some(endpoint) = self.nodes.get(key).filter(|node| node.row) else {
            return false;
        };
        let mut node = endpoint;
        let mut pages = 0;
        loop {
            if !usable(node) {
                return false;
            }
            pages += node.tail_pages;
            match node.parent {
                None => return pages as u64 == key.consumed_tokens / self.page_tokens,
                Some(parent) => match self.nodes.get(&parent) {
                    Some(parent) => node = parent,
                    None => return false,
                },
            }
        }
    }

    /// Deepest usable chain whose endpoint exceeds `resident` and is strictly below `before`.
    pub fn lookup(
        &self,
        history: &dyn History,
        resident: u64,
        before: u64,
        usable: impl Fn(&Node<L>) -> bool,
    ) -> Option<Match> {
        self.lookup_below_with_readonly(history, resident, before, |node, _| node.ready && usable(node))
    }

    /// Deepest usable chain with separate availability checks for endpoint row vs ancestor pages,
    /// touching the matched node on hit.
    pub fn lookup_below_with(
        &mut self,
        history: &dyn History,
        resident: u64,
        before: u64,
        usable: impl Fn(&Node<L>, bool) -> bool,
    ) -> Option<Match> {
        let found = self.lookup_below_with_readonly(history, resident, before, usable)?;
        self.touch(&found.key);
        Some(found)
    }

    /// Read-only variant of [`Self::lookup_below_with`].
    pub fn lookup_below_with_readonly(
        &self,
        history: &dyn History,
        resident: u64,
        before: u64,
        usable: impl Fn(&Node<L>, bool) -> bool,
    ) -> Option<Match> {
        if self.buckets.is_empty() {
            return None;
        }
        let block = HASH_BLOCK_TOKENS as u64;
        let total = history.token_count().min(before.saturating_sub(1));
        if total <= resident {
            return None;
        }
        let root = history.key_at(0)?;
        let boundaries = history.aligned_boundaries();
        let probes = boundaries
            .iter()
            .rev()
            .filter(|boundary| boundary.consumed_tokens <= total)
            .chain(std::iter::once(&root))
            .take_while(|boundary| boundary.consumed_tokens + block > resident);
        for boundary in probes {
            let Some(keys) = self.buckets.get(&boundary.digest) else {
                continue;
            };
            let mut candidates: Vec<PrefixKey> = keys
                .iter()
                .copied()
                .filter(|key| key.consumed_tokens > resident && key.consumed_tokens <= total)
                .collect();
            candidates.sort_unstable_by_key(|key| std::cmp::Reverse(key.consumed_tokens));
            for key in candidates {
                if history.key_at(key.consumed_tokens) != Some(key) {
                    continue;
                }
                if let Some(found) = self.chain(&key, resident, &usable) {
                    return Some(found);
                }
            }
        }
        None
    }

    fn chain(
        &self,
        key: &PrefixKey,
        resident: u64,
        usable: &impl Fn(&Node<L>, bool) -> bool,
    ) -> Option<Match> {
        let endpoint = self.nodes.get(key)?;
        if !endpoint.row || !usable(endpoint, true) {
            return None;
        }
        let mut nodes = vec![*key];
        let mut cursor = endpoint;
        let parent_tokens = loop {
            match cursor.parent {
                None => break 0,
                Some(parent) if parent.consumed_tokens <= resident => {
                    break parent.consumed_tokens;
                }
                Some(parent) => {
                    let node = self.nodes.get(&parent)?;
                    if !usable(node, false) {
                        return None;
                    }
                    nodes.push(parent);
                    cursor = node;
                }
            }
        };
        nodes.reverse();
        let pt = self.page_tokens;
        let available: usize = nodes.iter().map(|k| self.nodes[k].tail_pages).sum();
        let expected = (key.consumed_tokens / pt - parent_tokens / pt) as usize;
        if available != expected {
            return None;
        }
        let pages = (key.consumed_tokens / pt - resident / pt) as usize;
        Some(Match {
            key: *key,
            consumed_tokens: key.consumed_tokens,
            resident_tokens: resident,
            nodes,
            skip_pages: available - pages,
            pages,
        })
    }

    pub fn remove_node(&mut self, key: &PrefixKey) -> Result<Node<L>> {
        let node = self
            .nodes
            .get(key)
            .ok_or_else(|| Error::not_found("cannot remove an unindexed host record"))?;
        if node.children() != 0 || node.pinned() {
            return Err(Error::state(
                "cannot remove a pinned host record or one with children",
            ));
        }
        let node = self.nodes.remove(key).unwrap();
        self.order.remove(&(node.accessed, *key));
        if let Some(keys) = self.buckets.get_mut(&node.bucket) {
            keys.retain(|k| k != key);
            if keys.is_empty() {
                self.buckets.remove(&node.bucket);
            }
        }
        if let Some(parent) = node.parent {
            let parent = self.nodes.get_mut(&parent).unwrap();
            parent.children.retain(|child| child != key);
            parent.ready_children -= u32::from(node.ready);
        }
        self.notify(NodeEvent::Gone, &node);
        Ok(node)
    }

    /// Remove a childless leaf and cascade up page-only ancestors left childless,
    /// stopping before any ancestor where `keep` returns `true`.
    pub fn remove(
        &mut self,
        key: &PrefixKey,
        keep: impl Fn(&Node<L>) -> bool,
    ) -> Result<Vec<Node<L>>> {
        let node = self
            .nodes
            .get(key)
            .ok_or_else(|| Error::not_found("cannot remove an unindexed host record"))?;
        if node.children() != 0 || node.pins != 0 {
            return Err(Error::state(
                "cannot remove a pinned host record or one with children",
            ));
        }
        let mut removed = Vec::new();
        let mut next = Some(*key);
        while let Some(k) = next {
            let node = self.nodes.remove(&k).unwrap();
            self.order.remove(&(node.accessed, k));
            if let Some(keys) = self.buckets.get_mut(&node.bucket) {
                keys.retain(|x| *x != k);
                if keys.is_empty() {
                    self.buckets.remove(&node.bucket);
                }
            }
            next = None;
            if let Some(parent) = node.parent {
                let parent_node = self.nodes.get_mut(&parent).unwrap();
                parent_node.children.retain(|child| *child != k);
                parent_node.ready_children -= u32::from(node.ready);
                if parent_node.children() == 0
                    && !parent_node.row
                    && parent_node.pins == 0
                    && !keep(parent_node)
                {
                    next = Some(parent);
                }
            }
            self.notify(NodeEvent::Gone, &node);
            removed.push(node);
        }
        Ok(removed)
    }

    pub fn remove_nodes(&mut self, keys: &[PrefixKey]) -> Result<Vec<Node<L>>> {
        if keys.is_empty() {
            return Ok(Vec::new());
        }
        let mut removed = HashSet::with_capacity(keys.len());
        let mut unique = Vec::with_capacity(keys.len());
        for &key in keys {
            if removed.insert(key) {
                unique.push(key);
            }
        }
        for &key in &unique {
            let node = self
                .nodes
                .get(&key)
                .ok_or_else(|| Error::not_found("cannot remove an unindexed host record"))?;
            if node.pinned() || !node.children.iter().all(|child| removed.contains(child)) {
                return Err(Error::state(
                    "cannot remove a pinned host record or one with surviving children",
                ));
            }
        }
        let mut affected_parents: HashMap<PrefixKey, u32> = HashMap::new();
        let mut affected_buckets: HashSet<[u8; 16]> = HashSet::new();
        let mut out = Vec::with_capacity(unique.len());
        for key in unique {
            let node = self.nodes.remove(&key).unwrap();
            self.order.remove(&(node.accessed, key));
            affected_buckets.insert(node.bucket);
            if let Some(parent) = node.parent
                && !removed.contains(&parent)
            {
                *affected_parents.entry(parent).or_insert(0) += u32::from(node.ready);
            }
            self.notify(NodeEvent::Gone, &node);
            out.push(node);
        }
        for bucket in affected_buckets {
            if let Some(bucket_keys) = self.buckets.get_mut(&bucket) {
                bucket_keys.retain(|k| !removed.contains(k));
                if bucket_keys.is_empty() {
                    self.buckets.remove(&bucket);
                }
            }
        }
        for (parent_key, lost_ready) in affected_parents {
            let parent = self.nodes.get_mut(&parent_key).unwrap();
            parent.children.retain(|c| !removed.contains(c));
            parent.ready_children -= lost_ready;
        }
        Ok(out)
    }

    /// The oldest eligible unpinned leaf or (when `need_row`) interior node with a ready
    /// descendant row below it.
    pub fn candidate(
        &self,
        need_row: bool,
        evictable: impl Fn(&Node<L>) -> bool,
    ) -> Option<PrefixKey> {
        self.ordered()
            .find(|node| {
                node.ready
                    && node.pins == 0
                    && (node.children() == 0 || (need_row && node.row))
                    && evictable(node)
                    && (node.children() == 0
                        || self.has_row_below(&node.key, |n| n.ready && n.row))
            })
            .map(|node| node.key)
    }

    /// Guarded LRU eviction matching `selene/src/shared/index.rs`: never evicts records
    /// failing `evictable` (e.g. non-durable DRAM records), never drops an interior row
    /// without a ready descendant row below it, and respects `keep` during cascade removal.
    pub fn evict(
        &mut self,
        need_row: bool,
        evictable: impl Fn(&Node<L>) -> bool,
        keep: impl Fn(&Node<L>) -> bool,
    ) -> Option<Eviction<L>> {
        let candidate = self.candidate(need_row, evictable)?;
        if self.nodes[&candidate].children() == 0 {
            return self.remove(&candidate, keep).ok().map(Eviction::Leaves);
        }
        self.drop_row(&candidate);
        Some(Eviction::Compacted(candidate))
    }

    /// Convenience unguarded LRU eviction for standalone stores.
    pub fn evict_lru(&mut self) -> Option<Eviction<L>> {
        self.evict(true, |_| true, |_| false)
    }

    /// Expire up to 64 unpinned leaves older than `max_age` (rate-limited to once per minute).
    pub fn expire_older_than(&mut self, now: SystemTime) -> Vec<Node<L>> {
        if self.max_age.is_zero() {
            return Vec::new();
        }
        if self
            .swept
            .is_some_and(|t| t.elapsed() < Duration::from_secs(60))
        {
            return Vec::new();
        }
        self.swept = Some(Instant::now());
        self.expire_older_than_unthrottled(now, |_| true)
    }

    /// Deterministic expiry sweep (for testing or forced maintenance).
    pub fn expire_older_than_unthrottled(
        &mut self,
        now: SystemTime,
        eligible: impl Fn(&Node<L>) -> bool,
    ) -> Vec<Node<L>> {
        if self.max_age.is_zero() {
            return Vec::new();
        }
        let cutoff = now
            .checked_sub(self.max_age)
            .unwrap_or(SystemTime::UNIX_EPOCH);
        let candidates: Vec<PrefixKey> = self
            .ordered()
            .filter(|node| {
                node.ready
                    && !node.pinned()
                    && node.children() == 0
                    && node.last_used <= cutoff
                    && eligible(node)
            })
            .take(64)
            .map(|n| n.key)
            .collect();
        let mut expired = Vec::new();
        for key in candidates {
            if let Ok(removed) = self.remove(&key, |_| false) {
                expired.extend(removed);
            }
        }
        expired
    }

    pub fn prune_orphans(&mut self) -> Vec<Node<L>> {
        let mut pruned = Vec::new();
        loop {
            let candidates: Vec<PrefixKey> = self
                .nodes
                .values()
                .filter(|n| !n.row && !n.pinned() && n.children() == 0)
                .map(|n| n.key)
                .collect();
            if candidates.is_empty() {
                break;
            }
            for k in candidates {
                if let Ok(n) = self.remove_node(&k) {
                    pruned.push(n);
                }
            }
        }
        pruned
    }
}
