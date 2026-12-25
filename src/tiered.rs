// SPDX-License-Identifier: Apache-2.0

//! Tiered host prefix-cache storage (`MemoryStore`, `DiskStore`, `CompositeStore`),
//! backend-agnostic `PageTransfer` seam, multi-fetch `WindowCoalescer`,
//! strict memory-subset-of-disk orchestration, write-profitability + fork-dedup
//! promotion, and strict-colder shutdown drain.

use std::collections::{HashMap, HashSet, VecDeque};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime};

#[cfg(feature = "codec")]
use crate::codec::{
    PackedLayout, PackedOffer, PackedUnit, UnitKind, UnitRepr, cpu_pool, deduplicate_rank_units,
    gkv1::Gkv1Plan, zkv1::Zkv1Plan,
};
use crate::codec::xxh3;
use crate::geometry::{CacheGeometry, Layout, fingerprint};
use crate::index::{Eviction, Index, Match};
use crate::rates::{INITIAL_MEMORY_RATE, INITIAL_STAGED_DISK_RATE, Rate};
#[cfg(feature = "codec")]
use crate::record::write_packed_record_atomic;
use crate::record::{
    DirectoryLock, RankSizes, RecordHeader, Replication, persist_catalog, read_file_window,
    read_raw_pages_range, scan_directory, truncate_row_segment, write_raw_record_atomic,
};
use crate::slab::{SlabPool, Slot};
use crate::types::{
    CheckpointId, Error, History, KvCompression, PageId, PrefixKey, Result, RetentionRole,
    StateSlotId, Tier, WINDOW_PAGES,
};

pub const MAX_PUBLISHED_ANCESTORS: usize = 256;

/// Backend-agnostic transfer interface between primary KV buffers and host byte slices.
pub trait PageTransfer: Send + Sync {
    fn copy_page_out(&self, rank: usize, page: PageId, dst: &mut [u8]) -> Result<()>;
    fn copy_page_in(&self, rank: usize, page: PageId, src: &[u8]) -> Result<()>;
    fn copy_row_out(&self, rank: usize, slot: StateSlotId, dst: &mut [u8]) -> Result<()>;
    fn copy_row_in(&self, rank: usize, slot: StateSlotId, src: &[u8]) -> Result<()>;
}

/// Reference in-memory multi-rank KV buffer backend implementing [`PageTransfer`].
#[derive(Clone, Debug)]
pub struct InMemoryKvBackend {
    inner: Arc<Mutex<Vec<RankBuffers>>>,
}

#[derive(Clone, Debug)]
struct RankBuffers {
    page_bytes: usize,
    row_bytes: usize,
    pages: Vec<u8>,
    rows: Vec<u8>,
}

impl InMemoryKvBackend {
    pub fn new(geometry: &[CacheGeometry]) -> Result<Self> {
        let mut ranks = Vec::with_capacity(geometry.len());
        for g in geometry {
            g.validate()?;
            let page_bytes = g.page_record_bytes() as usize;
            let row_bytes = g.row_record_bytes() as usize;
            ranks.push(RankBuffers {
                page_bytes,
                row_bytes,
                pages: vec![0u8; page_bytes * g.page_capacity as usize],
                rows: vec![0u8; row_bytes * g.row_capacity as usize],
            });
        }
        Ok(Self {
            inner: Arc::new(Mutex::new(ranks)),
        })
    }

    pub fn write_page(&self, rank: usize, page: PageId, data: &[u8]) {
        let mut guard = self.inner.lock().unwrap();
        let r = &mut guard[rank];
        let off = page.0 as usize * r.page_bytes;
        let len = data.len().min(r.page_bytes);
        r.pages[off..off + len].copy_from_slice(&data[..len]);
    }

    pub fn read_page(&self, rank: usize, page: PageId) -> Vec<u8> {
        let guard = self.inner.lock().unwrap();
        let r = &guard[rank];
        let off = page.0 as usize * r.page_bytes;
        r.pages[off..off + r.page_bytes].to_vec()
    }

    pub fn write_row(&self, rank: usize, slot: StateSlotId, data: &[u8]) {
        let mut guard = self.inner.lock().unwrap();
        let r = &mut guard[rank];
        let off = slot.0 as usize * r.row_bytes;
        let len = data.len().min(r.row_bytes);
        r.rows[off..off + len].copy_from_slice(&data[..len]);
    }

    pub fn read_row(&self, rank: usize, slot: StateSlotId) -> Vec<u8> {
        let guard = self.inner.lock().unwrap();
        let r = &guard[rank];
        let off = slot.0 as usize * r.row_bytes;
        r.rows[off..off + r.row_bytes].to_vec()
    }
}

impl PageTransfer for InMemoryKvBackend {
    fn copy_page_out(&self, rank: usize, page: PageId, dst: &mut [u8]) -> Result<()> {
        let guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let r = guard
            .get(rank)
            .ok_or_else(|| Error::invalid(format!("rank {rank} out of bounds")))?;
        let off = (page.0 as usize)
            .checked_mul(r.page_bytes)
            .ok_or_else(|| Error::invalid("page offset overflow"))?;
        let len = dst.len().min(r.page_bytes);
        let src = r
            .pages
            .get(off..off + len)
            .ok_or_else(|| Error::invalid(format!("page {} out of bounds", page.0)))?;
        dst[..len].copy_from_slice(src);
        Ok(())
    }

    fn copy_page_in(&self, rank: usize, page: PageId, src: &[u8]) -> Result<()> {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let r = guard
            .get_mut(rank)
            .ok_or_else(|| Error::invalid(format!("rank {rank} out of bounds")))?;
        let off = (page.0 as usize)
            .checked_mul(r.page_bytes)
            .ok_or_else(|| Error::invalid("page offset overflow"))?;
        let len = src.len().min(r.page_bytes);
        let dst = r
            .pages
            .get_mut(off..off + len)
            .ok_or_else(|| Error::invalid(format!("page {} out of bounds", page.0)))?;
        dst.copy_from_slice(&src[..len]);
        Ok(())
    }

    fn copy_row_out(&self, rank: usize, slot: StateSlotId, dst: &mut [u8]) -> Result<()> {
        let guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let r = guard
            .get(rank)
            .ok_or_else(|| Error::invalid(format!("rank {rank} out of bounds")))?;
        let off = (slot.0 as usize)
            .checked_mul(r.row_bytes)
            .ok_or_else(|| Error::invalid("row offset overflow"))?;
        let len = dst.len().min(r.row_bytes);
        let src = r
            .rows
            .get(off..off + len)
            .ok_or_else(|| Error::invalid(format!("row slot {} out of bounds", slot.0)))?;
        dst[..len].copy_from_slice(src);
        Ok(())
    }

    fn copy_row_in(&self, rank: usize, slot: StateSlotId, src: &[u8]) -> Result<()> {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let r = guard
            .get_mut(rank)
            .ok_or_else(|| Error::invalid(format!("rank {rank} out of bounds")))?;
        let off = (slot.0 as usize)
            .checked_mul(r.row_bytes)
            .ok_or_else(|| Error::invalid("row offset overflow"))?;
        let len = src.len().min(r.row_bytes);
        let dst = r
            .rows
            .get_mut(off..off + len)
            .ok_or_else(|| Error::invalid(format!("row slot {} out of bounds", slot.0)))?;
        dst.copy_from_slice(&src[..len]);
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PublishedCheckpoint {
    pub capture_role: RetentionRole,
    pub id: CheckpointId,
    pub key: PrefixKey,
    pub ancestors: Vec<PrefixKey>,
    pub bucket: [u8; 16],
    pub chain_pages: Vec<PageId>,
    pub tail_pages: usize,
    pub slot: StateSlotId,
    pub prefill_saved_ns: u64,
}

impl PublishedCheckpoint {
    pub fn parent(&self) -> Option<PrefixKey> {
        self.ancestors.first().copied()
    }

    pub fn tail_below(&self, ancestor: &PrefixKey, page_tokens: u64) -> Option<&[PageId]> {
        let first = usize::try_from(ancestor.consumed_tokens / page_tokens).ok()?;
        self.chain_pages.get(first..)
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct HostHit {
    pub key: PrefixKey,
    pub consumed_tokens: u64,
    pub resident_tokens: u64,
    pub pages: usize,
    pub bytes: u64,
    pub tier: Tier,
    pub estimated_seconds: f64,
    pub chain: Match,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InboundTicket {
    pub key: PrefixKey,
    pub pages: Vec<PageId>,
    pub slot: StateSlotId,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StoreOutcome {
    Queued,
    Present,
    Retry(StoreReason),
    Oversize,
    Unprofitable,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StoreReason {
    Inflight,
    Slabs,
    Queue,
    Budget,
}

#[derive(Debug)]
pub enum StoreEvent {
    Stored {
        checkpoint: CheckpointId,
        key: PrefixKey,
        result: Result<u64>,
    },
    Deferred {
        checkpoint: CheckpointId,
        reason: StoreReason,
    },
    Fetched {
        key: PrefixKey,
        result: Result<u64>,
    },
}

#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct StoreStats {
    pub lookups: u64,
    pub hits: u64,
    pub reused_tokens: u64,
    pub stored: u64,
    pub fetched: u64,
    pub fetch_failed: u64,
    pub bytes_out: u64,
    pub bytes_in: u64,
    pub memory_records: usize,
    pub slots_used: usize,
    pub slots_total: usize,
    pub disk_records: usize,
    pub disk_bytes: u64,
    pub parked_records: usize,
    pub dram_only_records: usize,
    pub spill_skipped_unprofitable: u64,
    pub disk_windows_read: u64,
    pub coalesced_windows: u64,
    pub outbound_rate: f64,
    pub inbound_rate: f64,
    pub active_inbound_rate: f64,
    pub disk_write_backoff: bool,
}

pub trait HostStore: Send {
    fn lookup(&mut self, history: &dyn History, resident: u64, before: u64) -> Option<HostHit>;
    fn store(&mut self, checkpoint: &PublishedCheckpoint) -> Result<StoreOutcome>;
    fn can_retry_slabs(&self, _checkpoint: &PublishedCheckpoint) -> bool {
        true
    }
    fn can_fetch(&self, _hit: &HostHit) -> bool {
        true
    }
    fn inbound_in_flight(&self) -> usize {
        0
    }
    fn reused(&mut self, _key: PrefixKey) {}
    fn fetch(&mut self, hit: HostHit, ticket: InboundTicket) -> Result<()>;
    fn poll(&mut self, events: &mut Vec<StoreEvent>) -> Result<()>;
    fn stats(&self) -> StoreStats;
    /// Notify the host store that a GPU linear compaction retired `evicted` in favor
    /// of its sole surviving descendant `heir`, suppressing false fork-dedup promotion.
    fn on_compacted(&mut self, _heir: PrefixKey, _evicted: PrefixKey) {}
    /// Audit internal tier and cross-tier invariants (slab conservation, byte accounting,
    /// backing file presence, and strict memory-is-subset-of-disk consistency).
    fn verify_invariants(&self) -> Result<()> {
        Ok(())
    }
    fn close(&mut self) -> Result<()>;
}

// ============================================================================
// Codec plan pair (boxed to avoid large_enum_variant)
// ============================================================================

#[cfg(feature = "codec")]
#[derive(Clone)]
pub(crate) enum CodecPlanPair {
    None,
    Zkv1 {
        profile: [u8; 32],
        page: Box<Zkv1Plan>,
        row: Box<Zkv1Plan>,
    },
    Gkv1 {
        profile: [u8; 32],
        page: Box<Gkv1Plan>,
        row: Box<Gkv1Plan>,
    },
}

#[cfg(feature = "codec")]
impl CodecPlanPair {
    fn from_geometry(g: &[CacheGeometry]) -> Result<Self> {
        let first = g.first().ok_or_else(|| Error::invalid("empty geometry"))?;
        match first.compression {
            KvCompression::Off => Ok(Self::None),
            KvCompression::Cpu => {
                let ([page, row], profile) = Zkv1Plan::from_geometry(first)?;
                Ok(Self::Zkv1 {
                    profile,
                    page: Box::new(page),
                    row: Box::new(row),
                })
            }
            KvCompression::Gpu => {
                let ([page, row], profile) = Gkv1Plan::from_geometry(first)?;
                Ok(Self::Gkv1 {
                    profile,
                    page: Box::new(page),
                    row: Box::new(row),
                })
            }
        }
    }
}

#[cfg(not(feature = "codec"))]
fn validate_no_codec(g: &[CacheGeometry]) -> Result<()> {
    let first = g.first().ok_or_else(|| Error::invalid("empty geometry"))?;
    if first.compression != KvCompression::Off {
        return Err(Error::invalid("codec feature is disabled"));
    }
    Ok(())
}

// ============================================================================
// MemoryStore
// ============================================================================

#[derive(Clone, Debug)]
pub struct MemoryRecord {
    pub capture_role: RetentionRole,
    pub pages: Vec<Slot>,
    pub row: Option<Vec<Slot>>,
    pub durable: bool,
    pub replication: Replication,
    pub logical_pages: usize,
    #[cfg(feature = "codec")]
    pub packed_layout: Option<Arc<PackedLayout>>,
    #[cfg(feature = "codec")]
    pub packed_bytes: usize,
}

impl MemoryRecord {
    pub fn has_row(&self) -> bool {
        #[cfg(feature = "codec")]
        if let Some(layout) = &self.packed_layout {
            return layout.row_bytes() > 0;
        }
        self.row.is_some()
    }

    pub fn slots_used(&self) -> usize {
        self.pages.len() + self.row.as_ref().map_or(0, Vec::len)
    }
}

pub struct MemoryStore {
    identity: [u8; 32],
    layout: Layout,
    pool: SlabPool,
    index: Index<MemoryRecord>,
    transfer: Arc<dyn PageTransfer>,
    #[cfg(feature = "codec")]
    codec: CodecPlanPair,
    flat: bool,
    pending_events: Vec<StoreEvent>,
    outbound_rate: Rate,
    inbound_rate: Rate,
    stats: StoreStats,
    unpin_epoch: u64,
}

impl MemoryStore {
    pub fn new(
        identity: [u8; 32],
        geometry: &[CacheGeometry],
        pool: SlabPool,
        transfer: Arc<dyn PageTransfer>,
        flat: bool,
    ) -> Result<Self> {
        let layout = Layout::new(geometry)?;
        #[cfg(feature = "codec")]
        let codec = CodecPlanPair::from_geometry(geometry)?;
        #[cfg(not(feature = "codec"))]
        validate_no_codec(geometry)?;
        let slots_total = pool.slot_count();
        Ok(Self {
            identity,
            layout,
            pool,
            index: Index::new(geometry[0].page_tokens),
            transfer,
            #[cfg(feature = "codec")]
            codec,
            flat,
            pending_events: Vec::new(),
            outbound_rate: Rate::new(INITIAL_MEMORY_RATE),
            inbound_rate: Rate::new(INITIAL_MEMORY_RATE),
            stats: StoreStats {
                slots_total,
                outbound_rate: INITIAL_MEMORY_RATE,
                inbound_rate: INITIAL_MEMORY_RATE,
                active_inbound_rate: INITIAL_MEMORY_RATE,
                ..StoreStats::default()
            },
            unpin_epoch: 0,
        })
    }

    pub fn identity(&self) -> [u8; 32] {
        self.identity
    }

    pub fn layout(&self) -> &Layout {
        &self.layout
    }

    pub fn pool(&self) -> &SlabPool {
        &self.pool
    }

    pub fn flat(&self) -> bool {
        self.flat
    }

    pub fn unpin_epoch(&self) -> u64 {
        self.unpin_epoch
    }

    pub fn index(&self) -> &Index<MemoryRecord> {
        &self.index
    }

    pub fn index_mut(&mut self) -> &mut Index<MemoryRecord> {
        &mut self.index
    }

    /// Audit exact slab slot conservation (zero leaks, zero double-owned slots) and parent integrity.
    pub fn verify_invariants(&self) -> Result<()> {
        let mut seen = HashSet::new();
        let cap = self.pool.slot_count();
        for node in self.index.nodes() {
            if let Some(parent) = node.parent
                && !self.index.contains(&parent)
            {
                return Err(Error::state(
                    "MemoryStore invariant violated: dangling parent key",
                ));
            }
            for &s in &node.location.pages {
                let idx = s.0 as usize;
                if idx >= cap || !seen.insert(idx) {
                    return Err(Error::state(
                        "MemoryStore invariant violated: out-of-range or double-owned page slab slot",
                    ));
                }
            }
            if let Some(row_slots) = &node.location.row {
                for &s in row_slots {
                    let idx = s.0 as usize;
                    if idx >= cap || !seen.insert(idx) {
                        return Err(Error::state(
                            "MemoryStore invariant violated: out-of-range or double-owned row slab slot",
                        ));
                    }
                }
            }
        }
        if seen.len() + self.pool.free_slots() != cap {
            return Err(Error::state(format!(
                "MemoryStore invariant violated: slab conservation mismatch (indexed {} + free {} != total {cap})",
                seen.len(),
                self.pool.free_slots()
            )));
        }
        Ok(())
    }

    /// Evict ONLY durable, unpinned LRU records until `needed` slabs (plus the pool's
    /// configured intake reserve, when the pool can accommodate it) are free.
    /// Non-durable parked records in `CompositeStore` are never dropped before spilling!
    pub fn ensure_free_slots(&mut self, needed: usize, need_row: bool) -> bool {
        let reserve = self.pool.intake_slots();
        let target_free = if needed + reserve <= self.pool.slot_count() {
            needed + reserve
        } else {
            needed
        };
        while self.pool.free_slots() < target_free {
            let Some(ev) = self.index.evict(need_row, |n| n.location.durable, |_| false) else {
                return self.pool.free_slots() >= needed;
            };
            match ev {
                Eviction::Leaves(nodes) => {
                    for n in nodes {
                        self.pool.release(n.location.pages);
                        if let Some(r) = n.location.row {
                            self.pool.release(r);
                        }
                    }
                }
                Eviction::Compacted(key) => {
                    if let Some(node) = self.index.node_mut(&key)
                        && let Some(row_slots) = node.location.row.take()
                    {
                        self.pool.release(row_slots);
                    }
                }
            }
        }
        true
    }

    /// Drop only the state-row slabs for `key` (keeping its page slabs) when disk
    /// compacts an interior node's row, preserving the strict row-level subset invariant.
    pub fn drop_row_slots(&mut self, key: &PrefixKey) -> bool {
        self.index.drop_row(key);
        if let Some(node) = self.index.node_mut(key) {
            if let Some(row_slots) = node.location.row.take() {
                self.pool.release(row_slots);
                self.unpin_epoch = self.unpin_epoch.saturating_add(1);
                return true;
            }
            #[cfg(feature = "codec")]
            if node.location.packed_layout.is_some() {
                // Packed DRAM record shares contiguous slots across pages+row;
                // dropping the packed key cleanly enforces the row subset invariant.
                return self.drop_key(key);
            }
        }
        false
    }

    /// Remove a specific key from memory and release its slabs (used when disk evicts).
    pub fn drop_key(&mut self, key: &PrefixKey) -> bool {
        if let Ok(node) = self.index.remove_node(key) {
            self.pool.release(node.location.pages);
            if let Some(r) = node.location.row {
                self.pool.release(r);
            }
            self.unpin_epoch = self.unpin_epoch.saturating_add(1);
            true
        } else {
            false
        }
    }

    /// Store a flat delta record holding ONLY `tail_slice` pages (no ancestor duplication!)
    /// for use by [`CompositeStore`].
    pub(crate) fn store_flat_delta(
        &mut self,
        cp: &PublishedCheckpoint,
        first_page: u64,
        tail_slice: &[PageId],
        durable: bool,
    ) -> Result<StoreOutcome> {
        if self.index.contains(&cp.key) {
            return Ok(StoreOutcome::Present);
        }
        let tail_pages = tail_slice.len();
        let row_slots_needed = self.layout.row_slots();
        let total_slots = tail_pages + row_slots_needed;
        if total_slots > self.pool.slot_count() {
            return Ok(StoreOutcome::Oversize);
        }
        if !self.ensure_free_slots(total_slots, true) {
            return Ok(StoreOutcome::Retry(StoreReason::Slabs));
        }
        let page_slots = if tail_pages > 0 {
            let Some(slots) = self.pool.allocate(tail_pages) else {
                return Ok(StoreOutcome::Retry(StoreReason::Slabs));
            };
            slots
        } else {
            Vec::new()
        };
        let Some(row_slots) = self.pool.allocate(row_slots_needed) else {
            self.pool.release(page_slots);
            return Ok(StoreOutcome::Retry(StoreReason::Slabs));
        };
        let t0 = Instant::now();
        let (bytes, replication) =
            match self.copy_out_raw_slice(tail_slice, cp.slot, &page_slots, &row_slots) {
                Ok(v) => v,
                Err(err) => {
                    self.pool.release(page_slots);
                    self.pool.release(row_slots);
                    return Err(err);
                }
            };
        #[cfg(feature = "codec")]
        let (page_slots, row_slots, packed_layout, packed_bytes) = {
            let mut ps = page_slots;
            let mut rs = row_slots;
            match self.compress_record_in_slabs(first_page, tail_pages, &mut ps, &mut rs) {
                Ok((pl, pb)) => (ps, rs, pl, pb),
                Err(err) => {
                    self.pool.release(ps);
                    self.pool.release(rs);
                    return Err(err);
                }
            }
        };
        #[cfg(not(feature = "codec"))]
        let _ = first_page;
        let elapsed = t0.elapsed();
        self.outbound_rate.observe(bytes, elapsed);

        let rec = MemoryRecord {
            capture_role: cp.capture_role,
            pages: page_slots,
            row: if row_slots.is_empty() {
                None
            } else {
                Some(row_slots)
            },
            durable,
            replication,
            logical_pages: tail_pages,
            #[cfg(feature = "codec")]
            packed_layout,
            #[cfg(feature = "codec")]
            packed_bytes,
        };
        let rollback_pages = rec.pages.clone();
        let rollback_row = rec.row.clone();
        if let Err(err) =
            self.index
                .insert_flat_delta(cp.key, cp.bucket, tail_pages, true, true, rec)
        {
            self.pool.release(rollback_pages);
            if let Some(r) = rollback_row {
                self.pool.release(r);
            }
            return Err(err);
        }
        self.index.set_prefill_saved_ns(&cp.key, cp.prefill_saved_ns);
        self.stats.stored += 1;
        self.stats.bytes_out += bytes;
        self.pending_events.push(StoreEvent::Stored {
            checkpoint: cp.id,
            key: cp.key,
            result: Ok(bytes),
        });
        Ok(StoreOutcome::Queued)
    }

    fn copy_out_raw_slice(
        &self,
        tail_pages: &[PageId],
        row_slot: StateSlotId,
        page_slots: &[Slot],
        row_slots: &[Slot],
    ) -> Result<(u64, Replication)> {
        let ranks = self.layout.ranks.len();
        let mut bytes = 0u64;

        for (i, &page_id) in tail_pages.iter().enumerate() {
            let slot_buf = unsafe { self.pool.slot_slice_mut(page_slots[i]) };
            for r in 0..ranks {
                let off = self.layout.ranks[r].page_offset as usize;
                let share = self.layout.page_share(r) as usize;
                self.transfer
                    .copy_page_out(r, page_id, &mut slot_buf[off..off + share])?;
                bytes += share as u64;
            }
        }
        let row_bytes = self.layout.row_record_bytes as usize;
        let mut row_buf = vec![0u8; row_bytes];
        for r in 0..ranks {
            let off = self.layout.ranks[r].row_offset as usize;
            let share = self.layout.row_share(r) as usize;
            self.transfer
                .copy_row_out(r, row_slot, &mut row_buf[off..off + share])?;
            bytes += share as u64;
        }
        let slot_bytes = self.pool.page_bytes();
        for (i, &slot) in row_slots.iter().enumerate() {
            let dst = unsafe { self.pool.slot_slice_mut(slot) };
            let start = i * slot_bytes;
            let take = (row_bytes - start).min(slot_bytes);
            dst[..take].copy_from_slice(&row_buf[start..start + take]);
        }

        let rep_pages = ranks > 1
            && !tail_pages.is_empty()
            && tail_pages.iter().enumerate().all(|(i, _)| {
                let buf = unsafe { self.pool.slot_slice(page_slots[i]) };
                let s0 = self.layout.page_share(0) as usize;
                (1..ranks).all(|r| {
                    let off = self.layout.ranks[r].page_offset as usize;
                    buf[..s0] == buf[off..off + s0]
                })
            });
        let rep_row = ranks > 1 && {
            let s0 = self.layout.row_share(0) as usize;
            (1..ranks).all(|r| {
                let off = self.layout.ranks[r].row_offset as usize;
                row_buf[..s0] == row_buf[off..off + s0]
            })
        };
        Ok((
            bytes,
            Replication {
                pages: rep_pages,
                row: rep_row,
            },
        ))
    }

    #[cfg(feature = "codec")]
    fn compress_record_in_slabs(
        &self,
        first_page: u64,
        tail_pages: usize,
        page_slots: &mut Vec<Slot>,
        row_slots: &mut Vec<Slot>,
    ) -> Result<(Option<Arc<PackedLayout>>, usize)> {
        let (profile, is_gkv1, page_zkv, row_zkv, page_gkv, row_gkv) = match &self.codec {
            CodecPlanPair::None => return Ok((None, 0)),
            CodecPlanPair::Zkv1 { profile, page, row } => (
                *profile,
                false,
                Some(page.as_ref()),
                Some(row.as_ref()),
                None,
                None,
            ),
            CodecPlanPair::Gkv1 { profile, page, row } => (
                *profile,
                true,
                None,
                None,
                Some(page.as_ref()),
                Some(row.as_ref()),
            ),
        };
        let pool = cpu_pool().ok();
        let ranks = self.layout.ranks.len();
        let mut all_units = Vec::new();
        let mut all_payloads: Vec<Vec<u8>> = Vec::new();

        for (i, &slot) in page_slots.iter().enumerate() {
            let raw_buf = unsafe { self.pool.slot_slice(slot) };
            let mut rank_encoded: Vec<(u32, PackedUnit, Vec<u8>)> = Vec::with_capacity(ranks);
            for r in 0..ranks {
                let off = self.layout.ranks[r].page_offset as usize;
                let share = self.layout.page_share(r) as usize;
                let src = &raw_buf[off..off + share];
                let mut out = vec![
                    0u8;
                    if is_gkv1 {
                        page_gkv.unwrap().max_packet()
                    } else {
                        page_zkv.unwrap().max_packet()
                    }
                ];
                let (u, used) = if is_gkv1 {
                    page_gkv.unwrap().encode_capture_cpu(
                        PackedUnit::default(),
                        &profile,
                        src,
                        &mut out,
                        pool,
                    )?
                } else {
                    page_zkv.unwrap().encode_capture(
                        PackedUnit::default(),
                        &profile,
                        src,
                        &mut out,
                        pool,
                    )?
                };
                out.truncate(used);
                rank_encoded.push((r as u32, u, out));
            }
            let refs: Vec<(u32, PackedUnit, &[u8])> = rank_encoded
                .iter()
                .map(|(r, u, b)| (*r, u.clone(), b.as_slice()))
                .collect();
            for (u, bytes) in deduplicate_rank_units(UnitKind::Page, first_page + i as u64, &refs) {
                all_units.push(u);
                all_payloads.push(bytes.to_vec());
            }
        }

        let row_bytes = self.layout.row_record_bytes as usize;
        let mut row_raw = vec![0u8; row_bytes];
        let slot_bytes = self.pool.page_bytes();
        for (i, &slot) in row_slots.iter().enumerate() {
            let s = unsafe { self.pool.slot_slice(slot) };
            let start = i * slot_bytes;
            let take = (row_bytes - start).min(slot_bytes);
            row_raw[start..start + take].copy_from_slice(&s[..take]);
        }
        let mut rank_encoded: Vec<(u32, PackedUnit, Vec<u8>)> = Vec::with_capacity(ranks);
        for r in 0..ranks {
            let off = self.layout.ranks[r].row_offset as usize;
            let share = self.layout.row_share(r) as usize;
            let src = &row_raw[off..off + share];
            let mut out = vec![
                0u8;
                if is_gkv1 {
                    row_gkv.unwrap().max_packet()
                } else {
                    row_zkv.unwrap().max_packet()
                }
            ];
            let (u, used) = if is_gkv1 {
                row_gkv.unwrap().encode_capture_cpu(
                    PackedUnit::default(),
                    &profile,
                    src,
                    &mut out,
                    pool,
                )?
            } else {
                row_zkv.unwrap().encode_capture(
                    PackedUnit::default(),
                    &profile,
                    src,
                    &mut out,
                    pool,
                )?
            };
            out.truncate(used);
            rank_encoded.push((r as u32, u, out));
        }
        let refs: Vec<(u32, PackedUnit, &[u8])> = rank_encoded
            .iter()
            .map(|(r, u, b)| (*r, u.clone(), b.as_slice()))
            .collect();
        for (u, bytes) in deduplicate_rank_units(UnitKind::Row, 0, &refs) {
            all_units.push(u);
            all_payloads.push(bytes.to_vec());
        }

        let rank_sizes: Vec<RankSizes> = self
            .layout
            .ranks
            .iter()
            .map(|r| RankSizes {
                planes: r.plane_bytes.clone(),
                row_bytes: r.row_bytes,
            })
            .collect();
        let offer = PackedOffer {
            first_page,
            units: all_units,
        };
        let packed_layout = Arc::new(PackedLayout::new(
            offer,
            &rank_sizes,
            first_page,
            tail_pages as u32,
        )?);
        let total_packed_bytes = packed_layout.physical_bytes() as usize;

        let mut combined_slots = Vec::with_capacity(page_slots.len() + row_slots.len());
        combined_slots.extend_from_slice(page_slots);
        combined_slots.extend_from_slice(row_slots);
        let mut cursor = 0usize;
        for payload in &all_payloads {
            let mut rem = payload.as_slice();
            while !rem.is_empty() {
                let s_idx = cursor / slot_bytes;
                let within = cursor % slot_bytes;
                let take = rem.len().min(slot_bytes - within);
                let dst = unsafe { self.pool.slot_slice_mut(combined_slots[s_idx]) };
                dst[within..within + take].copy_from_slice(&rem[..take]);
                cursor += take;
                rem = &rem[take..];
            }
        }
        let needed_slots = total_packed_bytes.div_ceil(slot_bytes);
        if needed_slots < combined_slots.len() {
            self.pool.release(combined_slots.drain(needed_slots..));
        }
        *page_slots = combined_slots;
        row_slots.clear();
        Ok((Some(packed_layout), total_packed_bytes))
    }

    pub fn read_packed_payload(&self, _rec: &MemoryRecord) -> Option<Vec<u8>> {
        #[cfg(feature = "codec")]
        if let Some(layout) = &_rec.packed_layout {
            let total = layout.physical_bytes() as usize;
            let mut out = vec![0u8; total];
            let slot_bytes = self.pool.page_bytes();
            let mut pos = 0usize;
            for &slot in &_rec.pages {
                let take = (total - pos).min(slot_bytes);
                let s = unsafe { self.pool.slot_slice(slot) };
                out[pos..pos + take].copy_from_slice(&s[..take]);
                pos += take;
                if pos == total {
                    break;
                }
            }
            return Some(out);
        }
        None
    }

    pub(crate) fn copy_in_node(
        &self,
        node_key: PrefixKey,
        skip_pages: usize,
        dst_pages: &[PageId],
        dst_row: Option<StateSlotId>,
    ) -> Result<u64> {
        let node = self
            .index
            .node(&node_key)
            .ok_or_else(|| Error::not_found("memory record missing during fetch"))?;
        let rec = &node.location;
        let ranks = self.layout.ranks.len();
        let mut bytes = 0u64;

        #[cfg(feature = "codec")]
        if let Some(packed_layout) = &rec.packed_layout {
            let payload = self
                .read_packed_payload(rec)
                .ok_or_else(|| Error::state("missing packed payload"))?;
            let pool = cpu_pool().ok();
            for (i, &dst_page) in dst_pages.iter().enumerate() {
                let page_idx = skip_pages + i;
                let units = packed_layout.page_units(page_idx);
                if units.is_empty() {
                    continue;
                }
                let mut u_idx = packed_layout
                    .offer
                    .units
                    .iter()
                    .position(|u| std::ptr::eq(u, &units[0]))
                    .unwrap();
                for unit in units {
                    let range = packed_layout.unit_range(u_idx);
                    let raw_unit = &payload[range.start as usize..range.end as usize];
                    let decoded = decode_with_pair(&self.codec, unit, raw_unit, true, pool)?;
                    for &rank in std::iter::once(&unit.stored_rank).chain(&unit.replicas) {
                        self.transfer.copy_page_in(rank as usize, dst_page, &decoded)?;
                        bytes += decoded.len() as u64;
                    }
                    u_idx += 1;
                }
            }
            if let Some(slot) = dst_row {
                let row_units = packed_layout.row_units();
                if row_units.is_empty() {
                    return Err(Error::state("packed memory record missing row units"));
                }
                let mut u_idx = packed_layout
                    .offer
                    .units
                    .iter()
                    .position(|u| std::ptr::eq(u, &row_units[0]))
                    .unwrap();
                for unit in row_units {
                    let range = packed_layout.unit_range(u_idx);
                    let raw_unit = &payload[range.start as usize..range.end as usize];
                    let decoded = decode_with_pair(&self.codec, unit, raw_unit, false, pool)?;
                    for &rank in std::iter::once(&unit.stored_rank).chain(&unit.replicas) {
                        self.transfer.copy_row_in(rank as usize, slot, &decoded)?;
                        bytes += decoded.len() as u64;
                    }
                    u_idx += 1;
                }
            }
            return Ok(bytes);
        }

        for (i, &dst_page) in dst_pages.iter().enumerate() {
            let slot_buf = unsafe { self.pool.slot_slice(rec.pages[skip_pages + i]) };
            for r in 0..ranks {
                let off = if rec.replication.pages {
                    0
                } else {
                    self.layout.ranks[r].page_offset as usize
                };
                let share = self.layout.page_share(r) as usize;
                self.transfer
                    .copy_page_in(r, dst_page, &slot_buf[off..off + share])?;
                bytes += share as u64;
            }
        }
        if let Some(slot) = dst_row {
            let row_slots = rec
                .row
                .as_ref()
                .ok_or_else(|| Error::state("memory record missing row during fetch"))?;
            let row_bytes = self.layout.row_record_bytes as usize;
            let mut row_buf = vec![0u8; row_bytes];
            let slot_bytes = self.pool.page_bytes();
            for (i, &s) in row_slots.iter().enumerate() {
                let src = unsafe { self.pool.slot_slice(s) };
                let start = i * slot_bytes;
                let take = (row_bytes - start).min(slot_bytes);
                row_buf[start..start + take].copy_from_slice(&src[..take]);
            }
            for r in 0..ranks {
                let off = if rec.replication.row {
                    0
                } else {
                    self.layout.ranks[r].row_offset as usize
                };
                let share = self.layout.row_share(r) as usize;
                self.transfer
                    .copy_row_in(r, slot, &row_buf[off..off + share])?;
                bytes += share as u64;
            }
        }
        Ok(bytes)
    }

    /// Promote a raw disk node into flat DRAM slabs.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn promote_raw_node(
        &mut self,
        key: PrefixKey,
        bucket: [u8; 16],
        role: RetentionRole,
        pages_data: &[u8],
        tail_pages: usize,
        row_data: Option<&[u8]>,
        replication: Replication,
    ) -> Result<bool> {
        if self.index.contains(&key) {
            return Ok(true);
        }
        let row_slots_needed = if row_data.is_some() {
            self.layout.row_slots()
        } else {
            0
        };
        let total = tail_pages + row_slots_needed;
        if total > self.pool.slot_count() || !self.ensure_free_slots(total, true) {
            return Ok(false);
        }
        let page_slots = if tail_pages > 0 {
            let Some(slots) = self.pool.allocate(tail_pages) else {
                return Ok(false);
            };
            slots
        } else {
            Vec::new()
        };
        let page_rec = if replication.pages {
            self.layout.page_share(0) as usize
        } else {
            self.layout.page_record_bytes as usize
        };
        for (i, &slot) in page_slots.iter().enumerate() {
            let dst = unsafe { self.pool.slot_slice_mut(slot) };
            dst[..page_rec].copy_from_slice(&pages_data[i * page_rec..(i + 1) * page_rec]);
        }
        let row_slots = if let Some(rdata) = row_data {
            let Some(slots) = self.pool.allocate(row_slots_needed) else {
                self.pool.release(page_slots);
                return Ok(false);
            };
            let slot_bytes = self.pool.page_bytes();
            for (i, &slot) in slots.iter().enumerate() {
                let dst = unsafe { self.pool.slot_slice_mut(slot) };
                let start = i * slot_bytes;
                let take = (rdata.len() - start).min(slot_bytes);
                dst[..take].copy_from_slice(&rdata[start..start + take]);
            }
            Some(slots)
        } else {
            None
        };
        let rec = MemoryRecord {
            capture_role: role,
            pages: page_slots,
            row: row_slots,
            durable: true,
            replication,
            logical_pages: tail_pages,
            #[cfg(feature = "codec")]
            packed_layout: None,
            #[cfg(feature = "codec")]
            packed_bytes: 0,
        };
        let rollback_pages = rec.pages.clone();
        let rollback_row = rec.row.clone();
        if let Err(err) = self.index.insert_flat_delta(
            key,
            bucket,
            tail_pages,
            row_data.is_some(),
            true,
            rec,
        ) {
            self.pool.release(rollback_pages);
            if let Some(r) = rollback_row {
                self.pool.release(r);
            }
            return Err(err);
        }
        Ok(true)
    }
}

impl HostStore for MemoryStore {
    fn lookup(&mut self, history: &dyn History, resident: u64, before: u64) -> Option<HostHit> {
        self.stats.lookups += 1;
        let chain = self
            .index
            .lookup_below_with(history, resident, before, |node, want_row| {
                node.ready && (!want_row || node.location.has_row())
            })?;
        let bytes = self.layout.record_bytes(chain.pages as u64);
        let rate = self.inbound_rate.get();
        self.stats.hits += 1;
        self.stats.reused_tokens += chain.consumed_tokens - resident;
        Some(HostHit {
            key: chain.key,
            consumed_tokens: chain.consumed_tokens,
            resident_tokens: resident,
            pages: chain.pages,
            bytes,
            tier: Tier::Memory,
            estimated_seconds: bytes as f64 / rate,
            chain,
        })
    }

    fn store(&mut self, cp: &PublishedCheckpoint) -> Result<StoreOutcome> {
        if self.index.contains(&cp.key) {
            return Ok(StoreOutcome::Present);
        }
        let parent = if self.flat {
            None
        } else {
            cp.ancestors.iter().copied().find(|a| self.index.contains(a))
        };
        let first_page = parent.map_or(0, |p| p.consumed_tokens / self.layout.page_tokens);
        let tail_slice = parent
            .and_then(|p| cp.tail_below(&p, self.layout.page_tokens))
            .unwrap_or(&cp.chain_pages);
        let tail_pages = tail_slice.len();
        let row_slots_needed = self.layout.row_slots();
        let total_slots = tail_pages + row_slots_needed;
        if total_slots > self.pool.slot_count() {
            return Ok(StoreOutcome::Oversize);
        }
        if !self.ensure_free_slots(total_slots, true) {
            return Ok(StoreOutcome::Retry(StoreReason::Slabs));
        }
        let page_slots = if tail_pages > 0 {
            let Some(slots) = self.pool.allocate(tail_pages) else {
                return Ok(StoreOutcome::Retry(StoreReason::Slabs));
            };
            slots
        } else {
            Vec::new()
        };
        let Some(row_slots) = self.pool.allocate(row_slots_needed) else {
            self.pool.release(page_slots);
            return Ok(StoreOutcome::Retry(StoreReason::Slabs));
        };
        let t0 = Instant::now();
        let (bytes, replication) =
            match self.copy_out_raw_slice(tail_slice, cp.slot, &page_slots, &row_slots) {
                Ok(v) => v,
                Err(err) => {
                    self.pool.release(page_slots);
                    self.pool.release(row_slots);
                    return Err(err);
                }
            };
        #[cfg(feature = "codec")]
        let (page_slots, row_slots, packed_layout, packed_bytes) = {
            let mut ps = page_slots;
            let mut rs = row_slots;
            match self.compress_record_in_slabs(first_page, tail_pages, &mut ps, &mut rs) {
                Ok((pl, pb)) => (ps, rs, pl, pb),
                Err(err) => {
                    self.pool.release(ps);
                    self.pool.release(rs);
                    return Err(err);
                }
            }
        };
        #[cfg(not(feature = "codec"))]
        let _ = first_page;
        let elapsed = t0.elapsed();
        self.outbound_rate.observe(bytes, elapsed);

        let rec = MemoryRecord {
            capture_role: cp.capture_role,
            pages: page_slots,
            row: if row_slots.is_empty() {
                None
            } else {
                Some(row_slots)
            },
            durable: !self.flat,
            replication,
            logical_pages: tail_pages,
            #[cfg(feature = "codec")]
            packed_layout,
            #[cfg(feature = "codec")]
            packed_bytes,
        };
        let rollback_pages = rec.pages.clone();
        let rollback_row = rec.row.clone();
        if let Err(err) =
            self.index
                .insert(cp.key, parent, cp.bucket, tail_pages, true, true, rec)
        {
            self.pool.release(rollback_pages);
            if let Some(r) = rollback_row {
                self.pool.release(r);
            }
            return Err(err);
        }
        self.index.set_prefill_saved_ns(&cp.key, cp.prefill_saved_ns);
        self.stats.stored += 1;
        self.stats.bytes_out += bytes;
        self.pending_events.push(StoreEvent::Stored {
            checkpoint: cp.id,
            key: cp.key,
            result: Ok(bytes),
        });
        Ok(StoreOutcome::Queued)
    }

    fn reused(&mut self, key: PrefixKey) {
        self.index.touch_ancestors(&key);
    }

    fn fetch(&mut self, hit: HostHit, ticket: InboundTicket) -> Result<()> {
        let t0 = Instant::now();
        let mut total_bytes = 0u64;
        let mut page_cursor = 0usize;
        for (idx, &node_key) in hit.chain.nodes.iter().enumerate() {
            let is_last = idx + 1 == hit.chain.nodes.len();
            let node_pages = self
                .index
                .node(&node_key)
                .ok_or_else(|| Error::not_found("missing chain node"))?
                .tail_pages;
            let skip = if idx == 0 { hit.chain.skip_pages } else { 0 };
            let take = node_pages.saturating_sub(skip);
            let dst_pages = &ticket.pages[page_cursor..page_cursor + take];
            page_cursor += take;
            let dst_row = is_last.then_some(ticket.slot);
            total_bytes += self.copy_in_node(node_key, skip, dst_pages, dst_row)?;
        }
        self.inbound_rate.observe(total_bytes, t0.elapsed());
        self.index.touch_ancestors(&hit.key);
        self.stats.fetched += 1;
        self.stats.bytes_in += total_bytes;
        self.pending_events.push(StoreEvent::Fetched {
            key: hit.key,
            result: Ok(total_bytes),
        });
        Ok(())
    }

    fn poll(&mut self, events: &mut Vec<StoreEvent>) -> Result<()> {
        events.append(&mut self.pending_events);
        Ok(())
    }

    fn stats(&self) -> StoreStats {
        let mut s = self.stats;
        s.memory_records = self.index.len();
        s.slots_total = self.pool.slot_count();
        s.slots_used = s.slots_total.saturating_sub(self.pool.free_slots());
        s.outbound_rate = self.outbound_rate.get();
        s.inbound_rate = self.inbound_rate.get();
        s.active_inbound_rate = s.inbound_rate;
        s
    }

    fn verify_invariants(&self) -> Result<()> {
        MemoryStore::verify_invariants(self)
    }

    fn close(&mut self) -> Result<()> {
        Ok(())
    }
}

// ============================================================================
// Multi-fetch WindowCoalescer (salvaged from selene/src/disk_store/coalesce.rs)
// ============================================================================

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct WindowKey {
    path: PathBuf,
    first_page: u32,
    count: u32,
    want_row: bool,
}

#[derive(Clone)]
struct CachedWindow {
    raw_pages: Vec<u8>,
    raw_row: Option<Vec<u8>>,
    packed_base: u64,
    packed_slice: Option<Arc<Vec<u8>>>,
}

/// Coalesces aligned `WINDOW_PAGES` reads across concurrent disk fetches targeting
/// shared immutable `.ckpt` segments, reading ONLY the exact byte range needed for
/// both raw v3 and packed v4 records and prioritizing highest-demand shared windows first.
#[derive(Default)]
pub struct WindowCoalescer {
    cache: HashMap<WindowKey, CachedWindow>,
    pub disk_windows_read: u64,
    pub coalesced_windows: u64,
}

impl WindowCoalescer {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn clear(&mut self) {
        self.cache.clear();
    }

    fn plan_windows_for(first_page: u32, count: u32, want_row: bool) -> Vec<(u32, u32, bool)> {
        let mut out = Vec::new();
        let mut cursor = first_page;
        let end = first_page + count;
        while cursor < end {
            let aligned_end = ((cursor / WINDOW_PAGES as u32) + 1) * WINDOW_PAGES as u32;
            let stop = end.min(aligned_end);
            let is_last = stop == end;
            out.push((cursor, stop - cursor, want_row && is_last));
            cursor = stop;
        }
        if out.is_empty() && want_row {
            out.push((first_page, 0, true));
        }
        out
    }

    fn read_or_reuse(
        &mut self,
        path: &Path,
        header: &RecordHeader,
        first_page: u32,
        count: u32,
        want_row: bool,
    ) -> Result<CachedWindow> {
        let key = WindowKey {
            path: path.to_path_buf(),
            first_page,
            count,
            want_row,
        };
        if let Some(hit) = self.cache.get(&key) {
            self.coalesced_windows += 1;
            return Ok(hit.clone());
        }
        let loaded = if let Some(packed_layout) = &header.packed {
            // Read ONLY the exact byte span covering `[first_page..first_page+count)` + optional row!
            let start_off = if count > 0 {
                packed_layout.page_offset(first_page as usize)
            } else {
                packed_layout.page_offset(packed_layout.page_count())
            };
            let end_off = if want_row {
                packed_layout.physical_bytes()
            } else {
                packed_layout.page_offset((first_page + count) as usize)
            };
            let byte_len = end_off.saturating_sub(start_off) as usize;
            let slice = if byte_len > 0 {
                read_file_window(path, header.page_segment + start_off, byte_len)?
            } else {
                Vec::new()
            };
            CachedWindow {
                raw_pages: Vec::new(),
                raw_row: None,
                packed_base: start_off,
                packed_slice: Some(Arc::new(slice)),
            }
        } else {
            let (raw_pages, raw_row) =
                read_raw_pages_range(path, header, first_page, count, want_row)?;
            CachedWindow {
                raw_pages,
                raw_row,
                packed_base: 0,
                packed_slice: None,
            }
        };
        self.disk_windows_read += 1;
        self.cache.insert(key, loaded.clone());
        Ok(loaded)
    }
}

// ============================================================================
// DiskStore
// ============================================================================

/// Metadata bundle for raw v3 disk writes.
pub struct RawWriteSpec<'a> {
    pub key: PrefixKey,
    pub parent: Option<PrefixKey>,
    pub bucket: [u8; 16],
    pub role: RetentionRole,
    pub pages_payload: &'a [u8],
    pub tail_pages: u32,
    pub row_payload: Option<&'a [u8]>,
    pub replication: Replication,
    pub prefill_saved_ns: u64,
}

/// Metadata bundle for packed v4 disk writes.
#[cfg(feature = "codec")]
pub struct PackedWriteSpec<'a> {
    pub key: PrefixKey,
    pub parent: Option<PrefixKey>,
    pub bucket: [u8; 16],
    pub role: RetentionRole,
    pub packed_layout: &'a PackedLayout,
    pub payload: &'a [u8],
    pub tail_pages: u32,
    pub prefill_saved_ns: u64,
}

#[derive(Clone, Debug)]
pub struct DiskRecord {
    pub path: PathBuf,
    pub header: RecordHeader,
    pub bytes: u64,
}

pub struct DiskStore {
    dir: PathBuf,
    _lock: DirectoryLock,
    identity: [u8; 32],
    fingerprint: [u8; 16],
    layout: Layout,
    ranks: Vec<RankSizes>,
    limit_bytes: u64,
    used_bytes: u64,
    index: Index<DiskRecord>,
    transfer: Arc<dyn PageTransfer>,
    #[cfg(feature = "codec")]
    codec: CodecPlanPair,
    coalescer: WindowCoalescer,
    pending_events: Vec<StoreEvent>,
    outbound_rate: Rate,
    inbound_rate: Rate,
    backoff_until: Option<Instant>,
    reclaim_epoch: u64,
    stats: StoreStats,
}

impl DiskStore {
    pub fn open(
        dir: impl Into<PathBuf>,
        identity: [u8; 32],
        geometry: &[CacheGeometry],
        limit_bytes: u64,
        transfer: Arc<dyn PageTransfer>,
        max_age: Duration,
    ) -> Result<Self> {
        let dir = dir.into();
        let lock = DirectoryLock::acquire(&dir)?;
        let layout = Layout::new(geometry)?;
        let ranks: Vec<RankSizes> = geometry
            .iter()
            .map(|g| RankSizes {
                planes: g.planes.iter().map(|p| p.unit_bytes).collect(),
                row_bytes: g.row.unit_bytes,
            })
            .collect();
        let fp = fingerprint(geometry);
        #[cfg(feature = "codec")]
        let codec = CodecPlanPair::from_geometry(geometry)?;
        #[cfg(not(feature = "codec"))]
        validate_no_codec(geometry)?;

        let mut index = Index::new(geometry[0].page_tokens);
        index.max_age = max_age;

        let mut scanned = scan_directory(&dir)?;
        scanned.retain(|rec| rec.header.identity == identity && rec.header.fingerprint == fp);
        scanned.sort_by_key(|rec| (rec.header.key.consumed_tokens, rec.mtime));

        let mut used_bytes = 0u64;
        for rec in scanned {
            if used_bytes + rec.bytes > limit_bytes {
                let _ = fs::remove_file(&rec.path);
                continue;
            }
            if let Some(p) = rec.header.parent
                && !index.contains(&p)
            {
                let _ = fs::remove_file(&rec.path);
                continue;
            }
            let key = rec.header.key;
            let parent = rec.header.parent;
            let bucket = rec.header.bucket;
            let tail_pages = rec.header.tail_pages as usize;
            let bytes = rec.bytes;
            let mtime = rec.mtime;
            let has_row = rec.has_row;
            if index
                .insert(
                    key,
                    parent,
                    bucket,
                    tail_pages,
                    has_row,
                    true,
                    DiskRecord {
                        path: rec.path,
                        header: rec.header,
                        bytes,
                    },
                )
                .is_ok()
            {
                if let Some(n) = index.node_mut(&key) {
                    n.last_used = mtime;
                }
                used_bytes += bytes;
            }
        }
        let pruned = index.prune_orphans();
        for n in pruned {
            let _ = fs::remove_file(&n.location.path);
            used_bytes = used_bytes.saturating_sub(n.location.bytes);
        }

        Ok(Self {
            dir,
            _lock: lock,
            identity,
            fingerprint: fp,
            layout,
            ranks,
            limit_bytes,
            used_bytes,
            index,
            transfer,
            #[cfg(feature = "codec")]
            codec,
            coalescer: WindowCoalescer::new(),
            pending_events: Vec::new(),
            outbound_rate: Rate::new(INITIAL_STAGED_DISK_RATE),
            inbound_rate: Rate::new(INITIAL_STAGED_DISK_RATE),
            backoff_until: None,
            reclaim_epoch: 0,
            stats: StoreStats {
                outbound_rate: INITIAL_STAGED_DISK_RATE,
                inbound_rate: INITIAL_STAGED_DISK_RATE,
                active_inbound_rate: INITIAL_STAGED_DISK_RATE,
                ..StoreStats::default()
            },
        })
    }

    pub fn identity(&self) -> [u8; 32] {
        self.identity
    }

    pub fn layout(&self) -> &Layout {
        &self.layout
    }

    pub fn index(&self) -> &Index<DiskRecord> {
        &self.index
    }

    pub fn index_mut(&mut self) -> &mut Index<DiskRecord> {
        &mut self.index
    }

    /// Audit exact byte accounting, disk budget compliance, parent links, and backing `.ckpt` presence.
    pub fn verify_invariants(&self) -> Result<()> {
        let mut accounted_bytes = 0u64;
        for node in self.index.nodes() {
            if let Some(parent) = node.parent
                && !self.index.contains(&parent)
            {
                return Err(Error::state(
                    "DiskStore invariant violated: dangling parent key",
                ));
            }
            if node.ready && !node.location.path.exists() {
                return Err(Error::state(
                    "DiskStore invariant violated: indexed ready .ckpt file missing from disk",
                ));
            }
            accounted_bytes = accounted_bytes.saturating_add(node.location.bytes);
        }
        if accounted_bytes != self.used_bytes {
            return Err(Error::state(format!(
                "DiskStore invariant violated: used_bytes drift (tracked {} vs indexed {})",
                self.used_bytes, accounted_bytes
            )));
        }
        if self.used_bytes > self.limit_bytes {
            return Err(Error::state(format!(
                "DiskStore invariant violated: used_bytes {} exceeds limit {}",
                self.used_bytes, self.limit_bytes
            )));
        }
        Ok(())
    }

    pub fn reclaim_epoch(&self) -> u64 {
        self.reclaim_epoch
    }

    pub fn in_backoff(&self) -> bool {
        self.backoff_until.is_some_and(|t| Instant::now() < t)
    }

    pub fn trigger_enospc_backoff(&mut self) {
        self.backoff_until = Some(Instant::now() + Duration::from_millis(50));
    }

    /// Evict LRU disk records until `needed` bytes fit, returning
    /// `(ok, removed_leaf_keys, compacted_row_keys)` so [`CompositeStore`] keeps DRAM
    /// strictly a subset of disk for BOTH pages and state rows.
    pub fn ensure_budget_tracking(
        &mut self,
        needed: u64,
    ) -> (bool, Vec<PrefixKey>, Vec<PrefixKey>) {
        let mut evicted_keys = Vec::new();
        let mut compacted_rows = Vec::new();
        while self.used_bytes + needed > self.limit_bytes {
            let Some(ev) = self.index.evict(true, |_| true, |_| false) else {
                return (false, evicted_keys, compacted_rows);
            };
            self.reclaim_epoch = self.reclaim_epoch.saturating_add(1);
            match ev {
                Eviction::Leaves(nodes) => {
                    for n in nodes {
                        let _ = fs::remove_file(&n.location.path);
                        self.used_bytes = self.used_bytes.saturating_sub(n.location.bytes);
                        evicted_keys.push(n.key);
                    }
                }
                Eviction::Compacted(key) => {
                    if let Some(node) = self.index.node_mut(&key) {
                        let row_seg = node.location.header.row_segment;
                        if truncate_row_segment(&node.location.path, row_seg).is_ok() {
                            let freed = node.location.bytes.saturating_sub(row_seg);
                            node.location.bytes = row_seg;
                            self.used_bytes = self.used_bytes.saturating_sub(freed);
                            compacted_rows.push(key);
                        }
                    }
                }
            }
        }
        (true, evicted_keys, compacted_rows)
    }

    pub fn ensure_budget(&mut self, needed: u64) -> bool {
        self.ensure_budget_tracking(needed).0
    }

    /// Persist the CRC32-framed `.catalog` sidecar from all currently indexed `.ckpt` files.
    pub fn save_catalog(&self) {
        persist_catalog(
            &self.dir,
            self.index
                .nodes()
                .filter(|n| n.ready)
                .map(|n| (n.location.path.as_path(), &n.location.header)),
        );
    }

    pub fn write_from_raw(&mut self, spec: RawWriteSpec<'_>) -> Result<u64> {
        let mut hdr = RecordHeader::from_ranks(
            self.layout.page_tokens,
            self.ranks.clone(),
            self.identity,
            self.fingerprint,
            spec.key,
            spec.parent,
            spec.bucket,
            spec.tail_pages,
            SystemTime::now(),
        )?
        .with_capture_role(spec.role)
        .with_replication(spec.replication);
        let page_rec = hdr.page_record_bytes() as usize;
        let checksums: Vec<u64> = (0..spec.tail_pages as usize)
            .map(|i| xxh3(&spec.pages_payload[i * page_rec..(i + 1) * page_rec]))
            .collect();
        let path = write_raw_record_atomic(
            &self.dir,
            &mut hdr,
            spec.pages_payload,
            &checksums,
            spec.row_payload,
        )?;
        let bytes = fs::metadata(&path)?.len();
        self.used_bytes += bytes;
        self.index.insert(
            spec.key,
            spec.parent,
            spec.bucket,
            spec.tail_pages as usize,
            spec.row_payload.is_some(),
            true,
            DiskRecord {
                path,
                header: hdr,
                bytes,
            },
        )?;
        self.index.set_prefill_saved_ns(&spec.key, spec.prefill_saved_ns);
        Ok(bytes)
    }

    #[cfg(feature = "codec")]
    pub fn write_from_packed(&mut self, spec: PackedWriteSpec<'_>) -> Result<u64> {
        let hdr = RecordHeader::from_ranks(
            self.layout.page_tokens,
            self.ranks.clone(),
            self.identity,
            self.fingerprint,
            spec.key,
            spec.parent,
            spec.bucket,
            spec.tail_pages,
            SystemTime::now(),
        )?
        .with_capture_role(spec.role)
        .with_packed(spec.packed_layout.offer().clone())?;
        let path = write_packed_record_atomic(&self.dir, &hdr, spec.payload)?;
        let bytes = fs::metadata(&path)?.len();
        self.used_bytes += bytes;
        self.index.insert(
            spec.key,
            spec.parent,
            spec.bucket,
            spec.tail_pages as usize,
            true,
            true,
            DiskRecord {
                path,
                header: hdr,
                bytes,
            },
        )?;
        self.index.set_prefill_saved_ns(&spec.key, spec.prefill_saved_ns);
        Ok(bytes)
    }

    pub fn sweep_expiry_tracking(&mut self, now: SystemTime, unthrottled: bool) -> Vec<PrefixKey> {
        let expired = if unthrottled {
            self.index.expire_older_than_unthrottled(now, |_| true)
        } else {
            self.index.expire_older_than(now)
        };
        let mut keys = Vec::with_capacity(expired.len());
        for n in expired {
            let _ = fs::remove_file(&n.location.path);
            self.used_bytes = self.used_bytes.saturating_sub(n.location.bytes);
            keys.push(n.key);
        }
        keys
    }

    pub fn evict_one_strictly_colder(&mut self, cutoff_accessed: u64) -> Option<(PrefixKey, u64)> {
        let candidate = self
            .index
            .ordered()
            .find(|n| n.ready && !n.pinned() && n.children() == 0 && n.accessed() < cutoff_accessed)
            .map(|n| n.key)?;
        let node = self.index.remove_node(&candidate).ok()?;
        let _ = fs::remove_file(&node.location.path);
        self.used_bytes = self.used_bytes.saturating_sub(node.location.bytes);
        self.reclaim_epoch = self.reclaim_epoch.saturating_add(1);
        Some((candidate, node.location.bytes))
    }

    /// Execute multiple concurrent fetches in one coalesced wave so shared ancestor
    /// windows are read from disk at most ONCE and fanned out to every waiting ticket.
    pub fn fetch_batch_coalesced(&mut self, requests: Vec<(HostHit, InboundTicket)>) -> Result<()> {
        self.coalescer.clear();
        // Pre-warm highest-demand shared windows first (demand-prioritized scheduling).
        let mut demand: HashMap<WindowKey, (usize, RecordHeader)> = HashMap::new();
        for (hit, _) in &requests {
            for (idx, &node_key) in hit.chain.nodes.iter().enumerate() {
                let is_last = idx + 1 == hit.chain.nodes.len();
                let Some(n) = self.index.node(&node_key) else {
                    continue;
                };
                let skip = if idx == 0 { hit.chain.skip_pages as u32 } else { 0 };
                let take = n.location.header.tail_pages.saturating_sub(skip);
                for (w_first, w_count, w_row) in WindowCoalescer::plan_windows_for(skip, take, is_last)
                {
                    let wk = WindowKey {
                        path: n.location.path.clone(),
                        first_page: w_first,
                        count: w_count,
                        want_row: w_row,
                    };
                    demand
                        .entry(wk)
                        .and_modify(|(cnt, _)| *cnt += 1)
                        .or_insert((1, n.location.header.clone()));
                }
            }
        }
        let mut ordered: Vec<(usize, WindowKey, RecordHeader)> = demand
            .into_iter()
            .map(|(k, (cnt, hdr))| (cnt, k, hdr))
            .collect();
        ordered.sort_by(|a, b| b.0.cmp(&a.0));
        for (cnt, wk, hdr) in ordered {
            if cnt > 1 {
                let _ = self
                    .coalescer
                    .read_or_reuse(&wk.path, &hdr, wk.first_page, wk.count, wk.want_row)?;
            }
        }
        for (hit, ticket) in requests {
            self.fetch_with_coalescer(hit, ticket)?;
        }
        self.coalescer.clear();
        Ok(())
    }

    fn fetch_with_coalescer(&mut self, hit: HostHit, ticket: InboundTicket) -> Result<()> {
        let t0 = Instant::now();
        let mut total_bytes = 0u64;
        let mut page_cursor = 0usize;
        for (idx, &node_key) in hit.chain.nodes.iter().enumerate() {
            let is_last = idx + 1 == hit.chain.nodes.len();
            let skip = if idx == 0 { hit.chain.skip_pages } else { 0 };
            let tail_pages = self
                .index
                .node(&node_key)
                .ok_or_else(|| Error::not_found("missing disk record"))?
                .location
                .header
                .tail_pages as usize;
            let take = tail_pages.saturating_sub(skip);
            let dst_pages = &ticket.pages[page_cursor..page_cursor + take];
            page_cursor += take;
            total_bytes += self.fetch_single_node(
                node_key,
                skip,
                dst_pages,
                is_last.then_some(ticket.slot),
            )?;
        }
        self.inbound_rate.observe(total_bytes, t0.elapsed());
        self.index.touch_ancestors(&hit.key);
        self.stats.fetched += 1;
        self.stats.bytes_in += total_bytes;
        self.pending_events.push(StoreEvent::Fetched {
            key: hit.key,
            result: Ok(total_bytes),
        });
        Ok(())
    }

    pub(crate) fn fetch_single_node(
        &mut self,
        node_key: PrefixKey,
        skip: usize,
        dst_pages: &[PageId],
        dst_row: Option<StateSlotId>,
    ) -> Result<u64> {
        let (path, header) = {
            let n = self
                .index
                .node(&node_key)
                .ok_or_else(|| Error::not_found("missing disk record"))?;
            (n.location.path.clone(), n.location.header.clone())
        };
        let ranks = self.layout.ranks.len();
        let page_rec = header.page_record_bytes() as usize;
        let mut total_bytes = 0u64;

        let windows =
            WindowCoalescer::plan_windows_for(skip as u32, dst_pages.len() as u32, dst_row.is_some());
        let mut dst_off = 0usize;
        for (w_first, w_count, w_row) in windows {
            let cached =
                self.coalescer
                    .read_or_reuse(&path, &header, w_first, w_count, w_row)?;
            let slice_pages = &dst_pages[dst_off..dst_off + w_count as usize];
            dst_off += w_count as usize;

            if let Some(packed_layout) = &header.packed {
                let slice_bytes = cached
                    .packed_slice
                    .as_ref()
                    .ok_or_else(|| Error::state("missing packed window slice"))?;
                let base_off = cached.packed_base;
                #[cfg(feature = "codec")]
                {
                    let pool = cpu_pool().ok();
                    for (i, &dst_page) in slice_pages.iter().enumerate() {
                        let units = packed_layout.page_units(w_first as usize + i);
                        if units.is_empty() {
                            continue;
                        }
                        let mut u_idx = packed_layout
                            .offer
                            .units
                            .iter()
                            .position(|u| std::ptr::eq(u, &units[0]))
                            .unwrap();
                        for unit in units {
                            let r = packed_layout.unit_range(u_idx);
                            let rel_s = (r.start - base_off) as usize;
                            let rel_e = (r.end - base_off) as usize;
                            let raw = &slice_bytes[rel_s..rel_e];
                            let decoded = decode_with_pair(&self.codec, unit, raw, true, pool)?;
                            for &rk in std::iter::once(&unit.stored_rank).chain(&unit.replicas) {
                                self.transfer.copy_page_in(rk as usize, dst_page, &decoded)?;
                                total_bytes += decoded.len() as u64;
                            }
                            u_idx += 1;
                        }
                    }
                    if w_row && let Some(slot) = dst_row {
                        let row_units = packed_layout.row_units();
                        if row_units.is_empty() {
                            return Err(Error::state("packed disk record missing row units"));
                        }
                        let mut u_idx = packed_layout
                            .offer
                            .units
                            .iter()
                            .position(|u| std::ptr::eq(u, &row_units[0]))
                            .unwrap();
                        for unit in row_units {
                            let r = packed_layout.unit_range(u_idx);
                            let rel_s = (r.start - base_off) as usize;
                            let rel_e = (r.end - base_off) as usize;
                            let raw = &slice_bytes[rel_s..rel_e];
                            let decoded = decode_with_pair(&self.codec, unit, raw, false, pool)?;
                            for &rk in std::iter::once(&unit.stored_rank).chain(&unit.replicas) {
                                self.transfer.copy_row_in(rk as usize, slot, &decoded)?;
                                total_bytes += decoded.len() as u64;
                            }
                            u_idx += 1;
                        }
                    }
                }
                #[cfg(not(feature = "codec"))]
                {
                    let _ = (packed_layout, slice_bytes, base_off, slice_pages);
                    return Err(Error::invalid("codec feature required to read v4 records"));
                }
            } else {
                for (i, &dst_page) in slice_pages.iter().enumerate() {
                    let src = &cached.raw_pages[i * page_rec..(i + 1) * page_rec];
                    for r in 0..ranks {
                        let off = if header.replication().pages {
                            0
                        } else {
                            self.layout.ranks[r].page_offset as usize
                        };
                        let share = self.layout.page_share(r) as usize;
                        self.transfer
                            .copy_page_in(r, dst_page, &src[off..off + share])?;
                        total_bytes += share as u64;
                    }
                }
                if w_row
                    && let Some(slot) = dst_row
                    && let Some(row) = &cached.raw_row
                {
                    for r in 0..ranks {
                        let off = if header.replication().row {
                            0
                        } else {
                            self.layout.ranks[r].row_offset as usize
                        };
                        let share = self.layout.row_share(r) as usize;
                        self.transfer
                            .copy_row_in(r, slot, &row[off..off + share])?;
                        total_bytes += share as u64;
                    }
                }
            }
        }
        Ok(total_bytes)
    }

    #[cfg(feature = "codec")]
    fn encode_packed_for_disk(
        &self,
        first_page: u64,
        tail_pages: usize,
        pages_payload: &[u8],
        row_payload: &[u8],
    ) -> Result<(PackedLayout, Vec<u8>)> {
        let (profile, is_gkv1, page_zkv, row_zkv, page_gkv, row_gkv) = match &self.codec {
            CodecPlanPair::None => return Err(Error::invalid("codec disabled")),
            CodecPlanPair::Zkv1 { profile, page, row } => (
                *profile,
                false,
                Some(page.as_ref()),
                Some(row.as_ref()),
                None,
                None,
            ),
            CodecPlanPair::Gkv1 { profile, page, row } => (
                *profile,
                true,
                None,
                None,
                Some(page.as_ref()),
                Some(row.as_ref()),
            ),
        };
        let pool = cpu_pool().ok();
        let ranks = self.layout.ranks.len();
        let page_rec = self.layout.page_record_bytes as usize;
        let mut all_units = Vec::new();
        let mut all_payloads: Vec<Vec<u8>> = Vec::new();

        for i in 0..tail_pages {
            let raw_buf = &pages_payload[i * page_rec..(i + 1) * page_rec];
            let mut rank_encoded: Vec<(u32, PackedUnit, Vec<u8>)> = Vec::with_capacity(ranks);
            for r in 0..ranks {
                let off = self.layout.ranks[r].page_offset as usize;
                let share = self.layout.page_share(r) as usize;
                let src = &raw_buf[off..off + share];
                let mut out = vec![
                    0u8;
                    if is_gkv1 {
                        page_gkv.unwrap().max_packet()
                    } else {
                        page_zkv.unwrap().max_packet()
                    }
                ];
                let (u, used) = if is_gkv1 {
                    page_gkv.unwrap().encode_capture_cpu(
                        PackedUnit::default(),
                        &profile,
                        src,
                        &mut out,
                        pool,
                    )?
                } else {
                    page_zkv.unwrap().encode_capture(
                        PackedUnit::default(),
                        &profile,
                        src,
                        &mut out,
                        pool,
                    )?
                };
                out.truncate(used);
                rank_encoded.push((r as u32, u, out));
            }
            let refs: Vec<(u32, PackedUnit, &[u8])> = rank_encoded
                .iter()
                .map(|(r, u, b)| (*r, u.clone(), b.as_slice()))
                .collect();
            for (u, bytes) in deduplicate_rank_units(UnitKind::Page, first_page + i as u64, &refs) {
                all_units.push(u);
                all_payloads.push(bytes.to_vec());
            }
        }

        let mut rank_encoded: Vec<(u32, PackedUnit, Vec<u8>)> = Vec::with_capacity(ranks);
        for r in 0..ranks {
            let off = self.layout.ranks[r].row_offset as usize;
            let share = self.layout.row_share(r) as usize;
            let src = &row_payload[off..off + share];
            let mut out = vec![
                0u8;
                if is_gkv1 {
                    row_gkv.unwrap().max_packet()
                } else {
                    row_zkv.unwrap().max_packet()
                }
            ];
            let (u, used) = if is_gkv1 {
                row_gkv.unwrap().encode_capture_cpu(
                    PackedUnit::default(),
                    &profile,
                    src,
                    &mut out,
                    pool,
                )?
            } else {
                row_zkv.unwrap().encode_capture(
                    PackedUnit::default(),
                    &profile,
                    src,
                    &mut out,
                    pool,
                )?
            };
            out.truncate(used);
            rank_encoded.push((r as u32, u, out));
        }
        let refs: Vec<(u32, PackedUnit, &[u8])> = rank_encoded
            .iter()
            .map(|(r, u, b)| (*r, u.clone(), b.as_slice()))
            .collect();
        for (u, bytes) in deduplicate_rank_units(UnitKind::Row, 0, &refs) {
            all_units.push(u);
            all_payloads.push(bytes.to_vec());
        }

        let offer = PackedOffer {
            first_page,
            units: all_units,
        };
        let packed_layout = PackedLayout::new(offer, &self.ranks, first_page, tail_pages as u32)?;
        let mut flat = Vec::with_capacity(packed_layout.physical_bytes() as usize);
        for p in all_payloads {
            flat.extend_from_slice(&p);
        }
        Ok((packed_layout, flat))
    }
}

impl HostStore for DiskStore {
    fn lookup(&mut self, history: &dyn History, resident: u64, before: u64) -> Option<HostHit> {
        self.stats.lookups += 1;
        let chain = self
            .index
            .lookup_below_with(history, resident, before, |node, _| node.ready)?;
        let bytes = self.layout.record_bytes(chain.pages as u64);
        let rate = self.inbound_rate.get();
        self.stats.hits += 1;
        self.stats.reused_tokens += chain.consumed_tokens - resident;
        Some(HostHit {
            key: chain.key,
            consumed_tokens: chain.consumed_tokens,
            resident_tokens: resident,
            pages: chain.pages,
            bytes,
            tier: Tier::Disk,
            estimated_seconds: bytes as f64 / rate,
            chain,
        })
    }

    fn store(&mut self, cp: &PublishedCheckpoint) -> Result<StoreOutcome> {
        if self.index.contains(&cp.key) {
            return Ok(StoreOutcome::Present);
        }
        if self.in_backoff() {
            return Ok(StoreOutcome::Retry(StoreReason::Budget));
        }
        let parent = cp.ancestors.iter().copied().find(|a| self.index.contains(a));
        let tail_slice = parent
            .and_then(|p| cp.tail_below(&p, self.layout.page_tokens))
            .unwrap_or(&cp.chain_pages);
        let tail_pages = tail_slice.len();
        let ranks = self.layout.ranks.len();
        let page_rec = self.layout.page_record_bytes as usize;
        let mut pages_payload = vec![0u8; tail_pages * page_rec];
        for (i, &page_id) in tail_slice.iter().enumerate() {
            let dst = &mut pages_payload[i * page_rec..(i + 1) * page_rec];
            for r in 0..ranks {
                let off = self.layout.ranks[r].page_offset as usize;
                let share = self.layout.page_share(r) as usize;
                self.transfer
                    .copy_page_out(r, page_id, &mut dst[off..off + share])?;
            }
        }
        let row_bytes = self.layout.row_record_bytes as usize;
        let mut row_payload = vec![0u8; row_bytes];
        for r in 0..ranks {
            let off = self.layout.ranks[r].row_offset as usize;
            let share = self.layout.row_share(r) as usize;
            self.transfer
                .copy_row_out(r, cp.slot, &mut row_payload[off..off + share])?;
        }
        let t0 = Instant::now();
        #[cfg(feature = "codec")]
        if !matches!(self.codec, CodecPlanPair::None) {
            let first_page = parent.map_or(0, |p| p.consumed_tokens / self.layout.page_tokens);
            let (packed_layout, packed_payload) = self.encode_packed_for_disk(
                first_page,
                tail_pages,
                &pages_payload,
                &row_payload,
            )?;
            let est_packed = packed_payload.len() as u64 + 8192;
            if est_packed > self.limit_bytes {
                return Ok(StoreOutcome::Oversize);
            }
            if !self.ensure_budget(est_packed) {
                self.trigger_enospc_backoff();
                return Ok(StoreOutcome::Retry(StoreReason::Budget));
            }
            let written = self.write_from_packed(PackedWriteSpec {
                key: cp.key,
                parent,
                bucket: cp.bucket,
                role: cp.capture_role,
                packed_layout: &packed_layout,
                payload: &packed_payload,
                tail_pages: tail_pages as u32,
                prefill_saved_ns: cp.prefill_saved_ns,
            })?;
            self.outbound_rate.observe(written, t0.elapsed());
            self.stats.stored += 1;
            self.stats.bytes_out += written;
            self.pending_events.push(StoreEvent::Stored {
                checkpoint: cp.id,
                key: cp.key,
                result: Ok(written),
            });
            return Ok(StoreOutcome::Queued);
        }

        // Detect cross-rank page & row replication on raw v3 disk writes!
        let rep_pages = ranks > 1
            && tail_pages > 0
            && (0..tail_pages).all(|i| {
                let page_buf = &pages_payload[i * page_rec..(i + 1) * page_rec];
                let s0 = self.layout.page_share(0) as usize;
                (1..ranks).all(|r| {
                    let off = self.layout.ranks[r].page_offset as usize;
                    page_buf[..s0] == page_buf[off..off + s0]
                })
            });
        let rep_row = ranks > 1 && {
            let s0 = self.layout.row_share(0) as usize;
            (1..ranks).all(|r| {
                let off = self.layout.ranks[r].row_offset as usize;
                row_payload[..s0] == row_payload[off..off + s0]
            })
        };
        let replication = Replication {
            pages: rep_pages,
            row: rep_row,
        };
        let compact_pages: Vec<u8>;
        let final_pages_slice: &[u8] = if rep_pages {
            let s0 = self.layout.page_share(0) as usize;
            let mut out = Vec::with_capacity(tail_pages * s0);
            for i in 0..tail_pages {
                let page_buf = &pages_payload[i * page_rec..(i + 1) * page_rec];
                out.extend_from_slice(&page_buf[..s0]);
            }
            compact_pages = out;
            &compact_pages
        } else {
            &pages_payload
        };
        let final_row_slice: &[u8] = if rep_row {
            &row_payload[..self.layout.row_share(0) as usize]
        } else {
            &row_payload
        };
        let est_raw = final_pages_slice.len() as u64 + final_row_slice.len() as u64 + 8192;
        if est_raw > self.limit_bytes {
            return Ok(StoreOutcome::Oversize);
        }
        if !self.ensure_budget(est_raw) {
            self.trigger_enospc_backoff();
            return Ok(StoreOutcome::Retry(StoreReason::Budget));
        }
        let written = self.write_from_raw(RawWriteSpec {
            key: cp.key,
            parent,
            bucket: cp.bucket,
            role: cp.capture_role,
            pages_payload: final_pages_slice,
            tail_pages: tail_pages as u32,
            row_payload: Some(final_row_slice),
            replication,
            prefill_saved_ns: cp.prefill_saved_ns,
        })?;
        self.outbound_rate.observe(written, t0.elapsed());
        self.stats.stored += 1;
        self.stats.bytes_out += written;
        self.pending_events.push(StoreEvent::Stored {
            checkpoint: cp.id,
            key: cp.key,
            result: Ok(written),
        });
        Ok(StoreOutcome::Queued)
    }

    fn reused(&mut self, key: PrefixKey) {
        self.index.touch_ancestors(&key);
    }

    fn fetch(&mut self, hit: HostHit, ticket: InboundTicket) -> Result<()> {
        self.coalescer.clear();
        let res = self.fetch_with_coalescer(hit, ticket);
        self.coalescer.clear();
        res
    }

    fn poll(&mut self, events: &mut Vec<StoreEvent>) -> Result<()> {
        self.sweep_expiry_tracking(SystemTime::now(), false);
        events.append(&mut self.pending_events);
        Ok(())
    }

    fn stats(&self) -> StoreStats {
        let mut s = self.stats;
        s.disk_records = self.index.len();
        s.disk_bytes = self.used_bytes;
        s.disk_windows_read = self.coalescer.disk_windows_read;
        s.coalesced_windows = self.coalescer.coalesced_windows;
        s.outbound_rate = self.outbound_rate.get();
        s.inbound_rate = self.inbound_rate.get();
        s.active_inbound_rate = s.inbound_rate;
        s.disk_write_backoff = self.in_backoff();
        s
    }

    fn verify_invariants(&self) -> Result<()> {
        DiskStore::verify_invariants(self)
    }

    fn close(&mut self) -> Result<()> {
        self.save_catalog();
        Ok(())
    }
}

#[cfg(feature = "codec")]
fn decode_with_pair(
    codec: &CodecPlanPair,
    unit: &PackedUnit,
    raw_unit: &[u8],
    is_page: bool,
    pool: Option<&rayon::ThreadPool>,
) -> Result<Vec<u8>> {
    if unit.representation == UnitRepr::Literal as u8 {
        if xxh3(raw_unit) != unit.raw_xxh3 {
            return Err(Error::Checksum(crate::types::ChecksumDomain::RawXxh3));
        }
        return Ok(raw_unit.to_vec());
    }
    let mut out = vec![0u8; unit.original_length as usize];
    if raw_unit.len() >= 4 && raw_unit[0..4] == crate::codec::gkv1::MAGIC.to_le_bytes() {
        let plan = match codec {
            CodecPlanPair::Gkv1 { page, row, .. } => {
                if is_page {
                    page.as_ref()
                } else {
                    row.as_ref()
                }
            }
            _ => return Err(Error::invalid("missing GKV1 plan")),
        };
        plan.decode_checked_cpu(&[raw_unit], &mut out, unit.stored_crc, unit.original_crc, pool)?;
    } else {
        let plan = match codec {
            CodecPlanPair::Zkv1 { page, row, .. } => {
                if is_page {
                    page.as_ref()
                } else {
                    row.as_ref()
                }
            }
            _ => return Err(Error::invalid("missing ZKV1 plan")),
        };
        plan.decode_checked(&[raw_unit], &mut out, unit.stored_crc, unit.original_crc, pool)?;
    }
    Ok(out)
}

// ============================================================================
// CompositeStore (strict memory-is-subset-of-disk, mixed-chain fetch, stall latch)
// ============================================================================

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct SpillStallKey {
    disk_reclaim_epoch: u64,
    parked_len: usize,
    dram_only_len: usize,
    memory_unpin_epoch: u64,
}

/// Orchestrates flat `MemoryStore` (L1 DRAM) and `DiskStore` (L2 NVMe/Disk) while
/// upholding the strict **memory-is-subset-of-disk** invariant (counting parked
/// in-flight writes), delta-only DRAM storage (zero $O(N^2)$ ancestor duplication),
/// mixed DRAM+Disk chain fetches with automatic DRAM promotion, write-profitability
/// gating with fork-deduplication promotion, stall latching, and strict-colder
/// shutdown drain.
pub struct CompositeStore {
    /// Declared before `memory` so DiskStore drops before SlabPool unmaps.
    disk: DiskStore,
    memory: MemoryStore,
    /// Unified tree tracking BOTH durable disk entries and parked/dram_only DRAM entries.
    unified: Index<bool>,
    parked: HashSet<PrefixKey>,
    dram_only: HashSet<PrefixKey>,
    dram_only_descendants: HashMap<PrefixKey, HashSet<PrefixKey>>,
    stale: HashSet<PrefixKey>,
    compacted_parent: HashMap<PrefixKey, PrefixKey>,
    compacted_order: VecDeque<PrefixKey>,
    spill_stalled_at: Option<SpillStallKey>,
    pub drain_on_shutdown: Duration,
    pending_events: Vec<StoreEvent>,
    stats: StoreStats,
}

impl CompositeStore {
    pub fn new(memory: MemoryStore, disk: DiskStore) -> Result<Self> {
        if memory.identity() != disk.identity() {
            return Err(Error::invalid("composite store tiers belong to different models"));
        }
        if memory.layout() != disk.layout() {
            return Err(Error::invalid(
                "composite store tiers describe different record layouts",
            ));
        }
        if !memory.flat() {
            return Err(Error::invalid(
                "memory store inside CompositeStore must use flat parent links",
            ));
        }
        let mut unified = Index::new(disk.layout().page_tokens);
        // Seed unified tree from recovered disk entries in ascending consumed-token order.
        let mut recovered: Vec<_> = disk.index().nodes().cloned().collect();
        recovered.sort_by_key(|n| n.key.consumed_tokens);
        for n in recovered {
            let _ = unified.insert(n.key, n.parent, n.bucket, n.tail_pages, n.row, n.ready, true);
        }
        Ok(Self {
            disk,
            memory,
            unified,
            parked: HashSet::new(),
            dram_only: HashSet::new(),
            dram_only_descendants: HashMap::new(),
            stale: HashSet::new(),
            compacted_parent: HashMap::new(),
            compacted_order: VecDeque::new(),
            spill_stalled_at: None,
            drain_on_shutdown: Duration::ZERO,
            pending_events: Vec::new(),
            stats: StoreStats::default(),
        })
    }

    pub fn memory(&self) -> &MemoryStore {
        &self.memory
    }

    pub fn disk(&self) -> &DiskStore {
        &self.disk
    }

    /// Return `true` when `cp` is a non-fork `Endpoint` whose state can already be
    /// replayed from a resident row on its own branch within the same KV page
    /// (`selene/src/composite.rs::covered_endpoint`).
    pub fn is_covered_endpoint(&self, cp: &PublishedCheckpoint) -> bool {
        let parent = cp.ancestors.iter().copied().find(|a| self.unified.contains(a));
        let children = self.unified.node(&cp.key).map_or(0, |n| n.children());
        self.unified
            .covered_endpoint(cp.key, parent, cp.capture_role, children, |n| {
                n.ready
                    && (self.is_resident_in_dram(&n.key, true)
                        || self
                            .disk
                            .index()
                            .node(&n.key)
                            .is_some_and(|d| d.ready && d.row))
            })
    }

    pub fn record_compacted_lineage(&mut self, heir: PrefixKey, evicted: PrefixKey) {
        if self.compacted_order.len() >= 4096
            && let Some(old) = self.compacted_order.pop_front()
        {
            self.compacted_parent.remove(&old);
        }
        self.compacted_parent.insert(heir, evicted);
        self.compacted_order.push_back(heir);
    }

    fn current_stall_key(&self) -> SpillStallKey {
        SpillStallKey {
            disk_reclaim_epoch: self.disk.reclaim_epoch(),
            parked_len: self.parked.len(),
            dram_only_len: self.dram_only.len(),
            memory_unpin_epoch: self.memory.unpin_epoch(),
        }
    }

    fn is_resident_in_dram(&self, key: &PrefixKey, need_row: bool) -> bool {
        !self.stale.contains(key)
            && self
                .memory
                .index()
                .node(key)
                .is_some_and(|n| n.ready && (!need_row || n.location.has_row()))
    }

    fn invalidate_disk_evictions(&mut self, evicted: &[PrefixKey]) {
        // Collect any non-durable descendants in `unified` post-order (children before
        // parents) so evicting a disk node never leaves an orphan delta child behind.
        let mut post_order = Vec::new();
        let mut visited = HashSet::new();
        for &root in evicted {
            let mut stack = vec![(root, false)];
            while let Some((k, expanded)) = stack.pop() {
                if expanded {
                    post_order.push(k);
                    continue;
                }
                if !visited.insert(k) {
                    continue;
                }
                stack.push((k, true));
                if let Some(node) = self.unified.node(&k) {
                    for &child in node.child_keys() {
                        stack.push((child, false));
                    }
                }
            }
        }
        for k in post_order {
            self.parked.remove(&k);
            self.dram_only.remove(&k);
            self.dram_only_descendants.remove(&k);
            if !self.memory.drop_key(&k) && self.memory.index().contains(&k) {
                self.stale.insert(k);
            }
            let _ = self.unified.remove(&k, |_| false);
        }
    }

    fn invalidate_disk_row_compactions(&mut self, compacted_rows: &[PrefixKey]) {
        for &k in compacted_rows {
            self.unified.drop_row(&k);
            self.memory.drop_row_slots(&k);
        }
    }

    fn is_spill_profitable(&self, tail_pages: usize, prefill_saved_ns: u64) -> bool {
        if prefill_saved_ns == 0 {
            return true;
        }
        let bytes = self.disk.layout().record_bytes(tail_pages as u64);
        let rate = self.disk.inbound_rate.get();
        let transfer_ns = ((bytes as f64 / rate) * 1e9) as u64;
        transfer_ns.saturating_mul(2) < prefill_saved_ns
    }

    fn register_fork_vote(&mut self, ancestor: PrefixKey, descendant: PrefixKey) {
        if self.compacted_parent.get(&descendant) == Some(&ancestor) {
            return;
        }
        if self.dram_only.contains(&ancestor) {
            let set = self.dram_only_descendants.entry(ancestor).or_default();
            set.insert(descendant);
            if set.len() >= 2 {
                self.dram_only.remove(&ancestor);
                self.dram_only_descendants.remove(&ancestor);
                self.parked.insert(ancestor);
                self.spill_stalled_at = None;
            }
        }
    }

    fn spill_key(&mut self, key: PrefixKey, allow_colder_eviction: bool) -> Result<bool> {
        if self.disk.in_backoff() {
            return Ok(false);
        }
        let Some(node) = self.memory.index().node(&key).cloned() else {
            self.parked.remove(&key);
            return Ok(false);
        };
        let unified_parent = self.unified.node(&key).and_then(|u| u.parent);
        if let Some(up) = unified_parent
            && !self.disk.index().contains(&up)
        {
            // Cannot spill a delta child before its unified ancestor is durable on disk.
            return Ok(false);
        }
        let parent = unified_parent;
        let est_bytes = self.disk.layout().record_bytes(node.tail_pages as u64) + 4096;
        // Pin parent chain on disk during budget eviction so spilling a child can NEVER
        // evict its own parent out from under itself.
        if let Some(p) = parent {
            let _ = self.disk.index_mut().pin_chain(&p);
        }
        let budget_ok = if allow_colder_eviction {
            let mut ok = true;
            while self.disk.used_bytes + est_bytes > self.disk.limit_bytes {
                let Some((ev_key, _)) = self.disk.evict_one_strictly_colder(node.accessed()) else {
                    ok = false;
                    break;
                };
                self.invalidate_disk_evictions(&[ev_key]);
            }
            ok
        } else {
            let (ok, evicted, compacted_rows) = self.disk.ensure_budget_tracking(est_bytes);
            self.invalidate_disk_evictions(&evicted);
            self.invalidate_disk_row_compactions(&compacted_rows);
            if !ok {
                self.spill_stalled_at = Some(self.current_stall_key());
            }
            ok
        };
        if let Some(p) = parent {
            self.disk.index_mut().unpin_chain(&p);
        }
        if !budget_ok {
            return Ok(false);
        }

        #[cfg(feature = "codec")]
        if let Some(packed_layout) = &node.location.packed_layout {
            let payload = self
                .memory
                .read_packed_payload(&node.location)
                .ok_or_else(|| Error::state("missing packed payload in memory"))?;
            self.disk.write_from_packed(PackedWriteSpec {
                key,
                parent,
                bucket: node.bucket,
                role: node.location.capture_role,
                packed_layout,
                payload: &payload,
                tail_pages: node.tail_pages as u32,
                prefill_saved_ns: node.prefill_saved_ns,
            })?;
            self.parked.remove(&key);
            self.spill_stalled_at = None;
            if let Some(mnode) = self.memory.index_mut().node_mut(&key) {
                mnode.location.durable = true;
            }
            if let Some(unode) = self.unified.node_mut(&key) {
                unode.location = true;
            }
            return Ok(true);
        }

        let page_rec = if node.location.replication.pages {
            self.memory.layout().page_share(0) as usize
        } else {
            self.memory.layout().page_record_bytes as usize
        };
        let mut pages_payload = vec![0u8; node.tail_pages * page_rec];
        for (i, &slot) in node.location.pages.iter().enumerate() {
            let src = unsafe { self.memory.pool().slot_slice(slot) };
            pages_payload[i * page_rec..(i + 1) * page_rec].copy_from_slice(&src[..page_rec]);
        }
        let row_bytes = if node.location.replication.row {
            self.memory.layout().row_share(0) as usize
        } else {
            self.memory.layout().row_record_bytes as usize
        };
        let mut row_payload = vec![0u8; row_bytes];
        if let Some(row_slots) = &node.location.row {
            let slot_bytes = self.memory.pool().page_bytes();
            for (i, &slot) in row_slots.iter().enumerate() {
                let start = i * slot_bytes;
                if start >= row_bytes {
                    break;
                }
                let src = unsafe { self.memory.pool().slot_slice(slot) };
                let take = (row_bytes - start).min(slot_bytes);
                row_payload[start..start + take].copy_from_slice(&src[..take]);
            }
        }
        self.disk.write_from_raw(RawWriteSpec {
            key,
            parent,
            bucket: node.bucket,
            role: node.location.capture_role,
            pages_payload: &pages_payload,
            tail_pages: node.tail_pages as u32,
            row_payload: Some(&row_payload),
            replication: node.location.replication,
            prefill_saved_ns: node.prefill_saved_ns,
        })?;
        self.parked.remove(&key);
        self.spill_stalled_at = None;
        if let Some(mnode) = self.memory.index_mut().node_mut(&key) {
            mnode.location.durable = true;
        }
        if let Some(unode) = self.unified.node_mut(&key) {
            unode.location = true;
        }
        Ok(true)
    }

    fn flush_parked(&mut self, max_count: usize, allow_colder_eviction: bool) -> Result<usize> {
        // Spill ancestors before descendants so parent links commit cleanly on disk!
        let mut keys: Vec<PrefixKey> = self.parked.iter().copied().collect();
        keys.sort_by_key(|k| k.consumed_tokens);
        let mut spilled = 0usize;
        for key in keys {
            if spilled >= max_count {
                break;
            }
            if self.spill_key(key, allow_colder_eviction)? {
                spilled += 1;
            }
        }
        Ok(spilled)
    }

    /// Audit the strict memory-is-subset-of-disk invariant (pages AND rows):
    /// every durable record in `memory` MUST exist in `disk` (or be in `stale`),
    /// every durable record holding a row in `memory` MUST still hold a row on `disk`,
    /// and non-durable records must be tracked in either `parked` or `dram_only`.
    pub fn verify_subset_invariant(&self) -> Result<()> {
        for node in self.memory.index().nodes() {
            let k = node.key;
            if self.stale.contains(&k) {
                continue;
            }
            if node.location.durable {
                let Some(dnode) = self.disk.index().node(&k) else {
                    return Err(Error::state(
                        "memory-is-subset-of-disk violated: durable DRAM key missing from disk",
                    ));
                };
                if node.location.has_row() && !dnode.row {
                    return Err(Error::state(
                        "memory-is-subset-of-disk violated: durable DRAM row survives disk compaction",
                    ));
                }
            } else if !self.parked.contains(&k) && !self.dram_only.contains(&k) {
                return Err(Error::state(
                    "untracked non-durable DRAM record (neither parked nor dram_only)",
                ));
            }
        }
        Ok(())
    }

    /// Full multi-tier audit: verifies L1 `MemoryStore` slab conservation, L2 `DiskStore`
    /// budget/file integrity, strict memory-is-subset-of-disk invariant, and unified index
    /// coherence with `parked`/`dram_only` state sets.
    pub fn verify_invariants(&self) -> Result<()> {
        self.memory.verify_invariants()?;
        self.disk.verify_invariants()?;
        self.verify_subset_invariant()?;
        for k in &self.parked {
            if self.dram_only.contains(k) {
                return Err(Error::state(
                    "CompositeStore invariant violated: key simultaneously parked and dram_only",
                ));
            }
            if !self.memory.index().contains(k) || !self.unified.contains(k) {
                return Err(Error::state(
                    "CompositeStore invariant violated: parked key missing from memory or unified index",
                ));
            }
        }
        for k in &self.dram_only {
            if !self.memory.index().contains(k) || !self.unified.contains(k) {
                return Err(Error::state(
                    "CompositeStore invariant violated: dram_only key missing from memory or unified index",
                ));
            }
        }
        for node in self.unified.nodes() {
            if let Some(p) = node.parent
                && !self.unified.contains(&p)
            {
                return Err(Error::state(
                    "CompositeStore invariant violated: dangling parent key in unified index",
                ));
            }
            if node.location && !self.disk.index().contains(&node.key) {
                return Err(Error::state(
                    "CompositeStore invariant violated: unified durable key missing from disk",
                ));
            }
        }
        Ok(())
    }
}

impl HostStore for CompositeStore {
    fn lookup(&mut self, history: &dyn History, resident: u64, before: u64) -> Option<HostHit> {
        self.stats.lookups += 1;
        let stale = &self.stale;
        let memory = &self.memory;
        let disk = &self.disk;
        let dram_ok = |key: &PrefixKey, need_row: bool| {
            !stale.contains(key)
                && memory
                    .index()
                    .node(key)
                    .is_some_and(|n| n.ready && (!need_row || n.location.has_row()))
        };
        let chain = self.unified.lookup_below_with(
            history,
            resident,
            before,
            |node, want_row| {
                dram_ok(&node.key, want_row)
                    || disk
                        .index()
                        .node(&node.key)
                        .is_some_and(|d| d.ready && (!want_row || d.row))
            },
        )?;
        let all_in_dram = chain.nodes.iter().enumerate().all(|(i, k)| {
            let need_row = i + 1 == chain.nodes.len();
            self.is_resident_in_dram(k, need_row)
        });
        let bytes = self.disk.layout().record_bytes(chain.pages as u64);
        let (tier, rate) = if all_in_dram {
            (Tier::Memory, self.memory.inbound_rate.get())
        } else {
            (Tier::Disk, self.disk.inbound_rate.get())
        };
        self.stats.hits += 1;
        self.stats.reused_tokens += chain.consumed_tokens - resident;
        Some(HostHit {
            key: chain.key,
            consumed_tokens: chain.consumed_tokens,
            resident_tokens: resident,
            pages: chain.pages,
            bytes,
            tier,
            estimated_seconds: bytes as f64 / rate,
            chain,
        })
    }

    fn can_retry_slabs(&self, _checkpoint: &PublishedCheckpoint) -> bool {
        if self.disk.in_backoff() {
            return false;
        }
        if let Some(stalled) = self.spill_stalled_at
            && stalled == self.current_stall_key()
        {
            return false;
        }
        true
    }

    fn store(&mut self, cp: &PublishedCheckpoint) -> Result<StoreOutcome> {
        if self.unified.contains(&cp.key) {
            return Ok(StoreOutcome::Present);
        }
        for &anc in &cp.ancestors {
            self.register_fork_vote(anc, cp.key);
        }
        let parent = cp.ancestors.iter().copied().find(|a| self.unified.contains(a));
        let first_page = parent.map_or(0, |p| p.consumed_tokens / self.disk.layout().page_tokens);
        let tail_slice = parent
            .and_then(|p| cp.tail_below(&p, self.disk.layout().page_tokens))
            .unwrap_or(&cp.chain_pages);
        let tail_pages = tail_slice.len();

        let outcome = self.memory.store_flat_delta(cp, first_page, tail_slice, false)?;
        self.memory.poll(&mut self.pending_events)?;
        if outcome == StoreOutcome::Queued {
            self.unified.insert(
                cp.key,
                parent,
                cp.bucket,
                tail_pages,
                true,
                true,
                false,
            )?;
            let profitable = self.is_spill_profitable(tail_pages, cp.prefill_saved_ns);
            if profitable {
                self.parked.insert(cp.key);
                self.spill_stalled_at = None;
                let _ = self.flush_parked(4, false);
            } else {
                self.dram_only.insert(cp.key);
                self.stats.spill_skipped_unprofitable += 1;
            }
        } else if outcome == StoreOutcome::Oversize {
            // Stream directly to disk when record exceeds DRAM capacity.
            let disk_out = self.disk.store(cp)?;
            self.disk.poll(&mut self.pending_events)?;
            if disk_out == StoreOutcome::Queued {
                let disk_parent = cp
                    .ancestors
                    .iter()
                    .copied()
                    .find(|a| self.disk.index().contains(a));
                let _ = self.unified.insert(
                    cp.key,
                    disk_parent,
                    cp.bucket,
                    tail_pages,
                    true,
                    true,
                    true,
                );
            }
            return Ok(disk_out);
        }
        Ok(outcome)
    }

    fn reused(&mut self, key: PrefixKey) {
        self.unified.touch_ancestors(&key);
        self.memory.reused(key);
        self.disk.reused(key);
    }

    fn fetch(&mut self, hit: HostHit, ticket: InboundTicket) -> Result<()> {
        // Mixed-chain fetch: upload DRAM-resident nodes directly from RAM slabs and
        // read missing nodes from DiskStore (promoting raw nodes into DRAM if room exists).
        let t0 = Instant::now();
        let mut total_bytes = 0u64;
        let mut page_cursor = 0usize;
        let mut used_disk = false;

        for (idx, &node_key) in hit.chain.nodes.iter().enumerate() {
            let is_last = idx + 1 == hit.chain.nodes.len();
            let node_pages = self
                .unified
                .node(&node_key)
                .ok_or_else(|| Error::not_found("missing composite chain node"))?
                .tail_pages;
            let skip = if idx == 0 { hit.chain.skip_pages } else { 0 };
            let take = node_pages.saturating_sub(skip);
            let dst_pages = &ticket.pages[page_cursor..page_cursor + take];
            page_cursor += take;
            let dst_row = is_last.then_some(ticket.slot);

            if self.is_resident_in_dram(&node_key, is_last) {
                total_bytes += self
                    .memory
                    .copy_in_node(node_key, skip, dst_pages, dst_row)?;
            } else {
                used_disk = true;
                total_bytes += self
                    .disk
                    .fetch_single_node(node_key, skip, dst_pages, dst_row)?;
                // Opportunistically promote uncached raw disk node into DRAM slabs if space allows.
                if let Some(dnode) = self.disk.index().node(&node_key).cloned()
                    && dnode.location.header.packed.is_none()
                    && let Ok((pages_data, row_data)) = read_raw_pages_range(
                        &dnode.location.path,
                        &dnode.location.header,
                        0,
                        dnode.location.header.tail_pages,
                        dnode.row,
                    )
                {
                    let _ = self.memory.promote_raw_node(
                        node_key,
                        dnode.bucket,
                        dnode.location.header.capture_role(),
                        &pages_data,
                        dnode.tail_pages,
                        row_data.as_deref(),
                        dnode.location.header.replication(),
                    );
                }
            }
        }
        let elapsed = t0.elapsed();
        if used_disk {
            self.disk.inbound_rate.observe(total_bytes, elapsed);
        } else {
            self.memory.inbound_rate.observe(total_bytes, elapsed);
        }
        self.unified.touch_ancestors(&hit.key);
        self.stats.fetched += 1;
        self.stats.bytes_in += total_bytes;
        self.pending_events.push(StoreEvent::Fetched {
            key: hit.key,
            result: Ok(total_bytes),
        });
        Ok(())
    }

    fn poll(&mut self, events: &mut Vec<StoreEvent>) -> Result<()> {
        let _ = self.flush_parked(4, false);
        let expired = self.disk.sweep_expiry_tracking(SystemTime::now(), false);
        self.invalidate_disk_evictions(&expired);
        self.memory.poll(events)?;
        self.disk.poll(events)?;
        events.append(&mut self.pending_events);
        Ok(())
    }

    fn stats(&self) -> StoreStats {
        let m = self.memory.stats();
        let d = self.disk.stats();
        StoreStats {
            lookups: self.stats.lookups,
            hits: self.stats.hits,
            reused_tokens: self.stats.reused_tokens,
            stored: m.stored + d.stored,
            fetched: self.stats.fetched,
            fetch_failed: m.fetch_failed + d.fetch_failed,
            bytes_out: m.bytes_out + d.bytes_out,
            bytes_in: self.stats.bytes_in,
            memory_records: m.memory_records,
            slots_used: m.slots_used,
            slots_total: m.slots_total,
            disk_records: d.disk_records,
            disk_bytes: d.disk_bytes,
            parked_records: self.parked.len(),
            dram_only_records: self.dram_only.len(),
            spill_skipped_unprofitable: self.stats.spill_skipped_unprofitable,
            disk_windows_read: d.disk_windows_read,
            coalesced_windows: d.coalesced_windows,
            outbound_rate: m.outbound_rate,
            inbound_rate: m.inbound_rate,
            active_inbound_rate: m.active_inbound_rate,
            disk_write_backoff: d.disk_write_backoff,
        }
    }

    fn on_compacted(&mut self, heir: PrefixKey, evicted: PrefixKey) {
        self.record_compacted_lineage(heir, evicted);
    }

    fn verify_invariants(&self) -> Result<()> {
        CompositeStore::verify_invariants(self)
    }

    fn close(&mut self) -> Result<()> {
        if !self.drain_on_shutdown.is_zero() {
            let deadline = Instant::now() + self.drain_on_shutdown;
            while !self.parked.is_empty() && Instant::now() < deadline {
                if self.flush_parked(8, true)? == 0 {
                    break;
                }
            }
        }
        self.memory.close()?;
        self.disk.close()?;
        Ok(())
    }
}
