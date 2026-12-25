// SPDX-License-Identifier: Apache-2.0

//! Distributed multi-rank transfer framing, formal async transfer pipeline,
//! multi-rank completion barrier, and export chain headroom verification.
//!
//! Salvaged and generalized from Hyperflare's `selene/src/shared/slice.rs`,
//! `selene/src/pool/engine/coverage.rs`, `helios/src/scheduler/sharing.rs`,
//! `selene/src/pool/pins.rs`, `specs/AsyncTransfer.tla`, and
//! `specs/OffloadTransfer.tla`:
//! - [`SliceLayout`]: Single source of truth for per-rank gather/scatter, disjoint
//!   rank writes, and per-rank/whole-window `xxh3` checksums.
//! - [`WindowCoverage`]: Strict ordinal window-coverage validator enforcing exact
//!   page ranges, row-riding-last-window / row-only tail windows, and packed units.
//! - [`AsyncTransferPipeline`]: Formal bounded-depth async I/O + H2D DMA + D2H
//!   capture state machine with bounce-slot conservation, background caps, epoch
//!   cancellation, faulted-DMA ownership retention, and `verify_invariants()`.
//! - [`MultiRankBarrier`]: Formal multi-rank transfer window aggregator ensuring
//!   partial-acceptance refusal propagation, per-rank window ordering, and exact
//!   single-reply finality.
//! - [`ExportChain`] & [`export_fits`]: Read-only headroom check and trimmed export
//!   chain builder for cross-instance / pooled prefix-cache sharing.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::ops::{ControlFlow, Deref, DerefMut};

use crate::cache::{PrefixCheckpointCache, ReclaimStep};
use crate::codec::{PackedLayout, PackedUnit, xxh3};
use crate::geometry::{Layout, padded_bytes};
use crate::reservation::AliasedPagePool;
use crate::types::{CheckpointId, Error, PageId, PrefixKey, Result, StateSlotId};

// ============================================================================
// 1. Multi-Rank Window SliceLayout (selene/src/shared/slice.rs)
// ============================================================================

/// Where one rank's bytes lie inside a whole page record and a whole row record.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RankSlice {
    pub page_offset: u64,
    pub page_len: u64,
    pub row_offset: u64,
    pub row_len: u64,
}

/// Transfer `xxh3` checksums for one rank's slices (or a whole window).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SliceSums {
    pub pages: Vec<u64>,
    pub row: Option<u64>,
}

/// Arithmetic for gathering, scattering, and checksumming per-rank slices of
/// multi-rank transfer windows.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SliceLayout {
    ranks: Vec<RankSlice>,
    page_record: u64,
    row_record: u64,
}

impl SliceLayout {
    pub fn from_layout(layout: &Layout) -> Result<Self> {
        if layout.ranks.is_empty() {
            return Err(Error::invalid("slice layout requires at least one rank"));
        }
        let mut page = 0u64;
        let mut row = 0u64;
        let mut ranks = Vec::with_capacity(layout.ranks.len());
        for rank in &layout.ranks {
            let page_len = rank.plane_bytes.iter().try_fold(0u64, |acc, &b| {
                let p =
                    padded_bytes(b).ok_or_else(|| Error::invalid("plane padded byte overflow"))?;
                acc.checked_add(p)
                    .ok_or_else(|| Error::invalid("page padded byte overflow"))
            })?;
            let row_len = padded_bytes(rank.row_bytes)
                .ok_or_else(|| Error::invalid("row padded byte overflow"))?;
            if page_len == 0 || row_len == 0 {
                return Err(Error::invalid("a rank has an empty plane or row"));
            }
            ranks.push(RankSlice {
                page_offset: page,
                page_len,
                row_offset: row,
                row_len,
            });
            page = page
                .checked_add(page_len)
                .ok_or_else(|| Error::invalid("page record size overflow"))?;
            row = row
                .checked_add(row_len)
                .ok_or_else(|| Error::invalid("row record size overflow"))?;
        }
        if page != layout.page_record_bytes || row != layout.row_record_bytes {
            return Err(Error::invalid(
                "layout record sizes disagree with rank slice totals",
            ));
        }
        Ok(Self {
            ranks,
            page_record: page,
            row_record: row,
        })
    }

    /// Collapse all ranks into a single whole-record slice.
    pub fn whole(&self) -> Self {
        Self {
            ranks: vec![RankSlice {
                page_offset: 0,
                page_len: self.page_record,
                row_offset: 0,
                row_len: self.row_record,
            }],
            page_record: self.page_record,
            row_record: self.row_record,
        }
    }

    pub fn world(&self) -> usize {
        self.ranks.len()
    }

    pub fn rank(&self, rank: usize) -> &RankSlice {
        &self.ranks[rank]
    }

    pub fn page_record_bytes(&self) -> u64 {
        self.page_record
    }

    pub fn row_record_bytes(&self) -> u64 {
        self.row_record
    }

    pub fn window_bytes(&self, pages: u32, row: bool) -> u64 {
        u64::from(pages) * self.page_record + if row { self.row_record } else { 0 }
    }

    pub fn slice_bytes(&self, rank: usize, pages: u32, row: bool) -> u64 {
        let r = &self.ranks[rank];
        u64::from(pages) * r.page_len + if row { r.row_len } else { 0 }
    }

    pub fn page_at(&self, rank: usize, page: u32) -> u64 {
        u64::from(page) * self.page_record + self.ranks[rank].page_offset
    }

    pub fn row_at(&self, rank: usize, pages: u32) -> u64 {
        u64::from(pages) * self.page_record + self.ranks[rank].row_offset
    }

    fn check(&self, rank: usize, window: usize, pages: u32, row: bool) -> Result<()> {
        if rank >= self.ranks.len() {
            return Err(Error::invalid("rank index out of range"));
        }
        if window as u64 != self.window_bytes(pages, row) {
            return Err(Error::invalid("window length disagrees with page/row count"));
        }
        Ok(())
    }

    /// Gather `rank`'s strided slices out of `window` into packed `out`.
    pub fn gather(
        &self,
        rank: usize,
        window: &[u8],
        pages: u32,
        row: bool,
        out: &mut [u8],
    ) -> Result<()> {
        self.check(rank, window.len(), pages, row)?;
        if out.len() as u64 != self.slice_bytes(rank, pages, row) {
            return Err(Error::invalid("packed slice output length mismatch"));
        }
        let r = &self.ranks[rank];
        let mut at = 0usize;
        for page in 0..pages {
            let from = self.page_at(rank, page) as usize;
            let len = r.page_len as usize;
            out[at..at + len].copy_from_slice(&window[from..from + len]);
            at += len;
        }
        if row {
            let from = self.row_at(rank, pages) as usize;
            let len = r.row_len as usize;
            out[at..].copy_from_slice(&window[from..from + len]);
        }
        Ok(())
    }

    /// Scatter packed rank bytes back into `rank`'s slices of `window`.
    pub fn scatter(
        &self,
        rank: usize,
        window: &mut [u8],
        pages: u32,
        row: bool,
        packed: &[u8],
    ) -> Result<()> {
        self.check(rank, window.len(), pages, row)?;
        if packed.len() as u64 != self.slice_bytes(rank, pages, row) {
            return Err(Error::invalid("packed slice input length mismatch"));
        }
        let r = &self.ranks[rank];
        let mut at = 0usize;
        for page in 0..pages {
            let to = self.page_at(rank, page) as usize;
            let len = r.page_len as usize;
            window[to..to + len].copy_from_slice(&packed[at..at + len]);
            at += len;
        }
        if row {
            let to = self.row_at(rank, pages) as usize;
            let len = r.row_len as usize;
            window[to..to + len].copy_from_slice(&packed[at..]);
        }
        Ok(())
    }

    /// Write packed bytes into `rank`'s disjoint slices of a shared window buffer
    /// without forming a `&mut` reference over other ranks' slices.
    ///
    /// # Safety
    /// `window` must point to `window_len` writable bytes valid for this call, and no
    /// other thread may concurrently access rank `rank`'s slices.
    pub unsafe fn scatter_disjoint(
        &self,
        rank: usize,
        window: *mut u8,
        window_len: usize,
        pages: u32,
        row: bool,
        packed: &[u8],
    ) -> Result<()> {
        self.check(rank, window_len, pages, row)?;
        if packed.len() as u64 != self.slice_bytes(rank, pages, row) {
            return Err(Error::invalid("packed slice input length mismatch"));
        }
        let r = &self.ranks[rank];
        let mut at = 0usize;
        for page in 0..pages {
            let to = self.page_at(rank, page) as usize;
            let len = r.page_len as usize;
            unsafe {
                std::ptr::copy_nonoverlapping(packed.as_ptr().add(at), window.add(to), len);
            }
            at += len;
        }
        if row {
            let to = self.row_at(rank, pages) as usize;
            let len = r.row_len as usize;
            unsafe {
                std::ptr::copy_nonoverlapping(packed.as_ptr().add(at), window.add(to), len);
            }
        }
        Ok(())
    }

    pub fn page_sum(&self, rank: usize, window: &[u8], page: u32) -> u64 {
        let from = self.page_at(rank, page) as usize;
        xxh3(&window[from..from + self.ranks[rank].page_len as usize])
    }

    pub fn row_sum(&self, rank: usize, window: &[u8], pages: u32) -> u64 {
        let from = self.row_at(rank, pages) as usize;
        xxh3(&window[from..from + self.ranks[rank].row_len as usize])
    }

    pub fn slice_sums(
        &self,
        rank: usize,
        window: &[u8],
        pages: u32,
        row: bool,
    ) -> Result<SliceSums> {
        self.check(rank, window.len(), pages, row)?;
        Ok(SliceSums {
            pages: (0..pages).map(|p| self.page_sum(rank, window, p)).collect(),
            row: row.then(|| self.row_sum(rank, window, pages)),
        })
    }

    pub fn packed_sums(
        &self,
        rank: usize,
        packed: &[u8],
        pages: u32,
        row: bool,
    ) -> Result<SliceSums> {
        let mine = self.rank(rank);
        if packed.len() as u64 != self.slice_bytes(rank, pages, row) {
            return Err(Error::invalid("packed slice buffer length mismatch"));
        }
        let stride = mine.page_len as usize;
        Ok(SliceSums {
            pages: (0..pages as usize)
                .map(|p| xxh3(&packed[p * stride..(p + 1) * stride]))
                .collect(),
            row: row.then(|| xxh3(&packed[pages as usize * stride..])),
        })
    }

    pub fn whole_sums(&self, window: &[u8], pages: u32, row: bool) -> Result<SliceSums> {
        if window.len() as u64 != self.window_bytes(pages, row) {
            return Err(Error::invalid("window length mismatch"));
        }
        let page = self.page_record as usize;
        Ok(SliceSums {
            pages: (0..pages as usize)
                .map(|p| xxh3(&window[p * page..(p + 1) * page]))
                .collect(),
            row: row.then(|| xxh3(&window[pages as usize * page..])),
        })
    }
}

// ============================================================================
// 2. Strict Transfer WindowCoverage Validator (selene/src/pool/engine/coverage.rs)
// ============================================================================

/// One expected record slice inside a multi-record streaming claim/export.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExpectedRecord {
    pub key: PrefixKey,
    pub first_page: u32,
    pub pages: u32,
    pub row: bool,
}

/// Wire descriptor of one ordered transfer window.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct WindowSpec {
    pub index: u32,
    pub record: u32,
    pub first_page: u32,
    pub page_count: u32,
    pub row: bool,
    pub length: u64,
    pub packed_units: Option<Vec<PackedUnit>>,
}

/// Verifies exact ordinal window coverage over a sequence of expected records:
/// - strict ordinal window numbering (`0, 1, 2, ...`)
/// - contiguous page extension within the active record
/// - row allowed only in the window completing the final record's pages or in a
///   dedicated row-only window immediately following them
/// - exact byte length and pinned packed-unit agreement
pub struct WindowCoverage {
    expected: Vec<ExpectedRecord>,
    packed: Vec<Option<PackedLayout>>,
    channel_rank: Option<u32>,
    outbound: bool,
    taken: Vec<u32>,
    cursor: usize,
    windows: u32,
}

impl WindowCoverage {
    pub fn new(expected: Vec<ExpectedRecord>) -> Self {
        let n = expected.len();
        Self {
            packed: vec![None; n],
            channel_rank: None,
            outbound: false,
            taken: vec![0; n],
            expected,
            cursor: 0,
            windows: 0,
        }
    }

    pub fn with_channel_rank(mut self, rank: u32, outbound: bool) -> Self {
        self.channel_rank = Some(rank);
        self.outbound = outbound;
        self
    }

    pub fn set_packed_layout(&mut self, record: usize, layout: PackedLayout) -> Result<()> {
        let slot = self
            .packed
            .get_mut(record)
            .ok_or_else(|| Error::invalid("packed layout record index out of range"))?;
        *slot = Some(layout);
        Ok(())
    }

    pub fn complete(&self) -> bool {
        self.cursor == self.expected.len()
    }

    pub fn windows_accepted(&self) -> u32 {
        self.windows
    }

    fn pinned_units(&self, spec: &WindowSpec) -> Option<Vec<PackedUnit>> {
        let r = spec.record as usize;
        let layout = self.packed.get(r)?.as_ref()?;
        let first = if spec.page_count == 0 && spec.row {
            layout.page_count()
        } else {
            spec.first_page.checked_sub(self.expected[r].first_page)? as usize
        };
        Some(
            layout
                .units(first, spec.page_count as usize, spec.row)?
                .iter()
                .filter(|u| {
                    self.channel_rank.is_none_or(|rk| {
                        rk == u.stored_rank || (!self.outbound && u.replicas.contains(&rk))
                    })
                })
                .cloned()
                .collect(),
        )
    }

    /// Accept `spec` as the next window and return the claim-order index of its first page.
    pub fn accept(&mut self, spec: &WindowSpec, page_bytes: u64, row_bytes: u64) -> Result<u64> {
        if spec.index != self.windows {
            return Err(Error::state(format!(
                "window {} out of order or repeated (expected {})",
                spec.index, self.windows
            )));
        }
        let record = spec.record as usize;
        if self.cursor >= self.expected.len() || record != self.cursor {
            return Err(Error::state(format!(
                "window {} names record {record}, expected {}",
                spec.index, self.cursor
            )));
        }
        let expected = &self.expected[record];
        let taken = self.taken[record];
        let last = record + 1 == self.expected.len();
        let remaining = expected.pages - taken;
        let row_alone = spec.page_count == 0 && spec.row && last && expected.row && remaining == 0;
        if (!row_alone && spec.first_page != expected.first_page + taken)
            || spec.page_count > remaining
            || (spec.page_count == 0 && !row_alone)
        {
            return Err(Error::state(format!(
                "window {} does not extend coverage contiguously",
                spec.index
            )));
        }
        let completes = spec.page_count == remaining;
        if spec.row && !(last && completes && expected.row) {
            return Err(Error::state(format!(
                "window {} carries row outside final record completion",
                spec.index
            )));
        }
        let row = if spec.row { row_bytes } else { 0 };
        let length = match (&self.packed[record], &spec.packed_units) {
            (None, None) => u64::from(spec.page_count) * page_bytes + row,
            (Some(_), Some(units_wire)) => {
                let pinned = self
                    .pinned_units(spec)
                    .ok_or_else(|| Error::state("window outside pinned packed layout"))?;
                if &pinned != units_wire {
                    return Err(Error::state("window packed units differ from pinned layout"));
                }
                pinned.iter().map(|u| u.stored_length).sum()
            }
            _ => {
                return Err(Error::state(
                    "window packed representation disagrees with pinned layout",
                ));
            }
        };
        if spec.length != length {
            return Err(Error::state(format!(
                "window {} byte length {} disagrees with expected {length}",
                spec.index, spec.length
            )));
        }
        let before: u64 = self.expected[..record]
            .iter()
            .map(|r| u64::from(r.pages))
            .sum();
        self.taken[record] += spec.page_count;
        if completes && (!(last && expected.row) || spec.row) {
            self.cursor += 1;
        }
        self.windows += 1;
        Ok(before + u64::from(taken))
    }
}

// ============================================================================
// 3. Formal AsyncTransfer Pipeline (specs/AsyncTransfer.tla)
// ============================================================================

/// Lifecycle phase of [`AsyncTransferPipeline`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum TransferPhase {
    #[default]
    Idle,
    Running,
    Draining,
    Stopped,
    FailedDrain,
}

/// Depth and bounce-buffer limits for [`AsyncTransferPipeline`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AsyncTransferLimits {
    pub max_total_io: usize,
    pub max_bg_io: usize,
    pub max_total_dma: usize,
    pub max_bg_dma: usize,
    pub max_d2h: usize,
    pub bounce_slots: usize,
    pub max_queue: usize,
}

impl AsyncTransferLimits {
    pub fn min_demand_bounce(&self) -> usize {
        if self.bounce_slots >= 4 {
            self.bounce_slots / 2
        } else {
            1.min(self.bounce_slots)
        }
    }

    pub fn max_bg_bounce(&self) -> usize {
        let min_dem = self.min_demand_bounce();
        if self.bounce_slots <= min_dem {
            0
        } else {
            (self.bounce_slots - min_dem).min(self.max_bg_io)
        }
    }
}

/// Formal state machine enforcing every invariant of `specs/AsyncTransfer.tla`:
/// - `NoUnmapWhileInflight`
/// - `FailedDrainRetainsResources`
/// - `StoppedHasZeroInflight` & `IdleHasZeroInflight`
/// - `BoundedHardwareDepth`
/// - `BounceSlotConservation` & `BgBounceBounded`
/// - `FaultedDmaRetainsOwnership` & `HwSignaledFaultedSafe`
/// - `UnflushedIoBounded`
#[derive(Clone, Debug)]
pub struct AsyncTransferPipeline {
    limits: AsyncTransferLimits,
    phase: TransferPhase,
    active_epoch: u64,
    q_io: usize,
    q_dma: usize,
    q_d2h: usize,
    in_dem_io: usize,
    in_bg_io: usize,
    in_dem_dma: usize,
    in_bg_dma: usize,
    in_d2h: usize,
    b_in_io: usize,
    b_q_dma: usize,
    b_in_dma: usize,
    bg_b_in_io: usize,
    bg_b_q_dma: usize,
    bg_b_in_dma: usize,
    free_bounce: usize,
    unflushed_io: usize,
    faulted_dma: usize,
    hw_signaled_faulted: usize,
    faulted_d2h: usize,
    hw_signaled_faulted_d2h: usize,
}

impl AsyncTransferPipeline {
    pub fn new(limits: AsyncTransferLimits) -> Result<Self> {
        if limits.max_bg_io > limits.max_total_io || limits.max_bg_dma > limits.max_total_dma {
            return Err(Error::invalid(
                "background async transfer limits cannot exceed total limits",
            ));
        }
        Ok(Self {
            free_bounce: limits.bounce_slots,
            limits,
            phase: TransferPhase::Idle,
            active_epoch: 0,
            q_io: 0,
            q_dma: 0,
            q_d2h: 0,
            in_dem_io: 0,
            in_bg_io: 0,
            in_dem_dma: 0,
            in_bg_dma: 0,
            in_d2h: 0,
            b_in_io: 0,
            b_q_dma: 0,
            b_in_dma: 0,
            bg_b_in_io: 0,
            bg_b_q_dma: 0,
            bg_b_in_dma: 0,
            unflushed_io: 0,
            faulted_dma: 0,
            hw_signaled_faulted: 0,
            faulted_d2h: 0,
            hw_signaled_faulted_d2h: 0,
        })
    }

    pub fn phase(&self) -> TransferPhase {
        self.phase
    }

    pub fn active_epoch(&self) -> u64 {
        self.active_epoch
    }

    pub fn free_bounce(&self) -> usize {
        self.free_bounce
    }

    /// `CanReleaseFor(st)` from `specs/AsyncTransfer.tla`: host/device buffers may be
    /// unmapped ONLY when `phase` is `Idle` or `Stopped` AND zero hardware ops remain in flight.
    pub fn can_release(&self) -> bool {
        matches!(self.phase, TransferPhase::Idle | TransferPhase::Stopped)
            && self.in_dem_io == 0
            && self.in_bg_io == 0
            && self.in_dem_dma == 0
            && self.in_bg_dma == 0
            && self.in_d2h == 0
    }

    pub fn start(&mut self) -> Result<()> {
        if self.phase != TransferPhase::Idle {
            return Err(Error::state("pipeline can only start from Idle"));
        }
        self.phase = TransferPhase::Running;
        Ok(())
    }

    pub fn enqueue_io(&mut self) -> Result<()> {
        self.check_enqueue()?;
        self.q_io += 1;
        Ok(())
    }

    pub fn enqueue_dma(&mut self) -> Result<()> {
        self.check_enqueue()?;
        self.q_dma += 1;
        Ok(())
    }

    pub fn enqueue_d2h(&mut self) -> Result<()> {
        self.check_enqueue()?;
        self.q_d2h += 1;
        Ok(())
    }

    fn check_enqueue(&self) -> Result<()> {
        if self.phase != TransferPhase::Running {
            return Err(Error::state("cannot enqueue while pipeline is not Running"));
        }
        if self.q_io + self.q_dma + self.q_d2h >= self.limits.max_queue {
            return Err(Error::capacity("async transfer queue full"));
        }
        Ok(())
    }

    /// Advance the cancellation epoch and drop queued (not yet dispatched) background ops,
    /// returning their queued bounce slots to `free_bounce`.
    pub fn cancel_epoch(
        &mut self,
        drop_io: usize,
        drop_dma: usize,
        drop_d2h: usize,
        return_bg_bounce: usize,
    ) -> Result<u64> {
        if self.phase != TransferPhase::Running {
            return Err(Error::state("cancel_epoch requires Running phase"));
        }
        if drop_io > self.q_io
            || drop_dma > self.q_dma
            || drop_d2h > self.q_d2h
            || return_bg_bounce > self.bg_b_q_dma
            || return_bg_bounce > drop_dma
            || (self.b_q_dma - return_bg_bounce) > (self.q_dma - drop_dma)
        {
            return Err(Error::invalid("invalid cancel_epoch drop counts"));
        }
        self.active_epoch += 1;
        self.q_io -= drop_io;
        self.q_dma -= drop_dma;
        self.q_d2h -= drop_d2h;
        self.b_q_dma -= return_bg_bounce;
        self.bg_b_q_dma -= return_bg_bounce;
        self.free_bounce += return_bg_bounce;
        Ok(self.active_epoch)
    }

    pub fn dispatch_io(&mut self, is_bg: bool, take_bounce: bool) -> Result<()> {
        if self.phase != TransferPhase::Running || self.q_io == 0 {
            return Err(Error::state("no queued I/O or pipeline not Running"));
        }
        if self.in_dem_io + self.in_bg_io >= self.limits.max_total_io {
            return Err(Error::capacity("total I/O depth reached"));
        }
        if is_bg && self.in_bg_io >= self.limits.max_bg_io {
            return Err(Error::capacity("background I/O depth reached"));
        }
        let b = usize::from(take_bounce);
        if b > self.free_bounce {
            return Err(Error::capacity("no free bounce slot"));
        }
        if is_bg
            && take_bounce
            && (self.bg_b_in_io + self.bg_b_q_dma + self.bg_b_in_dma) >= self.limits.max_bg_bounce()
        {
            return Err(Error::capacity("background bounce slot cap reached"));
        }
        self.q_io -= 1;
        if is_bg {
            self.in_bg_io += 1;
            self.bg_b_in_io += b;
        } else {
            self.in_dem_io += 1;
        }
        self.b_in_io += b;
        self.free_bounce -= b;
        self.unflushed_io += 1;
        Ok(())
    }

    pub fn flush_io(&mut self, count: usize) -> Result<()> {
        if !matches!(self.phase, TransferPhase::Running | TransferPhase::Draining)
            || count == 0
            || count > self.unflushed_io
        {
            return Err(Error::state("invalid flush_io count or phase"));
        }
        self.unflushed_io -= count;
        Ok(())
    }

    pub fn complete_io(
        &mut self,
        is_bg: bool,
        promote_dma: bool,
        has_bounce: bool,
        was_unflushed: bool,
    ) -> Result<()> {
        if !matches!(
            self.phase,
            TransferPhase::Running | TransferPhase::Draining | TransferPhase::FailedDrain
        ) {
            return Err(Error::state("invalid phase for complete_io"));
        }
        let b = usize::from(has_bounce);
        let u = usize::from(was_unflushed);
        if is_bg {
            if self.in_bg_io == 0
                || b > self.bg_b_in_io
                || (self.bg_b_in_io - b) > (self.in_bg_io - 1)
            {
                return Err(Error::state("invalid background complete_io bounce state"));
            }
        } else {
            let dem_b = self.b_in_io - self.bg_b_in_io;
            if self.in_dem_io == 0 || b > dem_b || (dem_b - b) > (self.in_dem_io - 1) {
                return Err(Error::state("invalid demand complete_io bounce state"));
            }
        }
        if u > self.unflushed_io
            || (self.unflushed_io - u) > (self.in_dem_io + self.in_bg_io - 1)
            || (was_unflushed && promote_dma)
            || (promote_dma
                && (self.phase != TransferPhase::Running
                    || self.q_dma >= self.limits.max_queue + self.limits.max_total_io))
        {
            return Err(Error::state("invalid complete_io flush/promotion state"));
        }
        if is_bg {
            self.in_bg_io -= 1;
            self.bg_b_in_io -= b;
        } else {
            self.in_dem_io -= 1;
        }
        self.b_in_io -= b;
        self.unflushed_io -= u;
        if promote_dma {
            self.q_dma += 1;
            self.b_q_dma += b;
            if is_bg {
                self.bg_b_q_dma += b;
            }
        } else {
            self.free_bounce += b;
        }
        Ok(())
    }

    pub fn dispatch_dma(&mut self, is_bg: bool, has_bounce: bool) -> Result<()> {
        if self.phase != TransferPhase::Running || self.q_dma == 0 {
            return Err(Error::state("no queued DMA or pipeline not Running"));
        }
        if self.in_dem_dma + self.in_bg_dma >= self.limits.max_total_dma {
            return Err(Error::capacity("total DMA depth reached"));
        }
        if is_bg && self.in_bg_dma >= self.limits.max_bg_dma {
            return Err(Error::capacity("background DMA depth reached"));
        }
        let b = usize::from(has_bounce);
        let avail_b = if is_bg {
            self.bg_b_q_dma
        } else {
            self.b_q_dma - self.bg_b_q_dma
        };
        if b > avail_b || (self.b_q_dma - b) > (self.q_dma - 1) {
            return Err(Error::state("queued DMA bounce mismatch"));
        }
        self.q_dma -= 1;
        if is_bg {
            self.in_bg_dma += 1;
            self.bg_b_q_dma -= b;
            self.bg_b_in_dma += b;
        } else {
            self.in_dem_dma += 1;
        }
        self.b_q_dma -= b;
        self.b_in_dma += b;
        Ok(())
    }

    pub fn mark_dma_faulted(&mut self, hw_signaled: bool) -> Result<()> {
        if !matches!(self.phase, TransferPhase::Running | TransferPhase::Draining)
            || self.faulted_dma >= self.in_dem_dma + self.in_bg_dma
        {
            return Err(Error::state("no un-faulted in-flight DMA to mark faulted"));
        }
        self.faulted_dma += 1;
        if hw_signaled {
            self.hw_signaled_faulted += 1;
        }
        Ok(())
    }

    pub fn complete_dma(
        &mut self,
        is_bg: bool,
        has_bounce: bool,
        was_faulted: bool,
        was_hw_signaled: bool,
    ) -> Result<()> {
        if !matches!(
            self.phase,
            TransferPhase::Running | TransferPhase::Draining | TransferPhase::FailedDrain
        ) {
            return Err(Error::state("invalid phase for complete_dma"));
        }
        let b = usize::from(has_bounce);
        let f = usize::from(was_faulted);
        let hw = usize::from(was_hw_signaled);
        if is_bg {
            if self.in_bg_dma == 0
                || b > self.bg_b_in_dma
                || (self.bg_b_in_dma - b) > (self.in_bg_dma - 1)
            {
                return Err(Error::state("invalid bg complete_dma bounce state"));
            }
        } else {
            let dem_b = self.b_in_dma - self.bg_b_in_dma;
            if self.in_dem_dma == 0 || b > dem_b || (dem_b - b) > (self.in_dem_dma - 1) {
                return Err(Error::state("invalid demand complete_dma bounce state"));
            }
        }
        if f > self.faulted_dma
            || (self.faulted_dma - f) > (self.in_dem_dma + self.in_bg_dma - 1)
            || hw > f
            || hw > self.hw_signaled_faulted
            || (self.hw_signaled_faulted - hw) > (self.faulted_dma - f)
        {
            return Err(Error::state("invalid complete_dma faulted state"));
        }
        if is_bg {
            self.in_bg_dma -= 1;
            self.bg_b_in_dma -= b;
        } else {
            self.in_dem_dma -= 1;
        }
        self.b_in_dma -= b;
        self.free_bounce += b;
        self.faulted_dma -= f;
        self.hw_signaled_faulted -= hw;
        Ok(())
    }

    pub fn dispatch_d2h(&mut self) -> Result<()> {
        if self.phase != TransferPhase::Running || self.q_d2h == 0 {
            return Err(Error::state("no queued D2H or pipeline not Running"));
        }
        if self.in_d2h >= self.limits.max_d2h {
            return Err(Error::capacity("D2H depth reached"));
        }
        self.q_d2h -= 1;
        self.in_d2h += 1;
        Ok(())
    }

    pub fn mark_d2h_faulted(&mut self, hw_signaled: bool) -> Result<()> {
        if !matches!(self.phase, TransferPhase::Running | TransferPhase::Draining)
            || self.faulted_d2h >= self.in_d2h
        {
            return Err(Error::state("no un-faulted in-flight D2H to mark faulted"));
        }
        self.faulted_d2h += 1;
        if hw_signaled {
            self.hw_signaled_faulted_d2h += 1;
        }
        Ok(())
    }

    pub fn complete_d2h(&mut self, was_faulted: bool, was_hw_signaled: bool) -> Result<()> {
        if !matches!(
            self.phase,
            TransferPhase::Running | TransferPhase::Draining | TransferPhase::FailedDrain
        ) || self.in_d2h == 0
        {
            return Err(Error::state("no in-flight D2H to complete"));
        }
        let f = usize::from(was_faulted);
        let hw = usize::from(was_hw_signaled);
        if f > self.faulted_d2h
            || (self.faulted_d2h - f) > (self.in_d2h - 1)
            || hw > f
            || hw > self.hw_signaled_faulted_d2h
            || (self.hw_signaled_faulted_d2h - hw) > (self.faulted_d2h - f)
        {
            return Err(Error::state("invalid complete_d2h faulted state"));
        }
        self.in_d2h -= 1;
        self.faulted_d2h -= f;
        self.hw_signaled_faulted_d2h -= hw;
        Ok(())
    }

    pub fn begin_drain(&mut self) -> Result<()> {
        match self.phase {
            TransferPhase::Idle => {
                self.phase = TransferPhase::Stopped;
                Ok(())
            }
            TransferPhase::Running => {
                self.phase = TransferPhase::Draining;
                self.q_io = 0;
                self.q_dma = 0;
                self.q_d2h = 0;
                self.free_bounce += self.b_q_dma;
                self.b_q_dma = 0;
                self.bg_b_q_dma = 0;
                Ok(())
            }
            _ => Err(Error::state("begin_drain requires Idle or Running phase")),
        }
    }

    fn all_drained(&self) -> bool {
        self.in_dem_io == 0
            && self.in_bg_io == 0
            && self.in_dem_dma == 0
            && self.in_bg_dma == 0
            && self.in_d2h == 0
            && self.unflushed_io == 0
            && self.faulted_dma == 0
            && self.hw_signaled_faulted == 0
            && self.faulted_d2h == 0
            && self.hw_signaled_faulted_d2h == 0
            && self.bg_b_in_io == 0
            && self.bg_b_q_dma == 0
            && self.bg_b_in_dma == 0
            && self.free_bounce == self.limits.bounce_slots
    }

    pub fn finish_drain_ok(&mut self) -> Result<()> {
        if self.phase != TransferPhase::Draining || !self.all_drained() {
            return Err(Error::state(
                "cannot finish drain cleanly while hardware ops remain in flight",
            ));
        }
        self.phase = TransferPhase::Stopped;
        Ok(())
    }

    pub fn finish_pause_ok(&mut self) -> Result<()> {
        if self.phase != TransferPhase::Draining || !self.all_drained() {
            return Err(Error::state(
                "cannot pause cleanly while hardware ops remain in flight",
            ));
        }
        self.phase = TransferPhase::Idle;
        Ok(())
    }

    pub fn finish_drain_fail(&mut self) -> Result<()> {
        if self.phase != TransferPhase::Draining {
            return Err(Error::state("finish_drain_fail requires Draining phase"));
        }
        self.phase = TransferPhase::FailedDrain;
        Ok(())
    }

    /// Audit ALL `specs/AsyncTransfer.tla` safety invariants.
    pub fn verify_invariants(&self) -> Result<()> {
        let inflight = self.in_dem_io + self.in_bg_io + self.in_dem_dma + self.in_bg_dma + self.in_d2h;
        if inflight > 0 && self.can_release() {
            return Err(Error::state("NoUnmapWhileInflight violated"));
        }
        if self.phase == TransferPhase::FailedDrain && self.can_release() {
            return Err(Error::state("FailedDrainRetainsResources violated"));
        }
        if matches!(self.phase, TransferPhase::Stopped | TransferPhase::Idle)
            && (!self.all_drained() || self.q_io != 0 || self.q_dma != 0 || self.q_d2h != 0)
        {
            return Err(Error::state("Stopped/IdleHasZeroInflight violated"));
        }
        if self.in_bg_io > self.limits.max_bg_io
            || self.in_bg_dma > self.limits.max_bg_dma
            || self.in_dem_io + self.in_bg_io > self.limits.max_total_io
            || self.in_dem_dma + self.in_bg_dma > self.limits.max_total_dma
            || self.in_d2h > self.limits.max_d2h
        {
            return Err(Error::state("BoundedHardwareDepth violated"));
        }
        if self.free_bounce + self.b_in_io + self.b_q_dma + self.b_in_dma != self.limits.bounce_slots
            || self.b_in_io > self.in_dem_io + self.in_bg_io
            || self.b_q_dma > self.q_dma
            || self.b_in_dma > self.in_dem_dma + self.in_bg_dma
        {
            return Err(Error::state("BounceSlotConservation violated"));
        }
        if self.bg_b_in_io > self.b_in_io
            || self.bg_b_in_io > self.in_bg_io
            || (self.b_in_io - self.bg_b_in_io) > self.in_dem_io
            || self.bg_b_q_dma > self.b_q_dma
            || self.bg_b_in_dma > self.b_in_dma
            || self.bg_b_in_dma > self.in_bg_dma
            || (self.b_in_dma - self.bg_b_in_dma) > self.in_dem_dma
            || (self.bg_b_in_io + self.bg_b_q_dma + self.bg_b_in_dma) > self.limits.max_bg_bounce()
        {
            return Err(Error::state("BgBounceBounded violated"));
        }
        if self.phase == TransferPhase::Draining
            && (self.q_io != 0
                || self.q_dma != 0
                || self.q_d2h != 0
                || self.b_q_dma != 0
                || self.bg_b_q_dma != 0)
        {
            return Err(Error::state("DrainingHasEmptyQueues violated"));
        }
        if self.faulted_dma > self.in_dem_dma + self.in_bg_dma
            || self.faulted_d2h > self.in_d2h
            || self.hw_signaled_faulted > self.faulted_dma
            || self.hw_signaled_faulted_d2h > self.faulted_d2h
            || self.unflushed_io > self.in_dem_io + self.in_bg_io
        {
            return Err(Error::state(
                "FaultedDmaRetainsOwnership/UnflushedIoBounded violated",
            ));
        }
        Ok(())
    }
}

// ============================================================================
// 4. Formal Multi-Rank OffloadTransfer Barrier (specs/OffloadTransfer.tla)
// ============================================================================

/// Terminal aggregated completion of a multi-rank transfer window.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MultiRankReply {
    pub window_id: u64,
    pub total_bytes: u64,
    pub error: Option<String>,
}

#[derive(Clone, Debug)]
struct RankWindowJob {
    accepted: BTreeSet<usize>,
    done: BTreeSet<usize>,
    first_error: Option<String>,
    total_bytes: u64,
    replied: bool,
}

/// Multi-rank offload window completion barrier matching `specs/OffloadTransfer.tla`:
/// - enforces per-rank FIFO completion across windows
/// - propagates the lowest-rank refusal on partial acceptance
/// - replies EXACTLY ONCE when every accepted rank finishes
/// - tracks exact outstanding count per rank (`OutstandingCountsAcceptedRanks`)
#[derive(Clone, Debug)]
pub struct MultiRankBarrier {
    rank_count: usize,
    windows: BTreeMap<u64, RankWindowJob>,
    outstanding: Vec<usize>,
}

impl MultiRankBarrier {
    pub fn new(rank_count: usize) -> Result<Self> {
        if rank_count == 0 {
            return Err(Error::invalid("multi-rank barrier requires at least 1 rank"));
        }
        Ok(Self {
            rank_count,
            windows: BTreeMap::new(),
            outstanding: vec![0; rank_count],
        })
    }

    /// Submit a window accepted by `accepted_ranks` (subset of `0..rank_count`).
    /// Returns `Ok(None)` immediately if no rank accepted (no reply pending), or records
    /// a pending job whose error is pre-seeded with the lowest refused rank on partial acceptance.
    pub fn submit(
        &mut self,
        window_id: u64,
        accepted_ranks: impl IntoIterator<Item = usize>,
    ) -> Result<bool> {
        if self.windows.contains_key(&window_id) {
            return Err(Error::state(format!("duplicate window id {window_id}")));
        }
        let accepted: BTreeSet<usize> = accepted_ranks.into_iter().collect();
        if accepted.iter().any(|&r| r >= self.rank_count) {
            return Err(Error::invalid("accepted rank out of range"));
        }
        if accepted.is_empty() {
            return Ok(false);
        }
        let first_refusal = (0..self.rank_count)
            .find(|r| !accepted.contains(r))
            .map(|r| format!("rank {r} refused transfer window {window_id}"));
        for &r in &accepted {
            self.outstanding[r] += 1;
        }
        self.windows.insert(
            window_id,
            RankWindowJob {
                accepted,
                done: BTreeSet::new(),
                first_error: first_refusal,
                total_bytes: 0,
                replied: false,
            },
        );
        Ok(true)
    }

    /// Record completion of `rank` on `window_id`. Emits `Some(MultiRankReply)` exactly
    /// once when all accepted ranks have completed.
    pub fn complete(
        &mut self,
        window_id: u64,
        rank: usize,
        result: Result<u64>,
    ) -> Result<Option<MultiRankReply>> {
        // Enforce FIFO ordering per rank across earlier windows (`OffloadTransfer.tla`).
        for (&earlier_id, earlier) in self.windows.range(..window_id) {
            if earlier.accepted.contains(&rank) && !earlier.done.contains(&rank) {
                return Err(Error::state(format!(
                    "rank {rank} completed window {window_id} before earlier window {earlier_id}"
                )));
            }
        }
        let job = self
            .windows
            .get_mut(&window_id)
            .ok_or_else(|| Error::not_found(format!("unknown window {window_id}")))?;
        if !job.accepted.contains(&rank) || job.done.contains(&rank) {
            return Err(Error::state(format!(
                "rank {rank} is not pending on window {window_id}"
            )));
        }
        job.done.insert(rank);
        self.outstanding[rank] -= 1;
        match result {
            Ok(bytes) => job.total_bytes = job.total_bytes.saturating_add(bytes),
            Err(err) => {
                if job.first_error.is_none() {
                    job.first_error = Some(err.to_string());
                }
            }
        }
        if job.done.len() == job.accepted.len() {
            job.replied = true;
            let reply = MultiRankReply {
                window_id,
                total_bytes: job.total_bytes,
                error: job.first_error.clone(),
            };
            self.windows.remove(&window_id);
            Ok(Some(reply))
        } else {
            Ok(None)
        }
    }

    pub fn outstanding(&self, rank: usize) -> usize {
        self.outstanding.get(rank).copied().unwrap_or(0)
    }

    pub fn pending_windows(&self) -> usize {
        self.windows.len()
    }

    /// Audit ALL `specs/OffloadTransfer.tla` invariants.
    pub fn verify_invariants(&self) -> Result<()> {
        for r in 0..self.rank_count {
            let expected = self
                .windows
                .values()
                .filter(|j| j.accepted.contains(&r) && !j.done.contains(&r))
                .count();
            if self.outstanding[r] != expected {
                return Err(Error::state("OutstandingCountsAcceptedRanks violated"));
            }
        }
        for job in self.windows.values() {
            if !job.done.is_subset(&job.accepted) {
                return Err(Error::state("done not subset of accepted"));
            }
            if job.accepted.len() < self.rank_count && job.first_error.is_none() {
                return Err(Error::state("PartialAcceptanceReturnsError violated"));
            }
            if job.replied {
                return Err(Error::state("completed job retained in pending map"));
            }
        }
        Ok(())
    }
}

// ============================================================================
// 5. Export Chain Slicing & Read-Only Headroom Admission (`export_fits`)
// ============================================================================

/// One node in an exported GPU checkpoint chain (`helios/src/scheduler/sharing.rs`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExportNode {
    pub key: PrefixKey,
    pub pages: Vec<PageId>,
}

/// Trimmed GPU checkpoint export chain rooted at `begin_tokens`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExportChain {
    pub nodes: Vec<ExportNode>,
    pub skip_pages: u32,
    pub row: Option<StateSlotId>,
}

/// One record in a trimmed host export chain (`selene/src/pool/pins.rs`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HostExportRecord {
    pub key: PrefixKey,
    pub first_page: u32,
    pub pages: u32,
    pub row: bool,
}

/// Trimmed host export chain with exact total page count and retained indices.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HostExportChain {
    pub total_pages: u64,
    pub row: bool,
    pub records: Vec<HostExportRecord>,
}

/// Build an exported GPU checkpoint chain starting from `begin_tokens` (root first,
/// skipping leading pages covered before `begin_tokens`).
pub fn build_export_chain(
    cache: &PrefixCheckpointCache,
    id: CheckpointId,
    begin_tokens: u64,
    want_row: bool,
) -> Option<ExportChain> {
    let page_tokens = cache.page_tokens() as u64;
    let start = begin_tokens / page_tokens;
    let mut nodes = Vec::new();
    let mut skip_pages = 0u32;
    let mut row = None;
    for node_id in cache.chain(id).ok()?.into_iter().rev() {
        let cp = cache.checkpoint(node_id).ok()?;
        let end = cp.prefix().consumed_tokens / page_tokens;
        let first = end.checked_sub(cp.tail_pages().len() as u64)?;
        if node_id == id {
            if end < start {
                return None;
            }
            row = want_row.then(|| StateSlotId(cp.snapshot().0));
        } else if end <= start {
            continue;
        }
        if cp.tail_pages().is_empty() && node_id != id {
            continue;
        }
        if nodes.is_empty() {
            skip_pages = start.saturating_sub(first) as u32;
        }
        nodes.push(ExportNode {
            key: cp.prefix(),
            pages: cp.tail_pages().to_vec(),
        });
    }
    let pages: usize = nodes.iter().map(|n| n.pages.len()).sum();
    if pages == skip_pages as usize && row.is_none() {
        return None;
    }
    Some(ExportChain {
        nodes,
        skip_pages,
        row,
    })
}

/// Trim an ascending `(key, tail_pages)` host chain to start at `begin_tokens`,
/// returning `(HostExportChain, kept_indices)` matching `selene/src/pool/pins.rs::host_chain_kept`.
pub fn host_chain_kept(
    page_tokens: u64,
    begin_tokens: u64,
    want_row: bool,
    nodes: &[(PrefixKey, usize)],
) -> (HostExportChain, Vec<usize>) {
    let start_page = begin_tokens / page_tokens;
    let mut records = Vec::new();
    let mut kept = Vec::new();
    for (index, (key, tail)) in nodes.iter().enumerate() {
        let end = key.consumed_tokens / page_tokens;
        let start = end.saturating_sub(*tail as u64);
        let from = start.max(start_page);
        let pages = end.saturating_sub(from);
        let last = index + 1 == nodes.len();
        if pages == 0 && !last {
            continue;
        }
        kept.push(index);
        records.push(HostExportRecord {
            key: *key,
            first_page: (from - start) as u32,
            pages: pages as u32,
            row: last && want_row,
        });
    }
    let total_pages = records.iter().map(|r| u64::from(r.pages)).sum();
    (
        HostExportChain {
            total_pages,
            row: want_row,
            records,
        },
        kept,
    )
}

/// Read-only headroom admission check (`helios/src/scheduler/sharing.rs::export_fits`):
/// verifies whether pinning `id` for an outbound export still leaves at least
/// `(need_pages, need_snapshots)` available across free pool resources, pending
/// retirement fences, and reclaimable unpinned checkpoints.
pub fn export_fits(
    cache: &PrefixCheckpointCache,
    pool: &AliasedPagePool,
    id: CheckpointId,
    need_pages: usize,
    need_snapshots: usize,
) -> bool {
    if cache.checkpoint(id).is_err() {
        return false;
    }
    let free_pages = pool.free_writable_page_count();
    let free_snaps = pool.free_snapshot_count();
    if free_pages >= need_pages && free_snaps >= need_snapshots {
        return true;
    }
    let writable_limit = pool.writable_limit() as u32;
    let mut avail_pages = free_pages
        + cache
            .pending_retirement()
            .iter()
            .flat_map(|r| r.pages.iter())
            .filter(|p| p.0 < writable_limit)
            .count();
    let mut avail_snaps = free_snaps + cache.pending_retirement().len();
    if avail_pages >= need_pages && avail_snaps >= need_snapshots {
        return true;
    }
    let _ = cache.walk_reclaimable(Some(id), |step| {
        match step {
            ReclaimStep::Pages(pages) => {
                avail_pages += pages.iter().filter(|p| p.0 < writable_limit).count();
            }
            ReclaimStep::Snapshot(_) => {
                avail_snaps += 1;
            }
        }
        if avail_pages >= need_pages && avail_snaps >= need_snapshots {
            ControlFlow::Break(())
        } else {
            ControlFlow::Continue(())
        }
    });
    avail_pages >= need_pages && avail_snaps >= need_snapshots
}

// ============================================================================
// 6. Unwind-Safe Resource DrainGuard (helios/src/server/session.rs)
// ============================================================================

/// Owns a hardware-registered or DMA-backed resource whose deallocation requires
/// explicit drain confirmation (including across panic unwinds).
///
/// Salvaged from `helios/src/server/session.rs::DrainGuard`: if dropped without
/// [`Self::confirm_drained`] having been called (for instance during a panic or a
/// timed-out hardware drain), the inner resource is intentionally retained via
/// `std::mem::forget` rather than unmapped while DMA/RDMA may still touch it.
pub struct DrainGuard<T> {
    value: Option<T>,
    drained: bool,
}

impl<T> DrainGuard<T> {
    pub fn new(value: T) -> Self {
        Self {
            value: Some(value),
            drained: false,
        }
    }

    pub fn is_drained(&self) -> bool {
        self.drained
    }

    /// Confirm that all hardware/DMA transfers referencing the inner resource have
    /// completed, permitting normal drop on scope exit.
    pub fn confirm_drained(&mut self) {
        self.drained = true;
    }

    /// Consume the guard and return the inner resource ONLY if drain was confirmed.
    pub fn into_inner_if_drained(mut self) -> Result<T> {
        if !self.drained {
            return Err(Error::state(
                "cannot extract guarded resource before drain confirmation",
            ));
        }
        self.value
            .take()
            .ok_or_else(|| Error::state("guarded resource already taken"))
    }
}

impl<T> Deref for DrainGuard<T> {
    type Target = T;

    fn deref(&self) -> &Self::Target {
        self.value.as_ref().expect("DrainGuard inner value present")
    }
}

impl<T> DerefMut for DrainGuard<T> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.value.as_mut().expect("DrainGuard inner value present")
    }
}

impl<T> Drop for DrainGuard<T> {
    fn drop(&mut self) {
        if !self.drained
            && let Some(value) = self.value.take()
        {
            std::mem::forget(value);
        }
    }
}

// ============================================================================
// 7. Sharded Multi-Rank Startup Consensus (selene/src/shard.rs::agree_with_packed)
// ============================================================================

/// Per-rank record summary exchanged during multi-rank sharded store startup consensus.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ShardRecordSummary {
    pub key: PrefixKey,
    pub parent: Option<PrefixKey>,
    /// Logical layout digest excluding rank-local byte offsets and checksums.
    pub shape_digest: [u8; 16],
    pub has_row: bool,
    pub is_packed: bool,
}

/// Agreed startup record set across every rank of a sharded KV store.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ShardAgreement {
    /// Surviving agreed records mapped to whether EVERY rank holds the record's state row.
    pub records: HashMap<PrefixKey, bool>,
    /// Subset of surviving agreed records where at least one rank stores a packed v4 record.
    pub packed_keys: HashSet<PrefixKey>,
}

/// Fixed-point multi-rank startup consensus (`selene/src/shard.rs::agree_with_packed`):
/// - Keeps a record only when EVERY rank holds it with an identical logical `shape_digest`.
/// - Keeps a record's state row only when EVERY rank holds that row.
/// - Iteratively prunes orphans (records whose parent was not agreed) and rowless dead
///   leaves (rowless records with no surviving agreed child) until reaching a fixed point.
pub fn agree_sharded_records(
    rank0: &[ShardRecordSummary],
    peers: &[HashMap<PrefixKey, ShardRecordSummary>],
) -> ShardAgreement {
    let mut agreed: HashMap<PrefixKey, bool> = HashMap::new();
    let mut packed_keys: HashSet<PrefixKey> = HashSet::new();
    let mut parents: HashMap<PrefixKey, Option<PrefixKey>> = HashMap::with_capacity(rank0.len());

    for rec in rank0 {
        parents.insert(rec.key, rec.parent);
        let mut row = rec.has_row;
        let mut any_packed = rec.is_packed;
        let everywhere = peers.iter().all(|peer| match peer.get(&rec.key) {
            Some(p) if p.shape_digest == rec.shape_digest && p.parent == rec.parent => {
                row &= p.has_row;
                any_packed |= p.is_packed;
                true
            }
            _ => false,
        });
        if everywhere {
            agreed.insert(rec.key, row);
            if any_packed {
                packed_keys.insert(rec.key);
            }
        }
    }

    loop {
        let orphans: Vec<PrefixKey> = agreed
            .keys()
            .filter(|k| parents[k].is_some_and(|p| !agreed.contains_key(&p)))
            .copied()
            .collect();
        if !orphans.is_empty() {
            for k in orphans {
                agreed.remove(&k);
            }
            continue;
        }
        let mut has_child: HashSet<PrefixKey> = HashSet::new();
        for k in agreed.keys() {
            if let Some(p) = parents[k] {
                has_child.insert(p);
            }
        }
        let dead_leaves: Vec<PrefixKey> = agreed
            .iter()
            .filter(|(k, has_row)| !**has_row && !has_child.contains(*k))
            .map(|(k, _)| *k)
            .collect();
        if dead_leaves.is_empty() {
            packed_keys.retain(|k| agreed.contains_key(k));
            return ShardAgreement {
                records: agreed,
                packed_keys,
            };
        }
        for k in dead_leaves {
            agreed.remove(&k);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::geometry::{CacheGeometry, Plane};
    use crate::types::KvCompression;

    #[test]
    fn slice_layout_gather_scatter_and_checksums_across_ranks() {
        let geom: Vec<CacheGeometry> = (0..4)
            .map(|_| CacheGeometry {
                page_tokens: 64,
                page_capacity: 16,
                row_capacity: 4,
                row: Plane {
                    name: "r".into(),
                    address: 0,
                    unit_bytes: 4096,
                },
                planes: vec![
                    Plane {
                        name: "k".into(),
                        address: 0,
                        unit_bytes: 4096,
                    },
                    Plane {
                        name: "v".into(),
                        address: 0,
                        unit_bytes: 5000,
                    },
                ],
                snapshot_pages: Vec::new(),
                codec_fields: Vec::new(),
                compression: KvCompression::Off,
            })
            .collect();
        let layout = Layout::new(&geom).unwrap();
        let sl = SliceLayout::from_layout(&layout).unwrap();
        assert_eq!(sl.world(), 4);
        let mut win = vec![0u8; sl.window_bytes(3, true) as usize];
        for (i, b) in win.iter_mut().enumerate() {
            *b = ((i * 17 + 3) & 0xFF) as u8;
        }
        let mut rebuilt = vec![0xEEu8; win.len()];
        for r in 0..4 {
            let mut packed = vec![0u8; sl.slice_bytes(r, 3, true) as usize];
            sl.gather(r, &win, 3, true, &mut packed).unwrap();
            assert_eq!(
                sl.slice_sums(r, &win, 3, true).unwrap(),
                sl.packed_sums(r, &packed, 3, true).unwrap()
            );
            sl.scatter(r, &mut rebuilt, 3, true, &packed).unwrap();
        }
        assert_eq!(rebuilt, win);
    }

    #[test]
    fn window_coverage_enforces_exact_order_and_row_placement() {
        let mut cov = WindowCoverage::new(vec![
            ExpectedRecord {
                key: PrefixKey {
                    consumed_tokens: 64,
                    digest: [1; 16],
                },
                first_page: 0,
                pages: 2,
                row: false,
            },
            ExpectedRecord {
                key: PrefixKey {
                    consumed_tokens: 128,
                    digest: [2; 16],
                },
                first_page: 0,
                pages: 1,
                row: true,
            },
        ]);
        // Ancestor cannot carry row.
        assert!(
            cov.accept(
                &WindowSpec {
                    index: 0,
                    record: 0,
                    first_page: 0,
                    page_count: 2,
                    row: true,
                    length: 200 + 40,
                    packed_units: None,
                },
                100,
                40,
            )
            .is_err()
        );
        assert_eq!(
            cov.accept(
                &WindowSpec {
                    index: 0,
                    record: 0,
                    first_page: 0,
                    page_count: 2,
                    row: false,
                    length: 200,
                    packed_units: None,
                },
                100,
                40,
            )
            .unwrap(),
            0
        );
        assert_eq!(
            cov.accept(
                &WindowSpec {
                    index: 1,
                    record: 1,
                    first_page: 0,
                    page_count: 1,
                    row: false,
                    length: 100,
                    packed_units: None,
                },
                100,
                40,
            )
            .unwrap(),
            2
        );
        assert!(!cov.complete());
        // Dedicated row-only window completes final record.
        assert_eq!(
            cov.accept(
                &WindowSpec {
                    index: 2,
                    record: 1,
                    first_page: 0,
                    page_count: 0,
                    row: true,
                    length: 40,
                    packed_units: None,
                },
                100,
                40,
            )
            .unwrap(),
            3
        );
        assert!(cov.complete());
    }

    #[test]
    fn multi_rank_barrier_enforces_fifo_partial_refusal_and_single_reply() {
        let mut b = MultiRankBarrier::new(3).unwrap();
        assert!(b.submit(1, [0, 1]).unwrap()); // rank 2 refused -> partial acceptance!
        assert!(b.submit(2, [0, 1, 2]).unwrap());
        // Rank 0 cannot finish window 2 before window 1!
        assert!(b.complete(2, 0, Ok(100)).is_err());
        assert_eq!(b.complete(1, 0, Ok(50)).unwrap(), None);
        let r1 = b.complete(1, 1, Ok(60)).unwrap().unwrap();
        assert_eq!(r1.total_bytes, 110);
        assert!(r1.error.is_some()); // rank 2 refusal propagated!
        assert_eq!(b.outstanding(0), 1);
        b.verify_invariants().unwrap();
    }
}
