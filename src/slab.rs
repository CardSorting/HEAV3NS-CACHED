// SPDX-License-Identifier: Apache-2.0

//! Host memory slab pool in equal page-record-sized slots with FIFO free-list
//! management, double-free protection, optional per-rank split mapping, and
//! undrained-DMA leak safety.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

use crate::geometry::Layout;
use crate::types::{BLOCK_BYTES, Error, Result};

/// Host memory slot identifier.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Slot(pub u32);

/// Backend-agnostic handle for host memory registered with an accelerator driver.
pub trait Registration: Send + Sync {
    fn device_address(&self) -> u64;
}

/// Backend-agnostic handle for per-rank NUMA-split host memory.
pub trait SplitMapping: Send + Sync {
    fn address(&self) -> usize;
    fn nbytes(&self) -> usize;
    fn part_address(&self, rank: usize) -> usize;
}

/// Backend-agnostic registrar for registering or splitting host slab memory.
pub trait MemoryRegistrar: Send + Sync {
    fn register(&self, context: usize, address: usize, bytes: usize) -> Result<Box<dyn Registration>>;
    fn try_map_split(
        &self,
        requests: &[(usize, i32, usize)],
    ) -> Result<Option<Box<dyn SplitMapping>>>;
}

struct Slots {
    free: VecDeque<u32>,
    allocated: Vec<bool>,
}

impl Slots {
    fn new(count: usize) -> Self {
        Self {
            free: (0..count as u32).collect(),
            allocated: vec![false; count],
        }
    }
}

fn region_bytes(slot_bytes: u64, count: usize) -> Result<usize> {
    if count == 0 {
        return Err(Error::invalid("a slot pool requires at least one slot"));
    }
    if slot_bytes == 0 || !slot_bytes.is_multiple_of(BLOCK_BYTES) {
        return Err(Error::invalid(format!(
            "slot size of {slot_bytes} bytes is not a nonzero multiple of {BLOCK_BYTES}"
        )));
    }
    u32::try_from(count)
        .ok()
        .and_then(|_| usize::try_from(slot_bytes).ok()?.checked_mul(count))
        .ok_or_else(|| {
            Error::invalid(format!(
                "{count} slots of {slot_bytes} bytes exceed the addressable pool size"
            ))
        })
}

fn slot_count(layout: &Layout, bytes: u64) -> usize {
    (bytes / layout.page_record_bytes) as usize
}

/// Device addresses of one rank's part of every slot.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RankPart {
    range: std::ops::Range<usize>,
    identity: usize,
    record_bytes: usize,
    count: usize,
    base: usize,
    part_bytes: usize,
}

impl RankPart {
    fn offset(&self, address: usize) -> Option<usize> {
        self.range
            .contains(&address)
            .then(|| address - self.identity)
    }

    pub fn replicated_page(&self, address: usize, rank_offset: u64) -> Result<u64> {
        let offset = self.offset(address).filter(|_| {
            self.part_bytes == self.record_bytes
                && address.is_multiple_of(BLOCK_BYTES as usize)
        });
        let Some(offset) = offset else {
            return Err(Error::invalid(
                "replicated share is outside a contiguous transfer pool",
            ));
        };
        Ok((self.base + offset) as u64 - rank_offset)
    }

    pub fn record_bytes(&self) -> u64 {
        self.record_bytes as u64
    }

    pub fn page(&self, slot: usize) -> Result<Option<u64>> {
        let Some(offset) = self.offset(slot) else {
            return Ok(None);
        };
        let index = offset / self.record_bytes;
        if offset.is_multiple_of(self.record_bytes) && index < self.count {
            Ok(Some((self.base + index * self.part_bytes) as u64))
        } else {
            Err(Error::invalid(format!(
                "address {slot:#x} is not a slot in the pool"
            )))
        }
    }
}

struct Split {
    parts: Vec<RankPart>,
    _memory: Box<dyn SplitMapping>,
}

/// Shared host slots with immutable mapping geometry and resource ownership.
#[derive(Clone)]
pub struct SlabPool {
    pub(crate) memory: Arc<Memory>,
    slots: Arc<Mutex<Slots>>,
}

pub(crate) struct Memory {
    intake_slots: usize,
    mapping: usize,
    mapping_bytes: usize,
    page_bytes: usize,
    slot_count: usize,
    registration: Option<Box<dyn Registration>>,
    split: Option<Split>,
    owned_by_mmap: bool,
}

impl Drop for Memory {
    fn drop(&mut self) {
        self.registration.take();
        self.split.take();
        if self.owned_by_mmap && self.mapping != 0 {
            unmap_host(self.mapping, self.mapping_bytes);
        }
    }
}

#[cfg(unix)]
fn map_host(bytes: usize) -> Result<usize> {
    let len = bytes.max(BLOCK_BYTES as usize);
    let ptr = unsafe {
        libc::mmap(
            std::ptr::null_mut(),
            len,
            libc::PROT_READ | libc::PROT_WRITE,
            libc::MAP_PRIVATE | libc::MAP_ANON,
            -1,
            0,
        )
    };
    if ptr == libc::MAP_FAILED {
        return Err(Error::Io(std::io::Error::last_os_error()));
    }
    #[cfg(target_os = "linux")]
    unsafe {
        libc::madvise(ptr, len, libc::MADV_HUGEPAGE);
    }
    Ok(ptr as usize)
}

#[cfg(unix)]
fn unmap_host(address: usize, bytes: usize) {
    let len = bytes.max(BLOCK_BYTES as usize);
    unsafe {
        libc::munmap(address as *mut libc::c_void, len);
    }
}

#[cfg(not(unix))]
fn map_host(bytes: usize) -> Result<usize> {
    let layout = std::alloc::Layout::from_size_align(bytes.max(1), BLOCK_BYTES as usize)
        .map_err(|e| Error::invalid(e.to_string()))?;
    let ptr = unsafe { std::alloc::alloc_zeroed(layout) };
    if ptr.is_null() {
        return Err(Error::capacity("host slab allocation out of memory"));
    }
    Ok(ptr as usize)
}

#[cfg(not(unix))]
fn unmap_host(address: usize, bytes: usize) {
    let layout = std::alloc::Layout::from_size_align(bytes.max(1), BLOCK_BYTES as usize).unwrap();
    unsafe { std::alloc::dealloc(address as *mut u8, layout) };
}

fn check_intake(intake_slots: usize, slot_count: usize) -> Result<()> {
    if intake_slots > slot_count {
        return Err(Error::invalid(format!(
            "intake reserve ({intake_slots} slots) exceeds slab pool size ({slot_count} slots)"
        )));
    }
    Ok(())
}

impl SlabPool {
    pub fn new(page_bytes: u64, count: usize, intake_slots: usize) -> Result<Self> {
        check_intake(intake_slots, count)?;
        let mapping_bytes = region_bytes(page_bytes, count)?;
        let base = map_host(mapping_bytes)?;
        Ok(Self {
            memory: Arc::new(Memory {
                intake_slots,
                mapping: base,
                mapping_bytes,
                page_bytes: page_bytes as usize,
                slot_count: count,
                registration: None,
                split: None,
                owned_by_mmap: true,
            }),
            slots: Arc::new(Mutex::new(Slots::new(count))),
        })
    }

    pub fn sized(layout: &Layout, bytes: u64, intake_slots: usize) -> Result<Self> {
        Self::new(
            layout.page_record_bytes,
            slot_count(layout, bytes),
            intake_slots,
        )
    }

    pub fn try_sized_by_rank(
        layout: &Layout,
        bytes: u64,
        intake_slots: usize,
        contexts: &[(usize, i32)],
        registrar: &dyn MemoryRegistrar,
    ) -> Result<Option<Self>> {
        if contexts.len() != layout.ranks.len() {
            return Err(Error::invalid(format!(
                "a pool split by rank needs one context per rank: {} contexts for {} ranks",
                contexts.len(),
                layout.ranks.len()
            )));
        }
        let slot_count = slot_count(layout, bytes);
        check_intake(intake_slots, slot_count)?;
        let page_region = region_bytes(layout.page_record_bytes, slot_count)?;
        let shares: Vec<usize> = (0..layout.ranks.len())
            .map(|rank| layout.page_share(rank) as usize)
            .collect();
        let requests: Vec<_> = contexts
            .iter()
            .zip(&shares)
            .map(|(&(context, device), page)| (context, device, page * slot_count))
            .collect();
        let Some(memory) = registrar.try_map_split(&requests)? else {
            return Ok(None);
        };
        let base = memory.address();
        if memory.nbytes() < page_region {
            return Err(Error::invalid(
                "reserved range of a pool split by rank is smaller than its records",
            ));
        }
        let range = base..base + memory.nbytes();
        let parts = shares
            .iter()
            .enumerate()
            .map(|(rank, &page)| RankPart {
                range: range.clone(),
                identity: base,
                record_bytes: layout.page_record_bytes as usize,
                count: slot_count,
                base: memory.part_address(rank),
                part_bytes: page,
            })
            .collect();
        Ok(Some(Self {
            memory: Arc::new(Memory {
                intake_slots,
                mapping: base,
                mapping_bytes: memory.nbytes(),
                page_bytes: layout.page_record_bytes as usize,
                slot_count,
                registration: None,
                split: Some(Split {
                    parts,
                    _memory: memory,
                }),
                owned_by_mmap: false,
            }),
            slots: Arc::new(Mutex::new(Slots::new(slot_count))),
        }))
    }

    pub fn rank_parts(&self) -> Option<Vec<RankPart>> {
        self.memory.split.as_ref().map(|split| split.parts.clone())
    }

    pub fn device_parts(&self, layout: &Layout) -> Result<Vec<RankPart>> {
        if layout.page_record_bytes != self.page_bytes() as u64 {
            return Err(Error::invalid(
                "slot sizes disagree with the transfer record layout",
            ));
        }
        if let Some(parts) = self.rank_parts() {
            if parts.len() != layout.ranks.len() {
                return Err(Error::invalid("a split pool needs one part per transfer rank"));
            }
            return Ok(parts);
        }
        let registration = self
            .memory
            .registration
            .as_ref()
            .ok_or_else(|| Error::state("transfer slots must be registered with device"))?;
        Ok(self.registered_parts(layout, registration.device_address()))
    }

    pub fn registered_parts(&self, layout: &Layout, device: u64) -> Vec<RankPart> {
        layout
            .ranks
            .iter()
            .map(|rank| RankPart {
                range: self.memory.mapping..self.memory.mapping + self.memory.mapping_bytes,
                identity: self.memory.mapping,
                record_bytes: self.page_bytes(),
                count: self.slot_count(),
                base: (device + rank.page_offset) as usize,
                part_bytes: self.page_bytes(),
            })
            .collect()
    }

    pub fn register(&mut self, registrar: &dyn MemoryRegistrar, context: usize) -> Result<()> {
        if self.registered() {
            return Err(Error::state("slot pool is already registered"));
        }
        let memory = Arc::get_mut(&mut self.memory)
            .ok_or_else(|| Error::state("cannot register a shared slot pool"))?;
        memory.registration =
            Some(registrar.register(context, memory.mapping, memory.mapping_bytes)?);
        Ok(())
    }

    pub fn registered(&self) -> bool {
        self.memory.registration.is_some() || self.memory.split.is_some()
    }

    pub fn intake_slots(&self) -> usize {
        self.memory.intake_slots
    }
    pub fn page_bytes(&self) -> usize {
        self.memory.page_bytes
    }
    pub fn slot_count(&self) -> usize {
        self.memory.slot_count
    }
    pub fn free_slots(&self) -> usize {
        self.lock().free.len()
    }
    pub fn bytes(&self) -> u64 {
        self.memory.mapping_bytes as u64
    }

    pub fn allocate(&self, count: usize) -> Option<Vec<Slot>> {
        let mut slots = self.lock();
        if slots.free.len() < count {
            return None;
        }
        Some(
            (0..count)
                .map(|_| {
                    let index = slots.free.pop_front().unwrap();
                    slots.allocated[index as usize] = true;
                    Slot(index)
                })
                .collect(),
        )
    }

    pub fn release(&self, released: impl IntoIterator<Item = Slot>) {
        let mut slots = self.lock();
        for slot in released {
            if let Some(allocated) = slots.allocated.get_mut(slot.0 as usize)
                && *allocated
            {
                *allocated = false;
                slots.free.push_back(slot.0);
            }
        }
    }

    pub fn addresses(&self, slots: &[Slot]) -> Vec<usize> {
        slots.iter().map(|&slot| self.slot_address(slot)).collect()
    }

    pub fn slot_address(&self, slot: Slot) -> usize {
        assert!(
            (slot.0 as usize) < self.slot_count(),
            "slot index outside the pool"
        );
        self.memory.mapping + slot.0 as usize * self.page_bytes()
    }

    /// Leak the underlying mapping when DMA transfers failed to drain.
    pub fn leak(&self) {
        let mut slots = self.lock();
        slots.free.clear();
        slots.allocated.fill(false);
        std::mem::forget(Arc::clone(&self.memory));
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Slots> {
        self.slots
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Read-only slice for a pinned contiguous slot.
    ///
    /// # Safety
    /// Caller must own `slot` exclusively or hold a read pin while no writer mutates it.
    pub unsafe fn slot_slice(&self, slot: Slot) -> &[u8] {
        assert!(self.memory.split.is_none(), "split pool has no contiguous host slice");
        unsafe { std::slice::from_raw_parts(self.slot_address(slot) as *const u8, self.page_bytes()) }
    }

    /// Mutable slice for a pinned contiguous slot.
    ///
    /// # Safety
    /// Caller must hold exclusive write ownership of `slot`.
    #[allow(clippy::mut_from_ref)]
    pub unsafe fn slot_slice_mut(&self, slot: Slot) -> &mut [u8] {
        assert!(self.memory.split.is_none(), "split pool has no contiguous host slice");
        unsafe {
            std::slice::from_raw_parts_mut(self.slot_address(slot) as *mut u8, self.page_bytes())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn slab_pool_allocates_releases_and_ignores_double_free() {
        let pool = SlabPool::new(4096, 8, 2).unwrap();
        assert_eq!(pool.free_slots(), 8);
        let s = pool.allocate(3).unwrap();
        assert_eq!(pool.free_slots(), 5);
        pool.release(s.clone());
        pool.release(s);
        assert_eq!(pool.free_slots(), 8);
        assert!(pool.allocate(9).is_none());
    }
}
