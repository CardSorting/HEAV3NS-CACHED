// SPDX-License-Identifier: Apache-2.0

//! Two-tier VMM KV page migration: quantum expansion, contiguous DMA descriptor
//! coalescing, peer shared-host D2H elision, and quiescent pin-guarded state machine
//! matching `specs/KvMigration.tla`.

use std::collections::HashSet;
use std::ops::Range;

use crate::geometry::CacheGeometry;
use crate::types::{CheckpointId, Error, PageId, Result};

/// Maximum payload bytes packed into one copy-gate KV migration quantum (8 MiB).
pub const KV_MIGRATION_QUANTUM_BYTES: usize = 8 << 20;
/// Maximum bytes per batched copy submission (16 MiB).
pub const BATCH_BYTES: usize = 16 << 20;
/// Maximum descriptors per batched copy submission.
pub const BATCH_ENTRIES: usize = 4096;

/// One contiguous `(source, destination, bytes)` DMA copy descriptor.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CopyDescriptor {
    pub destination: u64,
    pub source: u64,
    pub bytes: usize,
}

/// Sort and merge adjacent contiguous `(source, destination)` copy descriptors up to
/// `max_batch_bytes` to minimize driver submission overhead (salvaged from
/// `helios/src/offload/transfer.rs`).
pub fn coalesce_descriptors(descriptors: &mut Vec<CopyDescriptor>, max_batch_bytes: usize) {
    if descriptors.len() <= 1 {
        return;
    }
    descriptors.sort_unstable_by_key(|d| (d.source, d.destination));
    let mut write = 0usize;
    for read in 1..descriptors.len() {
        let next = descriptors[read];
        let prev = &mut descriptors[write];
        if prev.source.checked_add(prev.bytes as u64) == Some(next.source)
            && prev.destination.checked_add(prev.bytes as u64) == Some(next.destination)
            && prev.bytes.saturating_add(next.bytes) <= max_batch_bytes
        {
            prev.bytes += next.bytes;
        } else {
            write += 1;
            descriptors[write] = next;
        }
    }
    descriptors.truncate(write + 1);
}

/// Exclusive end index of the longest run of descriptors from `start` fitting within
/// `BATCH_ENTRIES` and `max_batch_bytes`.
pub fn batch_end_with_limit(
    descriptors: &[CopyDescriptor],
    start: usize,
    max_batch_bytes: usize,
) -> usize {
    let mut end = start;
    let mut bytes = 0usize;
    while end < descriptors.len()
        && end - start < BATCH_ENTRIES
        && bytes.saturating_add(descriptors[end].bytes) <= max_batch_bytes
    {
        bytes += descriptors[end].bytes;
        end += 1;
    }
    end
}

/// Describes shared physical host-VMM backing for replicated KV planes across local ranks.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SharedHostKvBacking {
    pub is_writer_rank: bool,
    pub shared_byte_ranges: Vec<Vec<Range<u64>>>,
}

impl SharedHostKvBacking {
    /// Returns the sub-ranges of `[page_offset, page_offset + len)` on `plane_idx`
    /// that a peer rank may write without duplicating rank 0's shared host-VMM writes.
    pub fn writable_subranges(
        &self,
        plane_idx: usize,
        page_offset: u64,
        len: u64,
    ) -> Result<Vec<(u64, u64)>> {
        let shared = self.shared_byte_ranges.get(plane_idx).ok_or_else(|| {
            Error::invalid("shared host KV plane index exceeds cache geometry")
        })?;
        if self.is_writer_rank || shared.is_empty() || len == 0 {
            return Ok(if len == 0 {
                Vec::new()
            } else {
                vec![(page_offset, len)]
            });
        }
        let end = page_offset
            .checked_add(len)
            .ok_or_else(|| Error::invalid("shared host KV byte range overflow"))?;
        #[allow(clippy::single_range_in_vec_init)]
        let mut intervals = vec![page_offset..end];
        for ro in shared {
            let mut next = Vec::with_capacity(intervals.len());
            for cur in intervals {
                if ro.end <= cur.start || ro.start >= cur.end {
                    next.push(cur);
                } else {
                    if cur.start < ro.start {
                        next.push(cur.start..ro.start);
                    }
                    if ro.end < cur.end {
                        next.push(ro.end..cur.end);
                    }
                }
            }
            intervals = next;
        }
        Ok(intervals
            .into_iter()
            .filter(|r| r.start < r.end)
            .map(|r| (r.start, r.end - r.start))
            .collect())
    }
}

/// One bounded batch of `(destination, source, size)` device-address copy descriptors.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KvMigrationQuantum {
    pub dsts: Vec<u64>,
    pub srcs: Vec<u64>,
    pub sizes: Vec<usize>,
    pub bytes: usize,
}

/// Validate `(source, destination)` page pairs against `cache` and expand them into
/// bounded copy quanta of at most `quantum_bytes` bytes and `BATCH_ENTRIES` descriptors.
pub fn expand_kv_migration_quanta(
    cache: &CacheGeometry,
    shared_host_kv: Option<&SharedHostKvBacking>,
    pairs: &[(PageId, PageId)],
    quantum_bytes: usize,
) -> Result<Vec<KvMigrationQuantum>> {
    if shared_host_kv.is_some_and(|shared| shared.shared_byte_ranges.len() != cache.planes.len()) {
        return Err(Error::invalid(
            "shared host KV plane count differs from cache geometry",
        ));
    }
    if pairs.is_empty() {
        return Ok(Vec::new());
    }
    let quantum_limit = quantum_bytes.clamp(1, BATCH_BYTES);
    let mut destinations = HashSet::with_capacity(pairs.len());
    for &(src, dst) in pairs {
        if u64::from(src.0) >= cache.page_capacity || u64::from(dst.0) >= cache.page_capacity {
            return Err(Error::state("KV page migration index out of range"));
        }
        if src == dst {
            return Err(Error::state(
                "KV page migration source and destination must differ",
            ));
        }
        if !destinations.insert(dst) {
            return Err(Error::state(
                "duplicate destination page in KV migration batch",
            ));
        }
    }

    let mut quanta = Vec::new();
    let mut dsts = Vec::new();
    let mut srcs = Vec::new();
    let mut sizes = Vec::new();
    let mut bytes = 0usize;

    let flush = |quanta: &mut Vec<KvMigrationQuantum>,
                 dsts: &mut Vec<u64>,
                 srcs: &mut Vec<u64>,
                 sizes: &mut Vec<usize>,
                 bytes: &mut usize| {
        if sizes.is_empty() {
            return;
        }
        quanta.push(KvMigrationQuantum {
            dsts: std::mem::take(dsts),
            srcs: std::mem::take(srcs),
            sizes: std::mem::take(sizes),
            bytes: *bytes,
        });
        *bytes = 0;
    };

    for (plane_idx, plane) in cache.planes.iter().enumerate() {
        let unit = usize::try_from(plane.unit_bytes)
            .map_err(|_| Error::invalid("KV plane unit size exceeds usize"))?;
        if unit == 0 {
            continue;
        }
        plane
            .unit_bytes
            .checked_mul(cache.page_capacity)
            .and_then(|total| plane.address.checked_add(total))
            .ok_or_else(|| Error::invalid("KV plane range overflow"))?;
        for &(src, dst) in pairs {
            let src_page_off = u64::from(src.0) * plane.unit_bytes;
            let dst_page_off = u64::from(dst.0) * plane.unit_bytes;
            let mut emit = |sub_dst_base: u64, sub_len_u64: u64| -> Result<()> {
                let rel_start = sub_dst_base - dst_page_off;
                let sub_len = usize::try_from(sub_len_u64)
                    .map_err(|_| Error::invalid("KV migration sub-range exceeds usize"))?;
                let mut offset = 0usize;
                while offset < sub_len {
                    let len = (sub_len - offset).min(quantum_limit);
                    let dst_off = sub_dst_base + offset as u64;
                    let src_off = src_page_off + rel_start + offset as u64;
                    if !sizes.is_empty()
                        && (sizes.len() >= BATCH_ENTRIES || bytes + len > quantum_limit)
                    {
                        flush(&mut quanta, &mut dsts, &mut srcs, &mut sizes, &mut bytes);
                    }
                    dsts.push(plane.address + dst_off);
                    srcs.push(plane.address + src_off);
                    sizes.push(len);
                    bytes += len;
                    offset += len;
                }
                Ok(())
            };
            match shared_host_kv {
                Some(shared) if !shared.is_writer_rank => {
                    for (sub_dst_base, sub_len) in
                        shared.writable_subranges(plane_idx, dst_page_off, plane.unit_bytes)?
                    {
                        emit(sub_dst_base, sub_len)?;
                    }
                }
                _ => emit(dst_page_off, unit as u64)?,
            }
        }
    }
    flush(&mut quanta, &mut dsts, &mut srcs, &mut sizes, &mut bytes);
    Ok(quanta)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MigrationDirection {
    Demote,
    Promote,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ActiveMigration {
    pub checkpoint: CheckpointId,
    pub direction: MigrationDirection,
    pub pairs: Vec<(PageId, PageId)>,
}

/// Quiescent pin-guarded state machine for two-tier KV page migration (`specs/KvMigration.tla`).
#[derive(Debug, Default)]
pub struct KvMigrationController {
    active: Option<ActiveMigration>,
    leaked_pages: Vec<PageId>,
}

impl KvMigrationController {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn active(&self) -> Option<&ActiveMigration> {
        self.active.as_ref()
    }

    pub fn leaked_pages(&self) -> &[PageId] {
        &self.leaked_pages
    }

    pub fn begin(
        &mut self,
        cache: &mut crate::cache::PrefixCheckpointCache,
        checkpoint: CheckpointId,
        direction: MigrationDirection,
        pairs: Vec<(PageId, PageId)>,
        device_pages: u32,
    ) -> Result<()> {
        if self.active.is_some() {
            return Err(Error::state("KV migration is already active"));
        }
        if pairs.is_empty() {
            return Err(Error::invalid("KV migration requires at least one page pair"));
        }
        let cp = cache.checkpoint(checkpoint)?;
        if !cp.ready() || cp.pin_count() != 0 || cp.last_use_fence() > cache.completed() {
            return Err(Error::state(
                "KV migration requires a ready, unpinned, GPU-quiescent checkpoint",
            ));
        }
        for &(src, dst) in &pairs {
            match direction {
                MigrationDirection::Demote => {
                    if src.0 >= device_pages || dst.0 < device_pages {
                        return Err(Error::invalid("demotion must copy device -> host pages"));
                    }
                }
                MigrationDirection::Promote => {
                    if src.0 < device_pages || dst.0 >= device_pages {
                        return Err(Error::invalid("promotion must copy host -> device pages"));
                    }
                }
            }
        }
        cache.pin(checkpoint)?;
        self.active = Some(ActiveMigration {
            checkpoint,
            direction,
            pairs,
        });
        Ok(())
    }

    /// Attempt to commit the active migration. Returns `(committed, pages_to_return_to_free)`.
    pub fn finish(
        &mut self,
        cache: &mut crate::cache::PrefixCheckpointCache,
        success: bool,
        drained: bool,
    ) -> Result<(bool, Vec<PageId>)> {
        let active = self
            .active
            .take()
            .ok_or_else(|| Error::state("no active KV migration to finish"))?;
        let cp = cache.checkpoint(active.checkpoint)?;
        let quiescent = success && cp.pin_count() == 1 && cp.last_use_fence() <= cache.completed();
        cache.unpin(active.checkpoint)?;
        if quiescent {
            cache.remap_tail_pages(active.checkpoint, &active.pairs)?;
            let freed_srcs = active.pairs.into_iter().map(|(src, _)| src).collect();
            Ok((true, freed_srcs))
        } else if drained {
            let freed_dsts = active.pairs.into_iter().map(|(_, dst)| dst).collect();
            Ok((false, freed_dsts))
        } else {
            self.leaked_pages
                .extend(active.pairs.into_iter().map(|(_, dst)| dst));
            Ok((false, Vec::new()))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::geometry::Plane;
    use crate::types::KvCompression;

    fn test_geometry(pages: u64, planes: &[(&str, u64, u64)]) -> CacheGeometry {
        CacheGeometry {
            page_tokens: 128,
            page_capacity: pages,
            row_capacity: 4,
            row: Plane {
                name: "state".into(),
                address: 0x1000_0000,
                unit_bytes: 4096,
            },
            planes: planes
                .iter()
                .map(|&(name, addr, unit)| Plane {
                    name: name.into(),
                    address: addr,
                    unit_bytes: unit,
                })
                .collect(),
            snapshot_pages: Vec::new(),
            codec_fields: Vec::new(),
            compression: KvCompression::Off,
        }
    }

    #[test]
    fn coalesce_descriptors_merges_contiguous_runs_within_batch_limit() {
        let mut descs = vec![
            CopyDescriptor { source: 2048, destination: 12048, bytes: 1024 },
            CopyDescriptor { source: 0, destination: 10000, bytes: 1024 },
            CopyDescriptor { source: 1024, destination: 11024, bytes: 1024 },
            CopyDescriptor { source: 3072, destination: 13072, bytes: 1024 },
            CopyDescriptor { source: 8192, destination: 20000, bytes: 512 },
        ];
        coalesce_descriptors(&mut descs, 3072);
        assert_eq!(
            descs,
            vec![
                CopyDescriptor { source: 0, destination: 10000, bytes: 3072 },
                CopyDescriptor { source: 3072, destination: 13072, bytes: 1024 },
                CopyDescriptor { source: 8192, destination: 20000, bytes: 512 },
            ]
        );
        assert_eq!(batch_end_with_limit(&descs, 0, 4096), 2);
    }

    #[test]
    fn quanta_slice_to_8mib_and_elide_peer_shared_host_d2h_writes() {
        let geom = test_geometry(
            64,
            &[("k", 0x2000_0000, 1 << 20), ("v", 0x4000_0000, 1 << 20)],
        );
        let pairs: Vec<(PageId, PageId)> = (0..12).map(|i| (PageId(i), PageId(32 + i))).collect();
        let writer_shared = SharedHostKvBacking {
            is_writer_rank: true,
            shared_byte_ranges: vec![vec![(32 << 20)..(64 << 20)], vec![(32 << 20)..(64 << 20)]],
        };
        let r0 = expand_kv_migration_quanta(
            &geom,
            Some(&writer_shared),
            &pairs,
            KV_MIGRATION_QUANTUM_BYTES,
        )
        .unwrap();
        assert_eq!(r0.len(), 3);
        assert!(r0.iter().all(|q| q.bytes == KV_MIGRATION_QUANTUM_BYTES));

        let peer_shared = SharedHostKvBacking {
            is_writer_rank: false,
            shared_byte_ranges: writer_shared.shared_byte_ranges.clone(),
        };
        let peer_d2h = expand_kv_migration_quanta(
            &geom,
            Some(&peer_shared),
            &pairs,
            KV_MIGRATION_QUANTUM_BYTES,
        )
        .unwrap();
        assert!(peer_d2h.is_empty());

        let promote_pairs: Vec<(PageId, PageId)> =
            (0..12).map(|i| (PageId(32 + i), PageId(i))).collect();
        let peer_h2d = expand_kv_migration_quanta(
            &geom,
            Some(&peer_shared),
            &promote_pairs,
            KV_MIGRATION_QUANTUM_BYTES,
        )
        .unwrap();
        assert_eq!(peer_h2d.len(), 3);
    }

    #[test]
    fn expand_quanta_clips_partial_overlap_against_read_only_peer_host_ranges() {
        let cache = test_geometry(8, &[("kv", 0x2000_0000, 3 << 20)]);
        let peer_shared = SharedHostKvBacking {
            is_writer_rank: false,
            shared_byte_ranges: vec![vec![(4 << 20)..(8 << 20)]],
        };
        let q1 = expand_kv_migration_quanta(
            &cache,
            Some(&peer_shared),
            &[(PageId(0), PageId(1))],
            KV_MIGRATION_QUANTUM_BYTES,
        )
        .unwrap();
        assert_eq!(q1[0].dsts, vec![0x2000_0000 + (3 << 20)]);
        assert_eq!(q1[0].sizes, vec![1 << 20]);

        let q2 = expand_kv_migration_quanta(
            &cache,
            Some(&peer_shared),
            &[(PageId(0), PageId(2))],
            KV_MIGRATION_QUANTUM_BYTES,
        )
        .unwrap();
        assert_eq!(q2[0].dsts, vec![0x2000_0000 + (8 << 20)]);
        assert_eq!(q2[0].srcs, vec![0x2000_0000 + (2 << 20)]);
        assert_eq!(q2[0].sizes, vec![1 << 20]);
    }
}
