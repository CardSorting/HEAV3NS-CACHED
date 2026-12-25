// SPDX-License-Identifier: Apache-2.0

//! Lossless KV-cache checkpoint codecs:
//! - `ZKV1/v1/64-pivots`: CPU-edge 64-pivot matrix predictor + 4-lane bit packing + Zstd.
//! - `GKV1/v2/64-pivots-rans32`: GPU/CPU-edge 64-pivot predictor + 32-way static rANS.
//! - Replica deduplication across tensor-parallel ranks and v4 `PackedLayout` planning.

#[cfg(feature = "codec")]
pub mod zkv1;
#[cfg(feature = "codec")]
pub mod gkv1;

use std::collections::BTreeMap;
use std::hash::Hasher;

use blake2::{Blake2b, Digest, digest::consts::U32};

use crate::geometry::{CacheGeometry, Plane, padded_bytes};
use crate::record::RankSizes;
#[cfg(feature = "codec")]
use crate::types::ChecksumDomain;
use crate::types::{Error, KvCompression, Result};

pub const REVISION_CPU: &str = "ZKV1/v1/64-pivots";
pub const REVISION_GPU: &str = "GKV1/v2/64-pivots-rans32";

pub const MAX_DIRECTORY: usize = 2 * 1024 * 1024;
pub const MAX_UNITS: usize = 16384;
pub const MAX_RANKS: usize = 64;

pub fn revision_for(compression: KvCompression) -> &'static str {
    match compression {
        KvCompression::Gpu => REVISION_GPU,
        KvCompression::Cpu | KvCompression::Off => REVISION_CPU,
    }
}

/// Fast 64-bit xxh3 checksum (used for raw v3 pages/rows and Literal v4 units).
pub fn xxh3(bytes: &[u8]) -> u64 {
    let mut hasher = twox_hash::XxHash3_64::new();
    hasher.write(bytes);
    hasher.finish()
}

pub fn crc32(bytes: &[u8]) -> u32 {
    crc32fast::hash(bytes)
}

pub fn crc32_chunks(chunks: &[&[u8]]) -> u32 {
    let mut hash = crc32fast::Hasher::new();
    for chunk in chunks {
        hash.update(chunk);
    }
    hash.finalize()
}

#[cfg(feature = "codec")]
pub fn cpu_pool() -> Result<&'static rayon::ThreadPool> {
    static POOL: std::sync::OnceLock<std::result::Result<rayon::ThreadPool, String>> =
        std::sync::OnceLock::new();
    POOL.get_or_init(|| {
        let threads = std::thread::available_parallelism()
            .map(|n| (n.get() / 2).clamp(1, 24))
            .unwrap_or(4);
        rayon::ThreadPoolBuilder::new()
            .num_threads(threads)
            .thread_name(|i| format!("heav3ns-kv-codec-{i}"))
            .start_handler(|_| {
                #[cfg(unix)]
                unsafe {
                    libc::nice(10);
                }
            })
            .build()
            .map_err(|e| format!("cannot start KV codec pool: {e}"))
    })
    .as_ref()
    .map_err(|e| Error::state(e.clone()))
}

#[cfg(feature = "codec")]
pub fn crc32_par(bytes: &[u8], pool: Option<&rayon::ThreadPool>) -> u32 {
    use rayon::prelude::*;
    const PAR_CRC_MIN: usize = 1 << 20;
    const PAR_CRC_CHUNK: usize = 1 << 20;
    let Some(pool) = pool.filter(|p| p.current_num_threads() > 1 && bytes.len() >= PAR_CRC_MIN)
    else {
        return crc32(bytes);
    };
    let parts: Vec<crc32fast::Hasher> = pool.install(|| {
        bytes
            .par_chunks(PAR_CRC_CHUNK)
            .map(|chunk| {
                let mut h = crc32fast::Hasher::new();
                h.update(chunk);
                h
            })
            .collect()
    });
    let mut combined = crc32fast::Hasher::new();
    for part in parts {
        combined.combine(&part);
    }
    combined.finalize()
}

#[cfg(feature = "codec")]
pub fn crc32_chunks_par(chunks: &[&[u8]], pool: Option<&rayon::ThreadPool>) -> u32 {
    use rayon::prelude::*;
    const PAR_CRC_MIN: usize = 1 << 20;
    if chunks.len() == 1 {
        return crc32_par(chunks[0], pool);
    }
    let total: usize = chunks.iter().map(|c| c.len()).sum();
    let Some(pool) = pool.filter(|p| p.current_num_threads() > 1 && total >= PAR_CRC_MIN) else {
        return crc32_chunks(chunks);
    };
    let parts: Vec<crc32fast::Hasher> = pool.install(|| {
        chunks
            .par_iter()
            .map(|chunk| {
                let mut h = crc32fast::Hasher::new();
                h.update(chunk);
                h
            })
            .collect()
    });
    let mut combined = crc32fast::Hasher::new();
    for part in parts {
        combined.combine(&part);
    }
    combined.finalize()
}

/// Typed interval encoding within a padded rank share.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum Encoding {
    Bytes = 0,
    Float32Matrix128 = 1,
    Bfloat16 = 2,
    Convolution20 = 20,
    Convolution32 = 32,
    Latent528 = 40,
    Index132 = 41,
    Fp8Page512 = 42,
    WindowFp4 = 45,
    LatentFp4 = 47,
    Latent576 = 48,
}

impl Encoding {
    pub fn from_u32(id: u32) -> Option<Self> {
        Some(match id {
            0 => Self::Bytes,
            1 => Self::Float32Matrix128,
            2 => Self::Bfloat16,
            20 => Self::Convolution20,
            32 => Self::Convolution32,
            40 => Self::Latent528,
            41 => Self::Index132,
            42 => Self::Fp8Page512,
            45 => Self::WindowFp4,
            47 => Self::LatentFp4,
            48 => Self::Latent576,
            _ => return None,
        })
    }

    pub fn page_spec(self) -> Option<PageSpec> {
        Some(match self {
            Self::Latent528 => PageSpec { kind: 40, block: 135_168, rows: 256, cols: 512, stride: 528, scale_w: 4, planar: false },
            Self::Index132 => PageSpec { kind: 41, block: 8_448, rows: 64, cols: 128, stride: 128, scale_w: 4, planar: true },
            Self::Fp8Page512 => PageSpec { kind: 42, block: 32_768, rows: 64, cols: 512, stride: 512, scale_w: 1, planar: false },
            Self::WindowFp4 => PageSpec { kind: 45, block: 33_792, rows: 64, cols: 512, stride: 528, scale_w: 1, planar: false },
            Self::LatentFp4 => PageSpec { kind: 47, block: 18_432, rows: 64, cols: 256, stride: 288, scale_w: 1, planar: false },
            Self::Latent576 => PageSpec { kind: 48, block: 73_728, rows: 128, cols: 512, stride: 576, scale_w: 1, planar: false },
            _ => return None,
        })
    }
}

/// Physical block geometry for compound KV page encodings.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PageSpec {
    pub kind: u32,
    pub block: usize,
    pub rows: usize,
    pub cols: usize,
    pub stride: usize,
    pub scale_w: u32,
    pub planar: bool,
}

/// Contiguous typed field within a rank share.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Field {
    pub offset: usize,
    pub length: usize,
    pub encoding: Encoding,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum UnitKind {
    Page = 0,
    Row = 1,
}

impl UnitKind {
    pub fn from_u8(v: u8) -> Option<Self> {
        match v {
            0 => Some(Self::Page),
            1 => Some(Self::Row),
            _ => None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum UnitRepr {
    Literal = 0,
    Packet = 1,
}

impl UnitRepr {
    pub fn from_u8(v: u8) -> Option<Self> {
        match v {
            0 => Some(Self::Literal),
            1 => Some(Self::Packet),
            _ => None,
        }
    }
}

/// One stored unit in a v4 packed checkpoint envelope.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
pub struct PackedUnit {
    pub kind: u8,
    pub logical_index: u64,
    pub stored_rank: u32,
    pub representation: u8,
    pub profile: Vec<u8>,
    pub original_length: u64,
    pub stored_length: u64,
    pub replicas: Vec<u32>,
    pub stored_crc: u32,
    pub original_crc: u32,
    pub raw_xxh3: u64,
}

impl PackedUnit {
    pub fn unit_kind(&self) -> Option<UnitKind> {
        UnitKind::from_u8(self.kind)
    }

    pub fn unit_repr(&self) -> Option<UnitRepr> {
        UnitRepr::from_u8(self.representation)
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
pub struct PackedOffer {
    pub first_page: u64,
    pub units: Vec<PackedUnit>,
}

/// Deduplicate byte-identical per-rank units into one stored unit with sorted `replicas`.
pub fn deduplicate_rank_units<'a>(
    kind: UnitKind,
    logical_index: u64,
    rank_payloads: &'a [(u32, PackedUnit, &'a [u8])],
) -> Vec<(PackedUnit, &'a [u8])> {
    let mut groups: BTreeMap<u32, (PackedUnit, &'a [u8])> = BTreeMap::new();
    let mut index_by_hash: Vec<(u64, usize, u32)> = Vec::new();
    for &(rank, ref unit, bytes) in rank_payloads {
        let digest = xxh3(bytes);
        let mut matched_rank = None;
        for &(h, len, leader_rank) in &index_by_hash {
            if h == digest && len == bytes.len() && groups[&leader_rank].1 == bytes {
                matched_rank = Some(leader_rank);
                break;
            }
        }
        if let Some(leader) = matched_rank {
            groups.get_mut(&leader).unwrap().0.replicas.push(rank);
        } else {
            let mut u = unit.clone();
            u.kind = kind as u8;
            u.logical_index = logical_index;
            u.stored_rank = rank;
            u.replicas.clear();
            groups.insert(rank, (u, bytes));
            index_by_hash.push((digest, bytes.len(), rank));
        }
    }
    for (u, _) in groups.values_mut() {
        u.replicas.sort_unstable();
    }
    groups.into_values().collect()
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PackedSpan {
    pub first: u32,
    pub pages: u32,
    pub row: bool,
    pub offset: u64,
    pub length: u64,
}

/// Validated physical layout of a v4 packed record.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct PackedLayout {
    pub offer: PackedOffer,
    offsets: Vec<u64>,
    pages: Vec<usize>,
}

impl PackedLayout {
    pub fn new(offer: PackedOffer, ranks: &[RankSizes], first: u64, tail: u32) -> Result<Self> {
        if ranks.is_empty()
            || ranks.len() > MAX_RANKS
            || offer.first_page != first
            || offer.units.is_empty()
            || offer.units.len() > MAX_UNITS
            || tail as usize > offer.units.len()
        {
            return Err(Error::invalid(
                "packed directory exceeds bounds or has the wrong first page",
            ));
        }
        for rank in ranks {
            if rank.planes.is_empty()
                || rank.planes.contains(&0)
                || rank.row_bytes == 0
                || padded_bytes(rank.row_bytes).is_none()
                || rank
                    .planes
                    .iter()
                    .try_fold(0u64, |n, &p| n.checked_add(padded_bytes(p)?))
                    .is_none()
            {
                return Err(Error::invalid("packed geometry exceeds address space"));
            }
        }
        let end = first
            .checked_add(tail.into())
            .ok_or_else(|| Error::invalid("packed page overflow"))?;
        let mut offsets = vec![0u64];
        let mut pages = Vec::new();
        let mut i = 0;
        for (kind, index) in (first..end)
            .map(|p| (UnitKind::Page, p))
            .chain(std::iter::once((UnitKind::Row, 0)))
        {
            pages.push(i);
            if kind == UnitKind::Row && i == offer.units.len() {
                break;
            }
            let mut seen = 0u64;
            let mut previous = None;
            while let Some(unit) = offer
                .units
                .get(i)
                .filter(|u| u.kind == kind as u8 && u.logical_index == index)
            {
                if previous.is_some_and(|p| p >= unit.stored_rank)
                    || unit.stored_length == 0
                    || unit.stored_length > unit.original_length
                    || unit.replicas.len() >= ranks.len()
                {
                    return Err(Error::invalid("invalid packed unit order or size"));
                }
                previous = Some(unit.stored_rank);
                match UnitRepr::from_u8(unit.representation) {
                    Some(UnitRepr::Literal)
                        if unit.profile.is_empty()
                            && unit.original_length == unit.stored_length
                            && unit.stored_crc == 0
                            && unit.original_crc == 0 => {}
                    Some(UnitRepr::Packet)
                        if unit.profile.len() == 32 && unit.raw_xxh3 == 0 => {}
                    _ => {
                        return Err(Error::invalid(
                            "unknown unit representation or checksum domain",
                        ));
                    }
                }
                let mut last_rep = None;
                for &rank in std::iter::once(&unit.stored_rank).chain(&unit.replicas) {
                    if rank as usize >= ranks.len() || last_rep.is_some_and(|p| p == rank) {
                        return Err(Error::invalid("invalid packed rank replica"));
                    }
                    if rank != unit.stored_rank && last_rep.is_some_and(|p| p > rank) {
                        return Err(Error::invalid("unsorted packed rank replicas"));
                    }
                    last_rep = Some(rank);
                    let expected = if kind == UnitKind::Page {
                        ranks[rank as usize].page_record_bytes()
                    } else {
                        ranks[rank as usize].row_record_bytes()
                    };
                    if unit.original_length != expected {
                        return Err(Error::invalid("packed unit size disagrees with geometry"));
                    }
                    let bit = 1u64 << rank;
                    if (seen & bit) != 0 {
                        return Err(Error::invalid("duplicate rank coverage in packed unit"));
                    }
                    seen |= bit;
                }
                let next_off = offsets
                    .last()
                    .unwrap()
                    .checked_add(unit.stored_length)
                    .ok_or_else(|| Error::invalid("packed payload offset overflow"))?;
                offsets.push(next_off);
                i += 1;
            }
            let full_mask = if ranks.len() == 64 {
                u64::MAX
            } else {
                (1u64 << ranks.len()) - 1
            };
            if seen != full_mask {
                return Err(Error::invalid("packed unit omits one or more ranks"));
            }
        }
        if i != offer.units.len() {
            return Err(Error::invalid("trailing units in packed offer"));
        }
        Ok(Self {
            offer,
            offsets,
            pages,
        })
    }

    pub fn offer(&self) -> &PackedOffer {
        &self.offer
    }

    pub fn page_count(&self) -> usize {
        self.pages.len().saturating_sub(1)
    }

    pub fn page_offset(&self, page: usize) -> u64 {
        self.offsets[self.pages[page]]
    }

    pub fn row_bytes(&self) -> u64 {
        let row_start = self.page_offset(self.page_count());
        *self.offsets.last().unwrap() - row_start
    }

    pub fn physical_bytes(&self) -> u64 {
        *self.offsets.last().unwrap()
    }

    pub fn unit_range(&self, unit_index: usize) -> std::ops::Range<u64> {
        self.offsets[unit_index]..self.offsets[unit_index + 1]
    }

    pub fn page_units(&self, page: usize) -> &[PackedUnit] {
        let start = self.pages[page];
        let end = self.pages[page + 1];
        &self.offer.units[start..end]
    }

    pub fn row_units(&self) -> &[PackedUnit] {
        let start = self.pages[self.page_count()];
        &self.offer.units[start..]
    }

    /// Return the contiguous unit slice covering `[first..first + count)` pages plus
    /// optional trailing row units (when `row == true` and `first + count == page_count()`).
    pub fn units(&self, first: usize, count: usize, row: bool) -> Option<&[PackedUnit]> {
        let end = first.checked_add(count)?;
        if end > self.page_count() || (row && (end != self.page_count() || self.row_bytes() == 0)) {
            return None;
        }
        let start_u = *self.pages.get(first)?;
        let end_u = if row {
            self.offer.units.len()
        } else {
            *self.pages.get(end)?
        };
        Some(&self.offer.units[start_u..end_u])
    }

    pub fn windows(&self, skip: u32, row: bool, max: u64) -> Vec<PackedSpan> {
        let mut windows = Vec::new();
        let mut i = skip as usize;
        while i < self.page_count() {
            let mut end = i + 1;
            let offset = self.page_offset(i);
            while end < self.page_count()
                && end - i < 64
                && self.page_offset(end + 1) - offset <= max
            {
                end += 1;
            }
            windows.push(PackedSpan {
                first: i as u32,
                pages: (end - i) as u32,
                row: false,
                offset,
                length: self.page_offset(end) - offset,
            });
            i = end;
        }
        if row && self.row_bytes() != 0 {
            windows.push(PackedSpan {
                first: self.page_count() as u32,
                pages: 0,
                row: true,
                offset: self.page_offset(self.page_count()),
                length: self.row_bytes(),
            });
        }
        windows
    }
}

/// Compute the 32-byte codec profile digest and `(page_fields, row_fields)` for `geometry`.
pub fn codec_profile(g: &CacheGeometry, revision: &str) -> Result<[u8; 32]> {
    let (_, _, digest) = extract_fields_and_profile(g, revision)?;
    Ok(digest)
}

pub(crate) type ExtractedCodecFields = ((usize, Vec<Field>), (usize, Vec<Field>), [u8; 32]);

pub(crate) fn extract_fields_and_profile(
    g: &CacheGeometry,
    revision: &str,
) -> Result<ExtractedCodecFields> {
    if revision != REVISION_CPU && revision != REVISION_GPU {
        return Err(Error::invalid("unsupported codec layout revision"));
    }
    for field in &g.codec_fields {
        let known =
            field.buffer == g.row.name || g.planes.iter().any(|plane| plane.name == field.buffer);
        if !known {
            return Err(Error::invalid(format!(
                "codec field references unknown buffer {}",
                field.buffer
            )));
        }
    }
    let mut hash = Blake2b::<U32>::new();
    hash.update(revision.as_bytes());
    hash.update(g.page_tokens.to_le_bytes());
    let mut build_fields = |planes: &[Plane]| -> Result<(usize, Vec<Field>)> {
        let mut fields = Vec::new();
        let mut base = 0u64;
        for plane in planes {
            let mut matched = false;
            let padded = padded_bytes(plane.unit_bytes)
                .and_then(|size| base.checked_add(size))
                .ok_or_else(|| Error::invalid("codec unit size overflow"))?;
            for field in g.codec_fields.iter().filter(|f| f.buffer == plane.name) {
                matched = true;
                if field
                    .offset
                    .checked_add(field.length)
                    .is_none_or(|end| end > plane.unit_bytes)
                {
                    return Err(Error::invalid(format!(
                        "codec field exceeds plane {}",
                        plane.name
                    )));
                }
                fields.push(Field {
                    offset: usize::try_from(base + field.offset)
                        .map_err(|_| Error::invalid("codec field offset exceeds usize"))?,
                    length: usize::try_from(field.length)
                        .map_err(|_| Error::invalid("codec field length exceeds usize"))?,
                    encoding: Encoding::from_u32(field.encoding)
                        .ok_or_else(|| Error::invalid("unsupported codec field encoding"))?,
                });
                hash.update((plane.name.len() as u64).to_le_bytes());
                hash.update(plane.name.as_bytes());
                hash.update(field.offset.to_le_bytes());
                hash.update(field.length.to_le_bytes());
                hash.update(field.encoding.to_le_bytes());
            }
            if !matched {
                return Err(Error::invalid(format!(
                    "codec layout has no field for plane {}",
                    plane.name
                )));
            }
            hash.update(plane.unit_bytes.to_le_bytes());
            base = padded;
        }
        let total = usize::try_from(base)
            .map_err(|_| Error::invalid("codec unit size exceeds usize"))?;
        Ok((total, fields))
    };
    let page_part = build_fields(&g.planes)?;
    let row_part = build_fields(std::slice::from_ref(&g.row))?;
    Ok((page_part, row_part, hash.finalize().into()))
}

#[cfg(feature = "codec")]
pub(crate) fn checksum_err(domain: ChecksumDomain) -> Error {
    Error::Checksum(domain)
}
