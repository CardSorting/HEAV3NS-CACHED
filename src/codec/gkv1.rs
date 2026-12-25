// SPDX-License-Identifier: Apache-2.0

//! `GKV1/v2/64-pivots-rans32` lossless KV-cache codec:
//! - Plan layout, wire parser, and pure-Rust CPU encoder & decoder bit-exact with
//!   `native/kv_codec_gpu.cu`
//! - 32-way warp-interleaved 12-bit static rANS entropy coder (64 KiB chunks, RLE + sparse/dense)
//! - Embedded CUDA C++ source (`GPU_CODEC_CUDA_SOURCE`) for `nvcc --cubin` compilation

use std::cell::RefCell;

use rayon::prelude::*;

use super::zkv1::{
    MATRIX_BYTES, MATRIX_ELEMS, PAGE_SCALE_TMP, byte_shuffle_decode, kv_predict_pack_f32_128,
    page_split_decode, unpack_restore_f32_128,
};
use super::{
    Encoding, Field, PackedUnit, UnitRepr, checksum_err, crc32_chunks_par, crc32_par, xxh3,
};
use crate::geometry::CacheGeometry;
use crate::types::{ChecksumDomain, Error, Result};

/// Pure-CUDA source for `GKV1/v2` GPU-edge encoding/decoding kernels.
pub const GPU_CODEC_CUDA_SOURCE: &str = include_str!("../../native/kv_codec_gpu.cu");

pub const MAGIC: u32 = u32::from_le_bytes(*b"GKV1");
pub const VERSION: u32 = 2;
pub const HEADER_BYTES: usize = 24;
pub const RAW_FLAG: u32 = 1 << 31;
pub const ANS_CHUNK: usize = 65536;
pub const MAX_LANE_U32S: usize = 3968;
pub const LANE_STRIDE: usize = MAX_LANE_U32S + 2;

const RANS_LANES: usize = 32;
const RANS_PROB_BITS: u32 = 12;
const RANS_PROB_SCALE: u32 = 1 << RANS_PROB_BITS; // 4096
const RANS_L: u32 = 1 << 16; // 65536
const RANS_HDR_RESERVE: usize = 640;
const RANS_LANE_CAP_U16: usize = 1152;
pub const RANS_SLOT_STRIDE: usize = RANS_HDR_RESERVE + RANS_LANES * RANS_LANE_CAP_U16 * 2; // 74368 B
pub const CRC_BLOCKS: usize = 256;
pub const MAX_PAGE_BATCH: usize = 64;
const TARGET_PAGE_BATCH_BYTES: usize = 16 << 20;

#[derive(Clone, Copy, Debug)]
pub struct CopyOp {
    pub trans_offset: usize,
    pub ans_offset: usize,
    pub length: usize,
}

#[derive(Clone, Copy, Debug)]
pub struct TransformOp {
    pub offset: usize,
    pub length: usize,
    pub encoding: Encoding,
}

#[derive(Clone, Copy, Debug)]
enum CpuSource<T> {
    Bytes(T),
    Rows { values: T, suffix: T },
    Shuffled(usize),
}

#[derive(Clone, Debug)]
struct CpuRestore {
    sources: Vec<CpuSource<usize>>,
    gather: Vec<CopyOp>,
    scratch_bytes: usize,
}

#[derive(Default)]
struct Lane {
    start: Option<usize>,
    length: usize,
}

impl Lane {
    fn append(&mut self, copy: CopyOp, offset: usize) -> Result<()> {
        let start = *self.start.get_or_insert(copy.ans_offset);
        if offset != self.length || copy.ans_offset != start + offset {
            return Err(Error::invalid("noncontiguous GKV1 CPU restore lane"));
        }
        self.length += copy.length;
        Ok(())
    }

    fn finish(self, length: usize) -> Result<usize> {
        self.start
            .filter(|_| self.length == length)
            .ok_or_else(|| Error::invalid("incomplete GKV1 CPU restore lane"))
    }
}

impl CpuRestore {
    fn new(ops: &[TransformOp], copies: &[CopyOp]) -> Result<Self> {
        let mut scratch_bytes = 0;
        let mut sources: Vec<_> = ops
            .iter()
            .map(|op| match op.encoding.page_spec() {
                Some(s) if s.block == s.rows * s.cols => CpuSource::Bytes(Lane::default()),
                Some(s) if s.scale_w == 1 && !s.planar => CpuSource::Rows {
                    values: Lane::default(),
                    suffix: Lane::default(),
                },
                None if op.encoding == Encoding::Bytes => CpuSource::Bytes(Lane::default()),
                _ => {
                    let offset = scratch_bytes;
                    scratch_bytes += op.length;
                    CpuSource::Shuffled(offset)
                }
            })
            .collect();
        let mut gather = Vec::new();
        for &copy in copies {
            let i = ops.partition_point(|op| op.offset <= copy.trans_offset) - 1;
            let within = copy.trans_offset - ops[i].offset;
            match &mut sources[i] {
                CpuSource::Bytes(lane) => lane.append(copy, within)?,
                CpuSource::Rows { values, suffix } => {
                    let spec = ops[i].encoding.page_spec().unwrap();
                    let width = spec.rows * spec.cols;
                    let block = within / spec.block;
                    match within % spec.block {
                        0 => values.append(copy, block * width)?,
                        n if n == width => suffix.append(copy, block * (spec.block - width))?,
                        _ => return Err(Error::invalid("unexpected GKV1 CPU restore lane")),
                    }
                }
                CpuSource::Shuffled(start) => gather.push(CopyOp {
                    trans_offset: *start + within,
                    ..copy
                }),
            }
        }
        let sources = sources
            .into_iter()
            .zip(ops)
            .map(|(source, op)| match source {
                CpuSource::Bytes(lane) => Ok(CpuSource::Bytes(lane.finish(op.length)?)),
                CpuSource::Rows { values, suffix } => {
                    let spec = op.encoding.page_spec().unwrap();
                    let n = op.length / spec.block * spec.rows * spec.cols;
                    Ok(CpuSource::Rows {
                        values: values.finish(n)?,
                        suffix: suffix.finish(op.length - n)?,
                    })
                }
                CpuSource::Shuffled(start) => Ok(CpuSource::Shuffled(start)),
            })
            .collect::<Result<_>>()?;
        Ok(Self {
            sources,
            gather,
            scratch_bytes,
        })
    }
}

/// Validated `GKV1/v2` packet header, chunk directory, and matrix lane table.
#[derive(Clone, Debug)]
pub struct ParsedHeader {
    pub chunk_pkt_offs: Vec<u32>,
    pub chunk_words: Vec<u32>,
    pub lane_offs: Vec<u32>,
    pub lane_u32s: Vec<u16>,
    pub low_offset: usize,
    pub low_bytes: usize,
}

/// Static GPU/CPU transform & coalesced 32-way rANS chunk plan.
#[derive(Clone, Debug)]
pub struct Gkv1Plan {
    id: u64,
    original_bytes: usize,
    num_mats: usize,
    matrix_offsets: Vec<u64>,
    transforms: Vec<TransformOp>,
    coalesce: Vec<CopyOp>,
    cpu_restore: CpuRestore,
    chunk_offsets: Vec<usize>,
    chunk_sizes: Vec<usize>,
    ans_total_bytes: usize,
}

impl Gkv1Plan {
    pub fn from_geometry(g: &CacheGeometry) -> Result<([Self; 2], [u8; 32])> {
        let ((page_bytes, page_fields), (row_bytes, row_fields), profile) =
            super::extract_fields_and_profile(g, super::REVISION_GPU)?;
        Ok((
            [
                Self::new(page_bytes, &page_fields)?,
                Self::new(row_bytes, &row_fields)?,
            ],
            profile,
        ))
    }

    pub fn new(original_bytes: usize, fields: &[Field]) -> Result<Self> {
        if original_bytes == 0 {
            return Err(Error::invalid("GKV1 plan requires positive unit bytes"));
        }
        let mut intervals: Vec<(TransformOp, bool)> = Vec::new();
        let mut end = 0usize;
        for &f in fields {
            if f.offset < end
                || f.length == 0
                || f.offset
                    .checked_add(f.length)
                    .is_none_or(|n| n > original_bytes)
            {
                return Err(Error::invalid("invalid GKV1 codec field extent"));
            }
            if f.offset > end {
                intervals.push((
                    TransformOp {
                        offset: end,
                        length: f.offset - end,
                        encoding: Encoding::Bytes,
                    },
                    true,
                ));
            }
            intervals.push((
                TransformOp {
                    offset: f.offset,
                    length: f.length,
                    encoding: f.encoding,
                },
                false,
            ));
            end = f.offset + f.length;
        }
        if end < original_bytes {
            intervals.push((
                TransformOp {
                    offset: end,
                    length: original_bytes - end,
                    encoding: Encoding::Bytes,
                },
                true,
            ));
        }

        let mut matrix_offsets = Vec::new();
        let mut transforms = Vec::new();
        let mut pools: std::collections::BTreeMap<(u32, u32), Vec<(usize, usize)>> =
            std::collections::BTreeMap::new();

        for (op, is_gap) in intervals {
            match op.encoding {
                Encoding::Float32Matrix128 => {
                    let count = op.length / MATRIX_BYTES;
                    for i in 0..count {
                        matrix_offsets.push((op.offset + i * MATRIX_BYTES) as u64);
                    }
                }
                Encoding::Bytes => {
                    transforms.push(op);
                    let key = if is_gap { (u32::MAX, 0) } else { (0, 0) };
                    pools.entry(key).or_default().push((op.offset, op.length));
                }
                Encoding::Bfloat16 | Encoding::Convolution20 | Encoding::Convolution32 => {
                    transforms.push(TransformOp {
                        offset: op.offset,
                        length: op.length,
                        encoding: Encoding::Bfloat16,
                    });
                    let half = op.length / 2;
                    let tag = match op.encoding {
                        Encoding::Bfloat16 => 2,
                        Encoding::Convolution20 => 20,
                        _ => 32,
                    };
                    pools.entry((tag, 0)).or_default().push((op.offset, half));
                    pools
                        .entry((tag, 1))
                        .or_default()
                        .push((op.offset + half, half));
                }
                enc => {
                    let spec = enc
                        .page_spec()
                        .ok_or_else(|| Error::invalid("unsupported GKV1 field encoding"))?;
                    transforms.push(op);
                    let nval = spec.rows * spec.cols;
                    let ns = spec.block - nval;
                    let nblocks = op.length / spec.block;
                    for b in 0..nblocks {
                        let base = op.offset + b * spec.block;
                        pools.entry((spec.kind, 0)).or_default().push((base, nval));
                        if ns > 0 {
                            if spec.scale_w > 1 {
                                let lane_len = ns / spec.scale_w as usize;
                                for l in 0..spec.scale_w {
                                    pools.entry((spec.kind, 1 + l)).or_default().push((
                                        base + nval + l as usize * lane_len,
                                        lane_len,
                                    ));
                                }
                            } else {
                                pools
                                    .entry((spec.kind, 1))
                                    .or_default()
                                    .push((base + nval, ns));
                            }
                        }
                    }
                }
            }
        }

        let mut chunk_offsets = Vec::new();
        let mut chunk_sizes = Vec::new();
        let mut ans_pos = 0usize;

        let push_chunked =
            |start: usize, len: usize, offs: &mut Vec<usize>, szs: &mut Vec<usize>| {
                if len == 0 {
                    return;
                }
                let k = len.div_ceil(ANS_CHUNK);
                let mut p = 0;
                for i in 0..k {
                    let n = (len - p).div_ceil(k - i);
                    offs.push(start + p);
                    szs.push(n);
                    p += n;
                }
            };

        let num_mats = matrix_offsets.len();
        let widths_bytes = num_mats * MATRIX_ELEMS;
        if widths_bytes > 0 {
            push_chunked(0, widths_bytes, &mut chunk_offsets, &mut chunk_sizes);
            ans_pos = widths_bytes;
        }

        let mut coalesce = Vec::new();
        for spans in pools.values() {
            let pool_start = ans_pos;
            for &(trans_offset, length) in spans {
                coalesce.push(CopyOp {
                    trans_offset,
                    ans_offset: ans_pos,
                    length,
                });
                ans_pos += length;
            }
            push_chunked(
                pool_start,
                ans_pos - pool_start,
                &mut chunk_offsets,
                &mut chunk_sizes,
            );
        }

        let mut h = 0xcbf2_9ce4_8422_2325u64;
        let mut mix = |v: u64| {
            h ^= v;
            h = h.wrapping_mul(0x0100_0000_01b3);
        };
        mix(original_bytes as u64);
        mix(num_mats as u64);
        mix(chunk_sizes.len() as u64);
        mix(coalesce.len() as u64);
        mix(transforms.len() as u64);
        for t in &transforms {
            mix(t.offset as u64);
            mix(t.length as u64);
            mix(t.encoding as u64);
        }
        for &m in &matrix_offsets {
            mix(m);
        }
        for &o in &chunk_offsets {
            mix(o as u64);
        }
        for &s in &chunk_sizes {
            mix(s as u64);
        }
        for c in &coalesce {
            mix(c.trans_offset as u64);
            mix(c.ans_offset as u64);
            mix(c.length as u64);
        }

        Ok(Self {
            id: h,
            original_bytes,
            num_mats,
            matrix_offsets,
            cpu_restore: CpuRestore::new(&transforms, &coalesce)?,
            transforms,
            coalesce,
            chunk_offsets,
            chunk_sizes,
            ans_total_bytes: ans_pos,
        })
    }

    pub fn id(&self) -> u64 {
        self.id
    }
    pub fn original_bytes(&self) -> usize {
        self.original_bytes
    }
    pub fn num_chunks(&self) -> usize {
        self.chunk_sizes.len()
    }
    pub fn num_mats(&self) -> usize {
        self.num_mats
    }
    pub fn matrix_offsets(&self) -> &[u64] {
        &self.matrix_offsets
    }
    pub fn transforms(&self) -> &[TransformOp] {
        &self.transforms
    }
    pub fn coalesce(&self) -> &[CopyOp] {
        &self.coalesce
    }
    pub fn chunk_offsets(&self) -> &[usize] {
        &self.chunk_offsets
    }
    pub fn chunk_sizes(&self) -> &[usize] {
        &self.chunk_sizes
    }
    pub fn ans_total_bytes(&self) -> usize {
        self.ans_total_bytes
    }

    pub fn metadata_bytes(&self) -> usize {
        HEADER_BYTES + self.chunk_sizes.len() * 4 + self.num_mats * 8
    }

    pub fn max_packet(&self) -> usize {
        self.metadata_bytes() + self.original_bytes
    }

    pub fn page_batch_cap(page: &Self, row: &Self) -> usize {
        if page.original_bytes == 0 || page.num_mats > 0 || page.num_chunks() == 0 {
            return 1;
        }
        let page_slot = page
            .original_bytes
            .max(page.max_packet())
            .max(page.num_chunks() * RANS_SLOT_STRIDE);
        let target = row
            .original_bytes
            .max(row.max_packet())
            .max(TARGET_PAGE_BATCH_BYTES);
        (target / page_slot.max(1)).clamp(1, MAX_PAGE_BATCH)
    }

    pub fn workspace_bytes_estimate_pair(page: &Self, row: &Self) -> u64 {
        let batch = Self::page_batch_cap(page, row) as u64;
        let max_orig = (page.original_bytes as u64 * batch).max(row.original_bytes as u64);
        let max_pkt = (page.max_packet() as u64 * batch)
            .max(row.max_packet() as u64)
            .max(max_orig);
        let max_mats = page.num_mats.max(row.num_mats).max(1) as u64;
        let max_chunks = (page.num_chunks() as u64 * batch)
            .max(row.num_chunks() as u64)
            .max(1);
        let buf_a = max_orig
            .max(max_pkt)
            .max(max_chunks * RANS_SLOT_STRIDE as u64);
        let buf_b = max_orig.max(max_pkt);
        let buf_c = max_orig.max(max_mats * 4 * LANE_STRIDE as u64 * 4);
        buf_a + buf_b + buf_c + (8 << 20)
    }

    pub fn parse_packet_header(&self, pkt: &[u8]) -> Result<ParsedHeader> {
        self.parse_packet_header_prefix(pkt, pkt.len())
    }

    pub fn parse_packet_header_chunks(&self, chunks: &[&[u8]]) -> Result<(usize, ParsedHeader)> {
        let total: usize = chunks.iter().map(|c| c.len()).sum();
        let meta = self.metadata_bytes();
        if total < meta || total > self.max_packet() {
            return Err(Error::invalid("invalid GKV1 packet length"));
        }
        if let Some(first) = chunks.first()
            && first.len() >= meta
        {
            return Ok((
                total,
                self.parse_packet_header_prefix(&first[..meta], total)?,
            ));
        }
        let mut header = Vec::with_capacity(meta);
        for c in chunks {
            let need = meta - header.len();
            if need == 0 {
                break;
            }
            let take = c.len().min(need);
            header.extend_from_slice(&c[..take]);
        }
        Ok((total, self.parse_packet_header_prefix(&header, total)?))
    }

    fn parse_packet_header_prefix(&self, pkt: &[u8], total: usize) -> Result<ParsedHeader> {
        let meta = self.metadata_bytes();
        if total < meta || total > self.max_packet() || pkt.len() < meta {
            return Err(Error::invalid("invalid GKV1 packet length"));
        }
        let word = |p: usize| u32::from_le_bytes(pkt[p..p + 4].try_into().unwrap());
        let nc = self.num_chunks();
        if word(0) != MAGIC
            || word(4) != VERSION
            || word(8) as usize != self.original_bytes
            || word(12) as usize != nc
            || word(16) as usize != self.num_mats
        {
            return Err(Error::invalid("invalid GKV1 packet header"));
        }
        let low_bytes = word(20) as usize;
        let dir_end = HEADER_BYTES + nc * 4;
        let total_lanes = self.num_mats * 4;

        let mut chunk_pkt_offs = Vec::with_capacity(nc);
        let mut chunk_words = Vec::with_capacity(nc);
        let mut pos = meta;
        for i in 0..nc {
            let entry = word(HEADER_BYTES + i * 4);
            let is_raw = (entry & RAW_FLAG) != 0;
            let len = (entry & !RAW_FLAG) as usize;
            let expected_raw = self.chunk_sizes[i];
            if len > total - pos {
                return Err(Error::invalid("truncated GKV1 chunk"));
            }
            if is_raw {
                if len != expected_raw {
                    return Err(Error::invalid("invalid GKV1 raw chunk length"));
                }
            } else if len == 0 || len >= expected_raw {
                return Err(Error::invalid("invalid GKV1 compressed chunk length"));
            }
            chunk_pkt_offs.push(pos as u32);
            chunk_words.push(entry);
            pos += len;
        }
        if pos + low_bytes != total {
            return Err(Error::invalid("GKV1 payload length mismatch"));
        }

        let mut lane_offs = Vec::with_capacity(total_lanes);
        let mut lane_u32s = Vec::with_capacity(total_lanes);
        let mut expected_low = 0usize;
        for i in 0..total_lanes {
            let nw = u16::from_le_bytes([pkt[dir_end + i * 2], pkt[dir_end + i * 2 + 1]]);
            if usize::from(nw) > MAX_LANE_U32S {
                return Err(Error::invalid("GKV1 matrix lane exceeds maximum words"));
            }
            lane_offs.push(expected_low as u32);
            lane_u32s.push(nw);
            expected_low += usize::from(nw) * 4;
        }
        if expected_low != low_bytes {
            return Err(Error::invalid("GKV1 matrix low-bit byte count mismatch"));
        }

        Ok(ParsedHeader {
            chunk_pkt_offs,
            chunk_words,
            lane_offs,
            lane_u32s,
            low_offset: pos,
            low_bytes,
        })
    }

    /// Encode a rank share on CPU into `GKV1/v2` packet (or `Literal` fallback if incompressible).
    pub fn encode_capture_cpu(
        &self,
        mut unit: PackedUnit,
        profile: &[u8; 32],
        source: &[u8],
        out: &mut [u8],
        pool: Option<&rayon::ThreadPool>,
    ) -> Result<(PackedUnit, usize)> {
        if source.len() != self.original_bytes {
            return Err(Error::invalid("GKV1 encode input size mismatch"));
        }
        if out.len() < self.max_packet() {
            return Err(Error::invalid("GKV1 capture buffer too small"));
        }

        let mut trans_buf = vec![0u8; self.original_bytes];
        let mut low_buf = Vec::new();
        let mut lane_u32s = vec![0u16; self.num_mats * 4];
        let mut ans_buf = vec![0u8; self.ans_total_bytes];

        // 1. Matrix prediction & 4-lane packing.
        for (m, &mat_off) in self.matrix_offsets.iter().enumerate() {
            let off = mat_off as usize;
            let mut lanes = [0u16; 4];
            let mut tmp_low = [0u8; MAX_LANE_U32S * 4 * 4];
            let lb = unsafe {
                kv_predict_pack_f32_128(
                    source[off..off + MATRIX_BYTES].as_ptr(),
                    ans_buf[m * MATRIX_ELEMS..(m + 1) * MATRIX_ELEMS].as_mut_ptr(),
                    tmp_low.as_mut_ptr(),
                    lanes.as_mut_ptr(),
                )
            };
            lane_u32s[m * 4..m * 4 + 4].copy_from_slice(&lanes);
            low_buf.extend_from_slice(&tmp_low[..lb]);
        }

        // 2. Forward transforms + coalesce into `ans_buf`.
        let mut tmp_scale = [0u8; PAGE_SCALE_TMP];
        for op in &self.transforms {
            let src = &source[op.offset..op.offset + op.length];
            let dst = &mut trans_buf[op.offset..op.offset + op.length];
            match op.encoding {
                Encoding::Bytes => dst.copy_from_slice(src),
                Encoding::Bfloat16 => {
                    let half = op.length / 2;
                    for i in 0..half {
                        dst[i] = src[2 * i];
                        dst[half + i] = src[2 * i + 1];
                    }
                }
                enc => {
                    let spec = enc.page_spec().unwrap();
                    let nval = spec.rows * spec.cols;
                    let ns = spec.block - nval;
                    let sc_row = ns / spec.rows;
                    for blk in (0..op.length).step_by(spec.block) {
                        let s = &src[blk..blk + spec.block];
                        let d = &mut dst[blk..blk + spec.block];
                        if spec.planar || sc_row == 0 {
                            d[..nval].copy_from_slice(&s[..nval]);
                            if ns > 0 {
                                let elems = ns / spec.scale_w as usize;
                                for l in 0..spec.scale_w as usize {
                                    for i in 0..elems {
                                        d[nval + l * elems + i] =
                                            s[nval + i * spec.scale_w as usize + l];
                                    }
                                }
                            }
                        } else if spec.scale_w <= 1 {
                            for r in 0..spec.rows {
                                d[r * spec.cols..(r + 1) * spec.cols]
                                    .copy_from_slice(&s[r * spec.stride..r * spec.stride + spec.cols]);
                                d[nval + r * sc_row..nval + (r + 1) * sc_row].copy_from_slice(
                                    &s[r * spec.stride + spec.cols..(r + 1) * spec.stride],
                                );
                            }
                        } else {
                            for r in 0..spec.rows {
                                d[r * spec.cols..(r + 1) * spec.cols]
                                    .copy_from_slice(&s[r * spec.stride..r * spec.stride + spec.cols]);
                                tmp_scale[r * sc_row..(r + 1) * sc_row].copy_from_slice(
                                    &s[r * spec.stride + spec.cols..(r + 1) * spec.stride],
                                );
                            }
                            let elems = ns / spec.scale_w as usize;
                            for l in 0..spec.scale_w as usize {
                                for i in 0..elems {
                                    d[nval + l * elems + i] =
                                        tmp_scale[i * spec.scale_w as usize + l];
                                }
                            }
                        }
                    }
                }
            }
        }
        for c in &self.coalesce {
            ans_buf[c.ans_offset..c.ans_offset + c.length]
                .copy_from_slice(&trans_buf[c.trans_offset..c.trans_offset + c.length]);
        }

        // 3. Encode each rANS32 chunk.
        let nc = self.num_chunks();
        let encoded_chunks: Vec<(bool, Vec<u8>)> = if let Some(p) =
            pool.filter(|p| p.current_num_threads() > 1 && nc > 1)
        {
            p.install(|| {
                (0..nc)
                    .into_par_iter()
                    .map(|cid| {
                        let off = self.chunk_offsets[cid];
                        let sz = self.chunk_sizes[cid];
                        rans32_encode_chunk(&ans_buf[off..off + sz])
                    })
                    .collect()
            })
        } else {
            (0..nc)
                .map(|cid| {
                    let off = self.chunk_offsets[cid];
                    let sz = self.chunk_sizes[cid];
                    rans32_encode_chunk(&ans_buf[off..off + sz])
                })
                .collect()
        };

        let meta = self.metadata_bytes();
        let payload_len: usize = encoded_chunks.iter().map(|(_, b)| b.len()).sum();
        let total = meta + payload_len + low_buf.len();

        unit.original_length = source.len() as u64;
        if total < source.len() {
            out[0..4].copy_from_slice(&MAGIC.to_le_bytes());
            out[4..8].copy_from_slice(&VERSION.to_le_bytes());
            out[8..12].copy_from_slice(&(self.original_bytes as u32).to_le_bytes());
            out[12..16].copy_from_slice(&(nc as u32).to_le_bytes());
            out[16..20].copy_from_slice(&(self.num_mats as u32).to_le_bytes());
            out[20..24].copy_from_slice(&(low_buf.len() as u32).to_le_bytes());
            let dir_end = HEADER_BYTES + nc * 4;
            let mut pos = meta;
            for (i, (is_raw, bytes)) in encoded_chunks.iter().enumerate() {
                let word = if *is_raw {
                    RAW_FLAG | (bytes.len() as u32)
                } else {
                    bytes.len() as u32
                };
                out[HEADER_BYTES + i * 4..HEADER_BYTES + (i + 1) * 4]
                    .copy_from_slice(&word.to_le_bytes());
                out[pos..pos + bytes.len()].copy_from_slice(bytes);
                pos += bytes.len();
            }
            for (i, &nw) in lane_u32s.iter().enumerate() {
                out[dir_end + i * 2..dir_end + i * 2 + 2].copy_from_slice(&nw.to_le_bytes());
            }
            out[pos..pos + low_buf.len()].copy_from_slice(&low_buf);
            unit.representation = UnitRepr::Packet as u8;
            unit.profile = profile.to_vec();
            unit.stored_crc = crc32_par(&out[..total], pool);
            unit.original_crc = crc32_par(source, pool);
            unit.stored_length = total as u64;
            unit.raw_xxh3 = 0;
            Ok((unit, total))
        } else {
            out[..source.len()].copy_from_slice(source);
            unit.representation = UnitRepr::Literal as u8;
            unit.profile.clear();
            unit.stored_length = source.len() as u64;
            unit.stored_crc = 0;
            unit.original_crc = 0;
            unit.raw_xxh3 = xxh3(source);
            Ok((unit, source.len()))
        }
    }

    /// Verify `stored_crc`, decode a `GKV1/v2` packet on CPU, and verify `original_crc`.
    pub fn decode_checked_cpu(
        &self,
        chunks: &[&[u8]],
        out: &mut [u8],
        stored_crc: u32,
        original_crc: u32,
        pool: Option<&rayon::ThreadPool>,
    ) -> Result<()> {
        if out.len() != self.original_bytes {
            return Err(Error::invalid("GKV1 CPU decode destination length mismatch"));
        }
        if crc32_chunks_par(chunks, pool) != stored_crc {
            return Err(checksum_err(ChecksumDomain::Stored));
        }

        let scratch = CPU_DECODE_SCRATCH.with(|cell| cell.take());
        struct ReturnGuard {
            scratch: CpuDecodeScratch,
        }
        impl Drop for ReturnGuard {
            fn drop(&mut self) {
                self.scratch.trim();
                let returned = std::mem::take(&mut self.scratch);
                CPU_DECODE_SCRATCH.with(|cell| {
                    *cell.borrow_mut() = returned;
                });
            }
        }
        let mut guard = ReturnGuard { scratch };
        {
            let scratch = &mut guard.scratch;
            let pkt: &[u8] = if chunks.len() == 1 {
                chunks[0]
            } else {
                let total: usize = chunks.iter().map(|c| c.len()).sum();
                scratch.pkt_buf.clear();
                scratch.pkt_buf.reserve(total);
                for c in chunks {
                    scratch.pkt_buf.extend_from_slice(c);
                }
                &scratch.pkt_buf
            };

            let hdr = self.parse_packet_header(pkt)?;
            let nc = self.num_chunks();

            if scratch.ans_buf.len() < self.ans_total_bytes {
                scratch.ans_buf.resize(self.ans_total_bytes, 0);
            }
            let ans_buf = &mut scratch.ans_buf[..self.ans_total_bytes];
            if nc > 0 {
                let mut slices: Vec<&mut [u8]> = Vec::with_capacity(nc);
                let mut rest = &mut *ans_buf;
                for &sz in &self.chunk_sizes {
                    let (head, tail) = rest.split_at_mut(sz);
                    slices.push(head);
                    rest = tail;
                }
                let decode_one = |(dst, (&off, &entry)): (&mut [u8], (&u32, &u32))| {
                    let is_raw = (entry & RAW_FLAG) != 0;
                    let len = (entry & !RAW_FLAG) as usize;
                    let src = &pkt[off as usize..off as usize + len];
                    if is_raw {
                        dst.copy_from_slice(src);
                        Ok(())
                    } else {
                        rans32_decode_chunk(src, dst)
                    }
                };
                if let Some(p) = pool.filter(|p| p.current_num_threads() > 1 && nc > 1) {
                    p.install(|| {
                        slices
                            .into_par_iter()
                            .zip(hdr.chunk_pkt_offs.par_iter().zip(hdr.chunk_words.par_iter()))
                            .try_for_each(decode_one)
                    })?;
                } else {
                    for pair in slices
                        .into_iter()
                        .zip(hdr.chunk_pkt_offs.iter().zip(hdr.chunk_words.iter()))
                    {
                        decode_one(pair)?;
                    }
                }
            }

            if self.num_mats > 0 {
                let widths = &ans_buf[..self.num_mats * MATRIX_ELEMS];
                let low_all = &pkt[hdr.low_offset..hdr.low_offset + hdr.low_bytes];
                if let Some(p) = pool.filter(|p| p.current_num_threads() > 1 && self.num_mats > 1) {
                    let mut mat_slices: Vec<(usize, &mut [u8])> = Vec::with_capacity(self.num_mats);
                    let mut cursor = 0usize;
                    let mut rest = &mut *out;
                    for (m, &mat_off) in self.matrix_offsets.iter().enumerate() {
                        let off = mat_off as usize;
                        let (_, tail) = rest.split_at_mut(off - cursor);
                        let (mat_dst, after) = tail.split_at_mut(MATRIX_BYTES);
                        mat_slices.push((m, mat_dst));
                        cursor = off + MATRIX_BYTES;
                        rest = after;
                    }
                    p.install(|| {
                        mat_slices.into_par_iter().try_for_each(|(m, mat_dst)| {
                            let mat_lanes = [
                                hdr.lane_u32s[m * 4],
                                hdr.lane_u32s[m * 4 + 1],
                                hdr.lane_u32s[m * 4 + 2],
                                hdr.lane_u32s[m * 4 + 3],
                            ];
                            let lb: usize = mat_lanes.iter().map(|&w| usize::from(w) * 4).sum();
                            let lstart = hdr.lane_offs[m * 4] as usize;
                            unpack_restore_f32_128(
                                mat_dst,
                                &widths[m * MATRIX_ELEMS..(m + 1) * MATRIX_ELEMS],
                                &low_all[lstart..lstart + lb],
                                &mat_lanes,
                            )
                        })
                    })?;
                } else {
                    for (m, &mat_off) in self.matrix_offsets.iter().enumerate() {
                        let off = mat_off as usize;
                        let mat_lanes = [
                            hdr.lane_u32s[m * 4],
                            hdr.lane_u32s[m * 4 + 1],
                            hdr.lane_u32s[m * 4 + 2],
                            hdr.lane_u32s[m * 4 + 3],
                        ];
                        let lb: usize = mat_lanes.iter().map(|&w| usize::from(w) * 4).sum();
                        let lstart = hdr.lane_offs[m * 4] as usize;
                        unpack_restore_f32_128(
                            &mut out[off..off + MATRIX_BYTES],
                            &widths[m * MATRIX_ELEMS..(m + 1) * MATRIX_ELEMS],
                            &low_all[lstart..lstart + lb],
                            &mat_lanes,
                        )?;
                    }
                }
            }

            if !self.transforms.is_empty() {
                let restore = &self.cpu_restore;
                if scratch.trans_buf.len() < restore.scratch_bytes {
                    scratch.trans_buf.resize(restore.scratch_bytes, 0);
                }
                let trans_buf = &mut scratch.trans_buf[..restore.scratch_bytes];
                for c in &restore.gather {
                    trans_buf[c.trans_offset..c.trans_offset + c.length]
                        .copy_from_slice(&ans_buf[c.ans_offset..c.ans_offset + c.length]);
                }
                let apply_op =
                    |i: usize, dst: &mut [u8], tmp: &mut [u8; PAGE_SCALE_TMP]| -> Result<()> {
                        let op = &self.transforms[i];
                        match restore.sources[i] {
                            CpuSource::Bytes(start) => {
                                dst.copy_from_slice(&ans_buf[start..start + op.length]);
                            }
                            CpuSource::Rows { values, suffix } => {
                                let spec = op.encoding.page_spec().unwrap();
                                let width = spec.stride - spec.cols;
                                for ((row, data), tail) in dst
                                    .chunks_exact_mut(spec.stride)
                                    .zip(ans_buf[values..].chunks_exact(spec.cols))
                                    .zip(ans_buf[suffix..].chunks_exact(width))
                                {
                                    row[..spec.cols].copy_from_slice(data);
                                    row[spec.cols..].copy_from_slice(tail);
                                }
                            }
                            CpuSource::Shuffled(start) => {
                                let src = &trans_buf[start..start + op.length];
                                if op.encoding == Encoding::Bfloat16 {
                                    byte_shuffle_decode(dst, src, 2);
                                } else {
                                    let kind = op.encoding.page_spec().unwrap().kind;
                                    page_split_decode(dst, src, kind, tmp)?;
                                }
                            }
                        }
                        Ok(())
                    };
                if let Some(p) =
                    pool.filter(|p| p.current_num_threads() > 1 && self.transforms.len() > 1)
                {
                    let mut op_slices = Vec::with_capacity(self.transforms.len());
                    let mut cursor = 0usize;
                    let mut rest = &mut *out;
                    for op in &self.transforms {
                        let (_, tail) = rest.split_at_mut(op.offset - cursor);
                        let (dst, after) = tail.split_at_mut(op.length);
                        op_slices.push(dst);
                        cursor = op.offset + op.length;
                        rest = after;
                    }
                    p.install(|| {
                        op_slices.into_par_iter().enumerate().try_for_each_init(
                            || [0u8; PAGE_SCALE_TMP],
                            |tmp, (i, dst)| apply_op(i, dst, tmp),
                        )
                    })?;
                } else {
                    let mut tmp = [0u8; PAGE_SCALE_TMP];
                    for (i, op) in self.transforms.iter().enumerate() {
                        apply_op(i, &mut out[op.offset..op.offset + op.length], &mut tmp)?;
                    }
                }
            }

            if crc32_par(out, pool) != original_crc {
                return Err(checksum_err(ChecksumDomain::Original));
            }
            Ok(())
        }
    }
}

const MAX_RETAINED_DECODE_SCRATCH: usize = 2 << 20;

#[derive(Default)]
struct CpuDecodeScratch {
    pkt_buf: Vec<u8>,
    ans_buf: Vec<u8>,
    trans_buf: Vec<u8>,
}

impl CpuDecodeScratch {
    fn trim(&mut self) {
        for buf in [&mut self.pkt_buf, &mut self.ans_buf, &mut self.trans_buf] {
            if buf.capacity() > MAX_RETAINED_DECODE_SCRATCH {
                *buf = Vec::new();
            }
        }
    }
}

thread_local! {
    static CPU_DECODE_SCRATCH: RefCell<CpuDecodeScratch> = RefCell::new(CpuDecodeScratch::default());
    static RANS_LUT_SCRATCH: RefCell<Box<[u32; RANS_PROB_SCALE as usize]>> =
        RefCell::new(Box::new([0u32; RANS_PROB_SCALE as usize]));
}

/// Pure-Rust encoder for one 32-way interleaved 12-bit static rANS (or RLE/Raw) chunk,
/// bit-exact with `kv_codec_gpu.cu`'s `rans32_encode_chunk_impl`.
pub fn rans32_encode_chunk(src: &[u8]) -> (bool, Vec<u8>) {
    let raw_sz = src.len();
    if raw_sz == 0 {
        return (true, Vec::new());
    }
    let mut hist = [0u32; 256];
    for &b in src {
        hist[b as usize] += 1;
    }
    let mut active = 0usize;
    let mut only_sym = 0u8;
    let mut max_h = 0u32;
    let mut max_sym = 0usize;
    for (s, &h) in hist.iter().enumerate() {
        if h > 0 {
            active += 1;
            only_sym = s as u8;
            if h > max_h {
                max_h = h;
                max_sym = s;
            }
        }
    }
    if active == 1 && raw_sz > 2 {
        return (false, vec![1u8, only_sym]);
    }
    if active <= 1 || raw_sz <= 256 {
        return (true, src.to_vec());
    }

    // Hamilton / largest-remainder normalization to RANS_PROB_SCALE = 4096.
    let mut freq = [0u32; 256];
    let mut rem = [0u32; 256];
    let budget = (RANS_PROB_SCALE as u64) - (active as u64);
    let mut init_sum = 0u32;
    for s in 0..256 {
        if hist[s] > 0 {
            let prod = u64::from(hist[s]) * budget;
            freq[s] = 1 + (prod / raw_sz as u64) as u32;
            rem[s] = (prod % raw_sz as u64) as u32;
            init_sum += freq[s];
        }
    }
    let mut left = RANS_PROB_SCALE - init_sum;
    if left > 0 {
        let mut order: Vec<usize> = (0..256)
            .filter(|&s| hist[s] > 0 && freq[s] < 4095)
            .collect();
        order.sort_by(|&a, &b| rem[b].cmp(&rem[a]).then(a.cmp(&b)));
        for s in order {
            if left == 0 {
                break;
            }
            freq[s] += 1;
            left -= 1;
        }
        if left > 0 {
            freq[max_sym] += left;
        }
    }

    let mut cdf = [0u32; 256];
    let mut sum = 0u32;
    for s in 0..256 {
        cdf[s] = sum;
        sum += freq[s];
    }

    // Build header (mode 2 sparse or mode 3 dense).
    let mut out = Vec::new();
    if active <= 150 {
        out.push(2u8);
        out.push((active - 1) as u8);
        let mut active_freqs = Vec::with_capacity(active);
        for (s, &f) in freq.iter().enumerate() {
            if f > 0 {
                out.push(s as u8);
                active_freqs.push(f);
            }
        }
        let pairs = active / 2;
        for i in 0..pairs {
            let a = active_freqs[2 * i];
            let b = active_freqs[2 * i + 1];
            out.push((a & 0xff) as u8);
            out.push((((a >> 8) & 0x0f) | ((b & 0x0f) << 4)) as u8);
            out.push(((b >> 4) & 0xff) as u8);
        }
        if (active & 1) != 0 {
            let a = active_freqs[active - 1];
            out.push((a & 0xff) as u8);
            out.push(((a >> 8) & 0x0f) as u8);
        }
    } else {
        out.push(3u8);
        for i in 0..128 {
            let a = freq[2 * i];
            let b = freq[2 * i + 1];
            out.push((a & 0xff) as u8);
            out.push((((a >> 8) & 0x0f) | ((b & 0x0f) << 4)) as u8);
            out.push(((b >> 4) & 0xff) as u8);
        }
    }

    let mut states = [RANS_L; RANS_LANES];
    let mut lane_words: Vec<Vec<u16>> = vec![Vec::new(); RANS_LANES];
    for lane in 0..RANS_LANES {
        let cnt = if raw_sz > lane {
            (raw_sz - 1 - lane) / 32 + 1
        } else {
            0
        };
        let mut x = RANS_L;
        for k in (0..cnt).rev() {
            let s = src[k * 32 + lane] as usize;
            let f = freq[s];
            let c = cdf[s];
            let x_max = f << 20;
            if x >= x_max {
                if lane_words[lane].len() >= RANS_LANE_CAP_U16 {
                    return (true, src.to_vec());
                }
                lane_words[lane].push((x & 0xffff) as u16);
                x >>= 16;
            }
            let q = x / f;
            let r = x % f;
            x = (q << RANS_PROB_BITS) + r + c;
        }
        states[lane] = x;
        lane_words[lane].reverse();
    }

    for &st in &states {
        out.extend_from_slice(&st.to_le_bytes());
    }
    for lw in &lane_words {
        out.extend_from_slice(&(lw.len() as u16).to_le_bytes());
    }
    for lw in &lane_words {
        for &w in lw {
            out.extend_from_slice(&w.to_le_bytes());
        }
    }
    if out.len() >= raw_sz {
        return (true, src.to_vec());
    }
    (false, out)
}

/// Pure-Rust decoder for one 32-way interleaved 12-bit static rANS (or RLE) chunk.
pub fn rans32_decode_chunk(src: &[u8], dst: &mut [u8]) -> Result<()> {
    if src.len() < 2 {
        return Err(Error::invalid("truncated GKV1 rANS chunk"));
    }
    match src[0] {
        1 => {
            if src.len() != 2 {
                return Err(Error::invalid("invalid GKV1 RLE chunk length"));
            }
            dst.fill(src[1]);
            Ok(())
        }
        mode @ (2 | 3) => {
            let mut freq = [0u32; 256];
            let tbl_len;
            if mode == 2 {
                let k = usize::from(src[1]) + 1;
                let fbytes = (k * 12).div_ceil(8);
                tbl_len = 2 + k + fbytes;
                if !(2..=150).contains(&k) || src.len() < tbl_len + RANS_LANES * 6 {
                    return Err(Error::invalid("invalid GKV1 sparse rANS table"));
                }
                let syms = &src[2..2 + k];
                let fp = &src[2 + k..tbl_len];
                let mut prev = -1i32;
                for (i, &sym_byte) in syms.iter().enumerate() {
                    let s = i32::from(sym_byte);
                    if s <= prev {
                        return Err(Error::invalid("unsorted GKV1 sparse rANS symbols"));
                    }
                    prev = s;
                    let bi = (i >> 1) * 3;
                    let f = if (i & 1) == 0 {
                        u32::from(fp[bi]) | ((u32::from(fp[bi + 1]) & 0x0f) << 8)
                    } else {
                        (u32::from(fp[bi + 1]) >> 4) | (u32::from(fp[bi + 2]) << 4)
                    };
                    if f == 0 || f > 4095 {
                        return Err(Error::invalid("invalid GKV1 sparse rANS frequency"));
                    }
                    freq[s as usize] = f;
                }
                if (k & 1) != 0 && (fp[(k >> 1) * 3 + 1] & 0xf0) != 0 {
                    return Err(Error::invalid("non-zero GKV1 sparse rANS padding nibble"));
                }
            } else {
                tbl_len = 1 + 384;
                if src.len() < tbl_len + RANS_LANES * 6 {
                    return Err(Error::invalid("invalid GKV1 dense rANS table"));
                }
                let mut active = 0usize;
                let fp = &src[1..tbl_len];
                for s in (0..256).step_by(2) {
                    let bi = (s >> 1) * 3;
                    let a = u32::from(fp[bi]) | ((u32::from(fp[bi + 1]) & 0x0f) << 8);
                    let b = (u32::from(fp[bi + 1]) >> 4) | (u32::from(fp[bi + 2]) << 4);
                    if a > 4095 || b > 4095 {
                        return Err(Error::invalid("invalid GKV1 dense rANS frequency"));
                    }
                    freq[s] = a;
                    freq[s + 1] = b;
                    active += usize::from(a > 0) + usize::from(b > 0);
                }
                if active < 2 {
                    return Err(Error::invalid("invalid GKV1 dense rANS active count"));
                }
            }

            let mut cdf = [0u32; 256];
            let mut sum = 0u32;
            for s in 0..256 {
                cdf[s] = sum;
                sum += freq[s];
            }
            if sum != RANS_PROB_SCALE {
                return Err(Error::invalid("GKV1 rANS frequency sum mismatch"));
            }

            let mut states = [0u32; RANS_LANES];
            let mut p = tbl_len;
            for st in &mut states {
                let v = u32::from_le_bytes(src[p..p + 4].try_into().unwrap());
                if v < RANS_L {
                    return Err(Error::invalid("invalid GKV1 rANS initial state"));
                }
                *st = v;
                p += 4;
            }
            let mut lane_bytes = [0usize; RANS_LANES];
            let mut payload_bytes = 0usize;
            for lb in &mut lane_bytes {
                let nb = usize::from(u16::from_le_bytes([src[p], src[p + 1]])) * 2;
                *lb = nb;
                payload_bytes += nb;
                p += 2;
            }
            if p + payload_bytes != src.len() {
                return Err(Error::invalid("GKV1 rANS payload length mismatch"));
            }

            let mut lane_offs = [0usize; RANS_LANES];
            let mut cur = p;
            for lane in 0..RANS_LANES {
                lane_offs[lane] = cur;
                cur += lane_bytes[lane];
            }

            RANS_LUT_SCRATCH.with(|cell| {
                let mut lut = cell.borrow_mut();
                for s in 0..256 {
                    let f = freq[s] as usize;
                    if f > 0 {
                        let c = cdf[s] as usize;
                        let packed = (s as u32) | (freq[s] << 8) | (cdf[s] << 20);
                        lut[c..c + f].fill(packed);
                    }
                }
                let raw_sz = dst.len();
                for lane in 0..RANS_LANES {
                    let mut x = states[lane];
                    let mut lp = lane_offs[lane];
                    let lend = lp + lane_bytes[lane];
                    let mut idx = lane;
                    while idx < raw_sz {
                        let slot = (x & (RANS_PROB_SCALE - 1)) as usize;
                        let entry = lut[slot];
                        let sym = (entry & 0xff) as u8;
                        let f = (entry >> 8) & 0xfff;
                        let c = entry >> 20;
                        dst[idx] = sym;
                        x = f * (x >> RANS_PROB_BITS) + (slot as u32) - c;
                        if x < RANS_L {
                            if lp + 2 > lend {
                                return Err(Error::invalid("truncated GKV1 rANS lane stream"));
                            }
                            let w = u32::from(u16::from_le_bytes([src[lp], src[lp + 1]]));
                            lp += 2;
                            x = (x << 16) | w;
                        }
                        idx += RANS_LANES;
                    }
                    if lp != lend {
                        return Err(Error::invalid("trailing bytes in GKV1 rANS lane stream"));
                    }
                }
                Ok(())
            })
        }
        _ => Err(Error::invalid("unknown GKV1 rANS chunk mode")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rans32_roundtrips_rle_sparse_and_dense() {
        // RLE
        let rle = vec![0x42u8; 4096];
        let (is_raw, enc) = rans32_encode_chunk(&rle);
        assert!(!is_raw);
        assert_eq!(enc, vec![1u8, 0x42]);
        let mut dec = vec![0u8; rle.len()];
        rans32_decode_chunk(&enc, &mut dec).unwrap();
        assert_eq!(dec, rle);

        // Sparse
        let sparse: Vec<u8> = (0..8192).map(|i| ((i % 9) * 3) as u8).collect();
        let (is_raw, enc) = rans32_encode_chunk(&sparse);
        assert!(!is_raw);
        assert_eq!(enc[0], 2);
        let mut dec = vec![0u8; sparse.len()];
        rans32_decode_chunk(&enc, &mut dec).unwrap();
        assert_eq!(dec, sparse);

        // Dense
        let mut dense = Vec::with_capacity(32768);
        for i in 0..32768 {
            dense.push(if i % 5 == 0 {
                (i % 256) as u8
            } else {
                (i % 3) as u8
            });
        }
        let (is_raw, enc) = rans32_encode_chunk(&dense);
        assert!(!is_raw);
        assert_eq!(enc[0], 3);
        let mut dec = vec![0u8; dense.len()];
        rans32_decode_chunk(&enc, &mut dec).unwrap();
        assert_eq!(dec, dense);
    }

    #[test]
    fn gkv1_full_roundtrip_matrix_bf16_and_compound_page() {
        let mut raw = vec![0u8; MATRIX_BYTES + 4096 + 32_768];
        for i in 0..128 {
            for j in 0..128 {
                let val = ((i as f32) * 0.25 + 1.0) * ((j as f32) * 0.125 - 0.5);
                let off = (j * 128 + i) * 4;
                raw[off..off + 4].copy_from_slice(&val.to_le_bytes());
            }
        }
        for k in 0..2048 {
            let off = MATRIX_BYTES + k * 2;
            raw[off] = (k & 0xff) as u8;
            raw[off + 1] = 0x3f;
        }
        for k in 0..32_768 {
            raw[MATRIX_BYTES + 4096 + k] = ((k % 17) as u8).wrapping_mul(3);
        }

        let plan = Gkv1Plan::new(
            raw.len(),
            &[
                Field {
                    offset: 0,
                    length: MATRIX_BYTES,
                    encoding: Encoding::Float32Matrix128,
                },
                Field {
                    offset: MATRIX_BYTES,
                    length: 4096,
                    encoding: Encoding::Bfloat16,
                },
                Field {
                    offset: MATRIX_BYTES + 4096,
                    length: 32_768,
                    encoding: Encoding::Fp8Page512,
                },
            ],
        )
        .unwrap();

        let mut pkt = vec![0u8; plan.max_packet()];
        let (unit, used) = plan
            .encode_capture_cpu(Default::default(), &[9; 32], &raw, &mut pkt, None)
            .unwrap();
        assert_eq!(unit.representation, UnitRepr::Packet as u8);
        assert!(used < raw.len());

        let mut decoded = vec![0u8; raw.len()];
        plan.decode_checked_cpu(
            &[&pkt[..used]],
            &mut decoded,
            unit.stored_crc,
            unit.original_crc,
            None,
        )
        .unwrap();
        assert_eq!(decoded, raw);
        assert!(GPU_CODEC_CUDA_SOURCE.contains("kv_rans32_encode_gpu"));
    }
}
