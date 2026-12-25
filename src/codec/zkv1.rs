// SPDX-License-Identifier: Apache-2.0

//! `ZKV1/v1/64-pivots` lossless KV-cache codec:
//! - 64-pivot low-rank float32 predictor for 128x128 recurrent state matrices
//!   (C++17 AVX2+FMA+BMI2+LZCNT / ARM NEON / scalar reference with strict IEEE-754 parity)
//! - 4-lane aligned-u32 branchless residual low-bit packing
//! - Byte-lane shuffle and compound page value/scale split-shuffle
//! - L1-tuned Zstandard compression with automatic `Literal` fallback

use std::borrow::Cow;
use std::cell::RefCell;

use rayon::prelude::*;

use super::{
    Encoding, Field, PackedUnit, UnitRepr, checksum_err, crc32_chunks_par, crc32_par, xxh3,
};
use crate::geometry::CacheGeometry;
use crate::types::{ChecksumDomain, Error, Result};

pub const MAGIC: u32 = u32::from_le_bytes(*b"ZKV1");
pub const VERSION: u32 = 1;
const HEADER: usize = 16;
const ENTRY: usize = 4;
const RAW_FLAG: u32 = 1 << 31;
const MAX_UNIT: usize = 256 << 20;
const MAX_FRAMES: usize = 65536;
pub const MATRIX_BYTES: usize = 65536;
pub const MATRIX_ELEMS: usize = 16384;
const MATRIX_GROUP: usize = 4;
const MATRIX_MAX_LOW_BYTES: usize = 3968 * 4 * 4;
const MAX_BYTE_FRAME: usize = 65_536;
const MAX_FRAME_BUF: usize = 135_168;
pub const PAGE_SCALE_TMP: usize = 4096;

const ZSTD_LEVEL: i32 = 1;
const ZSTD_WINDOW_LOG: u32 = 14;
const ZSTD_HASH_LOG: u32 = 10;
const ZSTD_MIN_MATCH: u32 = 7;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Transform {
    Raw,
    Shuffle(u32),
    PageSplit(u32),
    MatrixGroup(usize),
}

#[derive(Clone, Copy, Debug)]
struct Frame {
    offset: usize,
    raw_bytes: usize,
    transform: Transform,
}

unsafe extern "C" {
    pub fn kv_predict_pack_f32_128(
        raw_mat: *const u8,
        widths_out: *mut u8,
        low_out: *mut u8,
        lane_u32s: *mut u16,
    ) -> usize;
    pub fn kv_unpack_restore_f32_128(
        raw_mat: *mut u8,
        widths_in: *const u8,
        low_in: *const u8,
        low_len: usize,
        lane_u32s: *const u16,
    ) -> i32;
    pub fn kv_predict_pack_f32_128_scalar(
        raw_mat: *const u8,
        widths_out: *mut u8,
        low_out: *mut u8,
        lane_u32s: *mut u16,
    ) -> usize;
    pub fn kv_unpack_restore_f32_128_scalar(
        raw_mat: *mut u8,
        widths_in: *const u8,
        low_in: *const u8,
        low_len: usize,
        lane_u32s: *const u16,
    ) -> i32;
    fn kv_byte_shuffle(dst: *mut u8, src: *const u8, n: usize, width: u32, decode: bool);
    fn kv_page_split_shuffle(
        dst: *mut u8,
        src: *const u8,
        n: usize,
        kind: u32,
        decode: bool,
        tmp: *mut u8,
    ) -> i32;
}

pub(crate) fn unpack_restore_f32_128(
    raw_mat: &mut [u8],
    widths_in: &[u8],
    low_in: &[u8],
    lane_u32s: &[u16; 4],
) -> Result<()> {
    if raw_mat.len() != MATRIX_BYTES || widths_in.len() != MATRIX_ELEMS {
        return Err(Error::invalid("matrix decode buffer length mismatch"));
    }
    let rc = unsafe {
        kv_unpack_restore_f32_128(
            raw_mat.as_mut_ptr(),
            widths_in.as_ptr(),
            low_in.as_ptr(),
            low_in.len(),
            lane_u32s.as_ptr(),
        )
    };
    if rc < 0 {
        return Err(Error::invalid("invalid residual data in matrix frame"));
    }
    Ok(())
}

pub(crate) fn byte_shuffle_decode(dst: &mut [u8], src: &[u8], width: u32) {
    assert_eq!(dst.len(), src.len());
    assert!(width > 0 && src.len().is_multiple_of(width as usize));
    unsafe {
        kv_byte_shuffle(dst.as_mut_ptr(), src.as_ptr(), src.len(), width, true);
    }
}

pub(crate) fn page_split_decode(
    dst: &mut [u8],
    src: &[u8],
    kind: u32,
    tmp: &mut [u8],
) -> Result<()> {
    if dst.len() != src.len() || tmp.len() < PAGE_SCALE_TMP {
        return Err(Error::invalid("page split decode buffer length mismatch"));
    }
    let ok = unsafe {
        kv_page_split_shuffle(
            dst.as_mut_ptr(),
            src.as_ptr(),
            src.len(),
            kind,
            true,
            tmp.as_mut_ptr(),
        )
    };
    if ok < 0 {
        return Err(Error::invalid("page split inverse transform failed"));
    }
    Ok(())
}

struct WorkerState {
    cctx: zstd_safe::CCtx<'static>,
    dctx: zstd_safe::DCtx<'static>,
    widths: Vec<u8>,
    low: Vec<u8>,
    shuffle: Vec<u8>,
    comp: Vec<u8>,
    tmp: Vec<u8>,
}

impl WorkerState {
    fn new() -> Self {
        let mut cctx = zstd_safe::CCtx::create();
        use zstd_safe::CParameter;
        cctx.set_parameter(CParameter::CompressionLevel(ZSTD_LEVEL))
            .expect("zstd compression level");
        cctx.set_parameter(CParameter::WindowLog(ZSTD_WINDOW_LOG))
            .expect("zstd window log");
        cctx.set_parameter(CParameter::HashLog(ZSTD_HASH_LOG))
            .expect("zstd hash log");
        cctx.set_parameter(CParameter::MinMatch(ZSTD_MIN_MATCH))
            .expect("zstd min match");
        cctx.set_parameter(CParameter::ChecksumFlag(false))
            .expect("zstd checksum flag");
        cctx.set_parameter(CParameter::ContentSizeFlag(false))
            .expect("zstd content size flag");
        let dctx = zstd_safe::DCtx::create();
        Self {
            cctx,
            dctx,
            widths: vec![0; MATRIX_GROUP * MATRIX_ELEMS],
            low: vec![0; MATRIX_GROUP * (8 + MATRIX_MAX_LOW_BYTES)],
            shuffle: vec![0; MAX_FRAME_BUF],
            comp: vec![0; zstd_safe::compress_bound(MAX_FRAME_BUF)],
            tmp: vec![0; PAGE_SCALE_TMP],
        }
    }

    fn compress(&mut self, src: &[u8]) -> Result<usize> {
        self.cctx
            .compress2(&mut self.comp, src)
            .map_err(|_| Error::invalid("zstd frame compression failed"))
    }

    fn decompress(&mut self, dst: &mut [u8], src: &[u8]) -> Result<()> {
        let n = self
            .dctx
            .decompress(dst, src)
            .map_err(|_| Error::invalid("invalid zstd data in codec frame"))?;
        if n != dst.len() {
            return Err(Error::invalid("zstd frame decompressed to unexpected length"));
        }
        Ok(())
    }
}

thread_local! {
    static WORKER: RefCell<Option<WorkerState>> = const { RefCell::new(None) };
}

fn with_worker<T>(f: impl FnOnce(&mut WorkerState) -> T) -> T {
    WORKER.with(|cell| {
        let mut slot = cell.borrow_mut();
        let state = slot.get_or_insert_with(WorkerState::new);
        f(state)
    })
}

fn encode_frame(
    state: &mut WorkerState,
    frame: &Frame,
    source: &[u8],
    out: &mut [u8],
) -> Result<u32> {
    let raw = &source[frame.offset..frame.offset + frame.raw_bytes];
    debug_assert_eq!(out.len(), frame.raw_bytes);
    match frame.transform {
        Transform::MatrixGroup(count) => {
            let mut lpos = 0usize;
            for i in 0..count {
                let mat = &raw[i * MATRIX_BYTES..(i + 1) * MATRIX_BYTES];
                let mut lanes = [0u16; 4];
                let lb = unsafe {
                    kv_predict_pack_f32_128(
                        mat.as_ptr(),
                        state.widths.as_mut_ptr().add(i * MATRIX_ELEMS),
                        state.low.as_mut_ptr().add(lpos + 8),
                        lanes.as_mut_ptr(),
                    )
                };
                for (l, words) in lanes.iter().enumerate() {
                    state.low[lpos + 2 * l..lpos + 2 * l + 2].copy_from_slice(&words.to_le_bytes());
                }
                lpos += 8 + lb;
            }
            let wlen = count * MATRIX_ELEMS;
            let zlen = state
                .cctx
                .compress2(&mut state.comp, &state.widths[..wlen])
                .map_err(|_| Error::invalid("zstd matrix width compression failed"))?;
            let total = 4 + zlen + lpos;
            if total >= frame.raw_bytes {
                out.copy_from_slice(raw);
                return Ok(RAW_FLAG | frame.raw_bytes as u32);
            }
            out[..4].copy_from_slice(&(zlen as u32).to_le_bytes());
            out[4..4 + zlen].copy_from_slice(&state.comp[..zlen]);
            out[4 + zlen..total].copy_from_slice(&state.low[..lpos]);
            Ok(total as u32)
        }
        Transform::Raw => {
            let zlen = state.compress(raw)?;
            if zlen >= frame.raw_bytes {
                out.copy_from_slice(raw);
                return Ok(RAW_FLAG | frame.raw_bytes as u32);
            }
            out[..zlen].copy_from_slice(&state.comp[..zlen]);
            Ok(zlen as u32)
        }
        Transform::Shuffle(width) => {
            let n = frame.raw_bytes;
            unsafe {
                kv_byte_shuffle(state.shuffle.as_mut_ptr(), raw.as_ptr(), n, width, false);
            }
            let zlen = state
                .cctx
                .compress2(&mut state.comp, &state.shuffle[..n])
                .map_err(|_| Error::invalid("zstd frame compression failed"))?;
            if zlen >= n {
                out.copy_from_slice(raw);
                return Ok(RAW_FLAG | n as u32);
            }
            out[..zlen].copy_from_slice(&state.comp[..zlen]);
            Ok(zlen as u32)
        }
        Transform::PageSplit(kind) => {
            let n = frame.raw_bytes;
            let ok = unsafe {
                kv_page_split_shuffle(
                    state.shuffle.as_mut_ptr(),
                    raw.as_ptr(),
                    n,
                    kind,
                    false,
                    state.tmp.as_mut_ptr(),
                )
            };
            if ok < 0 {
                return Err(Error::invalid("page split transform failed"));
            }
            let zlen = state
                .cctx
                .compress2(&mut state.comp, &state.shuffle[..n])
                .map_err(|_| Error::invalid("zstd frame compression failed"))?;
            if zlen >= n {
                out.copy_from_slice(raw);
                return Ok(RAW_FLAG | n as u32);
            }
            out[..zlen].copy_from_slice(&state.comp[..zlen]);
            Ok(zlen as u32)
        }
    }
}

fn decode_frame(
    state: &mut WorkerState,
    frame: &Frame,
    is_raw: bool,
    payload: &[u8],
    dst: &mut [u8],
) -> Result<()> {
    debug_assert_eq!(dst.len(), frame.raw_bytes);
    if is_raw {
        if payload.len() != frame.raw_bytes {
            return Err(Error::invalid("raw codec frame length mismatch"));
        }
        dst.copy_from_slice(payload);
        return Ok(());
    }
    match frame.transform {
        Transform::MatrixGroup(count) => {
            if payload.len() < 4 {
                return Err(Error::invalid("short matrix codec frame"));
            }
            let zlen = u32::from_le_bytes(payload[..4].try_into().unwrap()) as usize;
            let rest = payload
                .get(4..)
                .ok_or_else(|| Error::invalid("short matrix codec frame"))?;
            let (zwidths, low_all) = rest
                .split_at_checked(zlen)
                .ok_or_else(|| Error::invalid("matrix width stream exceeds frame"))?;
            let wlen = count * MATRIX_ELEMS;
            let n = state
                .dctx
                .decompress(&mut state.widths[..wlen], zwidths)
                .map_err(|_| Error::invalid("invalid zstd data in matrix width stream"))?;
            if n != wlen {
                return Err(Error::invalid("matrix width stream length mismatch"));
            }
            let mut lpos = 0usize;
            for i in 0..count {
                let header = low_all
                    .get(lpos..lpos + 8)
                    .ok_or_else(|| Error::invalid("truncated matrix lane header"))?;
                let mut lanes = [0u16; 4];
                let mut lb = 0usize;
                for l in 0..4 {
                    lanes[l] = u16::from_le_bytes([header[2 * l], header[2 * l + 1]]);
                    lb += usize::from(lanes[l]) * 4;
                }
                let lane_slice = low_all
                    .get(lpos + 8..lpos + 8 + lb)
                    .ok_or_else(|| Error::invalid("truncated matrix low-bit lanes"))?;
                let mat = &mut dst[i * MATRIX_BYTES..(i + 1) * MATRIX_BYTES];
                let rc = unsafe {
                    kv_unpack_restore_f32_128(
                        mat.as_mut_ptr(),
                        state.widths.as_ptr().add(i * MATRIX_ELEMS),
                        lane_slice.as_ptr(),
                        lb,
                        lanes.as_ptr(),
                    )
                };
                if rc < 0 {
                    return Err(Error::invalid("invalid residual data in matrix frame"));
                }
                lpos += 8 + lb;
            }
            if lpos != low_all.len() {
                return Err(Error::invalid("trailing bytes in matrix codec frame"));
            }
            Ok(())
        }
        Transform::Raw => state.decompress(dst, payload),
        Transform::Shuffle(width) => {
            let n = frame.raw_bytes;
            let got = state
                .dctx
                .decompress(&mut state.shuffle[..n], payload)
                .map_err(|_| Error::invalid("invalid zstd data in codec frame"))?;
            if got != n {
                return Err(Error::invalid("zstd frame decompressed to unexpected length"));
            }
            unsafe {
                kv_byte_shuffle(dst.as_mut_ptr(), state.shuffle.as_ptr(), n, width, true);
            }
            Ok(())
        }
        Transform::PageSplit(kind) => {
            let n = frame.raw_bytes;
            let got = state
                .dctx
                .decompress(&mut state.shuffle[..n], payload)
                .map_err(|_| Error::invalid("invalid zstd data in codec frame"))?;
            if got != n {
                return Err(Error::invalid("zstd frame decompressed to unexpected length"));
            }
            let ok = unsafe {
                kv_page_split_shuffle(
                    dst.as_mut_ptr(),
                    state.shuffle.as_ptr(),
                    n,
                    kind,
                    true,
                    state.tmp.as_mut_ptr(),
                )
            };
            if ok < 0 {
                return Err(Error::invalid("page split inverse transform failed"));
            }
            Ok(())
        }
    }
}

/// Frame-partitioned `ZKV1/v1` codec plan for one padded rank share.
#[derive(Clone, Debug)]
pub struct Zkv1Plan {
    fields: Vec<Field>,
    frames: Vec<Frame>,
    original_bytes: usize,
}

impl Zkv1Plan {
    pub fn from_geometry(g: &CacheGeometry) -> Result<([Self; 2], [u8; 32])> {
        let ((page_bytes, page_fields), (row_bytes, row_fields), profile) =
            super::extract_fields_and_profile(g, super::REVISION_CPU)?;
        Ok((
            [
                Self::new(page_bytes, &page_fields)?,
                Self::new(row_bytes, &row_fields)?,
            ],
            profile,
        ))
    }

    pub fn new(original_bytes: usize, fields: &[Field]) -> Result<Self> {
        if original_bytes == 0 || original_bytes > MAX_UNIT {
            return Err(Error::invalid("codec unit size outside supported range"));
        }
        let mut plan = Self {
            fields: fields.to_vec(),
            frames: Vec::new(),
            original_bytes,
        };
        let mut end = 0;
        for field in fields {
            if field.offset < end
                || field.length == 0
                || field
                    .offset
                    .checked_add(field.length)
                    .is_none_or(|n| n > original_bytes)
            {
                return Err(Error::invalid("invalid codec field extent"));
            }
            plan.bytes(end, field.offset - end)?;
            plan.field(*field)?;
            end = field.offset + field.length;
        }
        plan.bytes(end, original_bytes - end)?;
        Ok(plan)
    }

    fn push(&mut self, offset: usize, raw_bytes: usize, transform: Transform) -> Result<()> {
        if self.frames.len() >= MAX_FRAMES {
            return Err(Error::invalid("too many codec frames"));
        }
        self.frames.push(Frame {
            offset,
            raw_bytes,
            transform,
        });
        Ok(())
    }

    fn bytes(&mut self, offset: usize, size: usize) -> Result<()> {
        for start in (0..size).step_by(MAX_BYTE_FRAME) {
            let n = (size - start).min(MAX_BYTE_FRAME);
            self.push(offset + start, n, Transform::Raw)?;
        }
        Ok(())
    }

    fn field(&mut self, field: Field) -> Result<()> {
        use Encoding::*;
        let Field {
            offset,
            length,
            encoding,
        } = field;
        let multiple = |size: usize| {
            if length.is_multiple_of(size) {
                Ok(())
            } else {
                Err(Error::invalid("field length disagrees with codec geometry"))
            }
        };
        match encoding {
            Bytes => self.bytes(offset, length)?,
            Float32Matrix128 => {
                multiple(MATRIX_BYTES)?;
                if offset % 4 != 0 {
                    return Err(Error::invalid("unaligned codec matrix"));
                }
                let total = length / MATRIX_BYTES;
                for m0 in (0..total).step_by(MATRIX_GROUP) {
                    let count = (total - m0).min(MATRIX_GROUP);
                    self.push(
                        offset + m0 * MATRIX_BYTES,
                        count * MATRIX_BYTES,
                        Transform::MatrixGroup(count),
                    )?;
                }
            }
            Bfloat16 | Convolution20 | Convolution32 => {
                let width = match encoding {
                    Bfloat16 => 2usize,
                    Convolution20 => 20,
                    _ => 32,
                };
                multiple(width)?;
                let chunk = (MAX_BYTE_FRAME / width) * width;
                for start in (0..length).step_by(chunk) {
                    let n = (length - start).min(chunk);
                    self.push(offset + start, n, Transform::Shuffle(width as u32))?;
                }
            }
            Latent528 | Index132 | Fp8Page512 | WindowFp4 | LatentFp4 | Latent576 => {
                let spec = encoding.page_spec().unwrap();
                multiple(spec.block)?;
                let chunk = (MAX_BYTE_FRAME / spec.block).max(1) * spec.block;
                for start in (0..length).step_by(chunk) {
                    let n = (length - start).min(chunk);
                    self.push(offset + start, n, Transform::PageSplit(spec.kind))?;
                }
            }
        }
        Ok(())
    }

    pub fn fields(&self) -> &[Field] {
        &self.fields
    }

    pub fn original_bytes(&self) -> usize {
        self.original_bytes
    }

    pub fn metadata(&self) -> usize {
        HEADER + self.frames.len() * ENTRY
    }

    pub fn max_packet(&self) -> usize {
        self.metadata() + self.original_bytes
    }

    fn entries(&self, packet: &[u8], total: usize) -> Result<Vec<(bool, std::ops::Range<usize>)>> {
        let word = |p| u32::from_le_bytes(packet[p..p + 4].try_into().unwrap());
        if packet.len() < self.metadata()
            || total < self.metadata()
            || total > self.max_packet()
            || word(0) != MAGIC
            || word(4) != VERSION
            || word(8) as usize != self.frames.len()
            || word(12) as usize != self.original_bytes
        {
            return Err(Error::invalid("invalid codec packet header"));
        }
        let mut pos = self.metadata();
        let mut ranges = Vec::with_capacity(self.frames.len());
        for (frame, entry) in self
            .frames
            .iter()
            .zip(packet[HEADER..self.metadata()].chunks_exact(ENTRY))
        {
            let word = u32::from_le_bytes(entry.try_into().unwrap());
            let is_raw = (word & RAW_FLAG) != 0;
            let len = (word & !RAW_FLAG) as usize;
            if is_raw {
                if len != frame.raw_bytes || len > total - pos {
                    return Err(Error::invalid("invalid raw codec frame extent"));
                }
            } else if len == 0 || len >= frame.raw_bytes || len > total - pos {
                return Err(Error::invalid("invalid codec frame payload extent"));
            }
            ranges.push((is_raw, pos..pos + len));
            pos += len;
        }
        if pos != total {
            return Err(Error::invalid("trailing codec packet bytes"));
        }
        Ok(ranges)
    }

    pub fn encode_in(
        &self,
        source: &[u8],
        out: &mut [u8],
        pool: Option<&rayon::ThreadPool>,
    ) -> Result<usize> {
        if source.len() != self.original_bytes {
            return Err(Error::invalid("codec input size mismatch"));
        }
        if out.len() < self.max_packet() {
            return Err(Error::invalid("codec packet buffer too small"));
        }
        for (chunk, word) in out[..HEADER].chunks_exact_mut(4).zip([
            MAGIC,
            VERSION,
            self.frames.len() as u32,
            source.len() as u32,
        ]) {
            chunk.copy_from_slice(&word.to_le_bytes());
        }
        let (directory, payload) = out.split_at_mut(self.metadata());
        let entries = &mut directory[HEADER..];
        let payload_base = payload.as_mut_ptr() as usize;
        let run_one = |(frame, entry): (&Frame, &mut [u8])| -> Result<()> {
            let slot = unsafe {
                std::slice::from_raw_parts_mut(
                    (payload_base + frame.offset) as *mut u8,
                    frame.raw_bytes,
                )
            };
            let word = with_worker(|state| encode_frame(state, frame, source, slot))?;
            entry.copy_from_slice(&word.to_le_bytes());
            Ok(())
        };
        if let Some(pool) = pool.filter(|p| p.current_num_threads() > 1 && self.frames.len() > 1)
        {
            pool.install(|| {
                self.frames
                    .par_iter()
                    .zip(entries.par_chunks_exact_mut(ENTRY))
                    .try_for_each(run_one)
            })?;
        } else {
            self.frames
                .iter()
                .zip(entries.chunks_exact_mut(ENTRY))
                .try_for_each(run_one)?;
        }
        let mut pos = 0usize;
        for (frame, entry) in self.frames.iter().zip(entries.chunks_exact(ENTRY)) {
            let word = u32::from_le_bytes(entry.try_into().unwrap());
            let len = (word & !RAW_FLAG) as usize;
            if frame.offset != pos {
                payload.copy_within(frame.offset..frame.offset + len, pos);
            }
            pos += len;
        }
        Ok(self.metadata() + pos)
    }

    pub fn decode_chunks(
        &self,
        chunks: &[&[u8]],
        dst: &mut [u8],
        pool: Option<&rayon::ThreadPool>,
    ) -> Result<()> {
        if dst.len() != self.original_bytes {
            return Err(Error::invalid("codec destination size mismatch"));
        }
        let input = Source::new(chunks)?;
        let ranges = self.entries(&input.range(0..self.metadata())?, input.len)?;
        let dst_base = dst.as_mut_ptr() as usize;
        let run_one =
            |(frame, (is_raw, range)): (&Frame, (bool, std::ops::Range<usize>))| -> Result<()> {
                let bytes = input.range(range)?;
                let target = unsafe {
                    std::slice::from_raw_parts_mut(
                        (dst_base + frame.offset) as *mut u8,
                        frame.raw_bytes,
                    )
                };
                with_worker(|state| decode_frame(state, frame, is_raw, &bytes, target))
            };
        if let Some(pool) = pool.filter(|p| p.current_num_threads() > 1 && self.frames.len() > 1)
        {
            pool.install(|| self.frames.par_iter().zip(ranges).try_for_each(run_one))
        } else {
            self.frames.iter().zip(ranges).try_for_each(run_one)
        }
    }

    pub fn encode_capture(
        &self,
        mut unit: PackedUnit,
        profile: &[u8; 32],
        source: &[u8],
        out: &mut [u8],
        pool: Option<&rayon::ThreadPool>,
    ) -> Result<(PackedUnit, usize)> {
        if source.len() != self.original_bytes {
            return Err(Error::invalid("codec input size mismatch"));
        }
        if out.len() < self.max_packet() {
            return Err(Error::invalid("codec capture buffer too small"));
        }
        let used = self.encode_in(source, out, pool)?;
        unit.original_length = source.len() as u64;
        if used < source.len() {
            unit.representation = UnitRepr::Packet as u8;
            unit.profile = profile.to_vec();
            unit.stored_crc = crc32_par(&out[..used], pool);
            unit.original_crc = crc32_par(source, pool);
            unit.stored_length = used as u64;
            unit.raw_xxh3 = 0;
            Ok((unit, used))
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

    pub fn decode_checked(
        &self,
        chunks: &[&[u8]],
        dst: &mut [u8],
        stored_crc: u32,
        original_crc: u32,
        pool: Option<&rayon::ThreadPool>,
    ) -> Result<()> {
        if crc32_chunks_par(chunks, pool) != stored_crc {
            return Err(checksum_err(ChecksumDomain::Stored));
        }
        self.decode_chunks(chunks, dst, pool)?;
        if crc32_par(dst, pool) != original_crc {
            return Err(checksum_err(ChecksumDomain::Original));
        }
        Ok(())
    }
}

struct Source<'a> {
    chunks: &'a [&'a [u8]],
    ends: Vec<usize>,
    len: usize,
}

impl<'a> Source<'a> {
    fn new(chunks: &'a [&'a [u8]]) -> Result<Self> {
        let mut len = 0usize;
        let ends = chunks
            .iter()
            .map(|s| {
                len = len
                    .checked_add(s.len())
                    .ok_or_else(|| Error::invalid("packet length overflow"))?;
                Ok(len)
            })
            .collect::<Result<_>>()?;
        Ok(Self { chunks, ends, len })
    }

    fn range(&self, range: std::ops::Range<usize>) -> Result<Cow<'a, [u8]>> {
        if range.end > self.len || range.is_empty() {
            return Err(Error::invalid("short codec packet"));
        }
        let i = self.ends.partition_point(|&end| end <= range.start);
        let start = range.start - (self.ends[i] - self.chunks[i].len());
        let first = &self.chunks[i][start..];
        if first.len() >= range.len() {
            return Ok((&first[..range.len()]).into());
        }
        let mut frame = Vec::with_capacity(range.len());
        frame.extend_from_slice(first);
        for chunk in &self.chunks[i + 1..] {
            let n = chunk.len().min(range.len() - frame.len());
            frame.extend_from_slice(&chunk[..n]);
            if frame.len() == range.len() {
                break;
            }
        }
        Ok(frame.into())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn zkv1_roundtrip_matrix_bf16_and_compound_page() {
        let mut raw = vec![0u8; MATRIX_BYTES + 4096 + 32_768];
        // Build a low-rank float32 128x128 matrix.
        for i in 0..128 {
            for j in 0..128 {
                let val = ((i as f32) * 0.25 + 1.0) * ((j as f32) * 0.125 - 0.5);
                let off = (j * 128 + i) * 4;
                raw[off..off + 4].copy_from_slice(&val.to_le_bytes());
            }
        }
        // BF16 region
        for k in 0..2048 {
            let off = MATRIX_BYTES + k * 2;
            raw[off] = (k & 0xff) as u8;
            raw[off + 1] = 0x3f;
        }
        // Fp8Page512 region
        for k in 0..32_768 {
            raw[MATRIX_BYTES + 4096 + k] = ((k % 17) as u8).wrapping_mul(3);
        }

        let plan = Zkv1Plan::new(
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
            .encode_capture(Default::default(), &[7; 32], &raw, &mut pkt, None)
            .unwrap();
        assert_eq!(unit.representation, UnitRepr::Packet as u8);
        assert!(used < raw.len());

        let mut decoded = vec![0u8; raw.len()];
        plan.decode_checked(&[&pkt[..used]], &mut decoded, unit.stored_crc, unit.original_crc, None)
            .unwrap();
        assert_eq!(decoded, raw);

        // Tamper detection
        pkt[used - 1] ^= 0xff;
        assert!(matches!(
            plan.decode_checked(&[&pkt[..used]], &mut decoded, unit.stored_crc, unit.original_crc, None),
            Err(Error::Checksum(ChecksumDomain::Stored))
        ));
    }

    #[test]
    fn simd_and_scalar_128x128_matrix_predictor_are_bit_exact() {
        let mut mat = vec![0u8; MATRIX_BYTES];
        for i in 0..MATRIX_ELEMS {
            let val = match i % 7 {
                0 => 0.0_f32,
                1 => -0.0_f32,
                2 => f32::from_bits(0x0000_0001), // subnormal
                3 => f32::INFINITY,
                4 => f32::NAN,
                _ => ((i as f32) * 0.0137).sin() * 12.5,
            };
            mat[i * 4..i * 4 + 4].copy_from_slice(&val.to_bits().to_le_bytes());
        }
        let mut w_simd = vec![0u8; MATRIX_ELEMS];
        let mut low_simd = vec![0u8; MATRIX_MAX_LOW_BYTES];
        let mut lanes_simd = [0u16; 4];
        let lb_simd = unsafe {
            kv_predict_pack_f32_128(
                mat.as_ptr(),
                w_simd.as_mut_ptr(),
                low_simd.as_mut_ptr(),
                lanes_simd.as_mut_ptr(),
            )
        };

        let mut w_scalar = vec![0u8; MATRIX_ELEMS];
        let mut low_scalar = vec![0u8; MATRIX_MAX_LOW_BYTES];
        let mut lanes_scalar = [0u16; 4];
        let lb_scalar = unsafe {
            kv_predict_pack_f32_128_scalar(
                mat.as_ptr(),
                w_scalar.as_mut_ptr(),
                low_scalar.as_mut_ptr(),
                lanes_scalar.as_mut_ptr(),
            )
        };

        assert_eq!(lb_simd, lb_scalar);
        assert_eq!(lanes_simd, lanes_scalar);
        assert_eq!(w_simd, w_scalar);
        assert_eq!(low_simd[..lb_simd], low_scalar[..lb_scalar]);

        let mut restored = vec![0u8; MATRIX_BYTES];
        let rc = unsafe {
            kv_unpack_restore_f32_128_scalar(
                restored.as_mut_ptr(),
                w_simd.as_ptr(),
                low_simd.as_ptr(),
                lb_simd,
                lanes_simd.as_ptr(),
            )
        };
        assert_eq!(rc, 0);
        assert_eq!(restored, mat);
    }
}
