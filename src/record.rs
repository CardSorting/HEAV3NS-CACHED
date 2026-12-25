// SPDX-License-Identifier: Apache-2.0

//! Self-describing `.ckpt` record format (v3 raw & v4 packed), atomic file writes,
//! row-truncation compaction, exclusive directory locking, and self-healing
//! CRC32-framed `.catalog` sidecar acceleration.

use std::collections::HashMap;
use std::fmt::Write as _;
use std::fs::{self, File, OpenOptions};
use std::io::{self, BufReader, BufWriter, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

#[cfg(unix)]
use std::os::fd::AsRawFd as _;
#[cfg(unix)]
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};

use crate::codec::{MAX_DIRECTORY, PackedLayout, PackedOffer, PackedUnit, crc32, xxh3};
use crate::geometry::{CacheGeometry, Layout, padded_bytes};
use crate::types::{BLOCK_BYTES, ChecksumDomain, Error, PrefixKey, Result, RetentionRole};

pub const MAGIC: [u8; 8] = *b"FLARECKP";
pub const RAW_VERSION: u32 = 3;
pub const PACKED_VERSION: u32 = 4;
const LEGACY_VERSION: u32 = 1;
const LEGACY_REPLICATED_VERSION: u32 = 2;
const REPLICATED: u32 = 1 << 31;
const REPLICATED_ROW: u32 = 1 << 30;
pub const HEADER_BYTES: usize = BLOCK_BYTES as usize;
pub const EXTENSION: &str = "ckpt";
const FIXED_FIELD_BYTES: usize = 177;

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct RankSizes {
    pub planes: Vec<u64>,
    pub row_bytes: u64,
}

impl RankSizes {
    pub fn page_record_bytes(&self) -> u64 {
        self.planes
            .iter()
            .map(|&s| padded_bytes(s).expect("plane padded overflow"))
            .sum()
    }

    pub fn row_record_bytes(&self) -> u64 {
        padded_bytes(self.row_bytes).expect("row padded overflow")
    }

    fn encoded_bytes(&self, version: u32) -> usize {
        let plane_bytes = if version == RAW_VERSION { 4 } else { 8 };
        4 + plane_bytes * self.planes.len() + 8
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Replication {
    pub pages: bool,
    pub row: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct RecordHeader {
    pub packed: Option<Arc<PackedLayout>>,
    pub identity: [u8; 32],
    pub fingerprint: [u8; 16],
    pub flags: u32,
    pub key: PrefixKey,
    pub parent: Option<PrefixKey>,
    pub bucket: [u8; 16],
    pub page_tokens: u64,
    pub tail_pages: u32,
    pub ranks: Vec<RankSizes>,
    pub page_segment: u64,
    pub row_segment: u64,
    pub row_checksum: u64,
    pub created: u64,
}

impl RecordHeader {
    pub fn capture_role(&self) -> RetentionRole {
        RetentionRole::from_u8(((self.flags >> 8) & 3) as u8).unwrap_or(RetentionRole::Endpoint)
    }

    pub fn with_capture_role(mut self, role: RetentionRole) -> Self {
        self.flags = (self.flags & !(3 << 8)) | ((role as u32) << 8);
        self
    }

    pub fn replication(&self) -> Replication {
        Replication {
            pages: (self.flags & REPLICATED) != 0,
            row: (self.flags & REPLICATED_ROW) != 0,
        }
    }

    pub fn with_replication(mut self, rep: Replication) -> Self {
        self.flags &= !(REPLICATED | REPLICATED_ROW);
        if rep.pages {
            self.flags |= REPLICATED;
        }
        if rep.row {
            self.flags |= REPLICATED_ROW;
        }
        self
    }

    pub fn page_record_bytes(&self) -> u64 {
        if self.replication().pages {
            self.ranks.first().map_or(0, RankSizes::page_record_bytes)
        } else {
            self.ranks.iter().map(RankSizes::page_record_bytes).sum()
        }
    }

    pub fn row_record_bytes(&self) -> u64 {
        if self.replication().row {
            self.ranks.first().map_or(0, RankSizes::row_record_bytes)
        } else {
            self.ranks.iter().map(RankSizes::row_record_bytes).sum()
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub fn from_ranks(
        page_tokens: u64,
        ranks: Vec<RankSizes>,
        identity: [u8; 32],
        fingerprint: [u8; 16],
        key: PrefixKey,
        parent: Option<PrefixKey>,
        bucket: [u8; 16],
        tail_pages: u32,
        created: SystemTime,
    ) -> Result<Self> {
        let mut header = Self {
            packed: None,
            identity,
            fingerprint,
            flags: 0,
            key,
            parent,
            bucket,
            page_tokens,
            tail_pages,
            ranks,
            page_segment: 0,
            row_segment: 0,
            row_checksum: 0,
            created: created
                .duration_since(UNIX_EPOCH)
                .map_or(0, |d| d.as_secs()),
        };
        header.derive_offsets()?;
        header.validate()?;
        Ok(header)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn new(
        geometry: &[CacheGeometry],
        identity: [u8; 32],
        fingerprint: [u8; 16],
        key: PrefixKey,
        parent: Option<PrefixKey>,
        bucket: [u8; 16],
        tail_pages: u32,
        created: SystemTime,
    ) -> Result<Self> {
        let layout = Layout::new(geometry)?;
        let ranks: Vec<RankSizes> = geometry
            .iter()
            .map(|g| RankSizes {
                planes: g.planes.iter().map(|p| p.unit_bytes).collect(),
                row_bytes: g.row.unit_bytes,
            })
            .collect();
        let mut header = Self {
            packed: None,
            identity,
            fingerprint,
            flags: 0,
            key,
            parent,
            bucket,
            page_tokens: layout.page_tokens,
            tail_pages,
            ranks,
            page_segment: 0,
            row_segment: 0,
            row_checksum: 0,
            created: created
                .duration_since(UNIX_EPOCH)
                .map_or(0, |d| d.as_secs()),
        };
        header.derive_offsets()?;
        header.validate()?;
        Ok(header)
    }

    fn derive_offsets(&mut self) -> Result<()> {
        let checksum_bytes = u64::from(self.tail_pages)
            .checked_mul(8)
            .and_then(padded_bytes)
            .ok_or_else(|| Error::invalid("checksum segment overflow"))?;
        self.page_segment = HEADER_BYTES as u64 + checksum_bytes;
        let page_rec: u64 = if self.replication().pages {
            self.ranks
                .first()
                .map_or(0, RankSizes::page_record_bytes)
        } else {
            self.ranks.iter().map(RankSizes::page_record_bytes).sum()
        };
        let total_pages = u64::from(self.tail_pages)
            .checked_mul(page_rec)
            .ok_or_else(|| Error::invalid("page segment overflow"))?;
        self.row_segment = self
            .page_segment
            .checked_add(total_pages)
            .ok_or_else(|| Error::invalid("row segment overflow"))?;
        Ok(())
    }

    pub fn with_packed(mut self, offer: PackedOffer) -> Result<Self> {
        if self.page_tokens == 0 {
            return Err(Error::invalid("zero page tokens"));
        }
        let first = self
            .parent
            .map_or(0, |p| p.consumed_tokens / self.page_tokens);
        let layout = PackedLayout::new(offer, &self.ranks, first, self.tail_pages)?;
        let dir = encode_v4_directory(&self.ranks, layout.offer());
        if dir.len() > MAX_DIRECTORY {
            return Err(Error::invalid("oversized v4 directory"));
        }
        self.page_segment = HEADER_BYTES as u64 + dir.len() as u64;
        self.row_segment = self
            .page_segment
            .checked_add(layout.page_offset(layout.page_count()))
            .ok_or_else(|| Error::invalid("v4 page offset overflow"))?;
        self.row_checksum = 0;
        self.flags &= !(REPLICATED | REPLICATED_ROW);
        self.packed = Some(Arc::new(layout));
        self.validate()?;
        Ok(self)
    }

    pub fn validate(&self) -> Result<()> {
        if self.key.consumed_tokens == 0 || self.page_tokens == 0 || self.ranks.is_empty() {
            return Err(Error::invalid("record header missing key, page_tokens, or ranks"));
        }
        let parent_tokens = self.parent.map_or(0, |p| p.consumed_tokens);
        if self.key.consumed_tokens <= parent_tokens
            || self.key.consumed_tokens / self.page_tokens - parent_tokens / self.page_tokens
                != u64::from(self.tail_pages)
        {
            return Err(Error::invalid("record header tail_pages mismatch"));
        }
        Ok(())
    }

    pub fn encode(&self) -> Result<[u8; HEADER_BYTES]> {
        let mut buf = [0u8; HEADER_BYTES];
        let version = if self.packed.is_some() {
            PACKED_VERSION
        } else {
            RAW_VERSION
        };
        buf[0..8].copy_from_slice(&MAGIC);
        buf[8..12].copy_from_slice(&version.to_le_bytes());
        buf[12..16].copy_from_slice(&self.flags.to_le_bytes());
        buf[16..48].copy_from_slice(&self.identity);
        buf[48..64].copy_from_slice(&self.fingerprint);
        buf[64..72].copy_from_slice(&self.key.consumed_tokens.to_le_bytes());
        buf[72..88].copy_from_slice(&self.key.digest);
        if let Some(parent) = self.parent {
            buf[88] = 1;
            buf[89..97].copy_from_slice(&parent.consumed_tokens.to_le_bytes());
            buf[97..113].copy_from_slice(&parent.digest);
        }
        buf[113..129].copy_from_slice(&self.bucket);
        buf[129..137].copy_from_slice(&self.page_tokens.to_le_bytes());
        buf[137..141].copy_from_slice(&self.tail_pages.to_le_bytes());
        buf[141..149].copy_from_slice(&self.page_segment.to_le_bytes());
        buf[149..157].copy_from_slice(&self.row_segment.to_le_bytes());
        buf[157..165].copy_from_slice(&self.row_checksum.to_le_bytes());
        buf[165..173].copy_from_slice(&self.created.to_le_bytes());
        buf[173..177].copy_from_slice(&(self.ranks.len() as u32).to_le_bytes());

        if let Some(layout) = &self.packed {
            let dir = encode_v4_directory(&self.ranks, layout.offer());
            buf[177..181].copy_from_slice(&0u32.to_le_bytes());
            buf[181..185].copy_from_slice(&(dir.len() as u32).to_le_bytes());
        } else {
            let mut pos = FIXED_FIELD_BYTES;
            for rank in &self.ranks {
                let need = rank.encoded_bytes(RAW_VERSION);
                if pos + need > HEADER_BYTES {
                    return Err(Error::invalid("rank geometry exceeds 4 KiB header"));
                }
                buf[pos..pos + 4].copy_from_slice(&(rank.planes.len() as u32).to_le_bytes());
                pos += 4;
                for &p in &rank.planes {
                    let p32 = u32::try_from(p)
                        .map_err(|_| Error::invalid("plane size exceeds u32 in v3 header"))?;
                    buf[pos..pos + 4].copy_from_slice(&p32.to_le_bytes());
                    pos += 4;
                }
                buf[pos..pos + 8].copy_from_slice(&rank.row_bytes.to_le_bytes());
                pos += 8;
            }
        }
        Ok(buf)
    }

    pub fn encode_full(&self) -> Result<Vec<u8>> {
        let fixed = self.encode()?;
        if let Some(layout) = &self.packed {
            let dir = encode_v4_directory(&self.ranks, layout.offer());
            let mut out = Vec::with_capacity(HEADER_BYTES + dir.len());
            out.extend_from_slice(&fixed);
            out.extend_from_slice(&dir);
            Ok(out)
        } else {
            Ok(fixed.to_vec())
        }
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        if bytes.len() < HEADER_BYTES || bytes[0..8] != MAGIC {
            return Err(Error::invalid("invalid checkpoint record magic or length"));
        }
        let version = u32::from_le_bytes(bytes[8..12].try_into().unwrap());
        if !matches!(
            version,
            LEGACY_VERSION | LEGACY_REPLICATED_VERSION | RAW_VERSION | PACKED_VERSION
        ) {
            return Err(Error::invalid("unsupported checkpoint record version"));
        }
        let flags = u32::from_le_bytes(bytes[12..16].try_into().unwrap());
        let identity: [u8; 32] = bytes[16..48].try_into().unwrap();
        let fingerprint: [u8; 16] = bytes[48..64].try_into().unwrap();
        let key = PrefixKey {
            consumed_tokens: u64::from_le_bytes(bytes[64..72].try_into().unwrap()),
            digest: bytes[72..88].try_into().unwrap(),
        };
        let parent = match bytes[88] {
            0 => None,
            1 => Some(PrefixKey {
                consumed_tokens: u64::from_le_bytes(bytes[89..97].try_into().unwrap()),
                digest: bytes[97..113].try_into().unwrap(),
            }),
            _ => return Err(Error::invalid("invalid parent presence byte")),
        };
        let bucket: [u8; 16] = bytes[113..129].try_into().unwrap();
        let page_tokens = u64::from_le_bytes(bytes[129..137].try_into().unwrap());
        let tail_pages = u32::from_le_bytes(bytes[137..141].try_into().unwrap());
        let page_segment = u64::from_le_bytes(bytes[141..149].try_into().unwrap());
        let row_segment = u64::from_le_bytes(bytes[149..157].try_into().unwrap());
        let row_checksum = u64::from_le_bytes(bytes[157..165].try_into().unwrap());
        let created = u64::from_le_bytes(bytes[165..173].try_into().unwrap());
        let rank_count = u32::from_le_bytes(bytes[173..177].try_into().unwrap()) as usize;

        if version == PACKED_VERSION {
            let dir_len = u32::from_le_bytes(bytes[181..185].try_into().unwrap()) as usize;
            if dir_len == 0 || dir_len > MAX_DIRECTORY || bytes.len() < HEADER_BYTES + dir_len {
                return Err(Error::invalid("invalid or truncated v4 directory"));
            }
            let (ranks, offer) = decode_v4_directory(&bytes[HEADER_BYTES..HEADER_BYTES + dir_len])?;
            if ranks.len() != rank_count {
                return Err(Error::invalid("v4 rank count mismatch"));
            }
            let first = parent.map_or(0, |p| p.consumed_tokens / page_tokens);
            let layout = PackedLayout::new(offer, &ranks, first, tail_pages)?;
            let header = Self {
                packed: Some(Arc::new(layout)),
                identity,
                fingerprint,
                flags,
                key,
                parent,
                bucket,
                page_tokens,
                tail_pages,
                ranks,
                page_segment,
                row_segment,
                row_checksum,
                created,
            };
            header.validate()?;
            return Ok(header);
        }

        let mut pos = FIXED_FIELD_BYTES;
        let mut ranks = Vec::with_capacity(rank_count);
        for _ in 0..rank_count {
            if pos + 4 > HEADER_BYTES {
                return Err(Error::invalid("truncated rank header"));
            }
            let pcount = u32::from_le_bytes(bytes[pos..pos + 4].try_into().unwrap()) as usize;
            pos += 4;
            let pwidth = if version == RAW_VERSION { 4 } else { 8 };
            if pos + pcount * pwidth + 8 > HEADER_BYTES {
                return Err(Error::invalid("truncated rank planes"));
            }
            let mut planes = Vec::with_capacity(pcount);
            for _ in 0..pcount {
                let sz = if version == RAW_VERSION {
                    u64::from(u32::from_le_bytes(bytes[pos..pos + 4].try_into().unwrap()))
                } else {
                    u64::from_le_bytes(bytes[pos..pos + 8].try_into().unwrap())
                };
                planes.push(sz);
                pos += pwidth;
            }
            let row_bytes = u64::from_le_bytes(bytes[pos..pos + 8].try_into().unwrap());
            pos += 8;
            ranks.push(RankSizes { planes, row_bytes });
        }

        let header = Self {
            packed: None,
            identity,
            fingerprint,
            flags,
            key,
            parent,
            bucket,
            page_tokens,
            tail_pages,
            ranks,
            page_segment,
            row_segment,
            row_checksum,
            created,
        };
        header.validate()?;
        Ok(header)
    }

    pub fn read_from(mut file: impl Read) -> Result<Self> {
        let mut buf = vec![0u8; HEADER_BYTES];
        file.read_exact(&mut buf)?;
        if buf[0..8] != MAGIC {
            return Err(Error::invalid("invalid checkpoint record magic"));
        }
        let version = u32::from_le_bytes(buf[8..12].try_into().unwrap());
        if version == PACKED_VERSION {
            let dir_len = u32::from_le_bytes(buf[181..185].try_into().unwrap()) as usize;
            if dir_len == 0 || dir_len > MAX_DIRECTORY {
                return Err(Error::invalid("invalid v4 directory length"));
            }
            buf.resize(HEADER_BYTES + dir_len, 0);
            file.read_exact(&mut buf[HEADER_BYTES..])?;
        }
        Self::decode(&buf)
    }
}

fn encode_v4_directory(ranks: &[RankSizes], offer: &PackedOffer) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(&(ranks.len() as u32).to_le_bytes());
    for r in ranks {
        out.extend_from_slice(&(r.planes.len() as u32).to_le_bytes());
        for &p in &r.planes {
            out.extend_from_slice(&p.to_le_bytes());
        }
        out.extend_from_slice(&r.row_bytes.to_le_bytes());
    }
    out.extend_from_slice(&offer.first_page.to_le_bytes());
    out.extend_from_slice(&(offer.units.len() as u32).to_le_bytes());
    for u in &offer.units {
        out.push(u.kind);
        out.push(u.representation);
        out.extend_from_slice(&u.logical_index.to_le_bytes());
        out.extend_from_slice(&u.stored_rank.to_le_bytes());
        out.extend_from_slice(&u.original_length.to_le_bytes());
        out.extend_from_slice(&u.stored_length.to_le_bytes());
        out.extend_from_slice(&u.stored_crc.to_le_bytes());
        out.extend_from_slice(&u.original_crc.to_le_bytes());
        out.extend_from_slice(&u.raw_xxh3.to_le_bytes());
        out.extend_from_slice(&(u.profile.len() as u16).to_le_bytes());
        out.extend_from_slice(&u.profile);
        out.extend_from_slice(&(u.replicas.len() as u16).to_le_bytes());
        for &rep in &u.replicas {
            out.extend_from_slice(&rep.to_le_bytes());
        }
    }
    out
}

fn decode_v4_directory(bytes: &[u8]) -> Result<(Vec<RankSizes>, PackedOffer)> {
    let mut pos = 0usize;
    let take = |pos: &mut usize, n: usize| -> Result<&[u8]> {
        let s = bytes
            .get(*pos..*pos + n)
            .ok_or_else(|| Error::invalid("truncated v4 directory"))?;
        *pos += n;
        Ok(s)
    };
    let rank_count = u32::from_le_bytes(take(&mut pos, 4)?.try_into().unwrap()) as usize;
    let mut ranks = Vec::with_capacity(rank_count);
    for _ in 0..rank_count {
        let pc = u32::from_le_bytes(take(&mut pos, 4)?.try_into().unwrap()) as usize;
        let mut planes = Vec::with_capacity(pc);
        for _ in 0..pc {
            planes.push(u64::from_le_bytes(take(&mut pos, 8)?.try_into().unwrap()));
        }
        let row_bytes = u64::from_le_bytes(take(&mut pos, 8)?.try_into().unwrap());
        ranks.push(RankSizes { planes, row_bytes });
    }
    let first_page = u64::from_le_bytes(take(&mut pos, 8)?.try_into().unwrap());
    let unit_count = u32::from_le_bytes(take(&mut pos, 4)?.try_into().unwrap()) as usize;
    let mut units = Vec::with_capacity(unit_count);
    for _ in 0..unit_count {
        let kind = take(&mut pos, 1)?[0];
        let representation = take(&mut pos, 1)?[0];
        let logical_index = u64::from_le_bytes(take(&mut pos, 8)?.try_into().unwrap());
        let stored_rank = u32::from_le_bytes(take(&mut pos, 4)?.try_into().unwrap());
        let original_length = u64::from_le_bytes(take(&mut pos, 8)?.try_into().unwrap());
        let stored_length = u64::from_le_bytes(take(&mut pos, 8)?.try_into().unwrap());
        let stored_crc = u32::from_le_bytes(take(&mut pos, 4)?.try_into().unwrap());
        let original_crc = u32::from_le_bytes(take(&mut pos, 4)?.try_into().unwrap());
        let raw_xxh3 = u64::from_le_bytes(take(&mut pos, 8)?.try_into().unwrap());
        let plen = u16::from_le_bytes(take(&mut pos, 2)?.try_into().unwrap()) as usize;
        let profile = take(&mut pos, plen)?.to_vec();
        let rlen = u16::from_le_bytes(take(&mut pos, 2)?.try_into().unwrap()) as usize;
        let mut replicas = Vec::with_capacity(rlen);
        for _ in 0..rlen {
            replicas.push(u32::from_le_bytes(take(&mut pos, 4)?.try_into().unwrap()));
        }
        units.push(PackedUnit {
            kind,
            logical_index,
            stored_rank,
            representation,
            profile,
            original_length,
            stored_length,
            replicas,
            stored_crc,
            original_crc,
            raw_xxh3,
        });
    }
    if pos != bytes.len() {
        return Err(Error::invalid("trailing bytes in v4 directory"));
    }
    Ok((ranks, PackedOffer { first_page, units }))
}

/// Format `<consumed:016x>-<digest:032x>.ckpt`.
pub fn file_name(key: PrefixKey) -> String {
    let mut name = String::with_capacity(16 + 1 + 32 + 5);
    let _ = write!(&mut name, "{:016x}-", key.consumed_tokens);
    for b in key.digest {
        let _ = write!(&mut name, "{b:02x}");
    }
    name.push_str(".ckpt");
    name
}

pub fn parse_file_name(name: &str) -> Option<PrefixKey> {
    let stem = name.strip_suffix(".ckpt")?;
    let (tok_hex, dig_hex) = stem.split_once('-')?;
    if tok_hex.len() != 16 || dig_hex.len() != 32 {
        return None;
    }
    let consumed_tokens = u64::from_str_radix(tok_hex, 16).ok()?;
    let mut digest = [0u8; 16];
    for (i, slot) in digest.iter_mut().enumerate() {
        *slot = u8::from_str_radix(&dig_hex[i * 2..i * 2 + 2], 16).ok()?;
    }
    Some(PrefixKey {
        consumed_tokens,
        digest,
    })
}

/// Exclusive non-blocking lock on a cache namespace directory.
pub struct DirectoryLock {
    _file: File,
}

impl DirectoryLock {
    pub fn acquire(dir: &Path) -> Result<Self> {
        fs::create_dir_all(dir)?;
        let lock_path = dir.join(".lock");
        let file = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .open(&lock_path)?;
        #[cfg(unix)]
        {
            let rc = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
            if rc != 0 {
                return Err(Error::Io(io::Error::last_os_error()));
            }
        }
        Ok(Self { _file: file })
    }
}

/// Write a raw v3 `.ckpt` file atomically via temporary file + rename.
pub fn write_raw_record_atomic(
    dir: &Path,
    header: &mut RecordHeader,
    pages_payload: &[u8],
    page_checksums: &[u64],
    row_payload: Option<&[u8]>,
) -> Result<PathBuf> {
    if page_checksums.len() != header.tail_pages as usize {
        return Err(Error::invalid("page checksum count disagrees with tail_pages"));
    }
    if let Some(row) = row_payload
        && row.len() as u64 != header.row_record_bytes()
    {
        return Err(Error::invalid(
            "row payload length disagrees with header row_record_bytes",
        ));
    }
    header.row_checksum = row_payload.map_or(0, xxh3);
    header.derive_offsets()?;
    let hdr_bytes = header.encode()?;
    let final_path = dir.join(file_name(header.key));
    let tmp_path = dir.join(format!("{}.tmp", file_name(header.key)));
    let res = (|| -> Result<()> {
        let mut f = BufWriter::new(File::create(&tmp_path)?);
        f.write_all(&hdr_bytes)?;
        let csum_bytes = (header.page_segment as usize) - HEADER_BYTES;
        let mut csum_buf = vec![0u8; csum_bytes];
        for (i, &c) in page_checksums.iter().enumerate() {
            csum_buf[i * 8..(i + 1) * 8].copy_from_slice(&c.to_le_bytes());
        }
        f.write_all(&csum_buf)?;
        f.write_all(pages_payload)?;
        if let Some(row) = row_payload {
            f.write_all(row)?;
        }
        f.flush()?;
        f.get_ref().sync_data()?;
        fs::rename(&tmp_path, &final_path)?;
        Ok(())
    })();
    if res.is_err() {
        let _ = fs::remove_file(&tmp_path);
    }
    res?;
    Ok(final_path)
}

/// Write a packed v4 `.ckpt` file atomically via temporary file + `sync_data` + rename.
pub fn write_packed_record_atomic(
    dir: &Path,
    header: &RecordHeader,
    payload: &[u8],
) -> Result<PathBuf> {
    let meta = header.encode_full()?;
    let final_path = dir.join(file_name(header.key));
    let tmp_path = dir.join(format!("{}.tmp", file_name(header.key)));
    let res = (|| -> Result<()> {
        let mut f = BufWriter::new(File::create(&tmp_path)?);
        f.write_all(&meta)?;
        f.write_all(payload)?;
        f.flush()?;
        f.get_ref().sync_data()?;
        fs::rename(&tmp_path, &final_path)?;
        Ok(())
    })();
    if res.is_err() {
        let _ = fs::remove_file(&tmp_path);
    }
    res?;
    Ok(final_path)
}

/// Compact a committed `.ckpt` file by truncating its row segment.
pub fn truncate_row_segment(path: &Path, row_segment: u64) -> Result<()> {
    let f = OpenOptions::new().write(true).open(path)?;
    f.set_len(row_segment)?;
    f.sync_data()?;
    Ok(())
}

/// Read an exact byte window `[offset..offset + len)` from a `.ckpt` file without
/// loading the entire file into memory.
pub fn read_file_window(path: &Path, offset: u64, len: usize) -> Result<Vec<u8>> {
    let mut f = File::open(path)?;
    let mut buf = vec![0u8; len];
    f.seek(SeekFrom::Start(offset))?;
    f.read_exact(&mut buf)?;
    Ok(buf)
}

/// Read raw v3 pages in `[first_page..first_page + page_count)` and optional row,
/// authenticating EVERY read page and row against its stored 64-bit `xxh3` checksum.
pub fn read_raw_pages_range(
    path: &Path,
    header: &RecordHeader,
    first_page: u32,
    page_count: u32,
    want_row: bool,
) -> Result<(Vec<u8>, Option<Vec<u8>>)> {
    let end_page = first_page
        .checked_add(page_count)
        .ok_or_else(|| Error::invalid("raw page read range overflow"))?;
    if end_page > header.tail_pages {
        return Err(Error::invalid("raw page read range exceeds tail_pages"));
    }
    let mut f = File::open(path)?;
    let file_len = f.metadata()?.len();
    if file_len < header.row_segment {
        return Err(Error::invalid("truncated checkpoint record file"));
    }
    let page_rec = header.page_record_bytes() as usize;
    let expected_pages_bytes = (header.row_segment - header.page_segment) as usize;
    if expected_pages_bytes != (header.tail_pages as usize) * page_rec {
        return Err(Error::invalid("record page segment size disagrees with geometry"));
    }

    let pages = if page_count > 0 {
        let mut csum_buf = vec![0u8; (page_count as usize) * 8];
        f.seek(SeekFrom::Start(
            HEADER_BYTES as u64 + u64::from(first_page) * 8,
        ))?;
        f.read_exact(&mut csum_buf)?;

        let mut data = vec![0u8; (page_count as usize) * page_rec];
        f.seek(SeekFrom::Start(
            header.page_segment + u64::from(first_page) * (page_rec as u64),
        ))?;
        f.read_exact(&mut data)?;

        for i in 0..page_count as usize {
            let expected_sum =
                u64::from_le_bytes(csum_buf[i * 8..(i + 1) * 8].try_into().unwrap());
            let actual_sum = xxh3(&data[i * page_rec..(i + 1) * page_rec]);
            if actual_sum != expected_sum {
                return Err(Error::Checksum(ChecksumDomain::RawXxh3));
            }
        }
        data
    } else {
        Vec::new()
    };

    let row = if want_row {
        if file_len <= header.row_segment {
            return Err(Error::state("checkpoint record row was compacted away"));
        }
        let expected_row_len = header.row_record_bytes();
        let actual_row_len = file_len - header.row_segment;
        if actual_row_len != expected_row_len {
            return Err(Error::invalid(format!(
                "checkpoint row segment length {actual_row_len} disagrees with expected {expected_row_len}"
            )));
        }
        let row_len = usize::try_from(expected_row_len)
            .map_err(|_| Error::invalid("checkpoint row segment exceeds addressable memory"))?;
        let mut buf = vec![0u8; row_len];
        f.seek(SeekFrom::Start(header.row_segment))?;
        f.read_exact(&mut buf)?;
        if xxh3(&buf) != header.row_checksum {
            return Err(Error::Checksum(ChecksumDomain::RawXxh3));
        }
        Some(buf)
    } else {
        None
    };
    Ok((pages, row))
}

/// Read all raw v3 pages and optional row, authenticating every page and row via xxh3.
pub fn read_raw_record(
    path: &Path,
    header: &RecordHeader,
    want_row: bool,
) -> Result<(Vec<u8>, Option<Vec<u8>>)> {
    read_raw_pages_range(path, header, 0, header.tail_pages, want_row)
}

// ============================================================================
// Self-healing CRC32-framed `.catalog` sidecar
// ============================================================================

const CAT_MAGIC: [u8; 8] = *b"FLRCAT01";
const CAT_VERSION: u32 = 1;
const CAT_MAX_BYTES: u64 = 512 << 20;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FileStamp {
    pub dev: u64,
    pub ino: u64,
    pub size: u64,
    pub mtime_sec: i64,
    pub mtime_nsec: i64,
    pub ctime_sec: i64,
    pub ctime_nsec: i64,
    pub mode: u32,
    pub uid: u32,
    pub gid: u32,
}

impl FileStamp {
    #[cfg(unix)]
    pub fn from_metadata(m: &fs::Metadata) -> Self {
        Self {
            dev: m.dev(),
            ino: m.ino(),
            size: m.size(),
            mtime_sec: m.mtime(),
            mtime_nsec: m.mtime_nsec(),
            ctime_sec: m.ctime(),
            ctime_nsec: m.ctime_nsec(),
            mode: m.mode(),
            uid: m.uid(),
            gid: m.gid(),
        }
    }

    #[cfg(not(unix))]
    pub fn from_metadata(m: &fs::Metadata) -> Self {
        let mtime = m
            .modified()
            .ok()
            .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
            .unwrap_or_default();
        Self {
            dev: 0,
            ino: 0,
            size: m.len(),
            mtime_sec: mtime.as_secs() as i64,
            mtime_nsec: mtime.subsec_nanos() as i64,
            ctime_sec: 0,
            ctime_nsec: 0,
            mode: 0o600,
            uid: 0,
            gid: 0,
        }
    }

    fn encode(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.dev.to_le_bytes());
        out.extend_from_slice(&self.ino.to_le_bytes());
        out.extend_from_slice(&self.size.to_le_bytes());
        out.extend_from_slice(&self.mtime_sec.to_le_bytes());
        out.extend_from_slice(&self.mtime_nsec.to_le_bytes());
        out.extend_from_slice(&self.ctime_sec.to_le_bytes());
        out.extend_from_slice(&self.ctime_nsec.to_le_bytes());
        out.extend_from_slice(&self.mode.to_le_bytes());
        out.extend_from_slice(&self.uid.to_le_bytes());
        out.extend_from_slice(&self.gid.to_le_bytes());
    }

    fn decode(b: &[u8]) -> Option<Self> {
        if b.len() < 68 {
            return None;
        }
        Some(Self {
            dev: u64::from_le_bytes(b[0..8].try_into().ok()?),
            ino: u64::from_le_bytes(b[8..16].try_into().ok()?),
            size: u64::from_le_bytes(b[16..24].try_into().ok()?),
            mtime_sec: i64::from_le_bytes(b[24..32].try_into().ok()?),
            mtime_nsec: i64::from_le_bytes(b[32..40].try_into().ok()?),
            ctime_sec: i64::from_le_bytes(b[40..48].try_into().ok()?),
            ctime_nsec: i64::from_le_bytes(b[48..56].try_into().ok()?),
            mode: u32::from_le_bytes(b[56..60].try_into().ok()?),
            uid: u32::from_le_bytes(b[60..64].try_into().ok()?),
            gid: u32::from_le_bytes(b[64..68].try_into().ok()?),
        })
    }

    fn is_trusted_readable(&self) -> bool {
        #[cfg(unix)]
        {
            let euid = unsafe { libc::geteuid() };
            self.uid == euid && (self.mode & 0o400) != 0
        }
        #[cfg(not(unix))]
        {
            true
        }
    }
}

pub struct ScannedRecord {
    pub path: PathBuf,
    pub header: RecordHeader,
    pub bytes: u64,
    pub mtime: SystemTime,
    pub has_row: bool,
    pub from_catalog: bool,
}

fn load_catalog(dir: &Path) -> HashMap<String, (FileStamp, Vec<u8>)> {
    let mut map = HashMap::new();
    let cat_path = dir.join(".catalog");
    let Ok(file) = File::open(&cat_path) else {
        return map;
    };
    let Ok(meta) = file.metadata() else {
        return map;
    };
    if meta.len() > CAT_MAX_BYTES {
        return map;
    }
    #[cfg(unix)]
    {
        let euid = unsafe { libc::geteuid() };
        if !meta.is_file() || meta.nlink() != 1 || meta.uid() != euid || (meta.mode() & 0o022) != 0
        {
            return map;
        }
    }
    let mut reader = BufReader::new(file);
    let mut hdr = [0u8; 12];
    if reader.read_exact(&mut hdr).is_err()
        || hdr[0..8] != CAT_MAGIC
        || u32::from_le_bytes(hdr[8..12].try_into().unwrap()) != CAT_VERSION
    {
        return map;
    }
    loop {
        let mut len_buf = [0u8; 4];
        if reader.read_exact(&mut len_buf).is_err() {
            break;
        }
        let payload_len = u32::from_le_bytes(len_buf) as usize;
        if !(76..=HEADER_BYTES + MAX_DIRECTORY + 1024).contains(&payload_len) {
            break;
        }
        let mut payload = vec![0u8; payload_len];
        let mut csum_buf = [0u8; 4];
        if reader.read_exact(&mut payload).is_err() || reader.read_exact(&mut csum_buf).is_err() {
            break;
        }
        if crc32(&payload) != u32::from_le_bytes(csum_buf) {
            break;
        }
        let Some(stamp) = FileStamp::decode(&payload[..68]) else {
            break;
        };
        let nlen = u16::from_le_bytes(payload[68..70].try_into().unwrap()) as usize;
        if 70 + nlen + 4 > payload.len() {
            break;
        }
        let Ok(name) = std::str::from_utf8(&payload[70..70 + nlen]) else {
            break;
        };
        let mlen = u32::from_le_bytes(payload[70 + nlen..70 + nlen + 4].try_into().unwrap()) as usize;
        if 70 + nlen + 4 + mlen != payload.len() {
            break;
        }
        map.insert(name.to_owned(), (stamp, payload[70 + nlen + 4..].to_vec()));
    }
    map
}

fn save_catalog(dir: &Path, entries: &[(String, FileStamp, Vec<u8>)]) {
    let tmp = dir.join(".catalog.tmp");
    let final_path = dir.join(".catalog");
    let mut opts = OpenOptions::new();
    opts.create(true).write(true).truncate(true);
    #[cfg(unix)]
    opts.mode(0o600);
    let Ok(file) = opts.open(&tmp) else {
        return;
    };
    let mut writer = BufWriter::new(file);
    if writer.write_all(&CAT_MAGIC).is_err()
        || writer.write_all(&CAT_VERSION.to_le_bytes()).is_err()
    {
        return;
    }
    for (name, stamp, meta_bytes) in entries {
        let mut payload = Vec::with_capacity(68 + 2 + name.len() + 4 + meta_bytes.len());
        stamp.encode(&mut payload);
        payload.extend_from_slice(&(name.len() as u16).to_le_bytes());
        payload.extend_from_slice(name.as_bytes());
        payload.extend_from_slice(&(meta_bytes.len() as u32).to_le_bytes());
        payload.extend_from_slice(meta_bytes);
        let csum = crc32(&payload);
        if writer.write_all(&(payload.len() as u32).to_le_bytes()).is_err()
            || writer.write_all(&payload).is_err()
            || writer.write_all(&csum.to_le_bytes()).is_err()
        {
            return;
        }
    }
    if writer.flush().is_ok() {
        let _ = writer.get_ref().sync_data();
        let _ = fs::rename(&tmp, &final_path);
    }
}

/// Persist `.catalog` sidecar atomically from the live set of committed `.ckpt` files
/// so subsequent startups validate headers in O(1) without reading every `.ckpt` header.
pub fn persist_catalog<'a>(
    dir: &Path,
    records: impl IntoIterator<Item = (&'a Path, &'a RecordHeader)>,
) {
    let mut entries = Vec::new();
    for (path, header) in records {
        let Some(name_str) = path.file_name().and_then(|n| n.to_str()) else {
            continue;
        };
        let Ok(meta) = fs::symlink_metadata(path) else {
            continue;
        };
        if !meta.is_file() {
            continue;
        }
        if let Ok(encoded) = header.encode_full() {
            entries.push((name_str.to_owned(), FileStamp::from_metadata(&meta), encoded));
        }
    }
    save_catalog(dir, &entries);
}

/// Scan a namespace directory for valid `.ckpt` files, accelerating header reads
/// with `.catalog`, cleaning `.tmp` files, and refreshing `.catalog` atomically.
pub fn scan_directory(dir: &Path) -> Result<Vec<ScannedRecord>> {
    if !dir.exists() {
        return Ok(Vec::new());
    }
    let catalog = load_catalog(dir);
    let mut records = Vec::new();
    let mut new_catalog = Vec::new();

    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let name = entry.file_name();
        let Some(name_str) = name.to_str() else {
            continue;
        };
        if name_str.ends_with(".tmp") {
            let _ = fs::remove_file(entry.path());
            continue;
        }
        let Some(expected_key) = parse_file_name(name_str) else {
            continue;
        };
        let path = entry.path();
        let Ok(meta) = fs::symlink_metadata(&path) else {
            continue;
        };
        if !meta.is_file() {
            continue;
        }
        let stamp = FileStamp::from_metadata(&meta);
        let mtime = meta.modified().unwrap_or(UNIX_EPOCH);

        let mut from_catalog = false;
        let parsed = if stamp.is_trusted_readable()
            && let Some((cat_stamp, cat_bytes)) = catalog.get(name_str)
            && *cat_stamp == stamp
            && let Ok(h) = RecordHeader::decode(cat_bytes)
        {
            from_catalog = true;
            Some((h, cat_bytes.clone()))
        } else {
            File::open(&path)
                .ok()
                .and_then(|f| RecordHeader::read_from(f).ok())
                .and_then(|h| h.encode_full().ok().map(|enc| (h, enc)))
        };

        // Self-healing quarantine: corrupt, truncated, or filename-mismatched `.ckpt`
        // files are removed cleanly instead of aborting startup for all healthy records.
        let Some((header, encoded_hdr)) = parsed else {
            let _ = fs::remove_file(&path);
            continue;
        };
        let min_len = if let Some(packed) = &header.packed {
            header
                .page_segment
                .saturating_add(packed.page_offset(packed.page_count()))
        } else {
            header.row_segment
        };
        if header.key != expected_key || meta.len() < min_len {
            let _ = fs::remove_file(&path);
            continue;
        }
        new_catalog.push((name_str.to_owned(), stamp, encoded_hdr));
        let has_row = meta.len() > header.row_segment;
        records.push(ScannedRecord {
            path,
            header,
            bytes: meta.len(),
            mtime,
            has_row,
            from_catalog,
        });
    }
    save_catalog(dir, &new_catalog);
    Ok(records)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::geometry::Plane;
    use crate::types::KvCompression;

    #[test]
    fn record_write_scan_catalog_hit_and_invalidation() {
        let dir = std::env::temp_dir().join(format!("heav3ns-rec-test-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let _lock = DirectoryLock::acquire(&dir).unwrap();

        let geom = vec![CacheGeometry {
            page_tokens: 64,
            page_capacity: 16,
            row_capacity: 4,
            row: Plane {
                name: "state".into(),
                address: 0,
                unit_bytes: 4096,
            },
            planes: vec![Plane {
                name: "kv".into(),
                address: 0,
                unit_bytes: 4096,
            }],
            snapshot_pages: Vec::new(),
            codec_fields: Vec::new(),
            compression: KvCompression::Off,
        }];
        let key = PrefixKey {
            consumed_tokens: 64,
            digest: [0xAB; 16],
        };
        let mut hdr = RecordHeader::new(
            &geom,
            [1u8; 32],
            [2u8; 16],
            key,
            None,
            [3u8; 16],
            1,
            SystemTime::now(),
        )
        .unwrap();
        let page_data = vec![0x55u8; 4096];
        let row_data = vec![0x77u8; 4096];
        let csum = xxh3(&page_data);
        let path = write_raw_record_atomic(&dir, &mut hdr, &page_data, &[csum], Some(&row_data))
            .unwrap();

        // First scan populates .catalog from .ckpt
        let s1 = scan_directory(&dir).unwrap();
        assert_eq!(s1.len(), 1);
        assert!(!s1[0].from_catalog);
        assert!(s1[0].has_row);

        // Second scan hits .catalog
        let s2 = scan_directory(&dir).unwrap();
        assert_eq!(s2.len(), 1);
        assert!(s2[0].from_catalog);

        // Truncate row segment -> invalidates .catalog stamp via size/mtime change
        truncate_row_segment(&path, hdr.row_segment).unwrap();
        let s3 = scan_directory(&dir).unwrap();
        assert_eq!(s3.len(), 1);
        assert!(!s3[0].from_catalog);
        assert!(!s3[0].has_row);

        let _ = fs::remove_dir_all(&dir);
    }
}
