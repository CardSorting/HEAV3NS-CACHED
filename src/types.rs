// SPDX-License-Identifier: Apache-2.0

//! Core types, identifiers, policies, and error definitions for `heav3ns-cache`.

use std::fmt;
use std::io;

/// Number of tokens per aligned prefix-hash block, independent of physical KV page size.
pub const HASH_BLOCK_TOKENS: usize = 64;

/// Alignment of every plane inside a checkpoint record and of direct-I/O transfers.
pub const BLOCK_BYTES: u64 = 4096;

/// Maximum pages per transfer window.
pub const WINDOW_PAGES: usize = 64;

/// Checksum verification failure domain.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum ChecksumDomain {
    Stored,
    Original,
    Header,
    Catalog,
    RawXxh3,
}

impl fmt::Display for ChecksumDomain {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Stored => f.write_str("stored CRC32 mismatch"),
            Self::Original => f.write_str("original CRC32 mismatch"),
            Self::Header => f.write_str("record header checksum mismatch"),
            Self::Catalog => f.write_str("catalog sidecar CRC32 mismatch"),
            Self::RawXxh3 => f.write_str("raw xxh3 checksum mismatch"),
        }
    }
}

/// Unified error type for all KV-cache operations.
#[derive(Debug)]
pub enum Error {
    InvalidInput(String),
    Capacity(String),
    State(String),
    NotFound(String),
    Poisoned(String),
    Timeout(String),
    Checksum(ChecksumDomain),
    Io(io::Error),
}

impl Error {
    pub fn invalid(msg: impl Into<String>) -> Self {
        Self::InvalidInput(msg.into())
    }

    pub fn capacity(msg: impl Into<String>) -> Self {
        Self::Capacity(msg.into())
    }

    pub fn state(msg: impl Into<String>) -> Self {
        Self::State(msg.into())
    }

    pub fn not_found(msg: impl Into<String>) -> Self {
        Self::NotFound(msg.into())
    }

    pub fn poisoned(msg: impl Into<String>) -> Self {
        Self::Poisoned(msg.into())
    }

    pub fn timeout(msg: impl Into<String>) -> Self {
        Self::Timeout(msg.into())
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidInput(m) => write!(f, "invalid input: {m}"),
            Self::Capacity(m) => write!(f, "capacity exhausted: {m}"),
            Self::State(m) => write!(f, "invalid state: {m}"),
            Self::NotFound(m) => write!(f, "not found: {m}"),
            Self::Poisoned(m) => write!(f, "poisoned: {m}"),
            Self::Timeout(m) => write!(f, "timeout: {m}"),
            Self::Checksum(d) => write!(f, "checksum error: {d}"),
            Self::Io(e) => write!(f, "I/O error: {e}"),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(e) => Some(e),
            _ => None,
        }
    }
}

impl From<io::Error> for Error {
    fn from(err: io::Error) -> Self {
        Self::Io(err)
    }
}

impl From<&str> for Error {
    fn from(msg: &str) -> Self {
        Self::InvalidInput(msg.to_owned())
    }
}

impl From<String> for Error {
    fn from(msg: String) -> Self {
        Self::InvalidInput(msg)
    }
}

pub type Result<T> = std::result::Result<T, Error>;

/// Physical KV page identifier.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct PageId(pub u32);

/// Continuation state snapshot row identifier.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct SnapshotId(pub u32);

/// Logical GPU checkpoint identifier.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct CheckpointId(pub u64);

impl CheckpointId {
    pub const fn new(value: u64) -> Self {
        Self(value)
    }

    pub const fn value(self) -> u64 {
        self.0
    }
}

/// Physical state-pool slot identifier.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct StateSlotId(pub u32);

/// Completion on one ordered timeline covering every relevant device stream.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
pub struct Fence(pub u64);

/// Content-addressed exact-endpoint prefix key.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct PrefixKey {
    pub consumed_tokens: u64,
    pub digest: [u8; 16],
}

/// Retention priority role for checkpoints, ordered from lowest (`Endpoint`) to highest (`Anchor`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[repr(u8)]
pub enum RetentionRole {
    #[default]
    Endpoint = 0,
    Message = 1,
    Anchor = 2,
}

impl RetentionRole {
    pub fn from_u8(v: u8) -> Option<Self> {
        match v {
            0 => Some(Self::Endpoint),
            1 => Some(Self::Message),
            2 => Some(Self::Anchor),
            _ => None,
        }
    }

    pub fn merge(self, other: Self) -> Self {
        self.max(other)
    }
}

/// Total retention rank: demand epoch, then role, then consumed token count.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct RetentionRank {
    pub use_epoch: u64,
    pub role: RetentionRole,
    pub consumed_tokens: u64,
}

/// Per-request prefix-cache write ceiling, ordered from least restrictive (`Default`)
/// to most restrictive (`NoStore`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum PrefixCacheWritePolicy {
    /// Publish GPU checkpoints and offer them to any attached host store.
    #[default]
    Default,
    /// Publish GPU checkpoints for in-VRAM reuse without offering them to host/disk/pool stores.
    GpuOnly,
    /// Do not publish new GPU checkpoints, initiate host/pool restores, or emit offload offers.
    NoStore,
}

impl PrefixCacheWritePolicy {
    pub fn allows_gpu_checkpoints(self) -> bool {
        !matches!(self, Self::NoStore)
    }

    pub fn allows_host_offload(self) -> bool {
        matches!(self, Self::Default)
    }
}

/// Lossless KV compression mode at the VRAM-to-host boundary.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum KvCompression {
    #[default]
    Off,
    Cpu,
    Gpu,
}

/// Storage tier in the prefix-cache hierarchy.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Tier {
    Gpu,
    Memory,
    Disk,
    Remote,
}

/// Pluggable prefix token history interface for host-store indexing and lookup.
pub trait History {
    fn token_count(&self) -> u64;
    fn key_at(&self, consumed_tokens: u64) -> Option<PrefixKey>;
    fn aligned_boundaries(&self) -> &[PrefixKey];

    fn bucket_at(&self, consumed_tokens: u64) -> Option<[u8; 16]> {
        let aligned = consumed_tokens - consumed_tokens % HASH_BLOCK_TOKENS as u64;
        self.key_at(aligned).map(|key| key.digest)
    }
}
