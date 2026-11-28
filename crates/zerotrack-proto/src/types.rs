use alloc::string::String;
use alloc::vec::Vec;
use sha2::{Digest, Sha256};

use crate::error::ProtoError;
use crate::{MAX_EVENT_PAYLOAD, MAX_TABLE_NAME_LEN, MAX_USER_ID_LEN};

pub type TableId = u32;

pub const SNAPSHOT_VERSION: u8 = 1;
pub const SNAPSHOT_LEN: u16 = 64;

/// Standard FNV-1a 32-bit hash (cross-platform, cross-version deterministic).
/// Example: fnv1a_32(b"login") == 3_380_555_570 (0xC97D8A32).
pub fn fnv1a_32(bytes: &[u8]) -> TableId {
    let mut hash: u32 = 0x811c_9dc5;
    for &b in bytes {
        hash ^= u32::from(b);
        hash = hash.wrapping_mul(0x0100_0193);
    }
    hash
}

/// First 8 bytes of SHA-256(app_id_utf8).
pub fn app_id_hash(app_id: &str) -> [u8; 8] {
    let digest = Sha256::digest(app_id.as_bytes());
    let mut out = [0u8; 8];
    if let Some(prefix) = digest.as_slice().get(..8) {
        out.copy_from_slice(prefix);
    }
    out
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[repr(u8)]
pub enum Priority {
    Critical = 0,
    Urgent = 1,
    Normal = 2,
    BestEffort = 3,
}

impl Priority {
    pub const COUNT: usize = 4;
    pub const ALL_VALUES: [Self; Self::COUNT] =
        [Self::Critical, Self::Urgent, Self::Normal, Self::BestEffort];

    pub fn from_u8(v: u8) -> Result<Self, ProtoError> {
        match v {
            0 => Ok(Self::Critical),
            1 => Ok(Self::Urgent),
            2 => Ok(Self::Normal),
            3 => Ok(Self::BestEffort),
            _ => Err(ProtoError::InvalidEnumValue { field: "priority", value: v }),
        }
    }

    pub const fn as_u8(self) -> u8 {
        self as u8
    }

    pub const fn is_best_effort(self) -> bool {
        matches!(self, Self::BestEffort)
    }

    pub const fn is_core(self) -> bool {
        !self.is_best_effort()
    }

    pub const fn mask(self) -> PriorityMask {
        PriorityMask(1u8 << (self as u8))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PriorityMask(pub u8);

impl PriorityMask {
    pub const ALL: Self = Self(0b0000_1111);
    pub const CORE_ONLY: Self = Self(0b0000_0111);
    pub const BEST_EFFORT_ONLY: Self = Self(0b0000_1000);
    pub const CRITICAL_ONLY: Self = Self(0b0000_0001);
    pub const CRITICAL_AND_URGENT: Self = Self(0b0000_0011);

    pub const fn contains(self, p: Priority) -> bool {
        (self.0 & (1u8 << (p as u8))) != 0
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum Compression {
    None = 0,
    Lz4Block = 1,
}

impl Compression {
    pub fn from_u8(v: u8) -> Result<Self, ProtoError> {
        match v {
            0 => Ok(Self::None),
            1 => Ok(Self::Lz4Block),
            _ => Err(ProtoError::InvalidEnumValue { field: "compression", value: v }),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum CipherSuite {
    ChaCha20Poly1305 = 1,
    Aes128Gcm = 2,
}

impl CipherSuite {
    pub fn from_u8(v: u8) -> Result<Self, ProtoError> {
        match v {
            0 => Err(ProtoError::ForbiddenPlaintextCipher),
            1 => Ok(Self::ChaCha20Poly1305),
            2 => Ok(Self::Aes128Gcm),
            _ => Err(ProtoError::InvalidEnumValue { field: "cipher", value: v }),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u32)]
pub enum NonceDomain {
    Normal = 0,
    Recovery = 1,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EventRecord {
    pub event_seq: u64,
    pub table_id: TableId,
    pub priority: Priority,
    pub timestamp_ms: i64,
    pub user_id: String,
    pub payload: Vec<u8>,
}

impl EventRecord {
    pub fn validate(&self) -> Result<(), ProtoError> {
        if self.event_seq == 0 {
            return Err(ProtoError::SequenceInvariantViolation("event_seq must be >= 1"));
        }
        if self.user_id.len() > MAX_USER_ID_LEN {
            return Err(ProtoError::InvalidLength {
                field: "user_id",
                value: self.user_id.len(),
                limit: MAX_USER_ID_LEN,
            });
        }
        if self.payload.len() > MAX_EVENT_PAYLOAD {
            return Err(ProtoError::InvalidLength {
                field: "payload",
                value: self.payload.len(),
                limit: MAX_EVENT_PAYLOAD,
            });
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableDictEntry {
    pub table_id: TableId,
    pub table_name: String,
}

impl TableDictEntry {
    pub fn new(name: impl Into<String>) -> Result<Self, ProtoError> {
        let table_name = name.into();
        if table_name.is_empty() || table_name.len() > MAX_TABLE_NAME_LEN {
            return Err(ProtoError::InvalidLength {
                field: "table_name",
                value: table_name.len(),
                limit: MAX_TABLE_NAME_LEN,
            });
        }
        let table_id = fnv1a_32(table_name.as_bytes());
        Ok(Self { table_id, table_name })
    }
}

/// Exact 64-byte versioned Client Status Snapshot (STORAGE_FORMAT.md §5).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ClientStatusSnapshot {
    pub snapshot_rev: u64,
    pub snapshot_at_ms: i64,
    pub client_max_seq: u64,
    pub pending_critical: u32,
    pub pending_urgent: u32,
    pub pending_normal: u32,
    pub pending_bytes: u64,
    pub dropped_quota: u32,
    pub dropped_oversize: u32,
    pub dropped_corrupted: u32,
    pub dropped_saturated: u32,
}

impl ClientStatusSnapshot {
    pub fn encode(&self) -> [u8; SNAPSHOT_LEN as usize] {
        let mut out = [0u8; SNAPSHOT_LEN as usize];
        out[0] = SNAPSHOT_VERSION;
        out[1..3].copy_from_slice(&SNAPSHOT_LEN.to_le_bytes());
        out[3] = 0; // snap_flags
        out[4..12].copy_from_slice(&self.snapshot_rev.to_le_bytes());
        out[12..20].copy_from_slice(&self.snapshot_at_ms.to_le_bytes());
        out[20..28].copy_from_slice(&self.client_max_seq.to_le_bytes());
        out[28..32].copy_from_slice(&self.pending_critical.to_le_bytes());
        out[32..36].copy_from_slice(&self.pending_urgent.to_le_bytes());
        out[36..40].copy_from_slice(&self.pending_normal.to_le_bytes());
        out[40..48].copy_from_slice(&self.pending_bytes.to_le_bytes());
        out[48..52].copy_from_slice(&self.dropped_quota.to_le_bytes());
        out[52..56].copy_from_slice(&self.dropped_oversize.to_le_bytes());
        out[56..60].copy_from_slice(&self.dropped_corrupted.to_le_bytes());
        out[60..64].copy_from_slice(&self.dropped_saturated.to_le_bytes());
        out
    }

    pub fn decode(input: &[u8]) -> Result<(Self, usize), ProtoError> {
        if input.len() < 4 {
            return Err(ProtoError::TruncatedBuffer { needed: 4, available: input.len() });
        }
        let version = read_u8(input, 0)?;
        if version != SNAPSHOT_VERSION {
            return Err(ProtoError::UnsupportedVersion(u16::from(version)));
        }
        let snap_len = read_u16_le(input, 1)? as usize;
        if snap_len < SNAPSHOT_LEN as usize {
            return Err(ProtoError::InvalidLength {
                field: "snapshot_len",
                value: snap_len,
                limit: SNAPSHOT_LEN as usize,
            });
        }
        if input.len() < snap_len {
            return Err(ProtoError::TruncatedBuffer {
                needed: snap_len,
                available: input.len(),
            });
        }
        let flags = read_u8(input, 3)?;
        if flags != 0 {
            return Err(ProtoError::NonZeroReservedFlags(u16::from(flags)));
        }
        let snap = Self {
            snapshot_rev: read_u64_le(input, 4)?,
            snapshot_at_ms: read_i64_le(input, 12)?,
            client_max_seq: read_u64_le(input, 20)?,
            pending_critical: read_u32_le(input, 28)?,
            pending_urgent: read_u32_le(input, 32)?,
            pending_normal: read_u32_le(input, 36)?,
            pending_bytes: read_u64_le(input, 40)?,
            dropped_quota: read_u32_le(input, 48)?,
            dropped_oversize: read_u32_le(input, 52)?,
            dropped_corrupted: read_u32_le(input, 56)?,
            dropped_saturated: read_u32_le(input, 60)?,
        };
        Ok((snap, snap_len))
    }
}

// ---- Checked little-endian slice readers (zero panic / zero indexing) ----

pub(crate) fn slice_at(buf: &[u8], offset: usize, len: usize) -> Result<&[u8], ProtoError> {
    let end = offset.checked_add(len).ok_or(ProtoError::ArithmeticOverflow)?;
    buf.get(offset..end)
        .ok_or(ProtoError::TruncatedBuffer { needed: end, available: buf.len() })
}

pub(crate) fn read_u8(buf: &[u8], offset: usize) -> Result<u8, ProtoError> {
    buf.get(offset).copied().ok_or(ProtoError::TruncatedBuffer {
        needed: offset.saturating_add(1),
        available: buf.len(),
    })
}

pub(crate) fn read_u16_le(buf: &[u8], offset: usize) -> Result<u16, ProtoError> {
    let s = slice_at(buf, offset, 2)?;
    let arr: [u8; 2] = s.try_into().map_err(|_| ProtoError::ArithmeticOverflow)?;
    Ok(u16::from_le_bytes(arr))
}

pub(crate) fn read_u32_le(buf: &[u8], offset: usize) -> Result<u32, ProtoError> {
    let s = slice_at(buf, offset, 4)?;
    let arr: [u8; 4] = s.try_into().map_err(|_| ProtoError::ArithmeticOverflow)?;
    Ok(u32::from_le_bytes(arr))
}

pub(crate) fn read_u64_le(buf: &[u8], offset: usize) -> Result<u64, ProtoError> {
    let s = slice_at(buf, offset, 8)?;
    let arr: [u8; 8] = s.try_into().map_err(|_| ProtoError::ArithmeticOverflow)?;
    Ok(u64::from_le_bytes(arr))
}

pub(crate) fn read_i64_le(buf: &[u8], offset: usize) -> Result<i64, ProtoError> {
    let s = slice_at(buf, offset, 8)?;
    let arr: [u8; 8] = s.try_into().map_err(|_| ProtoError::ArithmeticOverflow)?;
    Ok(i64::from_le_bytes(arr))
}

pub(crate) fn read_array<const N: usize>(buf: &[u8], offset: usize) -> Result<[u8; N], ProtoError> {
    let s = slice_at(buf, offset, N)?;
    s.try_into().map_err(|_| ProtoError::ArithmeticOverflow)
}
