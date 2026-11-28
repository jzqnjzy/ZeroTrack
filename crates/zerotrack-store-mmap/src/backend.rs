use std::fmt;
use zerotrack_proto::{ClientStatusSnapshot, Priority, PriorityMask, ProtoError, TableId};

pub type SegmentId = u64;
pub type LeaseGeneration = u64;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DurabilityMode {
    /// Process-crash durable (Standard): releases source active buffer once all child `.tmp`
    /// segments finish `write_all` into OS Page Cache, then completes fsync/rename.
    Standard,
    /// Power-loss durable (Embedded): waits for `fsync + rename + dir_fsync` of all child
    /// segments before resetting/releasing source active buffer.
    Durable,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DropReason {
    QuotaDropOld,
    CorruptedHeaderOrTag,
    OversizeSingleChunk,
    ServerSchemaInvalid,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StorageError {
    Saturated,
    DiskFull,
    PayloadTooLarge,
    InvalidLease,
    TableHashCollision { existing: String, incoming: String },
    Proto(ProtoError),
    Io(String),
    Corrupted(String),
}

impl From<ProtoError> for StorageError {
    fn from(e: ProtoError) -> Self {
        Self::Proto(e)
    }
}

impl From<std::io::Error> for StorageError {
    fn from(e: std::io::Error) -> Self {
        if e.raw_os_error() == Some(libc::ENOSPC) {
            Self::DiskFull
        } else {
            Self::Io(e.to_string())
        }
    }
}

impl fmt::Display for StorageError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Saturated => write!(f, "active buffers saturated"),
            Self::DiskFull => write!(f, "disk full (ENOSPC)"),
            Self::PayloadTooLarge => write!(f, "event payload exceeds hard limit"),
            Self::InvalidLease => write!(f, "invalid or expired lease generation"),
            Self::TableHashCollision { existing, incoming } => {
                write!(f, "FNV-1a table_id collision between '{existing}' and '{incoming}'")
            }
            Self::Proto(e) => write!(f, "protocol error: {e}"),
            Self::Io(e) => write!(f, "I/O error: {e}"),
            Self::Corrupted(e) => write!(f, "corrupted storage: {e}"),
        }
    }
}

impl std::error::Error for StorageError {}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LeasedSegmentMeta {
    pub segment_id: SegmentId,
    pub lease_gen: LeaseGeneration,
    pub boot_id: [u8; 16],
    pub key_id: u16,
    pub priority: Priority,
    pub min_seq: u64,
    pub max_seq: u64,
    pub event_count: u32,
    pub chunk_count: u16,
    pub total_bytes: u32,
    pub split_depth: u8,
    pub lease_expires_at_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LeasedBatchPlan {
    pub lease_gen: LeaseGeneration,
    pub boot_id: [u8; 16],
    pub key_id: u16,
    pub segments: Vec<LeasedSegmentMeta>,
    pub snapshot: ClientStatusSnapshot,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct LeaseOptions {
    /// When `true`, allows leasing a concurrent batch for a `boot_id` that already has an
    /// in-flight lease (subject to the Tail Barrier invariant). When `false`, strictly allows
    /// at most one in-flight batch per `boot_id` (cross-boot parallelism only).
    pub allow_same_boot_pipeline: bool,
    /// Optional cap on the number of segments packed into a single leased batch
    /// (e.g. `Some(1)` for isolating `400 SchemaInvalid` batches).
    pub max_segments: Option<usize>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PriorityStats {
    pub active_events: u32,
    pub active_bytes: u32,
    pub sealed_segments: u32,
    pub sealed_bytes: u64,
    /// Sealed segments that are currently NOT leased (available for immediate dispatch).
    pub unleased_segments: u32,
    pub unleased_bytes: u64,
    pub oldest_unsealed_ts_ms: Option<i64>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct StorageStats {
    pub by_priority: [PriorityStats; Priority::COUNT],
    pub leased_segments: u32,
    pub total_disk_bytes: u64,
    pub quarantine_bytes: u64,
    /// Number of historical boots whose remaining segments were evicted to empty and await a
    /// lightweight 0-segment terminal status-sync snapshot so the server never shows zombie BACKLOG.
    pub pending_status_syncs: u32,
}

#[derive(Debug, Clone)]
pub struct BatchEventInput<'a> {
    pub table_id: TableId,
    pub table_name: &'a str,
    pub user_id: &'a str,
    pub timestamp_ms: i64,
    pub payload: &'a [u8],
}

#[derive(Debug, Clone, Default)]
pub struct BatchAppendReport {
    pub committed_count: usize,
    pub dropped_busy_or_quota: usize,
    pub first_error: Option<StorageError>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct QuotaStats {
    pub dropped_segments: u32,
    pub dropped_events: u64,
    pub freed_bytes: u64,
}

pub trait StorageBackend: Send + Sync {
    fn append(
        &self,
        table_id: TableId,
        table_name: &str,
        priority: Priority,
        user_id: &str,
        timestamp_ms: i64,
        payload: &[u8],
    ) -> Result<u64, StorageError>;

    fn seal_active(&self, force: bool) -> Result<usize, StorageError>;

    fn lease_next_batch(
        &self,
        max_envelope_bytes: usize,
        eligible: PriorityMask,
        now_ms: i64,
        lease_ttl_ms: u64,
    ) -> Result<Option<LeasedBatchPlan>, StorageError> {
        self.lease_next_batch_with_options(
            max_envelope_bytes,
            eligible,
            now_ms,
            lease_ttl_ms,
            LeaseOptions::default(),
        )
    }

    fn lease_next_batch_with_options(
        &self,
        max_envelope_bytes: usize,
        eligible: PriorityMask,
        now_ms: i64,
        lease_ttl_ms: u64,
        opts: LeaseOptions,
    ) -> Result<Option<LeasedBatchPlan>, StorageError>;

    fn read_segment_into(
        &self,
        segment_id: SegmentId,
        lease_gen: LeaseGeneration,
        offset: usize,
        dst: &mut [u8],
    ) -> Result<usize, StorageError>;

    fn ack_segments(
        &self,
        segment_ids: &[SegmentId],
        lease_gen: LeaseGeneration,
    ) -> Result<(), StorageError>;

    fn nack_segments(
        &self,
        segment_ids: &[SegmentId],
        lease_gen: LeaseGeneration,
    ) -> Result<(), StorageError>;

    /// Release segments owned by `lease_gen`, returning `Ok(true)` if at least one segment was
    /// actively owned by `lease_gen` (Applied) or `Ok(false)` if the lease was stale/expired.
    fn nack_segments_checked(
        &self,
        segment_ids: &[SegmentId],
        lease_gen: LeaseGeneration,
    ) -> Result<bool, StorageError> {
        self.nack_segments(segment_ids, lease_gen)?;
        Ok(true)
    }

    fn split_segment_by_chunks(
        &self,
        segment_id: SegmentId,
        lease_gen: LeaseGeneration,
    ) -> Result<Option<(SegmentId, SegmentId)>, StorageError>;

    fn expire_leases(&self, now_ms: i64) -> usize;

    fn quarantine_segment(
        &self,
        segment_id: SegmentId,
        lease_gen: LeaseGeneration,
        reason: DropReason,
        now_ms: i64,
    ) -> Result<(), StorageError>;

    fn enforce_quota(
        &self,
        max_total_bytes: u64,
        protect_critical: bool,
    ) -> Result<QuotaStats, StorageError>;

    fn set_max_disk_bytes(&self, _max_bytes: u64) {}

    fn stats(&self) -> StorageStats;

    fn purge_all(&self, reset_install_id: bool) -> Result<(), StorageError>;
}
