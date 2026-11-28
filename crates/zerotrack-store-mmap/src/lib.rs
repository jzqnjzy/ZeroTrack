#![deny(
    clippy::cast_ptr_alignment,
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::indexing_slicing
)]

pub mod active_buf;
pub mod backend;
pub mod store;

pub use backend::{
    BatchAppendReport, BatchEventInput, DropReason, DurabilityMode, LeaseGeneration, LeaseOptions,
    LeasedBatchPlan, LeasedSegmentMeta, PriorityStats, QuotaStats, SegmentId, StorageBackend,
    StorageError, StorageStats,
};
pub use store::{MmapStore, StoreConfig};
