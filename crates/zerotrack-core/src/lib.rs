#![deny(
    clippy::cast_ptr_alignment,
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::indexing_slicing
)]

pub mod clock;
pub mod config;
pub mod realtime;
pub mod scheduler;
pub mod tracker;

pub use clock::{Clock, MockClock, OsRng, Rng, SeededRng, SystemClock};
pub use config::{
    canonical_jcs_config_payload, should_sample_install, RuntimeConfig, SignedConfigEnvelope,
    SignedConfigPayload, DEFAULT_BEST_EFFORT_MAX_ENVELOPE_BYTES, DEFAULT_UPLOAD_CONCURRENCY,
    MAX_UPLOAD_CONCURRENCY, MIN_UPLOAD_CONCURRENCY,
};
pub use realtime::{
    RealtimeConfig, RealtimeProducerHandle, RealtimeProducerState, RealtimePushStatus,
    RealtimeStatsSnapshot, DEFAULT_REALTIME_MAX_PAYLOAD_BYTES, DEFAULT_REALTIME_RING_SLOTS,
    MAX_REALTIME_REGISTERED_TABLES, REALTIME_DROP_SUMMARY_TABLE,
};
pub use scheduler::{
    AppLifecycle, DispatchDomain, EnvState, NetworkType, SchedulerState, SmartScheduler,
    UploadBatch, UploadDirective, UploadOutcome,
};
pub use tracker::{CoreConfig, CoreError, ZeroTrackCore};
