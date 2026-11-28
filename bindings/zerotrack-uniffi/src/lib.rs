#![deny(clippy::unwrap_used, clippy::expect_used)]

use std::collections::HashMap;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};

use parking_lot::RwLock;

use zerotrack_core::{
    AppLifecycle, CoreConfig, CoreError, EnvState, NetworkType, RealtimeConfig,
    RealtimeProducerHandle, RealtimePushStatus, RealtimeStatsSnapshot, RuntimeConfig,
    UploadDirective, UploadOutcome, ZeroTrackCore,
};
use zerotrack_proto::Priority;
use zerotrack_store_mmap::StoreConfig;

uniffi::setup_scaffolding!();

#[derive(Debug, thiserror::Error, uniffi::Error)]
pub enum FfiError {
    #[error("invalid argument: {msg}")]
    InvalidArg { msg: String },
    #[error("tracking paused: consent disabled")]
    ConsentDisabled,
    #[error("table disabled by remote config")]
    TableDisabled,
    #[error("event filtered by sampling")]
    SampledOut,
    #[error("storage error: {msg}")]
    Storage { msg: String },
    #[error("protocol error: {msg}")]
    Protocol { msg: String },
    #[error("internal panic intercepted")]
    InternalPanic,
}

impl From<CoreError> for FfiError {
    fn from(e: CoreError) -> Self {
        match e {
            CoreError::ConsentDisabled => Self::ConsentDisabled,
            CoreError::TableDisabled => Self::TableDisabled,
            CoreError::SampledOut => Self::SampledOut,
            CoreError::InvalidConfig(msg) => Self::InvalidArg { msg: msg.to_string() },
            CoreError::Storage(s) => Self::Storage { msg: s.to_string() },
            CoreError::Proto(p) => Self::Protocol { msg: p.to_string() },
        }
    }
}

fn guard<T>(f: impl FnOnce() -> Result<T, FfiError>) -> Result<T, FfiError> {
    match catch_unwind(AssertUnwindSafe(f)) {
        Ok(res) => res,
        Err(_) => Err(FfiError::InternalPanic),
    }
}

#[derive(Debug, Clone, Copy, uniffi::Enum)]
pub enum FfiPriority {
    Critical,
    Urgent,
    Normal,
}

impl From<FfiPriority> for Priority {
    fn from(p: FfiPriority) -> Self {
        match p {
            FfiPriority::Critical => Priority::Critical,
            FfiPriority::Urgent => Priority::Urgent,
            FfiPriority::Normal => Priority::Normal,
        }
    }
}

#[derive(Debug, Clone, Copy, uniffi::Enum)]
pub enum FfiNetworkType {
    Offline,
    Wifi,
    CellularFast,
    CellularSlow,
    Ethernet,
}

impl From<FfiNetworkType> for NetworkType {
    fn from(n: FfiNetworkType) -> Self {
        match n {
            FfiNetworkType::Offline => NetworkType::Offline,
            FfiNetworkType::Wifi => NetworkType::Wifi,
            FfiNetworkType::CellularFast => NetworkType::CellularFast,
            FfiNetworkType::CellularSlow => NetworkType::CellularSlow,
            FfiNetworkType::Ethernet => NetworkType::Ethernet,
        }
    }
}

#[derive(Debug, Clone, Copy, uniffi::Enum)]
pub enum FfiAppLifecycle {
    Foreground,
    Background,
    Terminating,
}

impl From<FfiAppLifecycle> for AppLifecycle {
    fn from(l: FfiAppLifecycle) -> Self {
        match l {
            FfiAppLifecycle::Foreground => AppLifecycle::Foreground,
            FfiAppLifecycle::Background => AppLifecycle::Background,
            FfiAppLifecycle::Terminating => AppLifecycle::Terminating,
        }
    }
}

#[derive(Debug, Clone, uniffi::Record)]
pub struct FfiConfig {
    pub root_dir: String,
    pub process_tag: String,
    pub app_id: String,
    pub endpoint_url: String,
    pub fallback_endpoints: Vec<String>,
    pub key_id: u16,
    pub device_key: Vec<u8>,
    pub config_verify_pub_key: Option<Vec<u8>>,
    /// Local encrypted disk quota threshold in bytes (clamped to 2 MiB..=100 MiB, default 20 MiB).
    pub max_disk_bytes: Option<u64>,
}

#[derive(Debug, Clone, uniffi::Record)]
pub struct FfiRealtimeConfig {
    pub enabled: bool,
    pub ring_slots: u32,
    pub max_payload_bytes: u32,
    pub lane_count: u8,
    pub prefault_pages: bool,
    pub max_cas_retries: u8,
    pub drain_batch_size: u32,
    pub drain_active_interval_ms: u32,
    pub drain_idle_interval_ms: u32,
    pub max_events_per_sec: u32,
    pub max_bytes_per_sec: u32,
    pub drop_summary_interval_ms: u32,
}

impl From<FfiRealtimeConfig> for RealtimeConfig {
    fn from(c: FfiRealtimeConfig) -> Self {
        let def = RealtimeConfig::default();
        Self {
            enabled: c.enabled,
            ring_slots: if c.ring_slots == 0 { def.ring_slots } else { c.ring_slots as usize },
            max_payload_bytes: if c.max_payload_bytes == 0 {
                def.max_payload_bytes
            } else {
                c.max_payload_bytes as usize
            },
            lane_count: if c.lane_count == 0 { def.lane_count } else { c.lane_count as usize },
            prefault_pages: c.prefault_pages,
            max_cas_retries: if c.max_cas_retries == 0 {
                def.max_cas_retries
            } else {
                u32::from(c.max_cas_retries)
            },
            drain_batch_size: if c.drain_batch_size == 0 {
                def.drain_batch_size
            } else {
                c.drain_batch_size as usize
            },
            drain_active_interval_ms: if c.drain_active_interval_ms == 0 {
                def.drain_active_interval_ms
            } else {
                u64::from(c.drain_active_interval_ms)
            },
            drain_idle_interval_ms: if c.drain_idle_interval_ms == 0 {
                def.drain_idle_interval_ms
            } else {
                u64::from(c.drain_idle_interval_ms)
            },
            max_events_per_sec: c.max_events_per_sec,
            max_bytes_per_sec: c.max_bytes_per_sec,
            drop_summary_interval_ms: u64::from(c.drop_summary_interval_ms),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, uniffi::Enum)]
pub enum FfiRealtimePushStatus {
    Enqueued,
    DroppedRingFull,
    DroppedOversize,
    DroppedContended,
    DroppedConsentDisabled,
    DroppedInvalidArg,
    Closed,
    NotEnabled,
}

impl From<RealtimePushStatus> for FfiRealtimePushStatus {
    fn from(st: RealtimePushStatus) -> Self {
        match st {
            RealtimePushStatus::Enqueued => Self::Enqueued,
            RealtimePushStatus::DroppedRingFull => Self::DroppedRingFull,
            RealtimePushStatus::DroppedOversize => Self::DroppedOversize,
            RealtimePushStatus::DroppedContended => Self::DroppedContended,
            RealtimePushStatus::DroppedConsentDisabled => Self::DroppedConsentDisabled,
            RealtimePushStatus::DroppedInvalidArg => Self::DroppedInvalidArg,
            RealtimePushStatus::Closed => Self::Closed,
            RealtimePushStatus::NotEnabled => Self::NotEnabled,
        }
    }
}

#[derive(Debug, Clone, Copy, Default, uniffi::Record)]
pub struct FfiRealtimeStats {
    pub enqueued: u64,
    pub drained_committed: u64,
    pub dropped_ring_full: u64,
    pub dropped_oversize: u64,
    pub dropped_contended: u64,
    pub dropped_consent_disabled: u64,
    pub dropped_closed: u64,
    pub dropped_invalid_arg: u64,
    pub dropped_rate_limited: u64,
    pub dropped_filtered: u64,
    pub dropped_store_err: u64,
    pub ring_capacity: u32,
    pub high_watermark: u32,
}

impl From<RealtimeStatsSnapshot> for FfiRealtimeStats {
    fn from(s: RealtimeStatsSnapshot) -> Self {
        Self {
            enqueued: s.enqueued,
            drained_committed: s.drained_committed,
            dropped_ring_full: s.dropped_ring_full,
            dropped_oversize: s.dropped_oversize,
            dropped_contended: s.dropped_contended,
            dropped_consent_disabled: s.dropped_consent_disabled,
            dropped_closed: s.dropped_closed,
            dropped_invalid_arg: s.dropped_invalid_arg,
            dropped_rate_limited: s.dropped_rate_limited,
            dropped_filtered: s.dropped_filtered,
            dropped_store_err: s.dropped_store_err,
            ring_capacity: s.ring_capacity,
            high_watermark: s.high_watermark,
        }
    }
}

#[uniffi::export(callback_interface)]
pub trait FfiWakeCallback: Send + Sync {
    fn on_wake(&self);
}

#[derive(Debug, Clone, uniffi::Record)]
pub struct FfiEnvState {
    pub network: FfiNetworkType,
    pub lifecycle: FfiAppLifecycle,
    pub low_power_mode: bool,
}

#[derive(Debug, Clone, uniffi::Record)]
pub struct FfiUploadBatch {
    pub batch_digest: Vec<u8>,
    pub lease_gen: u64,
    pub endpoint_url: String,
    pub body: Vec<u8>,
    pub timeout_ms: u32,
    pub background_safe: bool,
}

#[derive(Debug, Clone, uniffi::Enum)]
pub enum FfiUploadDirective {
    Idle { wake_gen: u64 },
    Wait { delay_ms: u64, wake_gen: u64 },
    SendBatch { batch: FfiUploadBatch },
    RefreshAuth,
}

#[derive(Debug, Clone, uniffi::Enum)]
pub enum FfiUploadOutcome {
    Committed {
        acked_batch_digest: Vec<u8>,
        server_time_ms: Option<i64>,
        signed_config_raw: Option<Vec<u8>>,
        latency_ms: u32,
    },
    RetryableError {
        http_status: Option<u16>,
        error_code: Option<String>,
        retry_after_ms: Option<u64>,
        latency_ms: u32,
    },
    PayloadTooLarge {
        failed_body_len: u64,
    },
    SchemaInvalid {
        http_status: u16,
        bad_segment_ids: Vec<u64>,
    },
    AuthOrKeyExpired {
        error_code: Option<String>,
    },
}

static NEXT_FAST_HANDLE_ID: AtomicU64 = AtomicU64::new(1);
static FAST_HANDLES: OnceLock<RwLock<HashMap<u64, Arc<ZeroTrackCore>>>> = OnceLock::new();

fn fast_handles() -> &'static RwLock<HashMap<u64, Arc<ZeroTrackCore>>> {
    FAST_HANDLES.get_or_init(|| RwLock::new(HashMap::new()))
}

#[derive(uniffi::Object)]
pub struct ZeroTrackClient {
    core: Arc<ZeroTrackCore>,
    fast_handle_id: u64,
}

impl Drop for ZeroTrackClient {
    fn drop(&mut self) {
        let _ = catch_unwind(AssertUnwindSafe(|| {
            fast_handles().write().remove(&self.fast_handle_id);
        }));
    }
}

impl ZeroTrackClient {
    fn open_internal(config: FfiConfig, realtime_cfg: RealtimeConfig) -> Result<Self, FfiError> {
        guard(|| {
            let pub_key = match config.config_verify_pub_key {
                Some(v) => {
                    let arr: [u8; 32] = v.try_into().map_err(|_| FfiError::InvalidArg {
                        msg: "config_verify_pub_key must be 32 bytes".into(),
                    })?;
                    Some(arr)
                }
                None => None,
            };
            let mut store =
                StoreConfig::new(PathBuf::from(config.root_dir), config.app_id, config.device_key);
            store.process_tag = config.process_tag;
            store.key_id = config.key_id;
            // On desktop macOS, use 512 KiB active double-buffer to absorb high-rate burst + APFS fsync
            // without stalling Core track() callers (mobile stays at lean 256 KiB).
            #[cfg(target_os = "macos")]
            {
                store.data_capacity = 512 * 1024;
                store.soft_watermark = 384 * 1024;
            }
            let mut rt_cfg = RuntimeConfig::default();
            if let Some(limit) = config.max_disk_bytes {
                let clamped = limit.clamp(
                    zerotrack_core::config::MIN_DISK_BYTES,
                    zerotrack_core::config::MAX_DISK_BYTES,
                );
                store.max_disk_bytes = clamped;
                rt_cfg.max_disk_bytes = clamped;
            }
            let core = Arc::new(ZeroTrackCore::open_with_realtime(
                CoreConfig {
                    store,
                    endpoint_url: config.endpoint_url,
                    fallback_endpoints: config.fallback_endpoints,
                    config_verify_pub_key: pub_key,
                    initial_runtime_config: rt_cfg,
                },
                realtime_cfg,
            )?);
            let fast_handle_id = NEXT_FAST_HANDLE_ID.fetch_add(1, Ordering::Relaxed);
            fast_handles()
                .write()
                .insert(fast_handle_id, Arc::clone(&core));
            Ok(Self { core, fast_handle_id })
        })
    }
}

#[uniffi::export]
impl ZeroTrackClient {
    #[uniffi::constructor]
    pub fn open(config: FfiConfig) -> Result<Self, FfiError> {
        Self::open_internal(config, RealtimeConfig::default())
    }

    #[uniffi::constructor]
    pub fn open_with_realtime(
        config: FfiConfig,
        realtime: FfiRealtimeConfig,
    ) -> Result<Self, FfiError> {
        Self::open_internal(config, realtime.into())
    }

    pub fn set_wake_callback(&self, cb: Box<dyn FfiWakeCallback>) {
        let _ = catch_unwind(AssertUnwindSafe(|| {
            let shared: Arc<dyn FfiWakeCallback> = Arc::from(cb);
            self.core.set_wake_callback(Arc::new(move || {
                shared.on_wake();
            }));
        }));
    }

    pub fn has_dispatchable_work(&self) -> bool {
        catch_unwind(AssertUnwindSafe(|| self.core.has_dispatchable_work())).unwrap_or(false)
    }

    pub fn core_pending_bytes(&self) -> u64 {
        catch_unwind(AssertUnwindSafe(|| self.core.core_pending_bytes())).unwrap_or(0)
    }

    pub fn register_realtime_table(&self, table_name: String) -> Result<u32, FfiError> {
        guard(|| Ok(self.core.register_realtime_table(&table_name)?))
    }

    pub fn track_realtime(
        &self,
        table_name: String,
        payload: Vec<u8>,
        timestamp_ms: i64,
        lane_hint: u32,
    ) -> FfiRealtimePushStatus {
        catch_unwind(AssertUnwindSafe(|| {
            self.core
                .track_realtime(&table_name, &payload, timestamp_ms, lane_hint as usize)
                .into()
        }))
        .unwrap_or(FfiRealtimePushStatus::DroppedInvalidArg)
    }

    pub fn track_realtime_id(
        &self,
        table_id: u32,
        payload: Vec<u8>,
        timestamp_ms: i64,
        lane_hint: u32,
    ) -> FfiRealtimePushStatus {
        catch_unwind(AssertUnwindSafe(|| {
            self.core
                .track_realtime_id(table_id, &payload, timestamp_ms, lane_hint as usize)
                .into()
        }))
        .unwrap_or(FfiRealtimePushStatus::DroppedInvalidArg)
    }

    pub fn realtime_stats(&self) -> FfiRealtimeStats {
        catch_unwind(AssertUnwindSafe(|| self.core.realtime_stats().into())).unwrap_or_default()
    }

    pub fn fast_track_handle_id(&self) -> u64 {
        self.fast_handle_id
    }

    pub fn active_endpoint(&self) -> String {
        self.core.active_endpoint()
    }

    pub fn set_endpoints(&self, primary: String, fallbacks: Vec<String>) {
        let _ = catch_unwind(AssertUnwindSafe(|| {
            self.core.set_endpoints(primary, fallbacks);
        }));
    }

    pub fn set_max_upload_concurrency(&self, max_concurrency: u8) {
        let _ = catch_unwind(AssertUnwindSafe(|| {
            self.core.set_max_upload_concurrency(max_concurrency);
        }));
    }

    pub fn in_flight_count(&self) -> u32 {
        self.core.in_flight_count() as u32
    }

    pub fn pending_bytes(&self) -> u64 {
        self.core.pending_bytes()
    }

    pub fn install_id(&self) -> Vec<u8> {
        self.core.install_id().to_vec()
    }

    pub fn set_user_id(&self, user_id: String) {
        let _ = catch_unwind(AssertUnwindSafe(|| self.core.set_user_id(user_id)));
    }

    pub fn set_auth_token(&self, token: Vec<u8>) {
        let _ = catch_unwind(AssertUnwindSafe(|| self.core.set_auth_token(token)));
    }

    pub fn set_consent(&self, enabled: bool) {
        let _ = catch_unwind(AssertUnwindSafe(|| self.core.set_consent(enabled)));
    }

    pub fn update_env(&self, env: FfiEnvState) {
        let _ = catch_unwind(AssertUnwindSafe(|| {
            self.core.update_env(EnvState {
                network: env.network.into(),
                lifecycle: env.lifecycle.into(),
                low_power_mode: env.low_power_mode,
            });
        }));
    }

    pub fn track(
        &self,
        table_name: String,
        payload: Vec<u8>,
        priority: FfiPriority,
    ) -> Result<u64, FfiError> {
        guard(|| Ok(self.core.track(&table_name, &payload, priority.into())?))
    }

    pub fn flush(&self) {
        let _ = catch_unwind(AssertUnwindSafe(|| self.core.flush()));
    }

    pub fn purge_all(&self, reset_install_id: bool) -> Result<(), FfiError> {
        guard(|| Ok(self.core.purge_all(reset_install_id)?))
    }

    pub fn next_directive(&self) -> Result<FfiUploadDirective, FfiError> {
        guard(|| match self.core.next_directive()? {
            UploadDirective::Idle { wake_gen } => Ok(FfiUploadDirective::Idle { wake_gen }),
            UploadDirective::Wait { delay_ms, wake_gen } => {
                Ok(FfiUploadDirective::Wait { delay_ms, wake_gen })
            }
            UploadDirective::RefreshAuth => Ok(FfiUploadDirective::RefreshAuth),
            UploadDirective::SendBatch { batch } => Ok(FfiUploadDirective::SendBatch {
                batch: FfiUploadBatch {
                    batch_digest: batch.batch_digest.to_vec(),
                    lease_gen: batch.lease_gen,
                    endpoint_url: batch.endpoint_url,
                    body: batch.body,
                    timeout_ms: batch.timeout_ms,
                    background_safe: batch.background_safe,
                },
            }),
        })
    }

    pub fn report_outcome(
        &self,
        lease_gen: u64,
        outcome: FfiUploadOutcome,
    ) -> Result<(), FfiError> {
        guard(|| {
            let core_outcome = match outcome {
                FfiUploadOutcome::Committed {
                    acked_batch_digest,
                    server_time_ms,
                    signed_config_raw,
                    latency_ms,
                } => {
                    let arr: [u8; 32] =
                        acked_batch_digest.try_into().map_err(|_| FfiError::InvalidArg {
                            msg: "acked_batch_digest must be 32 bytes".into(),
                        })?;
                    UploadOutcome::Committed {
                        acked_batch_digest: arr,
                        server_time_ms,
                        signed_config_raw,
                        latency_ms,
                    }
                }
                FfiUploadOutcome::RetryableError {
                    http_status,
                    error_code,
                    retry_after_ms,
                    latency_ms,
                } => UploadOutcome::RetryableError {
                    http_status,
                    error_code,
                    retry_after_ms,
                    latency_ms,
                },
                FfiUploadOutcome::PayloadTooLarge { failed_body_len } => {
                    UploadOutcome::PayloadTooLarge { failed_body_len: failed_body_len as usize }
                }
                FfiUploadOutcome::SchemaInvalid { http_status, bad_segment_ids } => {
                    UploadOutcome::SchemaInvalid { http_status, bad_segment_ids }
                }
                FfiUploadOutcome::AuthOrKeyExpired { error_code } => {
                    UploadOutcome::AuthOrKeyExpired { error_code }
                }
            };
            Ok(self.core.report_outcome(lease_gen, core_outcome)?)
        })
    }

    pub fn report_auth_refreshed(&self, ok: bool) {
        let _ = catch_unwind(AssertUnwindSafe(|| self.core.report_auth_refreshed(ok)));
    }
}

/// Zero-overhead direct C fast-path for Swift/iOS/macOS `ZeroTrack.track(...)`.
/// Avoids UniFFI RustBuffer alloc/free overhead on the hot path (<15 us per event on Apple Silicon).
#[no_mangle]
#[allow(clippy::missing_safety_doc)]
pub unsafe extern "C" fn zt_fast_track_c(
    handle_id: u64,
    table_ptr: *const u8,
    table_len: usize,
    payload_ptr: *const u8,
    payload_len: usize,
    priority: u8,
) -> i64 {
    let res = catch_unwind(AssertUnwindSafe(|| {
        if handle_id == 0
            || table_ptr.is_null()
            || table_len == 0
            || table_len > 256
            || payload_len > 65_536
            || (payload_len > 0 && payload_ptr.is_null())
        {
            return -1i64;
        }
        let table_slice = std::slice::from_raw_parts(table_ptr, table_len);
        let Ok(table_name) = std::str::from_utf8(table_slice) else {
            return -1i64;
        };
        let payload_slice = if payload_len == 0 {
            &[]
        } else {
            std::slice::from_raw_parts(payload_ptr, payload_len)
        };
        let prio = match priority {
            0 => Priority::Critical,
            1 => Priority::Urgent,
            2 => Priority::Normal,
            _ => return -1i64,
        };
        let core = {
            let map = fast_handles().read();
            map.get(&handle_id).cloned()
        };
        let Some(core) = core else {
            return -1i64;
        };
        match core.track(table_name, payload_slice, prio) {
            Ok(seq) => seq as i64,
            Err(_) => -1i64,
        }
    }));
    res.unwrap_or(-1)
}

/// Opaque decoupled Tier-1 wait-free realtime handle exported directly from `zerotrack-uniffi`
/// so Apple Swift/ObjC/C++ and Android NDK/C++ RTC threads can push with zero locks, zero heap
/// allocations, and zero syscalls.
pub struct ZtUniffiRealtimeHandle {
    inner: RealtimeProducerHandle,
}

#[no_mangle]
#[allow(clippy::missing_safety_doc)]
pub unsafe extern "C" fn zt_uniffi_acquire_realtime(handle_id: u64) -> *mut ZtUniffiRealtimeHandle {
    if handle_id == 0 {
        return std::ptr::null_mut();
    }
    catch_unwind(AssertUnwindSafe(|| {
        let core = {
            let map = fast_handles().read();
            map.get(&handle_id).cloned()
        };
        let Some(core) = core else {
            return std::ptr::null_mut();
        };
        match core.acquire_realtime_producer() {
            Some(inner) => Box::into_raw(Box::new(ZtUniffiRealtimeHandle { inner })),
            None => std::ptr::null_mut(),
        }
    }))
    .unwrap_or(std::ptr::null_mut())
}

#[no_mangle]
#[allow(clippy::missing_safety_doc)]
pub unsafe extern "C" fn zt_uniffi_realtime_close_admission(rt: *mut ZtUniffiRealtimeHandle) {
    let _ = catch_unwind(AssertUnwindSafe(|| {
        if !rt.is_null() {
            (*rt).inner.close_admission();
        }
    }));
}

#[no_mangle]
#[allow(clippy::missing_safety_doc)]
pub unsafe extern "C" fn zt_uniffi_realtime_release(rt: *mut ZtUniffiRealtimeHandle) {
    let _ = catch_unwind(AssertUnwindSafe(|| {
        if !rt.is_null() {
            drop(Box::from_raw(rt));
        }
    }));
}

#[no_mangle]
#[allow(clippy::missing_safety_doc)]
pub unsafe extern "C" fn zt_uniffi_track_realtime_id_c(
    rt: *const ZtUniffiRealtimeHandle,
    table_id: u32,
    payload_ptr: *const u8,
    payload_len: usize,
    timestamp_ms: i64,
    lane_hint: u32,
) -> i32 {
    if rt.is_null() || (payload_len > 0 && payload_ptr.is_null()) {
        return RealtimePushStatus::DroppedInvalidArg as i32;
    }
    let payload = if payload_len == 0 {
        &[][..]
    } else {
        std::slice::from_raw_parts(payload_ptr, payload_len)
    };
    (*rt)
        .inner
        .try_push_id(table_id, payload, timestamp_ms, lane_hint as usize) as i32
}

#[no_mangle]
#[allow(clippy::missing_safety_doc)]
pub unsafe extern "C" fn zt_uniffi_track_realtime_c(
    rt: *const ZtUniffiRealtimeHandle,
    table_ptr: *const u8,
    table_len: usize,
    payload_ptr: *const u8,
    payload_len: usize,
    timestamp_ms: i64,
    lane_hint: u32,
) -> i32 {
    if rt.is_null()
        || table_ptr.is_null()
        || table_len == 0
        || (payload_len > 0 && payload_ptr.is_null())
    {
        return RealtimePushStatus::DroppedInvalidArg as i32;
    }
    let Ok(table_name) = std::str::from_utf8(std::slice::from_raw_parts(table_ptr, table_len)) else {
        return RealtimePushStatus::DroppedInvalidArg as i32;
    };
    let payload = if payload_len == 0 {
        &[][..]
    } else {
        std::slice::from_raw_parts(payload_ptr, payload_len)
    };
    (*rt)
        .inner
        .try_push_named(table_name, payload, timestamp_ms, lane_hint as usize) as i32
}

/// In-place normalizer converting JNI Modified UTF-8 (`GetStringUTFRegion`) to standard RFC 3629 UTF-8.
/// - Fast path: if no `0xC0` or `0xED` byte exists (all ASCII & almost all BMP/CJK JSON), returns
///   `buf.len()` immediately with zero writes.
/// - Compacts MUTF-8 NUL (`C0 80` -> `00`) and 6-byte supplementary surrogate pairs
///   (`ED [A0..AF] [80..BF] ED [B0..BF] [80..BF]` -> 4-byte UTF-8 emoji) strictly in-place (output <= input).
/// - Replaces unpaired surrogates (`ED [A0..BF] [80..BF]`) in-place with `U+FFFD` (`EF BF BD`).
#[allow(dead_code)]
pub(crate) fn normalize_mutf8_in_place(buf: &mut [u8]) -> usize {
    let len = buf.len();
    // Ultra-fast scan: skip directly to first 0xC0 or 0xED byte if any.
    let mut first_special = 0usize;
    while first_special < len {
        let b = buf[first_special];
        if b == 0xC0 || b == 0xED {
            break;
        }
        first_special += 1;
    }
    if first_special == len {
        return len;
    }

    let mut r = first_special;
    let mut w = first_special;
    while r < len {
        let b0 = buf[r];
        if b0 == 0xC0 && r + 1 < len && buf[r + 1] == 0x80 {
            buf[w] = 0x00;
            w += 1;
            r += 2;
            continue;
        }
        if b0 == 0xED && r + 2 < len {
            let b1 = buf[r + 1];
            let b2 = buf[r + 2];
            if (0xA0..=0xAF).contains(&b1) && (b2 & 0xC0) == 0x80 {
                // High surrogate: check for immediately following low surrogate (6 bytes -> 4 bytes)
                if r + 5 < len
                    && buf[r + 3] == 0xED
                    && (0xB0..=0xBF).contains(&buf[r + 4])
                    && (buf[r + 5] & 0xC0) == 0x80
                {
                    let hi = ((u32::from(b1 & 0x0F)) << 6) | u32::from(b2 & 0x3F);
                    let lo = ((u32::from(buf[r + 4] & 0x0F)) << 6) | u32::from(buf[r + 5] & 0x3F);
                    let cp = 0x10000 + ((hi << 10) | lo);
                    buf[w] = 0xF0 | ((cp >> 18) as u8 & 0x07);
                    buf[w + 1] = 0x80 | ((cp >> 12) as u8 & 0x3F);
                    buf[w + 2] = 0x80 | ((cp >> 6) as u8 & 0x3F);
                    buf[w + 3] = 0x80 | (cp as u8 & 0x3F);
                    w += 4;
                    r += 6;
                    continue;
                }
                // Unpaired high surrogate -> U+FFFD (EF BF BD)
                buf[w] = 0xEF;
                buf[w + 1] = 0xBF;
                buf[w + 2] = 0xBD;
                w += 3;
                r += 3;
                continue;
            }
            if (0xB0..=0xBF).contains(&b1) && (b2 & 0xC0) == 0x80 {
                // Unpaired low surrogate -> U+FFFD (EF BF BD)
                buf[w] = 0xEF;
                buf[w + 1] = 0xBF;
                buf[w + 2] = 0xBD;
                w += 3;
                r += 3;
                continue;
            }
        }
        buf[w] = b0;
        w += 1;
        r += 1;
    }
    w
}

/// Zero-JNA Direct JNI fast-path for `ZeroTrack.track(...)` on Android.
/// Bypasses JNA dynamic libffi reflection & RustBuffer heap allocations on the hot path,
/// uses `MaybeUninit` stack buffers to avoid per-call `memset(0)`, and supports direct
/// zero-JVM-ByteArray `String` submission via `GetStringUTFRegion` + in-place MUTF-8 normalization.
#[cfg(target_os = "android")]
mod android_jni_fast_path {
    use super::*;
    use std::ffi::c_void;
    use std::mem::MaybeUninit;

    // Compiler-verified via `offsetof(struct JNINativeInterface, fn) / sizeof(void*)` on NDK 28 `jni.h`:
    //   index 164: jsize (*GetStringLength)(JNIEnv*, jstring)
    //   index 168: jsize (*GetStringUTFLength)(JNIEnv*, jstring)
    //   index 171: jsize (*GetArrayLength)(JNIEnv*, jarray)
    //   index 200: void  (*GetByteArrayRegion)(JNIEnv*, jbyteArray, jsize, jsize, jbyte*)
    //   index 221: void  (*GetStringUTFRegion)(JNIEnv*, jstring, jsize, jsize, char*)
    const IDX_GET_STRING_LENGTH: usize = 164;
    const IDX_GET_STRING_UTF_LENGTH: usize = 168;
    const IDX_GET_ARRAY_LENGTH: usize = 171;
    const IDX_GET_BYTE_ARRAY_REGION: usize = 200;
    const IDX_GET_STRING_UTF_REGION: usize = 221;

    type GetStringLengthFn =
        unsafe extern "system" fn(*mut *const *const c_void, *mut c_void) -> i32;
    type GetStringUtfLengthFn =
        unsafe extern "system" fn(*mut *const *const c_void, *mut c_void) -> i32;
    type GetArrayLengthFn = unsafe extern "system" fn(*mut *const *const c_void, *mut c_void) -> i32;
    type GetByteArrayRegionFn =
        unsafe extern "system" fn(*mut *const *const c_void, *mut c_void, i32, i32, *mut u8);
    type GetStringUtfRegionFn =
        unsafe extern "system" fn(*mut *const *const c_void, *mut c_void, i32, i32, *mut u8);

    #[no_mangle]
    #[allow(clippy::missing_safety_doc)]
    pub unsafe extern "system" fn Java_com_zerotrack_ZeroTrackJni_nativeTrack(
        env: *mut *const *const c_void,
        _class: *mut c_void,
        handle_id: i64,
        table_bytes: *mut c_void,
        payload_bytes: *mut c_void,
        priority: i32,
    ) -> i64 {
        let res = catch_unwind(AssertUnwindSafe(|| {
            if env.is_null() || handle_id <= 0 || table_bytes.is_null() || payload_bytes.is_null() {
                return -1i64;
            }
            let vtable = *env;
            if vtable.is_null() {
                return -1i64;
            }
            let get_len: GetArrayLengthFn =
                std::mem::transmute(*vtable.add(IDX_GET_ARRAY_LENGTH));
            let get_region: GetByteArrayRegionFn =
                std::mem::transmute(*vtable.add(IDX_GET_BYTE_ARRAY_REGION));

            let t_len = get_len(env, table_bytes);
            let p_len = get_len(env, payload_bytes);
            if t_len <= 0 || t_len > 256 || !(0..=65_536).contains(&p_len) {
                return -1i64;
            }

            let mut t_buf = MaybeUninit::<[u8; 256]>::uninit();
            let t_ptr = t_buf.as_mut_ptr().cast::<u8>();
            get_region(env, table_bytes, 0, t_len, t_ptr);
            let t_slice = std::slice::from_raw_parts(t_ptr, t_len as usize);
            let Ok(table_name) = std::str::from_utf8(t_slice) else {
                return -1i64;
            };

            let prio = match priority {
                0 => Priority::Critical,
                1 => Priority::Urgent,
                2 => Priority::Normal,
                _ => return -1i64,
            };

            let core = {
                let map = fast_handles().read();
                map.get(&(handle_id as u64)).cloned()
            };
            let Some(core) = core else {
                return -1i64;
            };

            let p_usize = p_len as usize;
            if p_usize <= 4096 {
                let mut p_stack = MaybeUninit::<[u8; 4096]>::uninit();
                let p_ptr = p_stack.as_mut_ptr().cast::<u8>();
                if p_len > 0 {
                    get_region(env, payload_bytes, 0, p_len, p_ptr);
                }
                let p_slice = std::slice::from_raw_parts(p_ptr, p_usize);
                match core.track(table_name, p_slice, prio) {
                    Ok(seq) => seq as i64,
                    Err(_) => -1i64,
                }
            } else {
                let mut p_vec = Vec::<u8>::with_capacity(p_usize);
                get_region(env, payload_bytes, 0, p_len, p_vec.as_mut_ptr());
                p_vec.set_len(p_usize);
                match core.track(table_name, &p_vec, prio) {
                    Ok(seq) => seq as i64,
                    Err(_) => -1i64,
                }
            }
        }));
        res.unwrap_or(-99)
    }

    /// Zero-JVM-ByteArray, zero-memset direct JNI fast-path for `ZeroTrack.track(table, jsonString, priority)`.
    /// Uses `GetStringUTFRegion` (direct Compact-String memcpy in Android 8+ ART) into a `MaybeUninit`
    /// stack buffer, followed by an in-place MUTF-8 -> standard RFC 3629 UTF-8 normalizer.
    #[no_mangle]
    #[allow(clippy::missing_safety_doc)]
    pub unsafe extern "system" fn Java_com_zerotrack_ZeroTrackJni_nativeTrackString(
        env: *mut *const *const c_void,
        _class: *mut c_void,
        handle_id: i64,
        table_bytes: *mut c_void,
        payload_str: *mut c_void,
        priority: i32,
    ) -> i64 {
        let res = catch_unwind(AssertUnwindSafe(|| {
            if env.is_null() || handle_id <= 0 || table_bytes.is_null() || payload_str.is_null() {
                return -1i64;
            }
            let vtable = *env;
            if vtable.is_null() {
                return -1i64;
            }
            let get_arr_len: GetArrayLengthFn =
                std::mem::transmute(*vtable.add(IDX_GET_ARRAY_LENGTH));
            let get_byte_region: GetByteArrayRegionFn =
                std::mem::transmute(*vtable.add(IDX_GET_BYTE_ARRAY_REGION));
            let get_str_len: GetStringLengthFn =
                std::mem::transmute(*vtable.add(IDX_GET_STRING_LENGTH));
            let get_utf_len: GetStringUtfLengthFn =
                std::mem::transmute(*vtable.add(IDX_GET_STRING_UTF_LENGTH));
            let get_utf_region: GetStringUtfRegionFn =
                std::mem::transmute(*vtable.add(IDX_GET_STRING_UTF_REGION));

            let t_len = get_arr_len(env, table_bytes);
            let utf_len = get_utf_len(env, payload_str);
            // Allow up to 65536 * 3 / 2 in MUTF-8 before 6->4 emoji compaction, bounded safely.
            if t_len <= 0 || t_len > 256 || !(0..=98_304).contains(&utf_len) {
                return -1i64;
            }
            let s_len = get_str_len(env, payload_str);
            if s_len < 0 {
                return -1i64;
            }

            let mut t_buf = MaybeUninit::<[u8; 256]>::uninit();
            let t_ptr = t_buf.as_mut_ptr().cast::<u8>();
            get_byte_region(env, table_bytes, 0, t_len, t_ptr);
            let t_slice = std::slice::from_raw_parts(t_ptr, t_len as usize);
            let Ok(table_name) = std::str::from_utf8(t_slice) else {
                return -1i64;
            };

            let prio = match priority {
                0 => Priority::Critical,
                1 => Priority::Urgent,
                2 => Priority::Normal,
                _ => return -1i64,
            };

            let core = {
                let map = fast_handles().read();
                map.get(&(handle_id as u64)).cloned()
            };
            let Some(core) = core else {
                return -1i64;
            };

            let u_usize = utf_len as usize;
            // GetStringUTFRegion writes `utf_len` bytes + 1 trailing NUL byte!
            if u_usize <= 4096 {
                let mut stack = MaybeUninit::<[u8; 4097]>::uninit();
                let ptr = stack.as_mut_ptr().cast::<u8>();
                if s_len > 0 {
                    get_utf_region(env, payload_str, 0, s_len, ptr);
                }
                let slice = std::slice::from_raw_parts_mut(ptr, u_usize);
                let final_len = normalize_mutf8_in_place(slice);
                match core.track(table_name, &slice[..final_len], prio) {
                    Ok(seq) => seq as i64,
                    Err(_) => -1i64,
                }
            } else {
                let mut vec = Vec::<u8>::with_capacity(u_usize + 1);
                get_utf_region(env, payload_str, 0, s_len, vec.as_mut_ptr());
                vec.set_len(u_usize);
                let final_len = normalize_mutf8_in_place(&mut vec);
                if final_len > 65_536 {
                    return -1i64;
                }
                match core.track(table_name, &vec[..final_len], prio) {
                    Ok(seq) => seq as i64,
                    Err(_) => -1i64,
                }
            }
        }));
        res.unwrap_or(-99)
    }

    #[no_mangle]
    #[allow(clippy::missing_safety_doc)]
    pub unsafe extern "system" fn Java_com_zerotrack_ZeroTrackJni_nativeAcquireRealtimePtr(
        _env: *mut *const *const c_void,
        _class: *mut c_void,
        handle_id: i64,
    ) -> i64 {
        if handle_id <= 0 {
            return 0;
        }
        zt_uniffi_acquire_realtime(handle_id as u64) as usize as i64
    }

    #[no_mangle]
    #[allow(clippy::missing_safety_doc)]
    pub unsafe extern "system" fn Java_com_zerotrack_ZeroTrackJni_nativeCloseRealtimeAdmission(
        _env: *mut *const *const c_void,
        _class: *mut c_void,
        rt_ptr: i64,
    ) {
        if rt_ptr != 0 {
            zt_uniffi_realtime_close_admission(rt_ptr as usize as *mut ZtUniffiRealtimeHandle);
        }
    }

    #[no_mangle]
    #[allow(clippy::missing_safety_doc)]
    pub unsafe extern "system" fn Java_com_zerotrack_ZeroTrackJni_nativeReleaseRealtimePtr(
        _env: *mut *const *const c_void,
        _class: *mut c_void,
        rt_ptr: i64,
    ) {
        if rt_ptr != 0 {
            zt_uniffi_realtime_release(rt_ptr as usize as *mut ZtUniffiRealtimeHandle);
        }
    }

    #[no_mangle]
    #[allow(clippy::missing_safety_doc)]
    pub unsafe extern "system" fn Java_com_zerotrack_ZeroTrackJni_nativeTrackRealtimeId(
        env: *mut *const *const c_void,
        _class: *mut c_void,
        rt_ptr: i64,
        table_id: i32,
        payload_bytes: *mut c_void,
        timestamp_ms: i64,
        lane_hint: i32,
    ) -> i32 {
        if env.is_null() || rt_ptr == 0 || payload_bytes.is_null() {
            return RealtimePushStatus::DroppedInvalidArg as i32;
        }
        let vtable = *env;
        if vtable.is_null() {
            return RealtimePushStatus::DroppedInvalidArg as i32;
        }
        let get_len: GetArrayLengthFn = std::mem::transmute(*vtable.add(IDX_GET_ARRAY_LENGTH));
        let get_region: GetByteArrayRegionFn =
            std::mem::transmute(*vtable.add(IDX_GET_BYTE_ARRAY_REGION));
        let p_len = get_len(env, payload_bytes);
        if p_len < 0 {
            return RealtimePushStatus::DroppedInvalidArg as i32;
        }
        let p_usize = p_len as usize;
        if p_usize > zerotrack_core::realtime::MAX_REALTIME_PAYLOAD_BYTES {
            return RealtimePushStatus::DroppedOversize as i32;
        }
        let rt = rt_ptr as usize as *const ZtUniffiRealtimeHandle;
        let mut p_stack =
            MaybeUninit::<[u8; zerotrack_core::realtime::MAX_REALTIME_PAYLOAD_BYTES]>::uninit();
        let p_ptr = p_stack.as_mut_ptr().cast::<u8>();
        if p_len > 0 {
            get_region(env, payload_bytes, 0, p_len, p_ptr);
        }
        zt_uniffi_track_realtime_id_c(
            rt,
            table_id as u32,
            p_ptr,
            p_usize,
            timestamp_ms,
            lane_hint.max(0) as u32,
        )
    }

    /// Zero-JVM-ByteArray, zero-Rust-heap, zero-memset wait-free JNI fast-path for
    /// `ZeroTrackRealtimeHandle.track(tableId, jsonString, ...)`.
    #[no_mangle]
    #[allow(clippy::missing_safety_doc)]
    pub unsafe extern "system" fn Java_com_zerotrack_ZeroTrackJni_nativeTrackRealtimeIdString(
        env: *mut *const *const c_void,
        _class: *mut c_void,
        rt_ptr: i64,
        table_id: i32,
        payload_str: *mut c_void,
        timestamp_ms: i64,
        lane_hint: i32,
    ) -> i32 {
        if env.is_null() || rt_ptr == 0 || payload_str.is_null() {
            return RealtimePushStatus::DroppedInvalidArg as i32;
        }
        let vtable = *env;
        if vtable.is_null() {
            return RealtimePushStatus::DroppedInvalidArg as i32;
        }
        let get_str_len: GetStringLengthFn =
            std::mem::transmute(*vtable.add(IDX_GET_STRING_LENGTH));
        let get_utf_len: GetStringUtfLengthFn =
            std::mem::transmute(*vtable.add(IDX_GET_STRING_UTF_LENGTH));
        let get_utf_region: GetStringUtfRegionFn =
            std::mem::transmute(*vtable.add(IDX_GET_STRING_UTF_REGION));

        let utf_len = get_utf_len(env, payload_str);
        if utf_len < 0 {
            return RealtimePushStatus::DroppedInvalidArg as i32;
        }
        // Allow up to 6144 MUTF-8 bytes (max 1.5x expansion for pure 4-byte emoji) on stack before
        // checking exact RFC 3629 UTF-8 length <= MAX_REALTIME_PAYLOAD_BYTES (4096).
        const MAX_MUTF8_STACK: usize =
            zerotrack_core::realtime::MAX_REALTIME_PAYLOAD_BYTES * 3 / 2;
        let u_usize = utf_len as usize;
        if u_usize > MAX_MUTF8_STACK {
            return RealtimePushStatus::DroppedOversize as i32;
        }
        let s_len = get_str_len(env, payload_str);
        if s_len < 0 {
            return RealtimePushStatus::DroppedInvalidArg as i32;
        }
        let rt = rt_ptr as usize as *const ZtUniffiRealtimeHandle;
        let mut stack = MaybeUninit::<[u8; MAX_MUTF8_STACK + 1]>::uninit();
        let ptr = stack.as_mut_ptr().cast::<u8>();
        if s_len > 0 {
            get_utf_region(env, payload_str, 0, s_len, ptr);
        }
        let slice = std::slice::from_raw_parts_mut(ptr, u_usize);
        let final_len = normalize_mutf8_in_place(slice);
        if final_len > zerotrack_core::realtime::MAX_REALTIME_PAYLOAD_BYTES {
            return RealtimePushStatus::DroppedOversize as i32;
        }
        zt_uniffi_track_realtime_id_c(
            rt,
            table_id as u32,
            slice.as_ptr(),
            final_len,
            timestamp_ms,
            lane_hint.max(0) as u32,
        )
    }
}

#[cfg(test)]
mod mutf8_tests {
    use super::normalize_mutf8_in_place;

    fn encode_mutf8_for_test(s: &str) -> Vec<u8> {
        let mut out = Vec::new();
        for u in s.encode_utf16() {
            if u == 0 {
                out.extend_from_slice(&[0xC0, 0x80]);
            } else if u < 0x80 {
                out.push(u as u8);
            } else if u < 0x800 {
                out.push(0xC0 | ((u >> 6) as u8));
                out.push(0x80 | ((u & 0x3F) as u8));
            } else {
                out.push(0xE0 | ((u >> 12) as u8));
                out.push(0x80 | (((u >> 6) & 0x3F) as u8));
                out.push(0x80 | ((u & 0x3F) as u8));
            }
        }
        out
    }

    #[test]
    fn mutf8_normalizer_handles_ascii_cjk_emoji_nul_and_unpaired_surrogates() {
        let sample = "{\"msg\":\"hello世界🚀🎉\0ok\"}";
        let mut mutf8 = encode_mutf8_for_test(sample);
        assert!(mutf8.len() > sample.len()); // 6-byte emoji + 2-byte NUL
        let n = normalize_mutf8_in_place(&mut mutf8);
        assert_eq!(&mutf8[..n], sample.as_bytes());

        // Pure ASCII + CJK fast path (no 0xC0 or 0xED)
        let mut plain = "{\"scene\":\"中文测试_123\"}".as_bytes().to_vec();
        let orig = plain.clone();
        let n_plain = normalize_mutf8_in_place(&mut plain);
        assert_eq!(&plain[..n_plain], orig.as_slice());

        // Unpaired high & low surrogates -> U+FFFD
        let mut unpaired = vec![b'a', 0xED, 0xA0, 0x80, b'x', 0xED, 0xB0, 0x80, b'b'];
        let n_bad = normalize_mutf8_in_place(&mut unpaired);
        assert_eq!(&unpaired[..n_bad], "a\u{FFFD}x\u{FFFD}b".as_bytes());
    }
}
