//! ZeroTrack Native Desktop/C SDK (`libzerotrack_sdk.so/.dylib/.dll`).
//!
//! Self-contained dynamic library encapsulating `ZeroTrackCore` (mmap storage,
//! LZ4 compression, AEAD encryption, SmartScheduler FSM, wait-free Realtime Ring)
//! plus an internal background HTTPS uploader thread with failover and retry.
//!
//! All `extern "C"` entrypoints are wrapped in `catch_unwind` (ZeroTrack workspace
//! uses `panic = "unwind"`) so no panic can ever cross the C ABI boundary or abort
//! a host application compiled with `panic = "abort"`.
#![deny(clippy::unwrap_used, clippy::expect_used)]
#![allow(clippy::missing_safety_doc)]

use std::ffi::CStr;
use std::os::raw::c_char;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::path::PathBuf;
use std::slice;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::Arc;
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use parking_lot::Mutex;
use tokio::sync::Notify;
use zerotrack_core::{
    AppLifecycle, CoreConfig, CoreError, EnvState, NetworkType, RealtimeConfig,
    RealtimeProducerHandle, RealtimePushStatus, RuntimeConfig, UploadBatch, UploadDirective,
    UploadOutcome, ZeroTrackCore,
};
use zerotrack_proto::Priority;
use zerotrack_store_mmap::StoreConfig;

pub const ZT_SDK_OK: i32 = 0;
pub const ZT_SDK_ERR_INVALID_ARG: i32 = -1;
pub const ZT_SDK_ERR_CONSENT: i32 = -2;
pub const ZT_SDK_ERR_DISABLED: i32 = -3;
pub const ZT_SDK_ERR_SAMPLED_OUT: i32 = -4;
pub const ZT_SDK_ERR_STORAGE: i32 = -5;
pub const ZT_SDK_ERR_PROTO: i32 = -6;
pub const ZT_SDK_ERR_TIMEOUT: i32 = -7;
pub const ZT_SDK_ERR_NOT_READY: i32 = -8;
pub const ZT_SDK_ERR_PANIC: i32 = -99;

pub const ZT_SDK_RT_ENQUEUED: i32 = 0;
pub const ZT_SDK_RT_DROPPED_RING_FULL: i32 = 1;
pub const ZT_SDK_RT_DROPPED_OVERSIZE: i32 = 2;
pub const ZT_SDK_RT_DROPPED_CONTENDED: i32 = 3;
pub const ZT_SDK_RT_DROPPED_CONSENT_DISABLED: i32 = 4;
pub const ZT_SDK_RT_DROPPED_INVALID_ARG: i32 = 5;
pub const ZT_SDK_RT_CLOSED: i32 = 6;
pub const ZT_SDK_RT_NOT_ENABLED: i32 = 7;

pub const ZT_SDK_ABI_VERSION: u32 = 1;
const MAX_DRIVER_RESTARTS: u32 = 5;
const CONTENT_TYPE_ENVELOPE: &str = "application/vnd.zerotrack.envelope+octet-stream";

#[repr(C)]
#[derive(Debug, Clone, Copy)]
pub struct ZtSdkConfig {
    pub struct_size: u32,
    pub abi_version: u32,
    pub root_dir: *const c_char,
    pub process_tag: *const c_char,
    pub app_id: *const c_char,
    pub endpoint_url: *const c_char,
    pub fallback_urls: *const c_char,
    pub key_id: u16,
    pub _pad0: u16,
    pub device_key_ptr: *const u8,
    pub device_key_len: usize,
    pub config_pub_key_32: *const u8,
    pub enable_realtime: u8,
    pub max_upload_concurrency: u8,
    pub initial_consent: u8,
    pub _pad1: u8,
    pub realtime_max_payload_bytes: u32,
    pub max_disk_bytes: u64,
}

#[repr(C)]
#[derive(Debug, Clone, Copy, Default)]
pub struct ZtSdkStats {
    pub struct_size: u32,
    pub abi_version: u32,
    pub batches_ok: u64,
    pub batches_err: u64,
    pub wire_bytes_sent: u64,
    pub pending_bytes: u64,
    pub core_pending_bytes: u64,
    pub in_flight: u32,
    pub last_rtt_ms: u32,
    pub realtime_enqueued: u64,
    pub realtime_dropped: u64,
    pub driver_restarts: u32,
    pub driver_alive: u8,
    pub _pad: [u8; 3],
}

struct DriverMetrics {
    batches_ok: AtomicU64,
    batches_err: AtomicU64,
    wire_bytes_sent: AtomicU64,
    last_rtt_ms: AtomicU32,
    driver_restarts: AtomicU32,
    driver_alive: AtomicBool,
}

impl Default for DriverMetrics {
    fn default() -> Self {
        Self {
            batches_ok: AtomicU64::new(0),
            batches_err: AtomicU64::new(0),
            wire_bytes_sent: AtomicU64::new(0),
            last_rtt_ms: AtomicU32::new(0),
            driver_restarts: AtomicU32::new(0),
            driver_alive: AtomicBool::new(false),
        }
    }
}

struct SharedState {
    core: ZeroTrackCore,
    rt_producer: Option<RealtimeProducerHandle>,
    stop: AtomicBool,
    wake: Notify,
    wake_gen: AtomicU64,
    metrics: DriverMetrics,
}

impl SharedState {
    fn signal_wake(&self) {
        self.wake_gen.fetch_add(1, Ordering::Release);
        self.wake.notify_one();
    }
}

pub struct ZtSdkHandle {
    shared: Arc<SharedState>,
    driver_thread: Mutex<Option<JoinHandle<()>>>,
}

unsafe fn cstr_to_str<'a>(p: *const c_char) -> Option<&'a str> {
    if p.is_null() {
        return None;
    }
    CStr::from_ptr(p).to_str().ok()
}

fn ffi_guard(f: impl FnOnce() -> i32) -> i32 {
    match catch_unwind(AssertUnwindSafe(f)) {
        Ok(code) => code,
        Err(_) => ZT_SDK_ERR_PANIC,
    }
}

fn map_core_err(e: &CoreError) -> i32 {
    match e {
        CoreError::ConsentDisabled => ZT_SDK_ERR_CONSENT,
        CoreError::TableDisabled => ZT_SDK_ERR_DISABLED,
        CoreError::SampledOut => ZT_SDK_ERR_SAMPLED_OUT,
        CoreError::InvalidConfig(_) => ZT_SDK_ERR_INVALID_ARG,
        CoreError::Storage(_) => ZT_SDK_ERR_STORAGE,
        CoreError::Proto(_) => ZT_SDK_ERR_PROTO,
    }
}

fn map_rt_status(status: RealtimePushStatus) -> i32 {
    match status {
        RealtimePushStatus::Enqueued => ZT_SDK_RT_ENQUEUED,
        RealtimePushStatus::DroppedRingFull => ZT_SDK_RT_DROPPED_RING_FULL,
        RealtimePushStatus::DroppedOversize => ZT_SDK_RT_DROPPED_OVERSIZE,
        RealtimePushStatus::DroppedContended => ZT_SDK_RT_DROPPED_CONTENDED,
        RealtimePushStatus::DroppedConsentDisabled => ZT_SDK_RT_DROPPED_CONSENT_DISABLED,
        RealtimePushStatus::DroppedInvalidArg => ZT_SDK_RT_DROPPED_INVALID_ARG,
        RealtimePushStatus::Closed => ZT_SDK_RT_CLOSED,
        RealtimePushStatus::NotEnabled => ZT_SDK_RT_NOT_ENABLED,
    }
}

fn map_priority(p: u8) -> Option<Priority> {
    match p {
        0 => Some(Priority::Critical),
        1 => Some(Priority::Urgent),
        2 => Some(Priority::Normal),
        _ => None,
    }
}

fn map_net(n: u8) -> NetworkType {
    match n {
        0 => NetworkType::Offline,
        1 => NetworkType::Wifi,
        2 => NetworkType::CellularFast,
        3 => NetworkType::CellularSlow,
        4 => NetworkType::Ethernet,
        _ => NetworkType::Wifi,
    }
}

fn map_life(l: u8) -> AppLifecycle {
    match l {
        0 => AppLifecycle::Foreground,
        1 => AppLifecycle::Background,
        2 => AppLifecycle::Terminating,
        _ => AppLifecycle::Foreground,
    }
}

fn hex_to_32(hex: &str) -> Option<[u8; 32]> {
    let bytes = hex.as_bytes();
    if bytes.len() != 64 {
        return None;
    }
    let mut out = [0u8; 32];
    for i in 0..32 {
        let hi = (bytes[i * 2] as char).to_digit(16)?;
        let lo = (bytes[i * 2 + 1] as char).to_digit(16)?;
        out[i] = ((hi << 4) | lo) as u8;
    }
    Some(out)
}

fn parse_retry_after_ms(header: Option<&reqwest::header::HeaderValue>) -> Option<u64> {
    let raw = header?.to_str().ok()?.trim();
    if raw.is_empty() {
        return None;
    }
    raw.parse::<u64>().ok().map(|s| s.saturating_mul(1000))
}

fn extract_error_code(body: &[u8]) -> Option<String> {
    let v: serde_json::Value = serde_json::from_slice(body).ok()?;
    v.get("error")
        .or_else(|| v.get("error_code"))
        .and_then(|x| x.as_str())
        .map(str::to_string)
}

async fn send_batch_http(client: &reqwest::Client, batch: &UploadBatch) -> UploadOutcome {
    let started = Instant::now();
    let timeout = Duration::from_millis(u64::from(batch.timeout_ms).max(5_000));
    let req = client
        .post(&batch.endpoint_url)
        .header(reqwest::header::CONTENT_TYPE, CONTENT_TYPE_ENVELOPE)
        .timeout(timeout)
        .body(batch.body.clone());

    let resp = match req.send().await {
        Ok(r) => r,
        Err(_) => {
            let latency_ms = started.elapsed().as_millis().clamp(1, u32::MAX as u128) as u32;
            return UploadOutcome::RetryableError {
                http_status: None,
                error_code: None,
                retry_after_ms: None,
                latency_ms,
            };
        }
    };

    let status = resp.status().as_u16();
    let retry_after_ms = parse_retry_after_ms(resp.headers().get(reqwest::header::RETRY_AFTER));
    let body = resp.bytes().await.unwrap_or_default();
    let latency_ms = started.elapsed().as_millis().clamp(1, u32::MAX as u128) as u32;

    match status {
        200 => {
            if let Ok(val) = serde_json::from_slice::<serde_json::Value>(&body) {
                if let Some(digest_hex) = val.get("acked_batch_digest").and_then(|x| x.as_str()) {
                    if let Some(acked_batch_digest) = hex_to_32(digest_hex) {
                        let server_time_ms = val.get("server_ts").and_then(|x| x.as_i64());
                        let signed_config_raw = val
                            .get("signed_config")
                            .filter(|v| !v.is_null())
                            .and_then(|v| serde_json::to_vec(v).ok());
                        return UploadOutcome::Committed {
                            acked_batch_digest,
                            server_time_ms,
                            signed_config_raw,
                            latency_ms,
                        };
                    }
                }
            }
            UploadOutcome::RetryableError {
                http_status: Some(200),
                error_code: Some("MISSING_ACK_DIGEST".into()),
                retry_after_ms: None,
                latency_ms,
            }
        }
        413 => UploadOutcome::PayloadTooLarge {
            failed_body_len: batch.body.len(),
        },
        401 | 403 => UploadOutcome::AuthOrKeyExpired {
            error_code: extract_error_code(&body),
        },
        400 | 422 => {
            let err_code = extract_error_code(&body);
            if err_code.as_deref() == Some("SCHEMA_INVALID") {
                UploadOutcome::SchemaInvalid {
                    http_status: status,
                    bad_segment_ids: Vec::new(),
                }
            } else {
                UploadOutcome::RetryableError {
                    http_status: Some(status),
                    error_code: err_code,
                    retry_after_ms: None,
                    latency_ms,
                }
            }
        }
        429 | 503 => {
            let err_code = if status == 429 {
                Some("RATE_LIMITED".into())
            } else {
                extract_error_code(&body)
            };
            UploadOutcome::RetryableError {
                http_status: Some(status),
                error_code: err_code,
                retry_after_ms,
                latency_ms,
            }
        }
        _ => UploadOutcome::RetryableError {
            http_status: Some(status),
            error_code: extract_error_code(&body),
            retry_after_ms,
            latency_ms,
        },
    }
}

async fn run_driver_async(shared: Arc<SharedState>, client: reqwest::Client) {
    loop {
        if shared.stop.load(Ordering::Acquire) {
            // Allow graceful drain while in_flight > 0, or exit once idle.
            if shared.core.in_flight_count() == 0 {
                break;
            }
            let _ = tokio::time::timeout(Duration::from_millis(25), shared.wake.notified()).await;
            continue;
        }

        let observed_gen = shared.wake_gen.load(Ordering::Acquire);
        let directive = match shared.core.next_directive() {
            Ok(d) => d,
            Err(_) => {
                tokio::time::sleep(Duration::from_millis(200)).await;
                continue;
            }
        };

        match directive {
            UploadDirective::Idle { .. } => {
                if !shared.core.has_dispatchable_work()
                    && shared.wake_gen.load(Ordering::Acquire) == observed_gen
                    && !shared.stop.load(Ordering::Acquire)
                {
                    let _ = tokio::time::timeout(
                        Duration::from_millis(250),
                        shared.wake.notified(),
                    )
                    .await;
                }
            }
            UploadDirective::Wait { delay_ms, .. } => {
                if shared.wake_gen.load(Ordering::Acquire) == observed_gen
                    && !shared.stop.load(Ordering::Acquire)
                {
                    let sleep_ms = delay_ms.clamp(5, 30_000);
                    let _ = tokio::time::timeout(
                        Duration::from_millis(sleep_ms),
                        shared.wake.notified(),
                    )
                    .await;
                }
            }
            UploadDirective::RefreshAuth => {
                shared.core.report_auth_refreshed(false);
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            UploadDirective::SendBatch { batch } => {
                let shared_c = Arc::clone(&shared);
                let client_c = client.clone();
                let wire_len = batch.body.len() as u64;
                let lease_gen = batch.lease_gen;
                tokio::spawn(async move {
                    let outcome = send_batch_http(&client_c, &batch).await;
                    match &outcome {
                        UploadOutcome::Committed { latency_ms, .. } => {
                            shared_c.metrics.batches_ok.fetch_add(1, Ordering::Relaxed);
                            shared_c
                                .metrics
                                .wire_bytes_sent
                                .fetch_add(wire_len, Ordering::Relaxed);
                            shared_c
                                .metrics
                                .last_rtt_ms
                                .store(*latency_ms, Ordering::Relaxed);
                        }
                        _ => {
                            shared_c.metrics.batches_err.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                    let _ = shared_c.core.report_outcome(lease_gen, outcome);
                    shared_c.signal_wake();
                });
                // Yield briefly so spawned tasks can make progress on single-threaded runtime.
                tokio::task::yield_now().await;
            }
        }
    }
}

fn spawn_driver(shared: Arc<SharedState>) -> Result<JoinHandle<()>, String> {
    let client = reqwest::Client::builder()
        .pool_max_idle_per_host(4)
        .connect_timeout(Duration::from_secs(10))
        .build()
        .map_err(|e| format!("reqwest client build failed: {e}"))?;

    thread::Builder::new()
        .name("zt-sdk-driver".into())
        .spawn(move || {
            shared.metrics.driver_alive.store(true, Ordering::Release);
            let mut restarts = 0u32;
            while !shared.stop.load(Ordering::Acquire) {
                let shared_c = Arc::clone(&shared);
                let client_c = client.clone();
                let res = catch_unwind(AssertUnwindSafe(move || {
                    if let Ok(rt) = tokio::runtime::Builder::new_current_thread()
                        .enable_all()
                        .build()
                    {
                        rt.block_on(run_driver_async(shared_c, client_c));
                    }
                }));
                if res.is_ok() || shared.stop.load(Ordering::Acquire) {
                    break;
                }
                restarts = restarts.saturating_add(1);
                shared
                    .metrics
                    .driver_restarts
                    .store(restarts, Ordering::Release);
                if restarts >= MAX_DRIVER_RESTARTS {
                    break;
                }
                thread::sleep(Duration::from_millis(200));
            }
            shared.metrics.driver_alive.store(false, Ordering::Release);
        })
        .map_err(|e| format!("spawn zt-sdk-driver failed: {e}"))
}

#[no_mangle]
pub unsafe extern "C" fn zt_sdk_init(
    cfg: *const ZtSdkConfig,
    out_handle: *mut *mut ZtSdkHandle,
) -> i32 {
    ffi_guard(|| {
        if cfg.is_null() || out_handle.is_null() {
            return ZT_SDK_ERR_INVALID_ARG;
        }
        let cfg = &*cfg;
        if cfg.struct_size != 0 && (cfg.struct_size as usize) < std::mem::size_of::<ZtSdkConfig>() {
            return ZT_SDK_ERR_INVALID_ARG;
        }
        if cfg.abi_version != 0 && cfg.abi_version != ZT_SDK_ABI_VERSION {
            return ZT_SDK_ERR_INVALID_ARG;
        }
        if cfg.device_key_ptr.is_null() || cfg.device_key_len == 0 {
            return ZT_SDK_ERR_INVALID_ARG;
        }
        let Some(root_dir) = cstr_to_str(cfg.root_dir) else {
            return ZT_SDK_ERR_INVALID_ARG;
        };
        if root_dir.is_empty() {
            return ZT_SDK_ERR_INVALID_ARG;
        }
        let Some(app_id) = cstr_to_str(cfg.app_id) else {
            return ZT_SDK_ERR_INVALID_ARG;
        };
        if app_id.is_empty() {
            return ZT_SDK_ERR_INVALID_ARG;
        }
        let Some(endpoint_raw) = cstr_to_str(cfg.endpoint_url) else {
            return ZT_SDK_ERR_INVALID_ARG;
        };
        let proc_tag = cstr_to_str(cfg.process_tag)
            .filter(|s| !s.is_empty())
            .unwrap_or("main");

        let mut all_urls: Vec<String> = endpoint_raw
            .split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .collect();
        if let Some(fb) = cstr_to_str(cfg.fallback_urls) {
            for u in fb.split(',').map(str::trim).filter(|s| !s.is_empty()) {
                all_urls.push(u.to_string());
            }
        }
        if all_urls.is_empty() {
            return ZT_SDK_ERR_INVALID_ARG;
        }
        let primary_url = all_urls.remove(0);

        let key_slice = slice::from_raw_parts(cfg.device_key_ptr, cfg.device_key_len);
        let pub_key = if cfg.config_pub_key_32.is_null() {
            None
        } else {
            let s = slice::from_raw_parts(cfg.config_pub_key_32, 32);
            let mut arr = [0u8; 32];
            arr.copy_from_slice(s);
            Some(arr)
        };

        let mut store = StoreConfig::new(PathBuf::from(root_dir), app_id, key_slice.to_vec());
        store.process_tag = proc_tag.to_string();
        store.key_id = if cfg.key_id == 0 { 1 } else { cfg.key_id };
        if cfg.max_disk_bytes > 0 {
            store.max_disk_bytes = cfg.max_disk_bytes;
        }

        let core_cfg = CoreConfig {
            store,
            endpoint_url: primary_url,
            fallback_endpoints: all_urls,
            config_verify_pub_key: pub_key,
            initial_runtime_config: RuntimeConfig::default(),
        };

        let core = if cfg.enable_realtime != 0 {
            let mut rt_cfg = RealtimeConfig::default();
            rt_cfg.enabled = true;
            if cfg.realtime_max_payload_bytes > 0 {
                rt_cfg.max_payload_bytes = cfg.realtime_max_payload_bytes as usize;
            }
            match ZeroTrackCore::open_with_realtime(core_cfg, rt_cfg) {
                Ok(c) => c,
                Err(e) => return map_core_err(&e),
            }
        } else {
            match ZeroTrackCore::open(core_cfg) {
                Ok(c) => c,
                Err(e) => return map_core_err(&e),
            }
        };

        let conc = if cfg.max_upload_concurrency == 0 {
            2
        } else {
            cfg.max_upload_concurrency.clamp(1, 4)
        };
        core.set_max_upload_concurrency(conc);
        core.set_consent(cfg.initial_consent != 0);
        core.update_env(EnvState {
            network: NetworkType::Ethernet,
            lifecycle: AppLifecycle::Foreground,
            low_power_mode: false,
        });

        let rt_producer = core.acquire_realtime_producer();
        let shared = Arc::new(SharedState {
            core,
            rt_producer,
            stop: AtomicBool::new(false),
            wake: Notify::new(),
            wake_gen: AtomicU64::new(0),
            metrics: DriverMetrics::default(),
        });

        let wake_weak = Arc::downgrade(&shared);
        shared.core.set_wake_callback(Arc::new(move || {
            if let Some(s) = wake_weak.upgrade() {
                s.signal_wake();
            }
        }));

        let driver = match spawn_driver(Arc::clone(&shared)) {
            Ok(j) => j,
            Err(_) => return ZT_SDK_ERR_NOT_READY,
        };

        let boxed = Box::new(ZtSdkHandle {
            shared,
            driver_thread: Mutex::new(Some(driver)),
        });
        *out_handle = Box::into_raw(boxed);
        ZT_SDK_OK
    })
}

#[no_mangle]
pub unsafe extern "C" fn zt_sdk_install_id(handle: *mut ZtSdkHandle, out_16: *mut u8) -> i32 {
    ffi_guard(|| {
        if handle.is_null() || out_16.is_null() {
            return ZT_SDK_ERR_INVALID_ARG;
        }
        let h = &*handle;
        let id = h.shared.core.install_id();
        std::ptr::copy_nonoverlapping(id.as_ptr(), out_16, 16);
        ZT_SDK_OK
    })
}

#[no_mangle]
pub unsafe extern "C" fn zt_sdk_set_user_id(
    handle: *mut ZtSdkHandle,
    user_id: *const c_char,
) -> i32 {
    ffi_guard(|| {
        if handle.is_null() {
            return ZT_SDK_ERR_INVALID_ARG;
        }
        let h = &*handle;
        let uid = cstr_to_str(user_id).unwrap_or("");
        h.shared.core.set_user_id(uid);
        ZT_SDK_OK
    })
}

#[no_mangle]
pub unsafe extern "C" fn zt_sdk_set_consent(handle: *mut ZtSdkHandle, enabled: u8) -> i32 {
    ffi_guard(|| {
        if handle.is_null() {
            return ZT_SDK_ERR_INVALID_ARG;
        }
        let h = &*handle;
        h.shared.core.set_consent(enabled != 0);
        h.shared.signal_wake();
        ZT_SDK_OK
    })
}

#[no_mangle]
pub unsafe extern "C" fn zt_sdk_update_env(
    handle: *mut ZtSdkHandle,
    net_type: u8,
    lifecycle: u8,
    low_power: u8,
) -> i32 {
    ffi_guard(|| {
        if handle.is_null() {
            return ZT_SDK_ERR_INVALID_ARG;
        }
        let h = &*handle;
        h.shared.core.update_env(EnvState {
            network: map_net(net_type),
            lifecycle: map_life(lifecycle),
            low_power_mode: low_power != 0,
        });
        h.shared.signal_wake();
        ZT_SDK_OK
    })
}

#[no_mangle]
pub unsafe extern "C" fn zt_sdk_track(
    handle: *mut ZtSdkHandle,
    table_name: *const c_char,
    priority: u8,
    payload_ptr: *const u8,
    payload_len: usize,
    out_seq: *mut u64,
) -> i32 {
    ffi_guard(|| {
        if handle.is_null() {
            return ZT_SDK_ERR_INVALID_ARG;
        }
        let Some(table) = cstr_to_str(table_name) else {
            return ZT_SDK_ERR_INVALID_ARG;
        };
        let Some(prio) = map_priority(priority) else {
            return ZT_SDK_ERR_INVALID_ARG;
        };
        let payload = if payload_len == 0 {
            &[][..]
        } else if payload_ptr.is_null() {
            return ZT_SDK_ERR_INVALID_ARG;
        } else {
            slice::from_raw_parts(payload_ptr, payload_len)
        };
        let h = &*handle;
        match h.shared.core.track(table, payload, prio) {
            Ok(seq) => {
                if !out_seq.is_null() {
                    *out_seq = seq;
                }
                h.shared.signal_wake();
                ZT_SDK_OK
            }
            Err(e) => map_core_err(&e),
        }
    })
}

#[no_mangle]
pub unsafe extern "C" fn zt_sdk_register_realtime_table(
    handle: *mut ZtSdkHandle,
    table_name: *const c_char,
    out_table_id: *mut u32,
) -> i32 {
    ffi_guard(|| {
        if handle.is_null() || out_table_id.is_null() {
            return ZT_SDK_ERR_INVALID_ARG;
        }
        let Some(table) = cstr_to_str(table_name) else {
            return ZT_SDK_ERR_INVALID_ARG;
        };
        let h = &*handle;
        match h.shared.core.register_realtime_table(table) {
            Ok(tid) => {
                *out_table_id = tid;
                ZT_SDK_OK
            }
            Err(e) => map_core_err(&e),
        }
    })
}

#[no_mangle]
pub unsafe extern "C" fn zt_sdk_track_realtime(
    handle: *mut ZtSdkHandle,
    table_id: u32,
    payload_ptr: *const u8,
    payload_len: usize,
    timestamp_ms: i64,
) -> i32 {
    ffi_guard(|| {
        if handle.is_null() {
            return ZT_SDK_RT_DROPPED_INVALID_ARG;
        }
        let h = &*handle;
        let Some(rt) = h.shared.rt_producer.as_ref() else {
            return ZT_SDK_RT_NOT_ENABLED;
        };
        let payload = if payload_len == 0 {
            &[][..]
        } else if payload_ptr.is_null() {
            return ZT_SDK_RT_DROPPED_INVALID_ARG;
        } else {
            slice::from_raw_parts(payload_ptr, payload_len)
        };
        let status = rt.try_push_id(table_id, payload, timestamp_ms, 0);
        map_rt_status(status)
    })
}

#[no_mangle]
pub unsafe extern "C" fn zt_sdk_purge_all(handle: *mut ZtSdkHandle, reset_install_id: u8) -> i32 {
    ffi_guard(|| {
        if handle.is_null() {
            return ZT_SDK_ERR_INVALID_ARG;
        }
        let h = &*handle;
        match h.shared.core.purge_all(reset_install_id != 0) {
            Ok(()) => ZT_SDK_OK,
            Err(e) => map_core_err(&e),
        }
    })
}

#[no_mangle]
pub unsafe extern "C" fn zt_sdk_stats(handle: *mut ZtSdkHandle, out_stats: *mut ZtSdkStats) -> i32 {
    ffi_guard(|| {
        if handle.is_null() || out_stats.is_null() {
            return ZT_SDK_ERR_INVALID_ARG;
        }
        let s = &(*handle).shared;
        let rt_snap = s.core.realtime_stats();
        let rt_dropped = rt_snap
            .dropped_ring_full
            .saturating_add(rt_snap.dropped_oversize)
            .saturating_add(rt_snap.dropped_contended)
            .saturating_add(rt_snap.dropped_consent_disabled)
            .saturating_add(rt_snap.dropped_closed)
            .saturating_add(rt_snap.dropped_invalid_arg)
            .saturating_add(rt_snap.dropped_rate_limited)
            .saturating_add(rt_snap.dropped_filtered)
            .saturating_add(rt_snap.dropped_store_err);
        *out_stats = ZtSdkStats {
            struct_size: std::mem::size_of::<ZtSdkStats>() as u32,
            abi_version: ZT_SDK_ABI_VERSION,
            batches_ok: s.metrics.batches_ok.load(Ordering::Relaxed),
            batches_err: s.metrics.batches_err.load(Ordering::Relaxed),
            wire_bytes_sent: s.metrics.wire_bytes_sent.load(Ordering::Relaxed),
            pending_bytes: s.core.pending_bytes(),
            core_pending_bytes: s.core.core_pending_bytes(),
            in_flight: s.core.in_flight_count() as u32,
            last_rtt_ms: s.metrics.last_rtt_ms.load(Ordering::Relaxed),
            realtime_enqueued: rt_snap.enqueued,
            realtime_dropped: rt_dropped,
            driver_restarts: s.metrics.driver_restarts.load(Ordering::Relaxed),
            driver_alive: u8::from(s.metrics.driver_alive.load(Ordering::Acquire)),
            _pad: [0; 3],
        };
        ZT_SDK_OK
    })
}

fn is_core_drained(shared: &SharedState) -> bool {
    shared.core.core_pending_bytes() == 0 && shared.core.in_flight_count() == 0
}

fn drain_until(shared: &SharedState, timeout_ms: u32) -> bool {
    // Call flush() once so realtime_drain_thread wakes and active buffers seal
    // without repeatedly re-arming `background_flush_pending` in a tight loop.
    shared.core.flush();
    shared.signal_wake();
    if timeout_ms == 0 {
        return is_core_drained(shared);
    }
    let deadline = Instant::now() + Duration::from_millis(u64::from(timeout_ms));
    while Instant::now() < deadline {
        if is_core_drained(shared) {
            return true;
        }
        thread::sleep(Duration::from_millis(20));
    }
    is_core_drained(shared)
}

#[no_mangle]
pub unsafe extern "C" fn zt_sdk_flush(handle: *mut ZtSdkHandle, timeout_ms: u32) -> i32 {
    ffi_guard(|| {
        if handle.is_null() {
            return ZT_SDK_ERR_INVALID_ARG;
        }
        if drain_until(&(*handle).shared, timeout_ms) {
            ZT_SDK_OK
        } else {
            ZT_SDK_ERR_TIMEOUT
        }
    })
}

#[no_mangle]
pub unsafe extern "C" fn zt_sdk_shutdown(handle: *mut ZtSdkHandle, drain_timeout_ms: u32) {
    let _ = catch_unwind(AssertUnwindSafe(|| {
        if handle.is_null() {
            return;
        }
        let boxed = Box::from_raw(handle);
        if let Some(rt) = boxed.shared.rt_producer.as_ref() {
            rt.close_admission();
        }
        if drain_timeout_ms > 0 {
            let _ = drain_until(&boxed.shared, drain_timeout_ms);
        }
        boxed.shared.stop.store(true, Ordering::Release);
        boxed.shared.signal_wake();
        let jh = boxed.driver_thread.lock().take();
        if let Some(jh) = jh {
            let _ = jh.join();
        }
    }));
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Bytes;
    use axum::extract::State;
    use axum::http::StatusCode;
    use axum::response::IntoResponse;
    use axum::routing::post;
    use axum::{Json, Router};
    use std::ffi::CString;
    use std::sync::atomic::AtomicBool;
    use zerotrack_proto::crypto::derive_epoch_keys;
    use zerotrack_proto::envelope::decode_and_verify_envelope;
    use zerotrack_proto::CipherSuite;

    struct MockIngest {
        key: Vec<u8>,
        fail_mode: AtomicBool,
        received_batches: Mutex<Vec<String>>,
    }

    async fn mock_ingest_handler(
        State(state): State<Arc<MockIngest>>,
        body: Bytes,
    ) -> impl IntoResponse {
        if state.fail_mode.load(Ordering::Acquire) {
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(serde_json::json!({"error": "UNAVAILABLE"})),
            )
                .into_response();
        }
        let key = state.key.clone();
        let decoded = decode_and_verify_envelope(&body, |app_id, inst, boot, key_id| {
            Ok(derive_epoch_keys(
                &key,
                app_id,
                inst,
                boot,
                CipherSuite::ChaCha20Poly1305,
                key_id,
            )?
            .auth_key)
        });
        match decoded {
            Ok(env) => {
                let hex: String = env
                    .batch_digest
                    .iter()
                    .map(|b| format!("{b:02x}"))
                    .collect();
                state.received_batches.lock().push(env.app_id.clone());
                (
                    StatusCode::OK,
                    Json(serde_json::json!({
                        "code": 0,
                        "acked_batch_digest": hex,
                        "server_ts": 1_765_000_000_000i64,
                    })),
                )
                    .into_response()
            }
            Err(e) => (
                StatusCode::BAD_REQUEST,
                Json(serde_json::json!({"error": format!("{e}")})),
            )
                .into_response(),
        }
    }

    fn start_mock_server(
        key: Vec<u8>,
        fail_initially: bool,
    ) -> (String, Arc<MockIngest>, JoinHandle<()>) {
        let state = Arc::new(MockIngest {
            key,
            fail_mode: AtomicBool::new(fail_initially),
            received_batches: Mutex::new(Vec::new()),
        });
        let state_c = Arc::clone(&state);
        let (tx, rx) = std::sync::mpsc::channel();
        let jh = thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("rt");
            rt.block_on(async move {
                let app = Router::new()
                    .route("/v1/ingest", post(mock_ingest_handler))
                    .with_state(state_c);
                let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
                    .await
                    .expect("bind");
                let addr = listener.local_addr().expect("addr");
                let _ = tx.send(format!("http://{addr}/v1/ingest"));
                let _ = axum::serve(listener, app).await;
            });
        });
        let url = rx.recv().expect("url");
        (url, state, jh)
    }

    #[test]
    fn e2e_core_realtime_failover_and_consent() {
        let key = b"realtest-dev-key-32-bytes-012345".to_vec();
        let (bad_url, _bad_state, _bad_jh) = start_mock_server(key.clone(), true);
        let (good_url, good_state, _good_jh) = start_mock_server(key.clone(), false);

        let dir = tempfile::tempdir().expect("tmp");
        let c_root = CString::new(dir.path().to_str().expect("utf8")).expect("cstr");
        let c_tag = CString::new("unit").expect("cstr");
        let c_app = CString::new("rtc_realtest").expect("cstr");
        let c_primary = CString::new(bad_url).expect("cstr");
        let c_fallback = CString::new(good_url).expect("cstr");
        let c_uid = CString::new("48291037").expect("cstr");
        let c_tbl_life = CString::new("rtc_lifecycle").expect("cstr");
        let c_tbl_qos = CString::new("rtc_qos_pulse").expect("cstr");

        let cfg = ZtSdkConfig {
            struct_size: std::mem::size_of::<ZtSdkConfig>() as u32,
            abi_version: ZT_SDK_ABI_VERSION,
            root_dir: c_root.as_ptr(),
            process_tag: c_tag.as_ptr(),
            app_id: c_app.as_ptr(),
            endpoint_url: c_primary.as_ptr(),
            fallback_urls: c_fallback.as_ptr(),
            key_id: 1,
            _pad0: 0,
            device_key_ptr: key.as_ptr(),
            device_key_len: key.len(),
            config_pub_key_32: std::ptr::null(),
            enable_realtime: 1,
            max_upload_concurrency: 2,
            initial_consent: 1,
            _pad1: 0,
            realtime_max_payload_bytes: 4096,
            max_disk_bytes: 16 * 1024 * 1024,
        };

        let mut handle: *mut ZtSdkHandle = std::ptr::null_mut();
        unsafe {
            assert_eq!(zt_sdk_init(&cfg, &mut handle), ZT_SDK_OK);
            assert!(!handle.is_null());

            let mut inst = [0u8; 16];
            assert_eq!(zt_sdk_install_id(handle, inst.as_mut_ptr()), ZT_SDK_OK);
            assert_ne!(inst, [0u8; 16]);
            assert_eq!(zt_sdk_set_user_id(handle, c_uid.as_ptr()), ZT_SDK_OK);

            let mut tid = 0u32;
            assert_eq!(
                zt_sdk_register_realtime_table(handle, c_tbl_qos.as_ptr(), &mut tid),
                ZT_SDK_OK
            );

            let life_payload = br#"{"ev":"join_active","uid":"48291037"}"#;
            let mut seq = 0u64;
            assert_eq!(
                zt_sdk_track(
                    handle,
                    c_tbl_life.as_ptr(),
                    1,
                    life_payload.as_ptr(),
                    life_payload.len(),
                    &mut seq
                ),
                ZT_SDK_OK
            );
            assert!(seq >= 1);

            let qos_payload = br#"{"fps":30,"rtt_ms":42}"#;
            assert_eq!(
                zt_sdk_track_realtime(
                    handle,
                    tid,
                    qos_payload.as_ptr(),
                    qos_payload.len(),
                    1_765_000_000_123
                ),
                ZT_SDK_RT_ENQUEUED
            );

            // Primary fails with 503 -> must automatically fail over to fallback and drain!
            let rc = zt_sdk_flush(handle, 8_000);
            let mut stats = ZtSdkStats::default();
            assert_eq!(zt_sdk_stats(handle, &mut stats), ZT_SDK_OK);
            assert_eq!(rc, ZT_SDK_OK, "expected failover flush to drain cleanly");
            assert!(stats.batches_ok >= 1);
            assert!(stats.batches_err >= 2);
            assert_eq!(stats.core_pending_bytes, 0);
            assert_eq!(stats.driver_alive, 1);

            let received = good_state.received_batches.lock();
            assert!(!received.is_empty());
            assert!(received.iter().all(|a| a == "rtc_realtest"));
            drop(received);

            // Consent off blocks tracking
            assert_eq!(zt_sdk_set_consent(handle, 0), ZT_SDK_OK);
            assert_eq!(
                zt_sdk_track(
                    handle,
                    c_tbl_life.as_ptr(),
                    1,
                    life_payload.as_ptr(),
                    life_payload.len(),
                    std::ptr::null_mut()
                ),
                ZT_SDK_ERR_CONSENT
            );
            assert_eq!(zt_sdk_purge_all(handle, 0), ZT_SDK_OK);

            zt_sdk_shutdown(handle, 1_000);
        }
    }
}
