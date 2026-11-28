//! ZeroTrack C ABI (FFI) bindings. Safety contracts for all `extern "C"` pointers
//! are documented in `include/zerotrack.h`.
#![deny(clippy::unwrap_used, clippy::expect_used)]
#![allow(clippy::missing_safety_doc)]

use std::ffi::{CStr, CString};
use std::os::raw::c_char;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::path::PathBuf;
use std::ptr;
use std::slice;

use zerotrack_core::{
    AppLifecycle, CoreConfig, CoreError, EnvState, NetworkType, RealtimeConfig,
    RealtimeProducerHandle, RealtimePushStatus, RealtimeStatsSnapshot, RuntimeConfig,
    UploadDirective, UploadOutcome, ZeroTrackCore,
};
use zerotrack_proto::Priority;
use zerotrack_store_mmap::StoreConfig;

pub const ZT_OK: i32 = 0;
pub const ZT_ERR_INVALID_ARG: i32 = -1;
pub const ZT_ERR_CONSENT: i32 = -2;
pub const ZT_ERR_DISABLED: i32 = -3;
pub const ZT_ERR_SAMPLED_OUT: i32 = -4;
pub const ZT_ERR_STORAGE: i32 = -5;
pub const ZT_ERR_PROTO: i32 = -6;
pub const ZT_ERR_PANIC: i32 = -99;

pub const ZT_RT_ABI_VERSION: u32 = 1;

pub const ZT_RT_ENQUEUED: i32 = 0;
pub const ZT_RT_DROPPED_RING_FULL: i32 = 1;
pub const ZT_RT_DROPPED_OVERSIZE: i32 = 2;
pub const ZT_RT_DROPPED_CONTENDED: i32 = 3;
pub const ZT_RT_DROPPED_CONSENT_DISABLED: i32 = 4;
pub const ZT_RT_DROPPED_INVALID_ARG: i32 = 5;
pub const ZT_RT_CLOSED: i32 = 6;
pub const ZT_RT_NOT_ENABLED: i32 = 7;

pub const ZT_DIR_IDLE: u8 = 0;
pub const ZT_DIR_WAIT: u8 = 1;
pub const ZT_DIR_SEND_BATCH: u8 = 2;
pub const ZT_DIR_REFRESH_AUTH: u8 = 3;

pub struct ZtHandle {
    core: ZeroTrackCore,
}

/// Decoupled, ref-counted Tier-1 wait-free producer handle for C/C++ RTC threads.
/// Safe to hold independently of `ZtHandle` lifetime (returns `ZT_RT_CLOSED` after close).
pub struct ZtRealtimeProducerHandle {
    inner: RealtimeProducerHandle,
}

#[repr(C)]
#[derive(Debug, Clone, Copy)]
pub struct ZtRealtimeConfigC {
    pub struct_size: u32,
    pub version: u32,
    pub enabled: u8,
    pub prefault_pages: u8,
    pub lane_count: u8,
    pub max_cas_retries: u8,
    pub ring_slots: u32,
    pub max_payload_bytes: u32,
    pub drain_batch_size: u32,
    pub drain_active_interval_ms: u32,
    pub drain_idle_interval_ms: u32,
    pub max_events_per_sec: u32,
    pub max_bytes_per_sec: u32,
    pub drop_summary_interval_ms: u32,
}

#[repr(C)]
#[derive(Debug, Clone, Copy, Default)]
pub struct ZtRealtimeStatsC {
    pub struct_size: u32,
    pub version: u32,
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

#[repr(C)]
pub struct ZtDirective {
    pub kind: u8,
    pub background_safe: u8,
    pub _pad: u16,
    pub timeout_ms: u32,
    pub wake_gen: u64,
    pub delay_ms: u64,
    pub lease_gen: u64,
    pub batch_digest: [u8; 32],
    pub endpoint_url: *mut c_char,
    pub body_ptr: *mut u8,
    pub body_len: usize,
}

impl Default for ZtDirective {
    fn default() -> Self {
        Self {
            kind: ZT_DIR_IDLE,
            background_safe: 0,
            _pad: 0,
            timeout_ms: 0,
            wake_gen: 0,
            delay_ms: 0,
            lease_gen: 0,
            batch_digest: [0u8; 32],
            endpoint_url: ptr::null_mut(),
            body_ptr: ptr::null_mut(),
            body_len: 0,
        }
    }
}

fn map_core_err(err: CoreError) -> i32 {
    match err {
        CoreError::ConsentDisabled => ZT_ERR_CONSENT,
        CoreError::TableDisabled => ZT_ERR_DISABLED,
        CoreError::SampledOut => ZT_ERR_SAMPLED_OUT,
        CoreError::InvalidConfig(_) => ZT_ERR_INVALID_ARG,
        CoreError::Storage(_) => ZT_ERR_STORAGE,
        CoreError::Proto(_) => ZT_ERR_PROTO,
    }
}

fn map_rt_status(st: RealtimePushStatus) -> i32 {
    match st {
        RealtimePushStatus::Enqueued => ZT_RT_ENQUEUED,
        RealtimePushStatus::DroppedRingFull => ZT_RT_DROPPED_RING_FULL,
        RealtimePushStatus::DroppedOversize => ZT_RT_DROPPED_OVERSIZE,
        RealtimePushStatus::DroppedContended => ZT_RT_DROPPED_CONTENDED,
        RealtimePushStatus::DroppedConsentDisabled => ZT_RT_DROPPED_CONSENT_DISABLED,
        RealtimePushStatus::DroppedInvalidArg => ZT_RT_DROPPED_INVALID_ARG,
        RealtimePushStatus::Closed => ZT_RT_CLOSED,
        RealtimePushStatus::NotEnabled => ZT_RT_NOT_ENABLED,
    }
}

fn fill_rt_stats(out: &mut ZtRealtimeStatsC, snap: RealtimeStatsSnapshot) {
    out.struct_size = std::mem::size_of::<ZtRealtimeStatsC>() as u32;
    out.version = ZT_RT_ABI_VERSION;
    out.enqueued = snap.enqueued;
    out.drained_committed = snap.drained_committed;
    out.dropped_ring_full = snap.dropped_ring_full;
    out.dropped_oversize = snap.dropped_oversize;
    out.dropped_contended = snap.dropped_contended;
    out.dropped_consent_disabled = snap.dropped_consent_disabled;
    out.dropped_closed = snap.dropped_closed;
    out.dropped_invalid_arg = snap.dropped_invalid_arg;
    out.dropped_rate_limited = snap.dropped_rate_limited;
    out.dropped_filtered = snap.dropped_filtered;
    out.dropped_store_err = snap.dropped_store_err;
    out.ring_capacity = snap.ring_capacity;
    out.high_watermark = snap.high_watermark;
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
        Err(_) => ZT_ERR_PANIC,
    }
}

#[no_mangle]
#[allow(clippy::too_many_arguments)]
pub unsafe extern "C" fn zt_open(
    root_dir: *const c_char,
    process_tag: *const c_char,
    app_id: *const c_char,
    endpoint_url: *const c_char,
    key_id: u16,
    device_key_ptr: *const u8,
    device_key_len: usize,
    config_pub_key_32: *const u8,
    out_handle: *mut *mut ZtHandle,
) -> i32 {
    ffi_guard(|| {
        if out_handle.is_null() || device_key_ptr.is_null() || device_key_len == 0 {
            return ZT_ERR_INVALID_ARG;
        }
        let Some(root) = cstr_to_str(root_dir) else {
            return ZT_ERR_INVALID_ARG;
        };
        let proc_tag = cstr_to_str(process_tag).unwrap_or("main");
        let Some(app) = cstr_to_str(app_id) else {
            return ZT_ERR_INVALID_ARG;
        };
        let Some(url) = cstr_to_str(endpoint_url) else {
            return ZT_ERR_INVALID_ARG;
        };

        let key_slice = slice::from_raw_parts(device_key_ptr, device_key_len);
        let pub_key = if config_pub_key_32.is_null() {
            None
        } else {
            let s = slice::from_raw_parts(config_pub_key_32, 32);
            let mut arr = [0u8; 32];
            arr.copy_from_slice(s);
            Some(arr)
        };

        let mut store = StoreConfig::new(PathBuf::from(root), app, key_slice.to_vec());
        store.process_tag = proc_tag.to_string();
        store.key_id = key_id;

        let mut urls = url.split(',').map(str::trim).filter(|s| !s.is_empty());
        let Some(primary_url) = urls.next() else {
            return ZT_ERR_INVALID_ARG;
        };
        let fallback_urls: Vec<String> = urls.map(str::to_string).collect();

        let cfg = CoreConfig {
            store,
            endpoint_url: primary_url.to_string(),
            fallback_endpoints: fallback_urls,
            config_verify_pub_key: pub_key,
            initial_runtime_config: RuntimeConfig::default(),
        };

        match ZeroTrackCore::open(cfg) {
            Ok(core) => {
                let boxed = Box::new(ZtHandle { core });
                *out_handle = Box::into_raw(boxed);
                ZT_OK
            }
            Err(e) => map_core_err(e),
        }
    })
}

#[no_mangle]
pub unsafe extern "C" fn zt_close(handle: *mut ZtHandle) {
    let _ = catch_unwind(AssertUnwindSafe(|| {
        if !handle.is_null() {
            drop(Box::from_raw(handle));
        }
    }));
}

#[no_mangle]
pub unsafe extern "C" fn zt_install_id(handle: *mut ZtHandle, out_16: *mut u8) -> i32 {
    ffi_guard(|| {
        if handle.is_null() || out_16.is_null() {
            return ZT_ERR_INVALID_ARG;
        }
        let id = (*handle).core.install_id();
        ptr::copy_nonoverlapping(id.as_ptr(), out_16, 16);
        ZT_OK
    })
}

#[no_mangle]
pub unsafe extern "C" fn zt_set_user_id(handle: *mut ZtHandle, user_id: *const c_char) -> i32 {
    ffi_guard(|| {
        if handle.is_null() {
            return ZT_ERR_INVALID_ARG;
        }
        let uid = cstr_to_str(user_id).unwrap_or("");
        (*handle).core.set_user_id(uid);
        ZT_OK
    })
}

#[no_mangle]
pub unsafe extern "C" fn zt_set_auth_token(
    handle: *mut ZtHandle,
    token_ptr: *const u8,
    token_len: usize,
) -> i32 {
    ffi_guard(|| {
        if handle.is_null() {
            return ZT_ERR_INVALID_ARG;
        }
        let token = if token_ptr.is_null() || token_len == 0 {
            Vec::new()
        } else {
            slice::from_raw_parts(token_ptr, token_len).to_vec()
        };
        (*handle).core.set_auth_token(token);
        ZT_OK
    })
}

#[no_mangle]
pub unsafe extern "C" fn zt_set_consent(handle: *mut ZtHandle, enabled: u8) -> i32 {
    ffi_guard(|| {
        if handle.is_null() {
            return ZT_ERR_INVALID_ARG;
        }
        (*handle).core.set_consent(enabled != 0);
        ZT_OK
    })
}

#[no_mangle]
pub unsafe extern "C" fn zt_update_env(
    handle: *mut ZtHandle,
    network_type: u8,
    lifecycle: u8,
    low_power: u8,
) -> i32 {
    ffi_guard(|| {
        if handle.is_null() {
            return ZT_ERR_INVALID_ARG;
        }
        let network = match network_type {
            0 => NetworkType::Offline,
            1 => NetworkType::Wifi,
            2 => NetworkType::CellularFast,
            3 => NetworkType::CellularSlow,
            4 => NetworkType::Ethernet,
            _ => return ZT_ERR_INVALID_ARG,
        };
        let life = match lifecycle {
            0 => AppLifecycle::Foreground,
            1 => AppLifecycle::Background,
            2 => AppLifecycle::Terminating,
            _ => return ZT_ERR_INVALID_ARG,
        };
        (*handle).core.update_env(EnvState {
            network,
            lifecycle: life,
            low_power_mode: low_power != 0,
        });
        ZT_OK
    })
}

#[no_mangle]
pub unsafe extern "C" fn zt_track(
    handle: *mut ZtHandle,
    table_name: *const c_char,
    priority: u8,
    payload_ptr: *const u8,
    payload_len: usize,
    out_seq: *mut u64,
) -> i32 {
    ffi_guard(|| {
        if handle.is_null() {
            return ZT_ERR_INVALID_ARG;
        }
        let Some(tname) = cstr_to_str(table_name) else {
            return ZT_ERR_INVALID_ARG;
        };
        if priority > 2 {
            return ZT_ERR_INVALID_ARG;
        }
        let Ok(prio) = Priority::from_u8(priority) else {
            return ZT_ERR_INVALID_ARG;
        };
        let payload = if payload_ptr.is_null() || payload_len == 0 {
            &[][..]
        } else {
            slice::from_raw_parts(payload_ptr, payload_len)
        };
        match (*handle).core.track(tname, payload, prio) {
            Ok(seq) => {
                if !out_seq.is_null() {
                    *out_seq = seq;
                }
                ZT_OK
            }
            Err(e) => map_core_err(e),
        }
    })
}

#[no_mangle]
pub unsafe extern "C" fn zt_flush(handle: *mut ZtHandle) -> i32 {
    ffi_guard(|| {
        if handle.is_null() {
            return ZT_ERR_INVALID_ARG;
        }
        (*handle).core.flush();
        ZT_OK
    })
}

#[no_mangle]
pub unsafe extern "C" fn zt_purge_all(handle: *mut ZtHandle, reset_install_id: u8) -> i32 {
    ffi_guard(|| {
        if handle.is_null() {
            return ZT_ERR_INVALID_ARG;
        }
        match (*handle).core.purge_all(reset_install_id != 0) {
            Ok(()) => ZT_OK,
            Err(e) => map_core_err(e),
        }
    })
}

#[no_mangle]
pub unsafe extern "C" fn zt_next_directive(handle: *mut ZtHandle, out_dir: *mut ZtDirective) -> i32 {
    ffi_guard(|| {
        if handle.is_null() || out_dir.is_null() {
            return ZT_ERR_INVALID_ARG;
        }
        *out_dir = ZtDirective::default();
        match (*handle).core.next_directive() {
            Ok(UploadDirective::Idle { wake_gen }) => {
                (*out_dir).kind = ZT_DIR_IDLE;
                (*out_dir).wake_gen = wake_gen;
                ZT_OK
            }
            Ok(UploadDirective::Wait { delay_ms, wake_gen }) => {
                (*out_dir).kind = ZT_DIR_WAIT;
                (*out_dir).delay_ms = delay_ms;
                (*out_dir).wake_gen = wake_gen;
                ZT_OK
            }
            Ok(UploadDirective::RefreshAuth) => {
                (*out_dir).kind = ZT_DIR_REFRESH_AUTH;
                ZT_OK
            }
            Ok(UploadDirective::SendBatch { batch }) => {
                let c_url = match CString::new(batch.endpoint_url) {
                    Ok(c) => c.into_raw(),
                    Err(_) => return ZT_ERR_INVALID_ARG,
                };
                let mut boxed_body = batch.body.into_boxed_slice();
                let body_len = boxed_body.len();
                let body_ptr = boxed_body.as_mut_ptr();
                std::mem::forget(boxed_body);

                (*out_dir).kind = ZT_DIR_SEND_BATCH;
                (*out_dir).background_safe = u8::from(batch.background_safe);
                (*out_dir).timeout_ms = batch.timeout_ms;
                (*out_dir).lease_gen = batch.lease_gen;
                (*out_dir).batch_digest = batch.batch_digest;
                (*out_dir).endpoint_url = c_url;
                (*out_dir).body_ptr = body_ptr;
                (*out_dir).body_len = body_len;
                ZT_OK
            }
            Err(e) => map_core_err(e),
        }
    })
}

#[no_mangle]
pub unsafe extern "C" fn zt_free_directive(dir: *mut ZtDirective) {
    let _ = catch_unwind(AssertUnwindSafe(|| {
        if dir.is_null() {
            return;
        }
        if !(*dir).endpoint_url.is_null() {
            drop(CString::from_raw((*dir).endpoint_url));
            (*dir).endpoint_url = ptr::null_mut();
        }
        if !(*dir).body_ptr.is_null() && (*dir).body_len > 0 {
            let slice_ptr = ptr::slice_from_raw_parts_mut((*dir).body_ptr, (*dir).body_len);
            drop(Box::from_raw(slice_ptr));
            (*dir).body_ptr = ptr::null_mut();
            (*dir).body_len = 0;
        }
    }));
}

#[no_mangle]
pub unsafe extern "C" fn zt_report_committed(
    handle: *mut ZtHandle,
    lease_gen: u64,
    acked_digest_32: *const u8,
    server_ts_ms: i64,
    signed_cfg_ptr: *const u8,
    signed_cfg_len: usize,
    latency_ms: u32,
) -> i32 {
    ffi_guard(|| {
        if handle.is_null() || acked_digest_32.is_null() {
            return ZT_ERR_INVALID_ARG;
        }
        let mut digest = [0u8; 32];
        digest.copy_from_slice(slice::from_raw_parts(acked_digest_32, 32));
        let signed_cfg = if signed_cfg_ptr.is_null() || signed_cfg_len == 0 {
            None
        } else {
            Some(slice::from_raw_parts(signed_cfg_ptr, signed_cfg_len).to_vec())
        };
        let outcome = UploadOutcome::Committed {
            acked_batch_digest: digest,
            server_time_ms: if server_ts_ms > 0 { Some(server_ts_ms) } else { None },
            signed_config_raw: signed_cfg,
            latency_ms,
        };
        match (*handle).core.report_outcome(lease_gen, outcome) {
            Ok(()) => ZT_OK,
            Err(e) => map_core_err(e),
        }
    })
}

#[no_mangle]
pub unsafe extern "C" fn zt_report_retryable(
    handle: *mut ZtHandle,
    lease_gen: u64,
    http_status: u16,
    retry_after_ms: u64,
    latency_ms: u32,
) -> i32 {
    ffi_guard(|| {
        if handle.is_null() {
            return ZT_ERR_INVALID_ARG;
        }
        let outcome = UploadOutcome::RetryableError {
            http_status: if http_status > 0 { Some(http_status) } else { None },
            error_code: None,
            retry_after_ms: if retry_after_ms > 0 { Some(retry_after_ms) } else { None },
            latency_ms,
        };
        match (*handle).core.report_outcome(lease_gen, outcome) {
            Ok(()) => ZT_OK,
            Err(e) => map_core_err(e),
        }
    })
}

#[no_mangle]
pub unsafe extern "C" fn zt_report_payload_too_large(
    handle: *mut ZtHandle,
    lease_gen: u64,
    failed_body_len: usize,
) -> i32 {
    ffi_guard(|| {
        if handle.is_null() {
            return ZT_ERR_INVALID_ARG;
        }
        match (*handle)
            .core
            .report_outcome(lease_gen, UploadOutcome::PayloadTooLarge { failed_body_len })
        {
            Ok(()) => ZT_OK,
            Err(e) => map_core_err(e),
        }
    })
}

#[no_mangle]
pub unsafe extern "C" fn zt_report_schema_invalid(
    handle: *mut ZtHandle,
    lease_gen: u64,
    http_status: u16,
) -> i32 {
    ffi_guard(|| {
        if handle.is_null() {
            return ZT_ERR_INVALID_ARG;
        }
        let outcome = UploadOutcome::SchemaInvalid {
            http_status,
            bad_segment_ids: Vec::new(),
        };
        match (*handle).core.report_outcome(lease_gen, outcome) {
            Ok(()) => ZT_OK,
            Err(e) => map_core_err(e),
        }
    })
}

#[no_mangle]
pub unsafe extern "C" fn zt_report_auth_expired(handle: *mut ZtHandle, lease_gen: u64) -> i32 {
    ffi_guard(|| {
        if handle.is_null() {
            return ZT_ERR_INVALID_ARG;
        }
        match (*handle)
            .core
            .report_outcome(lease_gen, UploadOutcome::AuthOrKeyExpired { error_code: None })
        {
            Ok(()) => ZT_OK,
            Err(e) => map_core_err(e),
        }
    })
}

#[no_mangle]
pub unsafe extern "C" fn zt_report_auth_refreshed(handle: *mut ZtHandle, ok: u8) -> i32 {
    ffi_guard(|| {
        if handle.is_null() {
            return ZT_ERR_INVALID_ARG;
        }
        (*handle).core.report_auth_refreshed(ok != 0);
        ZT_OK
    })
}

/// Update primary + fallback endpoints at runtime using a comma-separated UTF-8 string
/// (e.g. `"https://a.example.com/v1/ingest,https://b.example.com/v1/ingest"`).
#[no_mangle]
pub unsafe extern "C" fn zt_set_endpoints(
    handle: *mut ZtHandle,
    comma_separated_urls: *const c_char,
) -> i32 {
    ffi_guard(|| {
        if handle.is_null() {
            return ZT_ERR_INVALID_ARG;
        }
        let Some(raw) = cstr_to_str(comma_separated_urls) else {
            return ZT_ERR_INVALID_ARG;
        };
        let mut urls = raw.split(',').map(str::trim).filter(|s| !s.is_empty());
        let Some(primary) = urls.next() else {
            return ZT_ERR_INVALID_ARG;
        };
        let fallbacks: Vec<String> = urls.map(str::to_string).collect();
        (*handle).core.set_endpoints(primary, fallbacks);
        ZT_OK
    })
}

#[no_mangle]
pub unsafe extern "C" fn zt_set_max_concurrency(handle: *mut ZtHandle, max_concurrency: u8) -> i32 {
    ffi_guard(|| {
        if handle.is_null() {
            return ZT_ERR_INVALID_ARG;
        }
        (*handle).core.set_max_upload_concurrency(max_concurrency);
        ZT_OK
    })
}

#[no_mangle]
pub unsafe extern "C" fn zt_in_flight_count(handle: *mut ZtHandle) -> u32 {
    if handle.is_null() {
        return 0;
    }
    catch_unwind(AssertUnwindSafe(|| (*handle).core.in_flight_count() as u32)).unwrap_or_default()
}

#[no_mangle]
#[allow(clippy::too_many_arguments)]
pub unsafe extern "C" fn zt_open_with_realtime(
    root_dir: *const c_char,
    process_tag: *const c_char,
    app_id: *const c_char,
    endpoint_url: *const c_char,
    key_id: u16,
    device_key_ptr: *const u8,
    device_key_len: usize,
    config_pub_key_32: *const u8,
    rt_cfg_ptr: *const ZtRealtimeConfigC,
    out_handle: *mut *mut ZtHandle,
) -> i32 {
    ffi_guard(|| {
        if out_handle.is_null() || device_key_ptr.is_null() || device_key_len == 0 {
            return ZT_ERR_INVALID_ARG;
        }
        let Some(root) = cstr_to_str(root_dir) else {
            return ZT_ERR_INVALID_ARG;
        };
        let proc_tag = cstr_to_str(process_tag).unwrap_or("main");
        let Some(app) = cstr_to_str(app_id) else {
            return ZT_ERR_INVALID_ARG;
        };
        let Some(url) = cstr_to_str(endpoint_url) else {
            return ZT_ERR_INVALID_ARG;
        };

        let rt_cfg = if rt_cfg_ptr.is_null() {
            RealtimeConfig::default()
        } else {
            let c = *rt_cfg_ptr;
            if c.version != ZT_RT_ABI_VERSION
                || (c.struct_size as usize) < std::mem::size_of::<ZtRealtimeConfigC>()
            {
                return ZT_ERR_INVALID_ARG;
            }
            let def = RealtimeConfig::default();
            RealtimeConfig {
                enabled: c.enabled != 0,
                ring_slots: if c.ring_slots == 0 { def.ring_slots } else { c.ring_slots as usize },
                max_payload_bytes: if c.max_payload_bytes == 0 {
                    def.max_payload_bytes
                } else {
                    c.max_payload_bytes as usize
                },
                lane_count: if c.lane_count == 0 { def.lane_count } else { c.lane_count as usize },
                prefault_pages: c.prefault_pages != 0,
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
        };

        let key_slice = slice::from_raw_parts(device_key_ptr, device_key_len);
        let pub_key = if config_pub_key_32.is_null() {
            None
        } else {
            let s = slice::from_raw_parts(config_pub_key_32, 32);
            let mut arr = [0u8; 32];
            arr.copy_from_slice(s);
            Some(arr)
        };

        let mut store = StoreConfig::new(PathBuf::from(root), app, key_slice.to_vec());
        store.process_tag = proc_tag.to_string();
        store.key_id = key_id;

        let mut urls = url.split(',').map(str::trim).filter(|s| !s.is_empty());
        let Some(primary_url) = urls.next() else {
            return ZT_ERR_INVALID_ARG;
        };
        let fallback_urls: Vec<String> = urls.map(str::to_string).collect();

        let cfg = CoreConfig {
            store,
            endpoint_url: primary_url.to_string(),
            fallback_endpoints: fallback_urls,
            config_verify_pub_key: pub_key,
            initial_runtime_config: RuntimeConfig::default(),
        };

        match ZeroTrackCore::open_with_realtime(cfg, rt_cfg) {
            Ok(core) => {
                let boxed = Box::new(ZtHandle { core });
                *out_handle = Box::into_raw(boxed);
                ZT_OK
            }
            Err(e) => map_core_err(e),
        }
    })
}

/// Pre-register a realtime table name and return its `uint32_t` ID via `out_table_id`
/// (status code separated from hash so `table_id == 0` is valid).
#[no_mangle]
pub unsafe extern "C" fn zt_register_realtime_table(
    handle: *mut ZtHandle,
    table_name: *const c_char,
    out_table_id: *mut u32,
) -> i32 {
    ffi_guard(|| {
        if handle.is_null() || out_table_id.is_null() {
            return ZT_ERR_INVALID_ARG;
        }
        let Some(tname) = cstr_to_str(table_name) else {
            return ZT_ERR_INVALID_ARG;
        };
        match (*handle).core.register_realtime_table(tname) {
            Ok(tid) => {
                *out_table_id = tid;
                ZT_OK
            }
            Err(e) => map_core_err(e),
        }
    })
}

/// Acquire a decoupled wait-free realtime producer handle for C/C++ RTC threads.
/// Returns NULL if realtime logging is not enabled. Caller MUST release via `zt_realtime_handle_release`.
#[no_mangle]
pub unsafe extern "C" fn zt_handle_acquire_realtime(
    handle: *mut ZtHandle,
) -> *mut ZtRealtimeProducerHandle {
    if handle.is_null() {
        return ptr::null_mut();
    }
    catch_unwind(AssertUnwindSafe(|| match (*handle).core.acquire_realtime_producer() {
        Some(inner) => Box::into_raw(Box::new(ZtRealtimeProducerHandle { inner })),
        None => ptr::null_mut(),
    }))
    .unwrap_or(ptr::null_mut())
}

#[no_mangle]
pub unsafe extern "C" fn zt_realtime_close_admission(rt: *mut ZtRealtimeProducerHandle) {
    let _ = catch_unwind(AssertUnwindSafe(|| {
        if !rt.is_null() {
            (*rt).inner.close_admission();
        }
    }));
}

#[no_mangle]
pub unsafe extern "C" fn zt_realtime_handle_release(rt: *mut ZtRealtimeProducerHandle) {
    let _ = catch_unwind(AssertUnwindSafe(|| {
        if !rt.is_null() {
            drop(Box::from_raw(rt));
        }
    }));
}

/// Tier-1 wait-free realtime push by pre-registered `table_id`:
/// ZERO mutexes, ZERO heap allocations, ZERO syscalls.
#[no_mangle]
pub unsafe extern "C" fn zt_track_realtime_handle_id(
    rt: *const ZtRealtimeProducerHandle,
    table_id: u32,
    payload_ptr: *const u8,
    payload_len: usize,
    timestamp_ms: i64,
    lane_hint: u32,
) -> i32 {
    if rt.is_null() || (payload_len > 0 && payload_ptr.is_null()) {
        return ZT_RT_DROPPED_INVALID_ARG;
    }
    let payload = if payload_len == 0 {
        &[][..]
    } else {
        slice::from_raw_parts(payload_ptr, payload_len)
    };
    map_rt_status(
        (*rt)
            .inner
            .try_push_id(table_id, payload, timestamp_ms, lane_hint as usize),
    )
}

/// Wait-free realtime push by UTF-8 table name bytes (no NUL terminator required).
#[no_mangle]
pub unsafe extern "C" fn zt_track_realtime_handle(
    rt: *const ZtRealtimeProducerHandle,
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
        return ZT_RT_DROPPED_INVALID_ARG;
    }
    let Ok(table_name) = std::str::from_utf8(slice::from_raw_parts(table_ptr, table_len)) else {
        return ZT_RT_DROPPED_INVALID_ARG;
    };
    let payload = if payload_len == 0 {
        &[][..]
    } else {
        slice::from_raw_parts(payload_ptr, payload_len)
    };
    map_rt_status(
        (*rt)
            .inner
            .try_push_named(table_name, payload, timestamp_ms, lane_hint as usize),
    )
}

#[no_mangle]
pub unsafe extern "C" fn zt_realtime_stats(
    rt: *const ZtRealtimeProducerHandle,
    out_stats: *mut ZtRealtimeStatsC,
) -> i32 {
    ffi_guard(|| {
        if rt.is_null() || out_stats.is_null() {
            return ZT_ERR_INVALID_ARG;
        }
        let req_size = (*out_stats).struct_size as usize;
        if req_size != 0 && req_size < std::mem::size_of::<ZtRealtimeStatsC>() {
            return ZT_ERR_INVALID_ARG;
        }
        fill_rt_stats(&mut *out_stats, (*rt).inner.stats());
        ZT_OK
    })
}

#[no_mangle]
pub unsafe extern "C" fn zt_has_dispatchable_work(handle: *mut ZtHandle) -> u8 {
    if handle.is_null() {
        return 0;
    }
    catch_unwind(AssertUnwindSafe(|| {
        u8::from((*handle).core.has_dispatchable_work())
    }))
    .unwrap_or(0)
}

#[no_mangle]
pub unsafe extern "C" fn zt_core_pending_bytes(handle: *mut ZtHandle) -> u64 {
    if handle.is_null() {
        return 0;
    }
    catch_unwind(AssertUnwindSafe(|| (*handle).core.core_pending_bytes())).unwrap_or(0)
}
