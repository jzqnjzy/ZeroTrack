use std::collections::VecDeque;
use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::thread::{self, JoinHandle};
use std::time::Duration;

use arc_swap::ArcSwap;
use parking_lot::{Condvar, Mutex};
use serde::{Deserialize, Serialize};
use zerotrack_proto::{
    derive_epoch_keys, encode_envelope, encode_status_sync_envelope, fnv1a_32, BatchEnvelopeInput,
    CipherSuite, Priority, PriorityMask, ProtoError, StatusSyncEnvelopeInput, TableId,
    MAX_TABLE_NAME_LEN,
};
use zerotrack_store_mmap::{
    BatchEventInput, DropReason, LeaseGeneration, LeaseOptions, MmapStore, SegmentId,
    StorageBackend, StorageError, StoreConfig,
};

use crate::clock::{Clock, OsRng, Rng, SystemClock};
use crate::config::{
    should_sample_install, verify_and_apply_signed_config, RuntimeConfig, SignedConfigEnvelope,
    MAX_UPLOAD_CONCURRENCY, MIN_UPLOAD_CONCURRENCY,
};
use crate::realtime::{
    OwnedRealtimeItem, RealtimeConfig, RealtimeProducerHandle, RealtimeProducerState,
    RealtimePushStatus, RealtimeStatsSnapshot, RealtimeTableRegistry, RealtimeTokenBucket,
    MAX_REALTIME_REGISTERED_TABLES, MAX_REALTIME_TABLE_DICT_BYTES, REALTIME_DROP_SUMMARY_TABLE,
};
use crate::scheduler::{
    normalize_endpoints, DispatchDomain, EnvState, InFlightBatch, InFlightPhase, SchedulerPlan,
    SmartScheduler, UploadBatch, UploadDirective, UploadOutcome,
};

const MAX_EPOCH_USER_HISTORY: usize = 32;
const ENDPOINT_HINT_TTL_MS: i64 = 3_600_000; // 1 hour
const ENDPOINT_HINT_SAVE_INTERVAL_MS: i64 = 60_000; // 1 min throttle unless active endpoint changed

#[derive(Debug, Clone, Serialize, Deserialize)]
struct PersistedEndpointHint {
    active_url: String,
    ewma_rtts: Vec<(String, u32)>,
    saved_at_ms: i64,
}

fn endpoint_hint_path(cfg: &CoreConfig) -> PathBuf {
    cfg.store
        .root_dir
        .join(format!("proc_{}", cfg.store.process_tag))
        .join("endpoint_hint.json")
}

fn load_endpoint_hint(path: &Path, now_ms: i64) -> Option<PersistedEndpointHint> {
    let bytes = std::fs::read(path).ok()?;
    let hint: PersistedEndpointHint = serde_json::from_slice(&bytes).ok()?;
    if now_ms < hint.saved_at_ms || now_ms.saturating_sub(hint.saved_at_ms) > ENDPOINT_HINT_TTL_MS {
        return None;
    }
    Some(hint)
}

fn save_endpoint_hint(path: &Path, hint: &PersistedEndpointHint) {
    let Ok(bytes) = serde_json::to_vec(hint) else {
        return;
    };
    let tmp = path.with_extension("json.tmp");
    if std::fs::write(&tmp, &bytes).is_ok() {
        let _ = std::fs::rename(&tmp, path);
    }
}

#[derive(Debug, Clone)]
pub struct CoreConfig {
    pub store: StoreConfig,
    pub endpoint_url: String,
    pub fallback_endpoints: Vec<String>,
    pub config_verify_pub_key: Option<[u8; 32]>,
    pub initial_runtime_config: RuntimeConfig,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CoreError {
    ConsentDisabled,
    TableDisabled,
    SampledOut,
    InvalidConfig(&'static str),
    Storage(StorageError),
    Proto(ProtoError),
}

impl From<StorageError> for CoreError {
    fn from(e: StorageError) -> Self {
        Self::Storage(e)
    }
}

impl From<ProtoError> for CoreError {
    fn from(e: ProtoError) -> Self {
        Self::Proto(e)
    }
}

impl fmt::Display for CoreError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ConsentDisabled => write!(f, "tracking paused: consent disabled"),
            Self::TableDisabled => write!(f, "table disabled by remote config"),
            Self::SampledOut => write!(f, "event filtered by install bucket sampling"),
            Self::InvalidConfig(msg) => write!(f, "invalid config: {msg}"),
            Self::Storage(e) => write!(f, "storage error: {e}"),
            Self::Proto(e) => write!(f, "protocol error: {e}"),
        }
    }
}

impl std::error::Error for CoreError {}

/// Shared core runtime state that can be held by `realtime_drain_thread` WITHOUT retaining
/// `ZeroTrackCore` (P0-2: prevents owner/drain Arc drop cycles so `Drop::join()` always finishes!).
struct CoreRuntime {
    cfg: CoreConfig,
    store: MmapStore,
    runtime_cfg: ArcSwap<RuntimeConfig>,
    config_commit_lock: Mutex<()>,
    /// P0-3: Serializes `purge_all`, `set_user_id`, and `set_consent` into a single monotonic timeline.
    session_control_lock: Mutex<()>,
    session_epoch: AtomicU64,
    min_valid_epoch: AtomicU64,
    /// Current user_id for lock-free Core `track()` hot path.
    user_id: ArcSwap<String>,
    /// Bounded `(session_epoch, user_id)` attribution history so background drain attributes
    /// queued realtime logs to the exact user active when they were enqueued (P0-3: zero A->B leak!).
    epoch_user_history: Mutex<VecDeque<(u64, String)>>,
    scheduler: Mutex<SmartScheduler>,
    purge_cond: Condvar,
    /// Pairs `(token_bytes, token_gen)` under one mutex so `next_directive` atomically snapshots both.
    auth_state: Mutex<(Vec<u8>, u64)>,
    consent: AtomicBool,
    clock: Arc<dyn Clock>,
    rng: Arc<dyn Rng>,
    /// P1-6: Optional coalesced platform wake callback invoked ONLY by non-RTC background drain.
    wake_callback: Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
    endpoint_hint_file: PathBuf,
    last_hint_saved: Mutex<(String, i64)>,
    realtime_shutdown: AtomicBool,
}

impl CoreRuntime {
    fn lookup_user_for_epoch(&self, epoch: u64) -> String {
        let hist = self.epoch_user_history.lock();
        let mut matched: Option<&str> = None;
        for (ep, uid) in hist.iter() {
            if *ep <= epoch {
                matched = Some(uid.as_str());
            } else {
                break;
            }
        }
        match matched {
            Some(s) => s.to_string(),
            None => (**self.user_id.load()).clone(),
        }
    }

    fn notify_platform_wake(&self) {
        let cb = self.wake_callback.lock().clone();
        if let Some(f) = cb {
            f();
        }
    }
}

struct RuntimeActiveOpGuard<'a> {
    rt: &'a CoreRuntime,
}

impl Drop for RuntimeActiveOpGuard<'_> {
    fn drop(&mut self) {
        let mut sched = self.rt.scheduler.lock();
        sched.active_ops = sched.active_ops.saturating_sub(1);
        if sched.active_ops == 0 {
            self.rt.purge_cond.notify_all();
        }
    }
}

struct ReservationGuard<'a> {
    rt: &'a CoreRuntime,
    res_id: u64,
    leased: Option<(LeaseGeneration, Vec<SegmentId>)>,
    leased_status_sync: Option<(LeaseGeneration, [u8; 16])>,
    committed: bool,
}

impl<'a> ReservationGuard<'a> {
    fn set_leased(&mut self, lease_gen: LeaseGeneration, seg_ids: Vec<SegmentId>) {
        self.leased = Some((lease_gen, seg_ids));
    }

    fn set_leased_status_sync(&mut self, lease_gen: LeaseGeneration, boot_id: [u8; 16]) {
        self.leased_status_sync = Some((lease_gen, boot_id));
    }

    fn clear_leased(&mut self) {
        self.leased = None;
    }

    fn mark_committed(&mut self) {
        self.committed = true;
        self.leased = None;
        self.leased_status_sync = None;
    }
}

impl Drop for ReservationGuard<'_> {
    fn drop(&mut self) {
        if !self.committed {
            if let Some((lg, seg_ids)) = self.leased.take() {
                let _ = self.rt.store.nack_segments(&seg_ids, lg);
            }
            if let Some((lg, boot_id)) = self.leased_status_sync.take() {
                let _ = self.rt.store.nack_status_sync(boot_id, lg);
            }
            let mut sched = self.rt.scheduler.lock();
            sched.cancel_reservation(self.res_id);
            sched.active_ops = sched.active_ops.saturating_sub(1);
            if sched.active_ops == 0 {
                self.rt.purge_cond.notify_all();
            }
        } else {
            let mut sched = self.rt.scheduler.lock();
            sched.active_ops = sched.active_ops.saturating_sub(1);
            if sched.active_ops == 0 {
                self.rt.purge_cond.notify_all();
            }
        }
    }
}

struct PurgeGuard<'a> {
    rt: &'a CoreRuntime,
}

impl Drop for PurgeGuard<'_> {
    fn drop(&mut self) {
        self.rt.scheduler.lock().finish_purge();
        self.rt.purge_cond.notify_all();
    }
}

pub struct ZeroTrackCore {
    rt: Arc<CoreRuntime>,
    realtime_producer: Option<Arc<RealtimeProducerState>>,
    realtime_drain_thread: Option<JoinHandle<()>>,
}

impl Drop for ZeroTrackCore {
    fn drop(&mut self) {
        if let Some(prod) = self.realtime_producer.as_ref() {
            prod.close_admission();
        }
        self.rt.realtime_shutdown.store(true, Ordering::Release);
        if let Some(handle) = self.realtime_drain_thread.take() {
            handle.thread().unpark();
            let _ = handle.join();
        }
    }
}

impl ZeroTrackCore {
    pub fn open(cfg: CoreConfig) -> Result<Self, CoreError> {
        Self::open_with_clock_rng_and_realtime(
            cfg,
            Arc::new(SystemClock),
            Arc::new(OsRng),
            RealtimeConfig::default(),
        )
    }

    pub fn open_with_realtime(
        cfg: CoreConfig,
        realtime_cfg: RealtimeConfig,
    ) -> Result<Self, CoreError> {
        Self::open_with_clock_rng_and_realtime(
            cfg,
            Arc::new(SystemClock),
            Arc::new(OsRng),
            realtime_cfg,
        )
    }

    pub fn open_with_clock_rng(
        cfg: CoreConfig,
        clock: Arc<dyn Clock>,
        rng: Arc<dyn Rng>,
    ) -> Result<Self, CoreError> {
        Self::open_with_clock_rng_and_realtime(cfg, clock, rng, RealtimeConfig::default())
    }

    pub fn open_with_clock_rng_and_realtime(
        cfg: CoreConfig,
        clock: Arc<dyn Clock>,
        rng: Arc<dyn Rng>,
        realtime_cfg: RealtimeConfig,
    ) -> Result<Self, CoreError> {
        realtime_cfg.validate().map_err(CoreError::InvalidConfig)?;

        let store = MmapStore::open(cfg.store.clone())?;
        let now_ms = clock.now_ms();
        let initial_rt = cfg.initial_runtime_config.clone();
        let mut sched = SmartScheduler::new(now_ms);
        let initial_endpoints = if !initial_rt.endpoints.is_empty() {
            initial_rt.endpoints.clone()
        } else {
            normalize_endpoints(&cfg.endpoint_url, &cfg.fallback_endpoints)
        };
        sched.set_endpoints(initial_endpoints);

        let hint_path = endpoint_hint_path(&cfg);
        let mut initial_hint_saved = (sched.active_endpoint(), 0i64);
        if let Some(hint) = load_endpoint_hint(&hint_path, now_ms) {
            sched.restore_endpoint_hint(&hint.active_url, &hint.ewma_rtts, hint.saved_at_ms, now_ms);
            initial_hint_saved = (sched.active_endpoint(), hint.saved_at_ms);
        }

        let mut hist = VecDeque::with_capacity(MAX_EPOCH_USER_HISTORY);
        hist.push_back((1u64, String::new()));

        let rt = Arc::new(CoreRuntime {
            cfg,
            store,
            runtime_cfg: ArcSwap::from_pointee(initial_rt),
            config_commit_lock: Mutex::new(()),
            session_control_lock: Mutex::new(()),
            session_epoch: AtomicU64::new(1),
            min_valid_epoch: AtomicU64::new(1),
            user_id: ArcSwap::from_pointee(String::new()),
            epoch_user_history: Mutex::new(hist),
            scheduler: Mutex::new(sched),
            purge_cond: Condvar::new(),
            auth_state: Mutex::new((Vec::new(), 1)),
            consent: AtomicBool::new(true),
            clock,
            rng,
            wake_callback: Mutex::new(None),
            endpoint_hint_file: hint_path,
            last_hint_saved: Mutex::new(initial_hint_saved),
            realtime_shutdown: AtomicBool::new(false),
        });

        let (realtime_producer, realtime_drain_thread) = if realtime_cfg.enabled {
            let prod = Arc::new(
                RealtimeProducerState::new(realtime_cfg.clone(), 1, true)
                    .map_err(CoreError::InvalidConfig)?,
            );
            let drain_rt = Arc::clone(&rt);
            let drain_prod = Arc::clone(&prod);
            let handle = thread::Builder::new()
                .name("zt-rt-drain".into())
                .spawn(move || realtime_drain_loop(drain_rt, drain_prod))
                .map_err(|e| CoreError::Storage(StorageError::Io(format!("spawn rt drain: {e}"))))?;
            (Some(prod), Some(handle))
        } else {
            (None, None)
        };

        Ok(Self {
            rt,
            realtime_producer,
            realtime_drain_thread,
        })
    }

    pub fn install_id(&self) -> [u8; 16] {
        self.rt.store.install_id()
    }

    pub fn boot_id(&self) -> [u8; 16] {
        self.rt.store.boot_id()
    }

    pub fn runtime_config(&self) -> RuntimeConfig {
        self.rt.runtime_cfg.load().effective(self.rt.clock.now_ms())
    }

    pub fn storage_stats(&self) -> zerotrack_store_mmap::StorageStats {
        self.rt.store.stats()
    }

    pub fn in_flight_count(&self) -> usize {
        self.rt.scheduler.lock().in_flight_count()
    }

    pub fn pending_bytes(&self) -> u64 {
        let s = self.rt.store.stats();
        s.by_priority
            .iter()
            .map(|p| u64::from(p.active_bytes).saturating_add(p.sealed_bytes))
            .sum()
    }

    /// P1-6: Pending bytes strictly for Core priorities (`Critical | Urgent | Normal`, 0..=2).
    /// Used by iOS/Android background flush tasks so paused BestEffort logs never stall background exit.
    pub fn core_pending_bytes(&self) -> u64 {
        let s = self.rt.store.stats();
        s.by_priority
            .iter()
            .take(3)
            .map(|p| u64::from(p.active_bytes).saturating_add(p.sealed_bytes))
            .sum()
    }

    /// P1-6: Returns true iff there is actually dispatchable work under current network/lifecycle/config.
    pub fn has_dispatchable_work(&self) -> bool {
        let now_ms = self.rt.clock.now_ms();
        let cfg = self.rt.runtime_cfg.load().effective(now_ms);
        let stats = self.rt.store.stats();
        self.rt.scheduler.lock().has_dispatchable_work(&stats, &cfg)
    }

    /// Register a coalesced platform wake callback triggered ONLY by non-RTC background drain.
    pub fn set_wake_callback(&self, cb: Arc<dyn Fn() + Send + Sync>) {
        *self.rt.wake_callback.lock() = Some(cb);
    }

    pub fn set_max_upload_concurrency(&self, max_conc: u8) {
        let clamped = max_conc.clamp(MIN_UPLOAD_CONCURRENCY, MAX_UPLOAD_CONCURRENCY);
        let _cg = self.rt.config_commit_lock.lock();
        let mut cur = (**self.rt.runtime_cfg.load()).clone();
        cur.max_upload_concurrency = clamped;
        self.rt.runtime_cfg.store(Arc::new(cur));
        self.rt.scheduler.lock().bump_wake();
    }

    pub fn set_allow_same_boot_pipeline(&self, allow: bool) {
        let _cg = self.rt.config_commit_lock.lock();
        let mut cur = (**self.rt.runtime_cfg.load()).clone();
        cur.allow_same_boot_pipeline = allow;
        self.rt.runtime_cfg.store(Arc::new(cur));
        self.rt.scheduler.lock().bump_wake();
    }

    pub fn active_endpoint(&self) -> String {
        self.rt.scheduler.lock().active_endpoint()
    }

    pub fn set_endpoints(&self, primary: impl Into<String>, fallbacks: Vec<String>) {
        let primary_s = primary.into();
        let normalized = normalize_endpoints(&primary_s, &fallbacks);
        if !normalized.is_empty() {
            self.rt.scheduler.lock().set_endpoints(normalized);
        }
    }

    /// P0-3: Serialized under `session_control_lock`, bumps `session_epoch` so in-ring realtime
    /// events stamped with the old epoch are attributed to the old `user_id` (zero A -> B leak!).
    pub fn set_user_id(&self, uid: impl Into<String>) {
        let new_uid = uid.into();
        let _sc = self.rt.session_control_lock.lock();
        let next_ep = self.rt.session_epoch.fetch_add(1, Ordering::AcqRel).saturating_add(1);
        {
            let mut hist = self.rt.epoch_user_history.lock();
            if hist.len() >= MAX_EPOCH_USER_HISTORY {
                hist.pop_front();
            }
            hist.push_back((next_ep, new_uid.clone()));
        }
        self.rt.user_id.store(Arc::new(new_uid));
        if let Some(prod) = self.realtime_producer.as_ref() {
            let open = !prod.is_closed() && self.rt.consent.load(Ordering::Acquire);
            prod.set_control(next_ep, open);
        }
    }

    pub fn set_auth_token(&self, token: Vec<u8>) {
        let mut auth = self.rt.auth_state.lock();
        auth.0 = token;
        auth.1 = auth.1.saturating_add(1);
    }

    pub fn set_consent(&self, enabled: bool) {
        let _sc = self.rt.session_control_lock.lock();
        self.rt.consent.store(enabled, Ordering::SeqCst);
        let next_ep = self.rt.session_epoch.fetch_add(1, Ordering::AcqRel).saturating_add(1);
        if let Some(prod) = self.realtime_producer.as_ref() {
            let open = !prod.is_closed() && enabled;
            prod.set_control(next_ep, open);
        }
        self.rt.scheduler.lock().bump_wake();
    }

    pub fn update_env(&self, env: EnvState) {
        let now = self.rt.clock.now_ms();
        self.rt
            .scheduler
            .lock()
            .on_env_changed(env, now, self.rt.rng.as_ref());
    }

    pub fn flush(&self) {
        if let Some(handle) = self.realtime_drain_thread.as_ref() {
            handle.thread().unpark();
        }
        let _ = self.rt.store.seal_active(true);
        self.rt.scheduler.lock().request_immediate_flush();
    }

    /// Pre-register a realtime table name (P0-9 cardinality & byte cap: max 128 tables / 8 KiB).
    /// Persists to `MmapStore` `table_dict.bin` BEFORE updating the lock-free lookup registry (P1-9).
    pub fn register_realtime_table(&self, table_name: &str) -> Result<TableId, CoreError> {
        if table_name.is_empty() || table_name.len() > MAX_TABLE_NAME_LEN {
            return Err(CoreError::InvalidConfig("invalid realtime table_name length"));
        }
        let Some(prod) = self.realtime_producer.as_ref() else {
            return Err(CoreError::InvalidConfig("realtime channel not enabled"));
        };
        let _sc = self.rt.session_control_lock.lock();
        let cur = prod.tables.load();
        let tid = fnv1a_32(table_name.as_bytes());
        if let Some(existing) = cur.by_id.get(&tid) {
            if existing == table_name {
                return Ok(tid);
            }
            return Err(CoreError::Storage(StorageError::TableHashCollision {
                existing: existing.clone(),
                incoming: table_name.to_string(),
            }));
        }
        if cur.by_id.len() >= MAX_REALTIME_REGISTERED_TABLES
            || cur.total_bytes.saturating_add(table_name.len()) > MAX_REALTIME_TABLE_DICT_BYTES
        {
            return Err(CoreError::InvalidConfig(
                "realtime table cardinality or byte cap exceeded (max 128 / 8 KiB)",
            ));
        }
        // Persist to disk FIRST before publishing to in-memory registry (P1-9)
        let persisted_tid = self.rt.store.register_table_public(table_name)?;
        let mut next: RealtimeTableRegistry = (**cur).clone();
        next.total_bytes = next.total_bytes.saturating_add(table_name.len());
        next.by_id.insert(persisted_tid, table_name.to_string());
        prod.tables.store(Arc::new(next));
        Ok(persisted_tid)
    }

    /// Acquire an owned, decoupled Tier-1 `RealtimeProducerHandle` for C/C++/Swift/Kotlin RTC threads.
    pub fn acquire_realtime_producer(&self) -> Option<RealtimeProducerHandle> {
        self.realtime_producer
            .as_ref()
            .map(|p| RealtimeProducerHandle::new(Arc::clone(p)))
    }

    /// Non-blocking Tier-1 realtime push by pre-registered `table_id`.
    pub fn track_realtime_id(
        &self,
        table_id: TableId,
        payload: &[u8],
        timestamp_ms: i64,
        lane_hint: usize,
    ) -> RealtimePushStatus {
        match self.realtime_producer.as_ref() {
            Some(prod) => prod.try_push_id(table_id, payload, timestamp_ms, lane_hint),
            None => RealtimePushStatus::NotEnabled,
        }
    }

    /// Non-blocking realtime push by `table_name`.
    pub fn track_realtime(
        &self,
        table_name: &str,
        payload: &[u8],
        timestamp_ms: i64,
        lane_hint: usize,
    ) -> RealtimePushStatus {
        match self.realtime_producer.as_ref() {
            Some(prod) => prod.try_push_named(table_name, payload, timestamp_ms, lane_hint),
            None => RealtimePushStatus::NotEnabled,
        }
    }

    pub fn realtime_stats(&self) -> RealtimeStatsSnapshot {
        match self.realtime_producer.as_ref() {
            Some(prod) => prod.stats_snapshot(),
            None => RealtimeStatsSnapshot::default(),
        }
    }

    /// Track a Core crash-safe event (`Critical`, `Urgent`, `Normal`).
    /// Pre-allocation filters (consent/disabled/sampling) NEVER consume `event_seq`.
    /// Note (P1-7): Core `track()` rejects `Priority::BestEffort` if passed directly so realtime
    /// traffic cannot bypass ring admission & rate limiting!
    pub fn track(
        &self,
        table_name: &str,
        payload: &[u8],
        priority: Priority,
    ) -> Result<u64, CoreError> {
        if priority.is_best_effort() {
            return Err(CoreError::InvalidConfig(
                "Priority::BestEffort must be submitted via track_realtime",
            ));
        }
        if !self.rt.consent.load(Ordering::SeqCst) {
            return Err(CoreError::ConsentDisabled);
        }

        // Register active_op so concurrent `purge_all` waits for this Core write to exit (P0-3)
        {
            let mut sched = self.rt.scheduler.lock();
            if sched.is_purging() {
                return Err(CoreError::Storage(StorageError::Saturated));
            }
            sched.active_ops = sched.active_ops.saturating_add(1);
        }
        let _op_guard = RuntimeActiveOpGuard { rt: &self.rt };

        let now_ms = self.rt.clock.now_ms();
        let rt_cfg = self.rt.runtime_cfg.load().effective(now_ms);

        // Critical is ALWAYS exempt from remote disabled_tables and sampling!
        if priority != Priority::Critical {
            if rt_cfg.disabled_tables.contains(table_name) {
                return Err(CoreError::TableDisabled);
            }
            if !should_sample_install(&self.rt.store.install_id(), rt_cfg.sample_rate_bps) {
                return Err(CoreError::SampledOut);
            }
        }

        let table_id = fnv1a_32(table_name.as_bytes());
        let uid = self.rt.user_id.load();
        let seq = self
            .rt
            .store
            .append(table_id, table_name, priority, &uid, now_ms, payload)?;

        self.rt
            .scheduler
            .lock()
            .on_event_tracked(priority, now_ms, &rt_cfg);
        Ok(seq)
    }

    /// Pull-based scheduling directive for platform shells (supports 1..=4 concurrent in-flight slots).
    pub fn next_directive(&self) -> Result<UploadDirective, CoreError> {
        let now_ms = self.rt.clock.now_ms();
        self.rt.store.expire_leases(now_ms);

        if !self.rt.consent.load(Ordering::SeqCst) {
            let mut sched = self.rt.scheduler.lock();
            sched.on_lease_expired(now_ms, self.rt.rng.as_ref());
            let wg = sched.wake_gen();
            return match sched.min_active_remaining_ms(now_ms) {
                Some(rem) => Ok(UploadDirective::Wait { delay_ms: rem, wake_gen: wg }),
                None => Ok(UploadDirective::Idle { wake_gen: wg }),
            };
        }

        let rt_cfg = self.rt.runtime_cfg.load().effective(now_ms);
        let stats = self.rt.store.stats();

        let plan = {
            let mut sched = self.rt.scheduler.lock();
            sched.on_lease_expired(now_ms, self.rt.rng.as_ref());
            let p = sched.next_plan_and_reserve(now_ms, &stats, &rt_cfg);
            if matches!(p, SchedulerPlan::TryDispatch { .. }) {
                sched.active_ops = sched.active_ops.saturating_add(1);
            }
            p
        };

        match plan {
            SchedulerPlan::Idle { wake_gen } => Ok(UploadDirective::Idle { wake_gen }),
            SchedulerPlan::Wait { delay_ms, wake_gen } => {
                Ok(UploadDirective::Wait { delay_ms, wake_gen })
            }
            SchedulerPlan::RefreshAuth => Ok(UploadDirective::RefreshAuth),
            SchedulerPlan::TryDispatch {
                res_id,
                purge_epoch: _,
                domain,
                eligible,
                max_envelope_bytes,
                timeout_ms,
                background_safe,
                need_seal_first,
                max_segments,
                endpoint_url,
                endpoint_idx,
                endpoint_epoch,
                failure_round,
                is_primary_probe,
            } => {
                let mut guard = ReservationGuard {
                    rt: &self.rt,
                    res_id,
                    leased: None,
                    leased_status_sync: None,
                    committed: false,
                };

                if need_seal_first {
                    if domain == DispatchDomain::Core {
                        let _ = self.rt.store.seal_active_core_only(true);
                    } else {
                        let _ = self.rt.store.seal_active(true);
                    }
                }

                let lease_now_ms = self.rt.clock.now_ms();
                let lease_ttl_ms = u64::from(timeout_ms).saturating_add(15_000);
                let lease_opts = LeaseOptions {
                    allow_same_boot_pipeline: rt_cfg.allow_same_boot_pipeline,
                    max_segments,
                };

                let Some(mut batch_plan) = self.rt.store.lease_next_batch_with_options(
                    max_envelope_bytes,
                    eligible,
                    lease_now_ms,
                    lease_ttl_ms,
                    lease_opts,
                )?
                else {
                    // Check if any historical boot was evicted to empty and awaits a 0-segment
                    // terminal status-sync snapshot (eliminates zombie BACKLOG on server!).
                    if domain == DispatchDomain::Core {
                        if let Some((sync_lg, sync_boot, sync_key_id, sync_snap)) =
                            self.rt.store.lease_next_status_sync(lease_now_ms, lease_ttl_ms)?
                        {
                            guard.set_leased_status_sync(sync_lg, sync_boot);
                            let keys = derive_epoch_keys(
                                &self.rt.cfg.store.device_key,
                                &self.rt.cfg.store.app_id,
                                &self.rt.store.install_id(),
                                &sync_boot,
                                CipherSuite::ChaCha20Poly1305,
                                sync_key_id,
                            )?;
                            let mut attempt_id = [0u8; 16];
                            self.rt.rng.fill_bytes(&mut attempt_id);
                            let (token, auth_token_gen) = {
                                let a = self.rt.auth_state.lock();
                                (a.0.clone(), a.1)
                            };
                            let uid = self.rt.user_id.load();
                            let envelope = encode_status_sync_envelope(
                                &StatusSyncEnvelopeInput {
                                    app_id: &self.rt.cfg.store.app_id,
                                    install_id: self.rt.store.install_id(),
                                    boot_id: sync_boot,
                                    key_id: sync_key_id,
                                    attempt_id,
                                    client_ts_ms: lease_now_ms,
                                    auth_token: &token,
                                    user_id: &uid,
                                    snapshot: sync_snap,
                                },
                                &keys.auth_key,
                            )?;
                            let commit_now_ms = self.rt.clock.now_ms();
                            let expires_at = lease_now_ms.saturating_add(lease_ttl_ms as i64);
                            let target_endpoint = if endpoint_url.is_empty() {
                                self.rt.cfg.endpoint_url.clone()
                            } else {
                                endpoint_url
                            };
                            let body_len = envelope.wire_bytes.len();
                            let consent_ok = self.rt.consent.load(Ordering::SeqCst);
                            let commit_rt_cfg = self.rt.runtime_cfg.load().effective(commit_now_ms);
                            let post_stats = self.rt.store.stats();
                            let has_more_core_pending = post_stats.pending_status_syncs > 0
                                || post_stats
                                    .by_priority
                                    .iter()
                                    .take(3)
                                    .any(|p| p.active_events > 0 || p.unleased_segments > 0);
                            let commit_res = self.rt.scheduler.lock().commit_dispatch(
                                res_id,
                                InFlightBatch {
                                    batch_digest: envelope.batch_digest,
                                    lease_gen: sync_lg,
                                    boot_id: sync_boot,
                                    segment_ids: Vec::new(),
                                    priorities: PriorityMask::CORE_ONLY,
                                    domain: DispatchDomain::Core,
                                    endpoint_url: target_endpoint.clone(),
                                    endpoint_idx,
                                    endpoint_epoch,
                                    failure_round,
                                    auth_token_gen,
                                    is_primary_probe,
                                    body_len,
                                    dispatched_at_ms: commit_now_ms,
                                    expires_at_ms: expires_at,
                                    phase: InFlightPhase::InFlight,
                                },
                                commit_now_ms,
                                consent_ok,
                                &commit_rt_cfg,
                                has_more_core_pending,
                            );
                            if commit_res.is_err() {
                                drop(guard);
                                let sched = self.rt.scheduler.lock();
                                let wg = sched.wake_gen();
                                return match sched.min_active_remaining_ms(commit_now_ms) {
                                    Some(rem) => {
                                        Ok(UploadDirective::Wait { delay_ms: rem, wake_gen: wg })
                                    }
                                    None => Ok(UploadDirective::Idle { wake_gen: wg }),
                                };
                            }
                            guard.mark_committed();
                            return Ok(UploadDirective::SendBatch {
                                batch: UploadBatch {
                                    batch_digest: envelope.batch_digest,
                                    attempt_id,
                                    lease_gen: sync_lg,
                                    segment_ids: Vec::new(),
                                    endpoint_url: target_endpoint,
                                    headers: vec![(
                                        "Content-Type".into(),
                                        "application/vnd.zerotrack.envelope+octet-stream".into(),
                                    )],
                                    body: envelope.wire_bytes,
                                    timeout_ms,
                                    background_safe,
                                },
                            });
                        }
                    }
                    drop(guard);
                    let sched = self.rt.scheduler.lock();
                    let wg = sched.wake_gen();
                    return match sched.min_active_remaining_ms(lease_now_ms) {
                        Some(rem) => Ok(UploadDirective::Wait { delay_ms: rem, wake_gen: wg }),
                        None => Ok(UploadDirective::Idle { wake_gen: wg }),
                    };
                };

                let initial_ids: Vec<SegmentId> =
                    batch_plan.segments.iter().map(|s| s.segment_id).collect();
                guard.set_leased(batch_plan.lease_gen, initial_ids);

                // Local pre-split when head segment exceeds weak-network envelope budget and has >1 chunk
                if let Some(first) = batch_plan.segments.first() {
                    if batch_plan.segments.len() == 1
                        && (first.total_bytes as usize) + 512 > max_envelope_bytes
                        && first.chunk_count > 1
                    {
                        if let Ok(Some(_)) = self
                            .rt
                            .store
                            .split_segment_by_chunks(first.segment_id, batch_plan.lease_gen)
                        {
                            guard.clear_leased();
                            let Some(replan) = self.rt.store.lease_next_batch_with_options(
                                max_envelope_bytes,
                                eligible,
                                lease_now_ms,
                                lease_ttl_ms,
                                lease_opts,
                            )?
                            else {
                                drop(guard);
                                let sched = self.rt.scheduler.lock();
                                let wg = sched.wake_gen();
                                return match sched.min_active_remaining_ms(lease_now_ms) {
                                    Some(rem) => {
                                        Ok(UploadDirective::Wait { delay_ms: rem, wake_gen: wg })
                                    }
                                    None => Ok(UploadDirective::Idle { wake_gen: wg }),
                                };
                            };
                            let new_ids: Vec<SegmentId> =
                                replan.segments.iter().map(|s| s.segment_id).collect();
                            guard.set_leased(replan.lease_gen, new_ids);
                            batch_plan = replan;
                        }
                    }
                }

                let mut seg_blobs = Vec::with_capacity(batch_plan.segments.len());
                let mut seg_ids = Vec::with_capacity(batch_plan.segments.len());
                let mut prio_bits = 0u8;
                for seg in &batch_plan.segments {
                    let mut buf = vec![0u8; seg.total_bytes as usize];
                    let n = self.rt.store.read_segment_into(
                        seg.segment_id,
                        batch_plan.lease_gen,
                        0,
                        &mut buf,
                    )?;
                    buf.truncate(n);
                    seg_blobs.push(buf);
                    seg_ids.push(seg.segment_id);
                    prio_bits |= 1u8 << seg.priority.as_u8();
                }

                let keys = derive_epoch_keys(
                    &self.rt.cfg.store.device_key,
                    &self.rt.cfg.store.app_id,
                    &self.rt.store.install_id(),
                    &batch_plan.boot_id,
                    CipherSuite::ChaCha20Poly1305,
                    batch_plan.key_id,
                )?;

                let mut attempt_id = [0u8; 16];
                self.rt.rng.fill_bytes(&mut attempt_id);
                let (token, auth_token_gen) = {
                    let a = self.rt.auth_state.lock();
                    (a.0.clone(), a.1)
                };
                // P0-9: Scope table dictionary strictly to the segments selected in this batch!
                let dict = self.rt.store.table_dict_for_segments(&seg_ids);

                let envelope = encode_envelope(
                    &BatchEnvelopeInput {
                        app_id: &self.rt.cfg.store.app_id,
                        install_id: self.rt.store.install_id(),
                        boot_id: batch_plan.boot_id,
                        key_id: batch_plan.key_id,
                        attempt_id,
                        client_ts_ms: lease_now_ms,
                        auth_token: &token,
                        table_dict: &dict,
                        snapshot: batch_plan.snapshot,
                        segments: &seg_blobs,
                    },
                    &keys.auth_key,
                )?;

                let commit_now_ms = self.rt.clock.now_ms();
                let expires_at = lease_now_ms.saturating_add(lease_ttl_ms as i64);
                let target_endpoint = if endpoint_url.is_empty() {
                    self.rt.cfg.endpoint_url.clone()
                } else {
                    endpoint_url
                };
                let body_len = envelope.wire_bytes.len();
                let consent_ok = self.rt.consent.load(Ordering::SeqCst);
                let commit_rt_cfg = self.rt.runtime_cfg.load().effective(commit_now_ms);
                let post_stats = self.rt.store.stats();
                let has_more_core_pending = post_stats
                    .by_priority
                    .iter()
                    .take(3)
                    .any(|p| p.active_events > 0 || p.unleased_segments > 0);

                let commit_res = self.rt.scheduler.lock().commit_dispatch(
                    res_id,
                    InFlightBatch {
                        batch_digest: envelope.batch_digest,
                        lease_gen: batch_plan.lease_gen,
                        boot_id: batch_plan.boot_id,
                        segment_ids: seg_ids.clone(),
                        priorities: PriorityMask(prio_bits),
                        domain,
                        endpoint_url: target_endpoint.clone(),
                        endpoint_idx,
                        endpoint_epoch,
                        failure_round,
                        auth_token_gen,
                        is_primary_probe,
                        body_len,
                        dispatched_at_ms: commit_now_ms,
                        expires_at_ms: expires_at,
                        phase: InFlightPhase::InFlight,
                    },
                    commit_now_ms,
                    consent_ok,
                    &commit_rt_cfg,
                    has_more_core_pending,
                );

                if commit_res.is_err() {
                    drop(guard);
                    let sched = self.rt.scheduler.lock();
                    let wg = sched.wake_gen();
                    return match sched.min_active_remaining_ms(commit_now_ms) {
                        Some(rem) => Ok(UploadDirective::Wait { delay_ms: rem, wake_gen: wg }),
                        None => Ok(UploadDirective::Idle { wake_gen: wg }),
                    };
                }

                guard.mark_committed();
                Ok(UploadDirective::SendBatch {
                    batch: UploadBatch {
                        batch_digest: envelope.batch_digest,
                        attempt_id,
                        lease_gen: batch_plan.lease_gen,
                        segment_ids: seg_ids,
                        endpoint_url: target_endpoint,
                        headers: vec![(
                            "Content-Type".into(),
                            "application/vnd.zerotrack.envelope+octet-stream".into(),
                        )],
                        body: envelope.wire_bytes,
                        timeout_ms,
                        background_safe,
                    },
                })
            }
        }
    }

    pub fn report_outcome(
        &self,
        lease_gen: LeaseGeneration,
        outcome: UploadOutcome,
    ) -> Result<(), CoreError> {
        let now_ms = self.rt.clock.now_ms();
        let fl = {
            let mut sched = self.rt.scheduler.lock();
            let Some(fl) = sched.begin_complete(lease_gen) else {
                return Ok(());
            };
            sched.active_ops = sched.active_ops.saturating_add(1);
            fl
        };
        let _op_guard = RuntimeActiveOpGuard { rt: &self.rt };

        let mut applied = false;
        let mut schema_cb_recorded = false;

        let is_status_sync = fl.segment_ids.is_empty();
        if is_status_sync {
            match &outcome {
                UploadOutcome::Committed { acked_batch_digest, signed_config_raw, .. } => {
                    if *acked_batch_digest == fl.batch_digest {
                        applied = self.rt.store.ack_status_sync(fl.boot_id, lease_gen)?;
                        if applied {
                            if let (Some(pub_key), Some(raw_cfg)) = (
                                self.rt.cfg.config_verify_pub_key.as_ref(),
                                signed_config_raw.as_ref(),
                            ) {
                                self.try_apply_signed_config(pub_key, raw_cfg, now_ms);
                            }
                        }
                    } else {
                        applied = self.rt.store.nack_status_sync(fl.boot_id, lease_gen)?;
                    }
                }
                UploadOutcome::SchemaInvalid { .. } => {
                    // Older server that doesn't yet understand status-sync -> drop cleanly without tripping CB
                    applied = self.rt.store.ack_status_sync(fl.boot_id, lease_gen)?;
                }
                _ => {
                    applied = self.rt.store.nack_status_sync(fl.boot_id, lease_gen)?;
                }
            }
        } else {
            match &outcome {
            UploadOutcome::Committed { acked_batch_digest, signed_config_raw, .. } => {
                if *acked_batch_digest == fl.batch_digest {
                    match self.rt.store.ack_segments(&fl.segment_ids, lease_gen) {
                        Ok(()) => {
                            applied = true;
                            if let (Some(pub_key), Some(raw_cfg)) = (
                                self.rt.cfg.config_verify_pub_key.as_ref(),
                                signed_config_raw.as_ref(),
                            ) {
                                self.try_apply_signed_config(pub_key, raw_cfg, now_ms);
                            }
                        }
                        Err(StorageError::InvalidLease) => {
                            applied = false;
                        }
                        Err(e) => return Err(e.into()),
                    }
                } else {
                    applied = self.rt.store.nack_segments_checked(&fl.segment_ids, lease_gen)?;
                }
            }
            UploadOutcome::RetryableError { .. } | UploadOutcome::AuthOrKeyExpired { .. } => {
                applied = self.rt.store.nack_segments_checked(&fl.segment_ids, lease_gen)?;
            }
            UploadOutcome::PayloadTooLarge { failed_body_len } => {
                self.rt
                    .scheduler
                    .lock()
                    .install_learned_cap_413(*failed_body_len, now_ms);
                if fl.segment_ids.len() > 1 {
                    applied = self.rt.store.nack_segments_checked(&fl.segment_ids, lease_gen)?;
                } else if let Some(&seg_id) = fl.segment_ids.first() {
                    match self.rt.store.split_segment_by_chunks(seg_id, lease_gen) {
                        Ok(Some(_)) => {
                            applied = true;
                        }
                        Ok(None) => {
                            // P0-9: Only quarantine as OversizeSingleChunk if the segment itself
                            // is genuinely huge; if overhead (token/dict) caused 413 on a small
                            // segment, NACK instead of destroying healthy Core data!
                            let seg_bytes = self
                                .rt
                                .store
                                .read_segment_bytes_unleased(seg_id)
                                .map(|b| b.len())
                                .unwrap_or(*failed_body_len);
                            if seg_bytes * 2 < *failed_body_len && seg_bytes <= 64 * 1024 {
                                applied = self
                                    .rt
                                    .store
                                    .nack_segments_checked(&[seg_id], lease_gen)
                                    .unwrap_or(false);
                            } else {
                                match self.rt.store.quarantine_segment(
                                    seg_id,
                                    lease_gen,
                                    DropReason::OversizeSingleChunk,
                                    now_ms,
                                ) {
                                    Ok(()) => applied = true,
                                    Err(StorageError::InvalidLease) => applied = false,
                                    Err(_) => {
                                        applied = self
                                            .rt
                                            .store
                                            .nack_segments_checked(&[seg_id], lease_gen)
                                            .unwrap_or(false);
                                    }
                                }
                            }
                        }
                        Err(StorageError::InvalidLease) => {
                            applied = false;
                        }
                        Err(_) => {
                            applied = self
                                .rt
                                .store
                                .nack_segments_checked(&[seg_id], lease_gen)
                                .unwrap_or(false);
                        }
                    }
                }
            }
            UploadOutcome::SchemaInvalid { bad_segment_ids, .. } => {
                let circuit_open = self.rt.scheduler.lock().record_schema_invalid_and_check_cb();
                schema_cb_recorded = true;
                if circuit_open {
                    applied = self.rt.store.nack_segments_checked(&fl.segment_ids, lease_gen)?;
                } else if !bad_segment_ids.is_empty() {
                    for &sid in &fl.segment_ids {
                        if bad_segment_ids.contains(&sid) {
                            if self
                                .rt
                                .store
                                .quarantine_segment(
                                    sid,
                                    lease_gen,
                                    DropReason::ServerSchemaInvalid,
                                    now_ms,
                                )
                                .is_ok()
                            {
                                applied = true;
                            }
                        } else if self
                            .rt
                            .store
                            .nack_segments_checked(&[sid], lease_gen)
                            .unwrap_or(false)
                        {
                            applied = true;
                        }
                    }
                } else if fl.segment_ids.len() == 1 {
                    if let Some(&sid) = fl.segment_ids.first() {
                        match self.rt.store.quarantine_segment(
                            sid,
                            lease_gen,
                            DropReason::ServerSchemaInvalid,
                            now_ms,
                        ) {
                            Ok(()) => applied = true,
                            Err(StorageError::InvalidLease) => applied = false,
                            Err(_) => {
                                applied = self
                                    .rt
                                    .store
                                    .nack_segments_checked(&[sid], lease_gen)
                                    .unwrap_or(false);
                            }
                        }
                    }
                } else {
                    applied = self.rt.store.nack_segments_checked(&fl.segment_ids, lease_gen)?;
                    if applied {
                        self.rt.scheduler.lock().mark_force_single_segment_next();
                    }
                }
            }
        }
        }

        let stats = self.rt.store.stats();
        let rt_cfg = self.rt.runtime_cfg.load().effective(now_ms);
        let current_auth_gen = self.rt.auth_state.lock().1;

        let hint_snapshot = {
            let mut sched = self.rt.scheduler.lock();
            let has_more = sched.has_dispatchable_work(&stats, &rt_cfg);
            sched.finish_complete(
                lease_gen,
                applied,
                &outcome,
                now_ms,
                self.rt.rng.as_ref(),
                &rt_cfg,
                current_auth_gen,
                has_more,
                schema_cb_recorded,
            );
            if matches!(outcome, UploadOutcome::Committed { .. }) {
                Some(sched.export_endpoint_hint())
            } else {
                None
            }
        };
        if let Some((active_url, ewma_rtts)) = hint_snapshot {
            if !ewma_rtts.is_empty() {
                let should_save = {
                    let mut last = self.rt.last_hint_saved.lock();
                    if last.0 != active_url
                        || now_ms.saturating_sub(last.1) >= ENDPOINT_HINT_SAVE_INTERVAL_MS
                    {
                        *last = (active_url.clone(), now_ms);
                        true
                    } else {
                        false
                    }
                };
                if should_save {
                    save_endpoint_hint(
                        &self.rt.endpoint_hint_file,
                        &PersistedEndpointHint {
                            active_url,
                            ewma_rtts,
                            saved_at_ms: now_ms,
                        },
                    );
                }
            }
        }
        Ok(())
    }

    fn try_apply_signed_config(&self, pub_key: &[u8; 32], raw_cfg: &[u8], now_ms: i64) {
        let Ok(env) = serde_json::from_slice::<SignedConfigEnvelope>(raw_cfg) else {
            return;
        };
        let pre_cur = self.rt.runtime_cfg.load();
        let Ok(candidate) = verify_and_apply_signed_config(
            pub_key,
            &self.rt.cfg.store.app_id,
            now_ms,
            (pre_cur.config_epoch, pre_cur.config_version),
            &env,
        ) else {
            return;
        };

        let _cg = self.rt.config_commit_lock.lock();
        let cur = self.rt.runtime_cfg.load();
        if (candidate.config_epoch, candidate.config_version)
            <= (cur.config_epoch, cur.config_version)
        {
            return;
        }
        let max_disk = candidate.max_disk_bytes;
        let remote_endpoints = candidate.endpoints.clone();
        let kill_switch = candidate.realtime_kill_switch;
        self.rt.runtime_cfg.store(Arc::new(candidate));
        if let Some(prod) = self.realtime_producer.as_ref() {
            prod.set_kill_switch(kill_switch);
        }
        if !remote_endpoints.is_empty() {
            self.rt.scheduler.lock().set_endpoints(remote_endpoints);
        }
        self.rt.store.set_max_disk_bytes(max_disk);
        let _ = self.rt.store.enforce_quota(max_disk, true);
    }

    pub fn report_auth_refreshed(&self, ok: bool) {
        let now_ms = self.rt.clock.now_ms();
        self.rt
            .scheduler
            .lock()
            .on_auth_refreshed(ok, now_ms, self.rt.rng.as_ref());
    }

    /// P0-1 / P0-3 Atomic Purge Barrier:
    /// 1. Serialized by `session_control_lock` (prevents concurrent `PurgeGuard` early reopen!).
    /// 2. Closes realtime admission and bumps `min_valid_epoch` so stale ring items are discarded.
    /// 3. Closes scheduler dispatch and waits for ALL `active_ops` (`track`, `drain`, `dispatch`,
    ///    `report_outcome`) to exit.
    /// 4. Purges `MmapStore` (deadlock-free `purge_all`), resets epoch history, and re-opens.
    pub fn purge_all(&self, reset_install_id: bool) -> Result<(), CoreError> {
        let _sc = self.rt.session_control_lock.lock();
        let now_ms = self.rt.clock.now_ms();

        // Bump epoch and temporarily close realtime admission during purge
        let purge_ep = self.rt.session_epoch.fetch_add(1, Ordering::AcqRel).saturating_add(1);
        self.rt.min_valid_epoch.store(purge_ep.saturating_add(1), Ordering::SeqCst);
        if let Some(prod) = self.realtime_producer.as_ref() {
            prod.set_control(purge_ep, false);
        }

        {
            let mut sched = self.rt.scheduler.lock();
            sched.begin_purge(now_ms);
            while sched.active_ops > 0 {
                self.rt.purge_cond.wait(&mut sched);
            }
        }
        let _purge_guard = PurgeGuard { rt: &self.rt };
        let res = self.rt.store.purge_all(reset_install_id);
        let _ = std::fs::remove_file(&self.rt.endpoint_hint_file);
        *self.rt.last_hint_saved.lock() = (String::new(), 0);

        // Open new post-purge epoch and clear stale pre-purge user history
        let post_ep = self.rt.session_epoch.fetch_add(1, Ordering::AcqRel).saturating_add(1);
        self.rt.min_valid_epoch.store(post_ep, Ordering::SeqCst);
        {
            let uid = (**self.rt.user_id.load()).clone();
            let mut hist = self.rt.epoch_user_history.lock();
            hist.clear();
            hist.push_back((post_ep, uid));
        }
        if let Some(prod) = self.realtime_producer.as_ref() {
            let open = !prod.is_closed() && self.rt.consent.load(Ordering::Acquire);
            prod.set_control(post_ep, open);
        }
        if let Some(handle) = self.realtime_drain_thread.as_ref() {
            handle.thread().unpark();
        }
        res?;
        Ok(())
    }
}

/// Low-priority background drain loop consuming the lock-free `RealtimeProducerState` ring
/// and batch-appending into physically isolated `MmapStore` `BestEffort` storage.
fn realtime_drain_loop(rt: Arc<CoreRuntime>, prod: Arc<RealtimeProducerState>) {
    let cfg = prod.config().clone();
    let mut rr_cursor = 0usize;
    let mut popped: Vec<OwnedRealtimeItem> = Vec::with_capacity(cfg.drain_batch_size);
    let mut bucket =
        RealtimeTokenBucket::new(cfg.max_events_per_sec, cfg.max_bytes_per_sec, rt.clock.now_ms());

    // Drop summary tracking cursor (P1-11: advances ONLY on successful Normal commit!)
    let mut last_summary_ms = rt.clock.now_ms();
    let mut summary_backoff_ms = 0u64;
    let mut last_summary_epoch = rt.min_valid_epoch.load(Ordering::Acquire);
    let mut prev_drops = (0u64, 0u64, 0u64, 0u64, 0u64); // full, oversize, contended, rate, store

    loop {
        popped.clear();
        let (n, saw_hnr) = prod.drain_into(&mut popped, cfg.drain_batch_size, &mut rr_cursor);
        let now_ms = rt.clock.now_ms();

        // Reset drop summary cursor cleanly on purge_all
        let cur_min_ep = rt.min_valid_epoch.load(Ordering::Acquire);
        if cur_min_ep != last_summary_epoch {
            last_summary_epoch = cur_min_ep;
            let s = prod.stats_snapshot();
            prev_drops = (
                s.dropped_ring_full,
                s.dropped_oversize,
                s.dropped_contended,
                s.dropped_rate_limited,
                s.dropped_store_err,
            );
            last_summary_ms = now_ms;
            summary_backoff_ms = 0;
        }

        let mut should_wake_platform = false;
        let kill_switch = prod.kill_switch();

        if n > 0 {
            if kill_switch >= 2 {
                prod.stats
                    .dropped_filtered
                    .fetch_add(n as u64, Ordering::Relaxed);
            } else {
                // Register active_op BEFORE checking consent / min_valid_epoch (P0-3)
                let entered = {
                    let mut sched = rt.scheduler.lock();
                    if sched.is_purging() {
                        false
                    } else {
                        sched.active_ops = sched.active_ops.saturating_add(1);
                        true
                    }
                };
                if !entered {
                    prod.stats
                        .dropped_filtered
                        .fetch_add(n as u64, Ordering::Relaxed);
                } else {
                    let _op = RuntimeActiveOpGuard { rt: &rt };
                    let min_ep = rt.min_valid_epoch.load(Ordering::Acquire);
                    let consent_ok = rt.consent.load(Ordering::Acquire);
                    let rt_cfg = rt.runtime_cfg.load().effective(now_ms);
                    let reg = prod.tables.load();
                    let install_id = rt.store.install_id();
                    let sampled_in = should_sample_install(&install_id, rt_cfg.sample_rate_bps);

                    let mut resolved: Vec<(TableId, String, String, i64, Vec<u8>)> =
                        Vec::with_capacity(popped.len());

                    for item in popped.drain(..) {
                        if !consent_ok || item.session_epoch < min_ep {
                            prod.stats.dropped_filtered.fetch_add(1, Ordering::Relaxed);
                            continue;
                        }
                        let table_name = match item.inline_table_name {
                            Some(name) => {
                                // Enforce P0-9 realtime table cardinality cap for inline names too
                                if !reg.by_id.contains_key(&item.table_id)
                                    && reg.by_id.len() >= MAX_REALTIME_REGISTERED_TABLES
                                {
                                    prod.stats.dropped_invalid_arg.fetch_add(1, Ordering::Relaxed);
                                    continue;
                                }
                                name
                            }
                            None => match reg.by_id.get(&item.table_id) {
                                Some(name) => name.clone(),
                                None => {
                                    prod.stats.dropped_invalid_arg.fetch_add(1, Ordering::Relaxed);
                                    continue;
                                }
                            },
                        };
                        if !sampled_in || rt_cfg.disabled_tables.contains(&table_name) {
                            prod.stats.dropped_filtered.fetch_add(1, Ordering::Relaxed);
                            continue;
                        }
                        if !bucket.allow(item.payload.len(), now_ms) {
                            prod.stats.dropped_rate_limited.fetch_add(1, Ordering::Relaxed);
                            continue;
                        }
                        let uid = rt.lookup_user_for_epoch(item.session_epoch);
                        let ts = if item.timestamp_ms > 0 { item.timestamp_ms } else { now_ms };
                        resolved.push((item.table_id, table_name, uid, ts, item.payload));
                    }

                    if !resolved.is_empty() {
                        let batch_inputs: Vec<BatchEventInput<'_>> = resolved
                            .iter()
                            .map(|(tid, tname, uid, ts, payload)| BatchEventInput {
                                table_id: *tid,
                                table_name: tname.as_str(),
                                user_id: uid.as_str(),
                                timestamp_ms: *ts,
                                payload: payload.as_slice(),
                            })
                            .collect();
                        let rep = rt.store.append_batch_best_effort(&batch_inputs);
                        if rep.committed_count > 0 {
                            prod.stats
                                .drained_committed
                                .fetch_add(rep.committed_count as u64, Ordering::Relaxed);
                            let mut sched = rt.scheduler.lock();
                            sched.on_event_tracked(Priority::BestEffort, now_ms, &rt_cfg);
                            if sched.is_best_effort_allowed_env(&rt_cfg) {
                                should_wake_platform = true;
                            }
                        }
                        if rep.dropped_busy_or_quota > 0 {
                            prod.stats
                                .dropped_store_err
                                .fetch_add(rep.dropped_busy_or_quota as u64, Ordering::Relaxed);
                        }
                    }
                }
            }
        }

        // Periodic synthetic drop summary event (`_zt_realtime_drop_summary`, Priority::Normal)
        // P1-11: strictly gated by consent & purge barrier, excludes itself, advances cursor ONLY on success!
        if cfg.drop_summary_interval_ms > 0
            && kill_switch < 2
            && rt.consent.load(Ordering::Acquire)
            && now_ms.saturating_sub(last_summary_ms)
                >= cfg.drop_summary_interval_ms.saturating_add(summary_backoff_ms) as i64
        {
            let s = prod.stats_snapshot();
            let d_full = s.dropped_ring_full.saturating_sub(prev_drops.0);
            let d_over = s.dropped_oversize.saturating_sub(prev_drops.1);
            let d_cont = s.dropped_contended.saturating_sub(prev_drops.2);
            let d_rate = s.dropped_rate_limited.saturating_sub(prev_drops.3);
            let d_stor = s.dropped_store_err.saturating_sub(prev_drops.4);
            if d_full + d_over + d_cont + d_rate + d_stor > 0 {
                let entered = {
                    let mut sched = rt.scheduler.lock();
                    if sched.is_purging() {
                        false
                    } else {
                        sched.active_ops = sched.active_ops.saturating_add(1);
                        true
                    }
                };
                if entered {
                    let _op = RuntimeActiveOpGuard { rt: &rt };
                    if rt.consent.load(Ordering::Acquire)
                        && rt.min_valid_epoch.load(Ordering::Acquire) == last_summary_epoch
                    {
                        let summary_json = format!(
                            "{{\"window_ms\":{},\"dropped_ring_full\":{},\"dropped_oversize\":{},\"dropped_contended\":{},\"dropped_rate_limited\":{},\"dropped_store_err\":{},\"ring_high_watermark\":{},\"ring_capacity\":{}}}",
                            now_ms.saturating_sub(last_summary_ms),
                            d_full,
                            d_over,
                            d_cont,
                            d_rate,
                            d_stor,
                            s.high_watermark,
                            s.ring_capacity
                        );
                        let tid = fnv1a_32(REALTIME_DROP_SUMMARY_TABLE.as_bytes());
                        let uid = rt.user_id.load();
                        let rt_cfg = rt.runtime_cfg.load().effective(now_ms);
                        match rt.store.append(
                            tid,
                            REALTIME_DROP_SUMMARY_TABLE,
                            Priority::Normal,
                            &uid,
                            now_ms,
                            summary_json.as_bytes(),
                        ) {
                            Ok(_) => {
                                prev_drops = (
                                    s.dropped_ring_full,
                                    s.dropped_oversize,
                                    s.dropped_contended,
                                    s.dropped_rate_limited,
                                    s.dropped_store_err,
                                );
                                last_summary_ms = now_ms;
                                summary_backoff_ms = 0;
                                rt.scheduler
                                    .lock()
                                    .on_event_tracked(Priority::Normal, now_ms, &rt_cfg);
                                should_wake_platform = true;
                            }
                            Err(_) => {
                                // Exponential backoff on summary failure; NEVER mutate drop counters!
                                summary_backoff_ms =
                                    summary_backoff_ms.saturating_mul(2).clamp(5_000, 60_000);
                                last_summary_ms = now_ms;
                            }
                        }
                    }
                }
            } else {
                last_summary_ms = now_ms;
            }
        }

        if should_wake_platform {
            rt.notify_platform_wake();
        }

        if rt.realtime_shutdown.load(Ordering::Acquire) && n == 0 && !saw_hnr {
            break;
        }
        if n < cfg.drain_batch_size {
            let sleep_ms = if n > 0 || saw_hnr {
                cfg.drain_active_interval_ms
            } else {
                cfg.drain_idle_interval_ms
            };
            thread::park_timeout(Duration::from_millis(sleep_ms));
        }
    }
}
