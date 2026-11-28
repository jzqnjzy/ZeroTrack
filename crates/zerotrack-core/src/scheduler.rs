use std::collections::{BTreeMap, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};

use zerotrack_proto::{Priority, PriorityMask};
use zerotrack_store_mmap::{LeaseGeneration, SegmentId, StorageStats};

use crate::clock::Rng;
use crate::config::{RuntimeConfig, MAX_UPLOAD_CONCURRENCY, MIN_UPLOAD_CONCURRENCY};

const MAX_BACKOFF_MS: u64 = 300_000; // 5 minutes
const BASE_BACKOFF_MS: u64 = 2_000;
const CRITICAL_LOCAL_BACKOFF_CAP_MS: u64 = 30_000;
const MAX_RETRY_AFTER_MS: u64 = 600_000; // 10 minutes
const MIN_RETRY_AFTER_MS: u64 = 1_000;
const MAX_CONSECUTIVE_AUTH_REFRESH: u32 = 3;
const SCHEMA_CB_WINDOW: usize = 10;
const SCHEMA_CB_TRIP_THRESHOLD: usize = 5;
const MIN_LEARNED_ENVELOPE_BYTES: usize = 1024;
const LEARNED_CAP_TTL_MS: i64 = 24 * 3_600 * 1000;
const ENDPOINT_FAILOVER_THRESHOLD: u32 = 2;
const PRIMARY_PROBE_INTERVAL_MS: i64 = 10 * 60 * 1000; // 10 minutes
const FAILOVER_FAST_PROBE_MS: u64 = 500;
const RTT_EWMA_ALPHA: f64 = 0.25;
const RTT_MIN_SAMPLES_FOR_SWITCH: u32 = 3;
const RTT_SLOW_THRESHOLD_MS: f64 = 1_200.0;
const RTT_FASTER_RATIO: f64 = 0.65;
const RTT_MIN_ADVANTAGE_MS: f64 = 300.0;
const RTT_SWITCH_COOLDOWN_MS: i64 = 60_000;
/// Total wire bytes permitted concurrently across all in-flight + reserved batches (1 MiB).
pub const MAX_TOTAL_IN_FLIGHT_BYTES: usize = 1024 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NetworkType {
    Offline,
    Wifi,
    CellularFast,
    CellularSlow,
    Ethernet,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AppLifecycle {
    Foreground,
    Background,
    Terminating,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EnvState {
    pub network: NetworkType,
    pub lifecycle: AppLifecycle,
    pub low_power_mode: bool,
}

impl Default for EnvState {
    fn default() -> Self {
        Self {
            network: NetworkType::Wifi,
            lifecycle: AppLifecycle::Foreground,
            low_power_mode: false,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SchedulerState {
    Idle,
    Debouncing,
    Waiting,
    Uploading,
    Backoff,
    PausedAuth,
    PausedOffline,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InFlightPhase {
    InFlight,
    Completing,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UploadBatch {
    pub batch_digest: [u8; 32],
    pub attempt_id: [u8; 16],
    pub lease_gen: LeaseGeneration,
    pub segment_ids: Vec<SegmentId>,
    pub endpoint_url: String,
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
    pub timeout_ms: u32,
    pub background_safe: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UploadDirective {
    Idle { wake_gen: u64 },
    Wait { delay_ms: u64, wake_gen: u64 },
    SendBatch { batch: UploadBatch },
    RefreshAuth,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UploadOutcome {
    Committed {
        acked_batch_digest: [u8; 32],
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
        failed_body_len: usize,
    },
    SchemaInvalid {
        http_status: u16,
        bad_segment_ids: Vec<SegmentId>,
    },
    AuthOrKeyExpired {
        error_code: Option<String>,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DispatchDomain {
    Core,
    BestEffort,
}

#[derive(Debug, Clone)]
pub struct InFlightBatch {
    pub batch_digest: [u8; 32],
    pub lease_gen: LeaseGeneration,
    pub boot_id: [u8; 16],
    pub segment_ids: Vec<SegmentId>,
    pub priorities: PriorityMask,
    pub domain: DispatchDomain,
    pub endpoint_url: String,
    pub endpoint_idx: usize,
    pub endpoint_epoch: u64,
    pub failure_round: u64,
    pub auth_token_gen: u64,
    pub is_primary_probe: bool,
    pub body_len: usize,
    pub dispatched_at_ms: i64,
    pub expires_at_ms: i64,
    pub phase: InFlightPhase,
}

#[derive(Debug, Clone)]
pub struct DispatchReservation {
    pub res_id: u64,
    pub purge_epoch: u64,
    pub domain: DispatchDomain,
    pub reserved_bytes: usize,
    pub endpoint_url: String,
    pub endpoint_idx: usize,
    pub endpoint_epoch: u64,
    pub failure_round: u64,
    pub is_primary_probe: bool,
    pub expires_at_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SchedulerPlan {
    Idle { wake_gen: u64 },
    Wait { delay_ms: u64, wake_gen: u64 },
    RefreshAuth,
    /// Caller has reserved `res_id` and must commit via `commit_dispatch` or release via `cancel_reservation`.
    TryDispatch {
        res_id: u64,
        purge_epoch: u64,
        domain: DispatchDomain,
        eligible: PriorityMask,
        max_envelope_bytes: usize,
        timeout_ms: u32,
        background_safe: bool,
        need_seal_first: bool,
        max_segments: Option<usize>,
        endpoint_url: String,
        endpoint_idx: usize,
        endpoint_epoch: u64,
        failure_round: u64,
        is_primary_probe: bool,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PrimaryProbeOwner {
    Reservation(u64),
    InFlight(LeaseGeneration),
}

#[derive(Debug, Clone, Copy, Default)]
struct EndpointHealth {
    ewma_rtt_ms: Option<f64>,
    rtt_samples: u32,
    last_sample_at_ms: i64,
}

pub struct SmartScheduler {
    state: SchedulerState,
    env: EnvState,
    wake_gen: AtomicU64,
    in_flight: BTreeMap<LeaseGeneration, InFlightBatch>,
    reservations: BTreeMap<u64, DispatchReservation>,
    next_res_id: u64,
    pub(crate) active_ops: usize,
    purging: bool,
    purge_epoch: u64,
    cwnd: usize,
    consecutive_failures: u32,
    consecutive_auth_refreshes: u32,
    local_backoff_until_ms: i64,
    /// Explicit server `Retry-After` deadline — NEVER shortened by local Critical events
    /// and NEVER cleared by a late `Committed` response!
    server_retry_not_before_ms: i64,
    /// When `Some(gen)`, dispatching is paused awaiting auth refresh for token generation `gen`.
    /// NEVER cleared by a late `Committed` response!
    auth_paused_for_gen: Option<u64>,
    /// Tracks the latest token generation that already triggered an auth refresh count (dedups 4x 401).
    last_auth_err_token_gen: Option<u64>,
    critical_debounce_deadline_ms: Option<i64>,
    last_send_at_ms: [i64; Priority::COUNT],
    /// Timestamp when BestEffort first became eligible while waiting for Core (never reset on new BE events!).
    be_first_eligible_at_ms: Option<i64>,
    recent_latencies_ms: VecDeque<u32>,
    recent_schema_outcomes: VecDeque<bool>, // true = 400 SchemaInvalid
    learned_max_envelope: Option<(usize, i64)>, // (bytes, expires_at_ms)
    force_single_segment_next: bool,
    background_flush_pending: bool,
    endpoints: Vec<String>,
    endpoint_health: Vec<EndpointHealth>,
    active_endpoint_idx: usize,
    last_healthy_fallback_idx: usize,
    endpoint_consecutive_failures: u32,
    endpoint_epoch: u64,
    failure_round: u64,
    failed_over_at_ms: Option<i64>,
    last_rtt_switch_ms: Option<i64>,
    /// Soak BUG #1 fix: when probing an unmeasured peer from a slow active endpoint, records
    /// `(prev_idx, prev_ewma_ms)` so if the unmeasured peer turns out EVEN SLOWER (`> 1.15x`),
    /// we immediately revert back without getting trapped for 60s!
    unmeasured_probe_revert: Option<(usize, f64)>,
    primary_probe_pending: bool,
    primary_probe_owner: Option<PrimaryProbeOwner>,
}

impl Default for SmartScheduler {
    fn default() -> Self {
        Self::new(0)
    }
}

pub fn normalize_endpoints(primary: &str, fallbacks: &[String]) -> Vec<String> {
    let mut out = Vec::new();
    for raw in std::iter::once(primary).chain(fallbacks.iter().map(String::as_str)) {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            continue;
        }
        if !out.iter().any(|e: &String| e == trimmed) {
            out.push(trimmed.to_string());
        }
    }
    out
}

impl SmartScheduler {
    pub fn new(initial_now_ms: i64) -> Self {
        Self {
            state: SchedulerState::Idle,
            env: EnvState::default(),
            wake_gen: AtomicU64::new(1),
            in_flight: BTreeMap::new(),
            reservations: BTreeMap::new(),
            next_res_id: 1,
            active_ops: 0,
            purging: false,
            purge_epoch: 1,
            cwnd: 1,
            consecutive_failures: 0,
            consecutive_auth_refreshes: 0,
            local_backoff_until_ms: 0,
            server_retry_not_before_ms: 0,
            auth_paused_for_gen: None,
            last_auth_err_token_gen: None,
            critical_debounce_deadline_ms: None,
            last_send_at_ms: [initial_now_ms; Priority::COUNT],
            be_first_eligible_at_ms: None,
            recent_latencies_ms: VecDeque::with_capacity(4),
            recent_schema_outcomes: VecDeque::with_capacity(SCHEMA_CB_WINDOW),
            learned_max_envelope: None,
            force_single_segment_next: false,
            background_flush_pending: false,
            endpoints: Vec::new(),
            endpoint_health: Vec::new(),
            active_endpoint_idx: 0,
            last_healthy_fallback_idx: 0,
            endpoint_consecutive_failures: 0,
            endpoint_epoch: 1,
            failure_round: 0,
            failed_over_at_ms: None,
            last_rtt_switch_ms: None,
            unmeasured_probe_revert: None,
            primary_probe_pending: false,
            primary_probe_owner: None,
        }
    }

    pub fn set_endpoints(&mut self, endpoints: Vec<String>) {
        if endpoints.is_empty() {
            return;
        }
        if self.endpoints == endpoints {
            return;
        }
        let current_url = self.endpoints.get(self.active_endpoint_idx).cloned();
        let prev_health: Vec<(String, EndpointHealth)> = self
            .endpoints
            .iter()
            .cloned()
            .zip(self.endpoint_health.iter().copied())
            .collect();
        self.endpoint_health = endpoints
            .iter()
            .map(|url| {
                prev_health
                    .iter()
                    .find(|(u, _)| u == url)
                    .map(|(_, h)| *h)
                    .unwrap_or_default()
            })
            .collect();
        self.endpoints = endpoints;
        self.active_endpoint_idx = current_url
            .and_then(|cur| self.endpoints.iter().position(|e| e == &cur))
            .unwrap_or(0);
        self.last_healthy_fallback_idx = self.active_endpoint_idx;
        self.endpoint_consecutive_failures = 0;
        self.endpoint_epoch = self.endpoint_epoch.saturating_add(1);
        self.failure_round = 0;
        self.last_rtt_switch_ms = None;
        self.unmeasured_probe_revert = None;
        self.primary_probe_pending = false;
        self.primary_probe_owner = None;
        if self.active_endpoint_idx == 0 {
            self.failed_over_at_ms = None;
        }
        self.bump_wake();
    }

    pub fn endpoint_ewma_rtt_ms(&self, idx: usize) -> Option<f64> {
        self.endpoint_health.get(idx).and_then(|h| h.ewma_rtt_ms)
    }

    pub fn active_endpoint(&self) -> String {
        self.endpoints
            .get(self.active_endpoint_idx)
            .or_else(|| self.endpoints.first())
            .cloned()
            .unwrap_or_default()
    }

    pub fn export_endpoint_hint(&self) -> (String, Vec<(String, u32)>) {
        let active = self.active_endpoint();
        let rtts = self
            .endpoints
            .iter()
            .zip(self.endpoint_health.iter())
            .filter_map(|(url, h)| {
                h.ewma_rtt_ms
                    .map(|ms| (url.clone(), ms.round().clamp(1.0, 60_000.0) as u32))
            })
            .collect();
        (active, rtts)
    }

    pub fn restore_endpoint_hint(
        &mut self,
        active_url: &str,
        ewma_rtts: &[(String, u32)],
        saved_at_ms: i64,
        now_ms: i64,
    ) {
        if let Some(pos) = self.endpoints.iter().position(|e| e == active_url) {
            self.active_endpoint_idx = pos;
            self.last_healthy_fallback_idx = pos;
            if pos != 0 {
                self.failed_over_at_ms = Some(now_ms);
            }
        }
        for (url, rtt_ms) in ewma_rtts {
            if let Some(idx) = self.endpoints.iter().position(|e| e == url) {
                if let Some(h) = self.endpoint_health.get_mut(idx) {
                    if *rtt_ms > 0 {
                        h.ewma_rtt_ms = Some(f64::from(*rtt_ms));
                        h.rtt_samples = h.rtt_samples.max(3);
                        h.last_sample_at_ms = saved_at_ms;
                    }
                }
            }
        }
    }

    pub fn state(&self) -> SchedulerState {
        self.state
    }

    pub fn env(&self) -> EnvState {
        self.env
    }

    pub fn cwnd(&self) -> usize {
        self.cwnd
    }

    pub fn wake_gen(&self) -> u64 {
        self.wake_gen.load(Ordering::SeqCst)
    }

    pub fn bump_wake(&self) -> u64 {
        self.wake_gen.fetch_add(1, Ordering::SeqCst).saturating_add(1)
    }

    pub fn in_flight_count(&self) -> usize {
        self.in_flight.len()
    }

    pub fn active_slot_count(&self) -> usize {
        self.in_flight.len().saturating_add(self.reservations.len())
    }

    pub fn active_best_effort_slots(&self) -> usize {
        let inf = self
            .in_flight
            .values()
            .filter(|b| b.domain == DispatchDomain::BestEffort)
            .count();
        let res = self
            .reservations
            .values()
            .filter(|r| r.domain == DispatchDomain::BestEffort)
            .count();
        inf.saturating_add(res)
    }

    pub fn is_best_effort_allowed_env(&self, cfg: &RuntimeConfig) -> bool {
        if cfg.realtime_kill_switch >= 1 {
            return false;
        }
        if self.env.low_power_mode {
            return false;
        }
        if matches!(self.env.lifecycle, AppLifecycle::Background | AppLifecycle::Terminating)
            || self.background_flush_pending
        {
            return false;
        }
        if matches!(self.env.network, NetworkType::Offline | NetworkType::CellularSlow) {
            return false;
        }
        if cfg.wifi_only_best_effort
            && !matches!(self.env.network, NetworkType::Wifi | NetworkType::Ethernet)
        {
            return false;
        }
        true
    }

    /// P1-6: Accurate dispatchable-work check for mobile Idle barriers (never spins when only
    /// policy-paused BestEffort remains on disk!).
    pub fn has_dispatchable_work(&self, stats: &StorageStats, cfg: &RuntimeConfig) -> bool {
        if self.env.network == NetworkType::Offline {
            return false;
        }
        let p0 = stats.by_priority.first().copied().unwrap_or_default();
        let p1 = stats.by_priority.get(1).copied().unwrap_or_default();
        let p2 = stats.by_priority.get(2).copied().unwrap_or_default();
        let p3 = stats.by_priority.get(3).copied().unwrap_or_default();

        if stats.pending_status_syncs > 0 {
            return true;
        }
        if p0.active_events > 0 || p0.unleased_segments > 0 {
            return true;
        }
        if p1.active_events > 0 || p1.unleased_segments > 0 {
            return true;
        }
        let wifi_blocked_p2 = cfg.wifi_only_normal
            && !matches!(self.env.network, NetworkType::Wifi | NetworkType::Ethernet);
        if !wifi_blocked_p2 && (p2.active_events > 0 || p2.unleased_segments > 0) {
            return true;
        }
        if self.is_best_effort_allowed_env(cfg)
            && (p3.active_events > 0 || p3.unleased_segments > 0)
        {
            return true;
        }
        false
    }

    pub fn in_flight(&self) -> Option<&InFlightBatch> {
        self.in_flight.values().next()
    }

    pub fn learned_max_envelope_bytes(&self, now_ms: i64) -> Option<usize> {
        self.learned_max_envelope
            .and_then(|(b, exp)| if now_ms < exp { Some(b) } else { None })
    }

    pub fn total_committed_and_reserved_bytes(&self) -> usize {
        let inflight_b: usize = self.in_flight.values().map(|b| b.body_len).sum();
        let res_b: usize = self.reservations.values().map(|r| r.reserved_bytes).sum();
        inflight_b.saturating_add(res_b)
    }

    pub fn min_active_remaining_ms(&self, now_ms: i64) -> Option<u64> {
        let mut min_rem: Option<u64> = None;
        for fl in self.in_flight.values() {
            if fl.phase == InFlightPhase::InFlight {
                let rem = fl.expires_at_ms.saturating_sub(now_ms).max(50) as u64;
                min_rem = Some(min_rem.map_or(rem, |c| c.min(rem)));
            }
        }
        for r in self.reservations.values() {
            let rem = r.expires_at_ms.saturating_sub(now_ms).max(50) as u64;
            min_rem = Some(min_rem.map_or(rem, |c| c.min(rem)));
        }
        min_rem
    }

    pub fn effective_max_concurrency(&self, cfg: &RuntimeConfig) -> usize {
        if self.env.network == NetworkType::Offline {
            return 0;
        }
        if self.is_degraded_network()
            || self.env.low_power_mode
            || matches!(self.env.lifecycle, AppLifecycle::Background | AppLifecycle::Terminating)
            || self.primary_probe_pending
            || self.primary_probe_owner.is_some()
        {
            return 1;
        }
        let configured =
            cfg.max_upload_concurrency.clamp(MIN_UPLOAD_CONCURRENCY, MAX_UPLOAD_CONCURRENCY)
                as usize;
        match self.env.network {
            NetworkType::Wifi | NetworkType::Ethernet => configured,
            NetworkType::CellularFast => configured.min(2),
            NetworkType::CellularSlow => 1,
            NetworkType::Offline => 0,
        }
    }

    pub fn on_event_tracked(&mut self, priority: Priority, now_ms: i64, cfg: &RuntimeConfig) {
        if priority == Priority::Critical {
            if self.critical_debounce_deadline_ms.is_none() {
                self.critical_debounce_deadline_ms =
                    Some(now_ms.saturating_add(cfg.critical_debounce_ms as i64));
            }
            // In local Backoff, cap remaining LOCAL backoff to 30s (NEVER shorten server Retry-After!)
            if self.state == SchedulerState::Backoff {
                let capped = now_ms.saturating_add(CRITICAL_LOCAL_BACKOFF_CAP_MS as i64);
                if self.local_backoff_until_ms > capped {
                    self.local_backoff_until_ms = capped;
                }
            } else if matches!(self.state, SchedulerState::Idle | SchedulerState::Waiting) {
                self.state = SchedulerState::Debouncing;
            }
        } else if self.state == SchedulerState::Idle {
            self.state = SchedulerState::Waiting;
        }
        self.bump_wake();
    }

    pub fn on_env_changed(&mut self, new_env: EnvState, now_ms: i64, rng: &dyn Rng) {
        let was_offline = self.env.network == NetworkType::Offline;
        let is_offline = new_env.network == NetworkType::Offline;
        let entering_bg = self.env.lifecycle != AppLifecycle::Background
            && matches!(new_env.lifecycle, AppLifecycle::Background | AppLifecycle::Terminating);
        let net_changed = self.env.network != new_env.network;

        self.env = new_env;

        if is_offline {
            self.cwnd = 1;
            self.state = SchedulerState::PausedOffline;
            self.bump_wake();
            return;
        }

        if was_offline && !is_offline {
            self.cwnd = 1;
            // Network recovered: add 1-5s jitter to avoid thundering herd.
            let jitter_ms = 1_000 + (rng.next_u64() % 4_001);
            self.local_backoff_until_ms =
                self.local_backoff_until_ms.max(now_ms.saturating_add(jitter_ms as i64));
            self.state = SchedulerState::Waiting;
            self.bump_wake();
        } else if net_changed {
            // Reset cwnd conservatively on network interface transition
            self.cwnd = 1;
            self.bump_wake();
        }

        if entering_bg {
            self.cwnd = 1;
            self.background_flush_pending = true;
            if matches!(self.state, SchedulerState::Idle | SchedulerState::Waiting) {
                self.state = SchedulerState::Debouncing;
            }
            self.bump_wake();
        }
    }

    pub fn request_immediate_flush(&mut self) {
        self.background_flush_pending = true;
        if matches!(self.state, SchedulerState::Idle | SchedulerState::Waiting) {
            self.state = SchedulerState::Debouncing;
        }
        self.bump_wake();
    }

    /// Expire only `InFlightPhase::InFlight` entries whose deadline passed (NEVER touches `Completing`!).
    /// Deduplicates simultaneous expirations in the same `(endpoint_epoch, failure_round)`.
    pub fn on_lease_expired(&mut self, now_ms: i64, rng: &dyn Rng) -> Vec<LeaseGeneration> {
        let expired_gens: Vec<LeaseGeneration> = self
            .in_flight
            .iter()
            .filter(|(_, fl)| fl.phase == InFlightPhase::InFlight && now_ms >= fl.expires_at_ms)
            .map(|(&lg, _)| lg)
            .collect();

        for lg in &expired_gens {
            if let Some(fl) = self.in_flight.remove(lg) {
                self.cwnd = 1;
                if fl.is_primary_probe
                    && self.primary_probe_owner == Some(PrimaryProbeOwner::InFlight(*lg))
                {
                    self.primary_probe_owner = None;
                    self.primary_probe_pending = false;
                    self.active_endpoint_idx = self
                        .last_healthy_fallback_idx
                        .min(self.endpoints.len().saturating_sub(1));
                    self.failed_over_at_ms = Some(now_ms);
                    self.endpoint_consecutive_failures = 0;
                    self.endpoint_epoch = self.endpoint_epoch.saturating_add(1);
                    self.failure_round = 0;
                }
                if fl.endpoint_epoch == self.endpoint_epoch
                    && fl.failure_round == self.failure_round
                {
                    self.failure_round = self.failure_round.saturating_add(1);
                    self.enter_local_backoff(now_ms, rng);
                } else {
                    self.bump_wake();
                }
            }
        }
        expired_gens
    }

    pub fn cancel_reservation(&mut self, res_id: u64) {
        if let Some(res) = self.reservations.remove(&res_id) {
            if res.is_primary_probe
                && self.primary_probe_owner == Some(PrimaryProbeOwner::Reservation(res_id))
            {
                self.primary_probe_owner = None;
                // Keep primary_probe_pending = true so next attempt retries probe if still needed
                self.primary_probe_pending = true;
            }
            self.bump_wake();
        }
    }

    /// Re-validate all dispatch preconditions after lock-free disk/crypto I/O and commit
    /// the reservation into `in_flight` (P1-5: re-checks domain env/lifecycle & BE wire cap!).
    pub fn commit_dispatch(
        &mut self,
        res_id: u64,
        batch: InFlightBatch,
        now_ms: i64,
        consent_ok: bool,
        cfg: &RuntimeConfig,
        has_more_core_pending: bool,
    ) -> Result<(), &'static str> {
        let Some(res) = self.reservations.remove(&res_id) else {
            return Err("reservation missing or purged");
        };

        let probe_owned = res.is_primary_probe
            && self.primary_probe_owner == Some(PrimaryProbeOwner::Reservation(res_id));

        let mut valid = !self.purging
            && res.purge_epoch == self.purge_epoch
            && consent_ok
            && self.env.network != NetworkType::Offline
            && self.auth_paused_for_gen.is_none()
            && now_ms >= self.server_retry_not_before_ms
            && now_ms < batch.expires_at_ms;

        if res.domain == DispatchDomain::BestEffort {
            // Re-verify lifecycle/network didn't flip to Background/LowPowerMode/CellularSlow
            // during disk/crypto construction, and enforce reserved BE envelope wire cap.
            valid = valid
                && self.is_best_effort_allowed_env(cfg)
                && batch.body_len <= res.reserved_bytes.saturating_add(4096);
        }

        if !valid {
            if probe_owned {
                self.primary_probe_owner = None;
                self.primary_probe_pending = true;
            }
            self.bump_wake();
            return Err("dispatch preconditions invalidated before commit");
        }

        let lg = batch.lease_gen;
        if probe_owned {
            self.primary_probe_owner = Some(PrimaryProbeOwner::InFlight(lg));
        }
        self.in_flight.insert(lg, batch);
        self.state = SchedulerState::Uploading;
        if res.domain == DispatchDomain::Core {
            self.critical_debounce_deadline_ms = None;
            if !has_more_core_pending {
                self.background_flush_pending = false;
            }
        } else {
            // Reset anti-starvation timer when BestEffort gets serviced
            self.be_first_eligible_at_ms = None;
        }
        Ok(())
    }

    /// Atomically claim ownership of `lease_gen` for completion (`InFlight -> Completing`).
    /// Prevents duplicate callbacks and concurrent `on_lease_expired` from racing on `lease_gen`.
    pub fn begin_complete(&mut self, lease_gen: LeaseGeneration) -> Option<InFlightBatch> {
        let fl = self.in_flight.get_mut(&lease_gen)?;
        if fl.phase != InFlightPhase::InFlight {
            return None;
        }
        fl.phase = InFlightPhase::Completing;
        Some(fl.clone())
    }

    /// Install a monotonically shrinking learned envelope cap BEFORE releasing segments on 413.
    pub fn install_learned_cap_413(&mut self, failed_body_len: usize, now_ms: i64) {
        self.cwnd = 1;
        let half = failed_body_len / 2;
        let next_cap = if half >= MIN_LEARNED_ENVELOPE_BYTES {
            half
        } else {
            failed_body_len.saturating_sub(1).max(MIN_LEARNED_ENVELOPE_BYTES)
        };
        let merged = match self.learned_max_envelope_bytes(now_ms) {
            Some(existing) => existing.min(next_cap),
            None => next_cap,
        };
        self.learned_max_envelope = Some((merged, now_ms.saturating_add(LEARNED_CAP_TTL_MS)));
    }

    /// Atomically record a 400 SchemaInvalid outcome and return whether the circuit breaker is open.
    pub fn record_schema_invalid_and_check_cb(&mut self) -> bool {
        self.record_schema_outcome(true)
    }

    pub fn mark_force_single_segment_next(&mut self) {
        self.force_single_segment_next = true;
    }

    pub fn on_auth_refreshed(&mut self, ok: bool, now_ms: i64, rng: &dyn Rng) {
        if self.auth_paused_for_gen.is_none() && self.state != SchedulerState::PausedAuth {
            return;
        }
        if ok {
            self.auth_paused_for_gen = None;
            self.state = if self.env.network == NetworkType::Offline {
                SchedulerState::PausedOffline
            } else if !self.in_flight.is_empty() {
                SchedulerState::Uploading
            } else {
                SchedulerState::Waiting
            };
            self.bump_wake();
        } else {
            self.auth_paused_for_gen = None;
            self.cwnd = 1;
            self.enter_local_backoff(now_ms, rng);
        }
    }

    pub fn is_purging(&self) -> bool {
        self.purging
    }

    pub fn begin_purge(&mut self, now_ms: i64) {
        self.purging = true;
        self.purge_epoch = self.purge_epoch.saturating_add(1);
        self.endpoint_epoch = self.endpoint_epoch.saturating_add(1);
        self.failure_round = 0;
        self.in_flight.clear();
        self.reservations.clear();
        self.cwnd = 1;
        self.consecutive_failures = 0;
        self.consecutive_auth_refreshes = 0;
        self.local_backoff_until_ms = 0;
        self.server_retry_not_before_ms = 0;
        self.auth_paused_for_gen = None;
        self.last_auth_err_token_gen = None;
        self.critical_debounce_deadline_ms = None;
        self.last_send_at_ms = [now_ms; Priority::COUNT];
        self.be_first_eligible_at_ms = None;
        self.unmeasured_probe_revert = None;
        self.recent_latencies_ms.clear();
        self.recent_schema_outcomes.clear();
        self.learned_max_envelope = None;
        self.force_single_segment_next = false;
        self.background_flush_pending = false;
        self.endpoint_consecutive_failures = 0;
        self.primary_probe_pending = false;
        self.primary_probe_owner = None;
        // Preserve `endpoints`, `active_endpoint_idx`, `last_healthy_fallback_idx`, and `env`!
        self.state = if self.env.network == NetworkType::Offline {
            SchedulerState::PausedOffline
        } else {
            SchedulerState::Idle
        };
        self.bump_wake();
    }

    pub fn finish_purge(&mut self) {
        self.purging = false;
        self.bump_wake();
    }

    /// Equal Jitter exponential backoff: `half = cap/2; delay = half + rand(0..=half)`.
    fn enter_local_backoff(&mut self, now_ms: i64, rng: &dyn Rng) {
        self.consecutive_failures = self.consecutive_failures.saturating_add(1);
        let exp = self.consecutive_failures.saturating_sub(1).min(10);
        let cap = BASE_BACKOFF_MS
            .saturating_mul(1u64 << exp)
            .min(MAX_BACKOFF_MS);
        let half = cap / 2;
        let jitter = if half > 0 { rng.next_u64() % (half + 1) } else { 0 };
        let delay = half.saturating_add(jitter);
        self.local_backoff_until_ms = now_ms.saturating_add(delay as i64);
        self.state = if self.env.network == NetworkType::Offline {
            SchedulerState::PausedOffline
        } else {
            SchedulerState::Backoff
        };
        self.bump_wake();
    }

    fn record_schema_outcome(&mut self, is_schema_err: bool) -> bool {
        if self.recent_schema_outcomes.len() >= SCHEMA_CB_WINDOW {
            self.recent_schema_outcomes.pop_front();
        }
        self.recent_schema_outcomes.push_back(is_schema_err);
        let err_count = self.recent_schema_outcomes.iter().filter(|&&b| b).count();
        err_count >= SCHEMA_CB_TRIP_THRESHOLD
    }

    fn record_latency(&mut self, latency_ms: u32) {
        if self.recent_latencies_ms.len() >= 3 {
            self.recent_latencies_ms.pop_front();
        }
        self.recent_latencies_ms.push_back(latency_ms);
    }

    fn record_endpoint_rtt(&mut self, endpoint_idx: usize, latency_ms: u32, now_ms: i64) {
        if latency_ms == 0 {
            return;
        }
        if self.endpoint_health.len() < self.endpoints.len() {
            self.endpoint_health
                .resize(self.endpoints.len(), EndpointHealth::default());
        }
        if let Some(h) = self.endpoint_health.get_mut(endpoint_idx) {
            let sample = f64::from(latency_ms);
            let stale = h.rtt_samples == 0
                || now_ms.saturating_sub(h.last_sample_at_ms) >= RTT_SWITCH_COOLDOWN_MS;
            h.ewma_rtt_ms = Some(match (h.ewma_rtt_ms, stale) {
                (Some(prev), false) => prev * (1.0 - RTT_EWMA_ALPHA) + sample * RTT_EWMA_ALPHA,
                _ => sample,
            });
            h.rtt_samples = h.rtt_samples.saturating_add(1);
            h.last_sample_at_ms = now_ms;
        }
    }

    fn is_significantly_faster(candidate_ewma: f64, slow_ewma: f64) -> bool {
        slow_ewma >= RTT_SLOW_THRESHOLD_MS
            && candidate_ewma < slow_ewma * RTT_FASTER_RATIO
            && (slow_ewma - candidate_ewma) >= RTT_MIN_ADVANTAGE_MS
    }

    /// Latency-aware endpoint selection: if the active endpoint's EWMA RTT is chronically slow
    /// (`>= 1200ms` over `>= 3` samples), switch to a significantly faster (or unmeasured) peer,
    /// subject to a 60s anti-flapping cooldown.
    fn maybe_switch_for_latency(&mut self, now_ms: i64) -> bool {
        if self.endpoints.len() <= 1 {
            return false;
        }
        if let Some(last_sw) = self.last_rtt_switch_ms {
            if now_ms.saturating_sub(last_sw) < RTT_SWITCH_COOLDOWN_MS {
                return false;
            }
        }
        let cur = self.active_endpoint_idx;
        let Some(cur_h) = self.endpoint_health.get(cur) else {
            return false;
        };
        if cur_h.rtt_samples < RTT_MIN_SAMPLES_FOR_SWITCH {
            return false;
        }
        let Some(cur_ewma) = cur_h.ewma_rtt_ms else {
            return false;
        };
        if cur_ewma < RTT_SLOW_THRESHOLD_MS {
            return false;
        }

        // 1. Prefer the fastest measured endpoint that is significantly faster than `cur`.
        //    If a peer's EWMA sample is stale (>= 180s old), treat it as eligible for a fresh
        //    probe (guarded by `unmeasured_probe_revert`) so clients recover back to a fast local
        //    PoP after a transient cold-start spike.
        const RTT_STALE_PEER_MS: i64 = 180_000;
        let mut best_measured: Option<(usize, f64)> = None;
        let mut first_unmeasured: Option<usize> = None;
        for idx in 0..self.endpoints.len() {
            if idx == cur {
                continue;
            }
            let h = self.endpoint_health.get(idx).copied().unwrap_or_default();
            let is_stale = h.ewma_rtt_ms.is_some()
                && now_ms.saturating_sub(h.last_sample_at_ms) >= RTT_STALE_PEER_MS;
            match (h.ewma_rtt_ms, is_stale) {
                (Some(cand_ewma), false) => {
                    if Self::is_significantly_faster(cand_ewma, cur_ewma)
                        && best_measured.map_or(true, |(_, best)| cand_ewma < best)
                    {
                        best_measured = Some((idx, cand_ewma));
                    }
                }
                _ => {
                    if first_unmeasured.is_none() {
                        first_unmeasured = Some(idx);
                    }
                }
            }
        }

        let (best_idx, was_unmeasured_probe) = match best_measured {
            Some((idx, _)) => (idx, false),
            None => match first_unmeasured {
                Some(idx) => (idx, true),
                None => return false,
            },
        };

        self.active_endpoint_idx = best_idx;
        self.endpoint_epoch = self.endpoint_epoch.saturating_add(1);
        self.failure_round = 0;
        self.endpoint_consecutive_failures = 0;
        self.last_rtt_switch_ms = Some(now_ms);
        self.unmeasured_probe_revert = if was_unmeasured_probe { Some((cur, cur_ewma)) } else { None };
        if best_idx != 0 {
            self.failed_over_at_ms = Some(now_ms);
            self.last_healthy_fallback_idx = best_idx;
        } else {
            self.failed_over_at_ms = None;
            self.last_healthy_fallback_idx = 0;
        }
        self.cwnd = self.cwnd.clamp(1, 2);
        true
    }

    /// Soak BUG #1 fix: if we probed an unmeasured fallback from a slow endpoint and the first
    /// measured RTT on that fallback is EVEN SLOWER (`> 1.15x prev_ewma`), revert IMMEDIATELY
    /// without waiting for the 60s anti-flapping cooldown (while keeping the slow sample recorded!).
    fn maybe_revert_slower_unmeasured_probe(&mut self, latency_ms: u32, now_ms: i64) -> bool {
        let Some((prev_idx, prev_ewma)) = self.unmeasured_probe_revert.take() else {
            return false;
        };
        if latency_ms == 0 || prev_idx >= self.endpoints.len() || prev_idx == self.active_endpoint_idx {
            return false;
        }
        if f64::from(latency_ms) > prev_ewma * 1.15 {
            self.active_endpoint_idx = prev_idx;
            self.endpoint_epoch = self.endpoint_epoch.saturating_add(1);
            self.failure_round = 0;
            self.endpoint_consecutive_failures = 0;
            self.last_rtt_switch_ms = Some(now_ms);
            if prev_idx != 0 {
                self.failed_over_at_ms = Some(now_ms);
                self.last_healthy_fallback_idx = prev_idx;
            } else {
                self.failed_over_at_ms = None;
                self.last_healthy_fallback_idx = 0;
            }
            return true;
        }
        false
    }

    fn is_degraded_network(&self) -> bool {
        if self.env.network == NetworkType::CellularSlow {
            return true;
        }
        if self.recent_latencies_ms.len() >= 3
            && self.recent_latencies_ms.iter().all(|&lat| lat > 3_000)
        {
            return true;
        }
        false
    }

    pub fn adaptive_budget(&self, cfg: &RuntimeConfig, now_ms: i64) -> (usize, u32) {
        self.adaptive_budget_with_backlog(cfg, now_ms, 0)
    }

    /// Soak OPT #1: under `low_power_mode`, when local disk backlog exceeds 50% of `max_disk_bytes`,
    /// allow up to `192 KiB` envelopes (fewer HTTP round trips saves radio power and prevents drops).
    pub fn adaptive_budget_with_backlog(
        &self,
        cfg: &RuntimeConfig,
        now_ms: i64,
        total_disk_bytes: u64,
    ) -> (usize, u32) {
        let (mut budget, mut timeout_ms) = if self.is_degraded_network() {
            (48 * 1024, 20_000)
        } else {
            match self.env.network {
                NetworkType::Wifi | NetworkType::Ethernet => (cfg.max_envelope_bytes, 15_000),
                NetworkType::CellularFast => (cfg.max_envelope_bytes.min(192 * 1024), 15_000),
                NetworkType::CellularSlow => (48 * 1024, 20_000),
                NetworkType::Offline => (0, 15_000),
            }
        };
        if self.env.low_power_mode {
            let lpm_cap = if total_disk_bytes > cfg.max_disk_bytes / 2 {
                192 * 1024
            } else {
                128 * 1024
            };
            budget = budget.min(lpm_cap);
        }
        if let Some(learned) = self.learned_max_envelope_bytes(now_ms) {
            budget = budget.min(learned);
        }
        if self.background_flush_pending {
            timeout_ms = timeout_ms.min(8_000);
        }
        (budget, timeout_ms)
    }

    /// Finalize a `Completing` batch after Store mutation has returned `applied`.
    /// Note: `Committed` NEVER clears `server_retry_not_before_ms` or `auth_paused_for_gen`!
    #[allow(clippy::too_many_arguments)]
    pub fn finish_complete(
        &mut self,
        lease_gen: LeaseGeneration,
        applied: bool,
        outcome: &UploadOutcome,
        now_ms: i64,
        rng: &dyn Rng,
        cfg: &RuntimeConfig,
        current_auth_token_gen: u64,
        has_more_pending: bool,
        schema_cb_already_recorded: bool,
    ) {
        let Some(fl) = self.in_flight.remove(&lease_gen) else {
            return;
        };

        let owned_probe = fl.is_primary_probe
            && self.primary_probe_owner == Some(PrimaryProbeOwner::InFlight(lease_gen));
        if owned_probe {
            self.primary_probe_owner = None;
        }

        if !applied {
            // Lease was stale/expired/purged in store -> do NOT mutate scheduler health/failover!
            if owned_probe {
                self.primary_probe_pending = true;
            }
            self.bump_wake();
            return;
        }

        match outcome {
            UploadOutcome::Committed { acked_batch_digest, latency_ms, .. } => {
                if *acked_batch_digest != fl.batch_digest {
                    self.cwnd = 1;
                    if fl.endpoint_epoch == self.endpoint_epoch
                        && fl.failure_round == self.failure_round
                    {
                        self.failure_round = self.failure_round.saturating_add(1);
                        self.enter_local_backoff(now_ms, rng);
                    } else {
                        self.bump_wake();
                    }
                    return;
                }

                self.record_latency(*latency_ms);
                self.record_endpoint_rtt(fl.endpoint_idx, *latency_ms, now_ms);
                self.record_schema_outcome(false);

                // Update ONLY the priorities actually included in this batch (all 4 priorities!)
                for prio in Priority::ALL_VALUES {
                    let p_idx = prio.as_u8() as usize;
                    if fl.priorities.contains(prio) {
                        if let Some(slot) = self.last_send_at_ms.get_mut(p_idx) {
                            *slot = now_ms;
                        }
                    }
                }

                if owned_probe {
                    // Primary probe succeeded: check if primary is still significantly slower than our
                    // healthy fallback before promoting back to primary.
                    let fb_idx = self
                        .last_healthy_fallback_idx
                        .min(self.endpoints.len().saturating_sub(1));
                    let stay_on_faster_fallback = fb_idx != 0
                        && match (
                            self.endpoint_ewma_rtt_ms(0),
                            self.endpoint_ewma_rtt_ms(fb_idx),
                        ) {
                            (Some(p_ewma), Some(fb_ewma)) => {
                                Self::is_significantly_faster(fb_ewma, p_ewma)
                            }
                            _ => false,
                        };

                    self.primary_probe_pending = false;
                    self.endpoint_consecutive_failures = 0;
                    self.consecutive_failures = 0;
                    self.consecutive_auth_refreshes = 0;
                    self.local_backoff_until_ms = 0;
                    self.cwnd = 1;

                    if stay_on_faster_fallback {
                        // Keep routing to the faster fallback and reset probe timer.
                        self.active_endpoint_idx = fb_idx;
                        self.failed_over_at_ms = Some(now_ms);
                    } else {
                        self.active_endpoint_idx = 0;
                        self.last_healthy_fallback_idx = 0;
                        self.failed_over_at_ms = None;
                        self.endpoint_epoch = self.endpoint_epoch.saturating_add(1);
                        self.failure_round = 0;
                    }
                } else if fl.endpoint_epoch == self.endpoint_epoch {
                    self.consecutive_failures = 0;
                    self.consecutive_auth_refreshes = 0;
                    self.endpoint_consecutive_failures = 0;
                    self.local_backoff_until_ms = 0;
                    if self.active_endpoint_idx == 0 {
                        self.failed_over_at_ms = None;
                    } else {
                        self.last_healthy_fallback_idx = self.active_endpoint_idx;
                    }
                    // Slow-start growth up to env_cap when healthy and not rate-limited/auth-paused
                    let env_cap = self.effective_max_concurrency(cfg);
                    if *latency_ms <= 3_000
                        && now_ms >= self.server_retry_not_before_ms
                        && self.auth_paused_for_gen.is_none()
                    {
                        self.cwnd = self.cwnd.saturating_add(1).min(env_cap.max(1));
                    }
                    if *latency_ms > 0
                        && !self.maybe_revert_slower_unmeasured_probe(*latency_ms, now_ms)
                    {
                        self.maybe_switch_for_latency(now_ms);
                    }
                }

                // NEVER clear `server_retry_not_before_ms` or `auth_paused_for_gen` on Committed!
                self.recompute_state(now_ms, has_more_pending);
                self.bump_wake();
            }
            UploadOutcome::RetryableError { http_status, error_code, retry_after_ms, latency_ms } => {
                self.cwnd = 1;
                self.record_latency(*latency_ms);
                if let Some(ra) = retry_after_ms {
                    let clamped = (*ra).clamp(MIN_RETRY_AFTER_MS, MAX_RETRY_AFTER_MS);
                    self.server_retry_not_before_ms =
                        self.server_retry_not_before_ms.max(now_ms.saturating_add(clamped as i64));
                }

                // Stale endpoint_epoch -> only release segments, never pollute new active endpoint!
                if fl.endpoint_epoch != self.endpoint_epoch {
                    self.recompute_state(now_ms, true);
                    self.bump_wake();
                    return;
                }

                // Same endpoint_epoch, already-counted failure_round -> deduplicated concurrent burst!
                if fl.failure_round < self.failure_round {
                    self.recompute_state(now_ms, true);
                    self.bump_wake();
                    return;
                }

                // Close this failure round so concurrent siblings in flight won't double-count!
                self.failure_round = self.failure_round.saturating_add(1);

                // Multi-endpoint automatic failover on real transport / timeout / 5xx errors ONLY
                // (never rotate on 429 rate-limit / explicit Retry-After, 401/403 auth, 413, 400,
                // or local client-side cancellations / simulated offline aborts).
                let is_local_abort = *http_status == Some(499)
                    || matches!(
                        error_code.as_deref(),
                        Some("SIMULATED_OFFLINE" | "CLIENT_CANCELLED" | "POOL_REJECTED")
                    );
                let is_endpoint_outage = !is_local_abort
                    && matches!(http_status, None | Some(408) | Some(500..=599));
                let mut fast_failover_probe = false;
                if is_endpoint_outage && retry_after_ms.is_none() && self.endpoints.len() > 1 {
                    if owned_probe {
                        // Primary is still unhealthy -> snap right back to last healthy fallback!
                        self.primary_probe_pending = false;
                        self.active_endpoint_idx = self
                            .last_healthy_fallback_idx
                            .min(self.endpoints.len().saturating_sub(1));
                        self.failed_over_at_ms = Some(now_ms);
                        self.endpoint_consecutive_failures = 0;
                        self.endpoint_epoch = self.endpoint_epoch.saturating_add(1);
                        self.failure_round = 0;
                        fast_failover_probe = true;
                    } else {
                        self.endpoint_consecutive_failures =
                            self.endpoint_consecutive_failures.saturating_add(1);
                        if self.endpoint_consecutive_failures >= ENDPOINT_FAILOVER_THRESHOLD {
                            let prev_idx = self.active_endpoint_idx;
                            self.active_endpoint_idx =
                                (self.active_endpoint_idx + 1) % self.endpoints.len();
                            self.endpoint_consecutive_failures = 0;
                            self.endpoint_epoch = self.endpoint_epoch.saturating_add(1);
                            self.failure_round = 0;
                            if prev_idx == 0 && self.active_endpoint_idx != 0 {
                                self.failed_over_at_ms = Some(now_ms);
                            }
                            let full_cycle_failures = (self.endpoints.len() as u32)
                                .saturating_mul(ENDPOINT_FAILOVER_THRESHOLD);
                            if self.consecutive_failures < full_cycle_failures {
                                fast_failover_probe = true;
                            }
                        }
                    }
                }

                self.enter_local_backoff(now_ms, rng);
                if fast_failover_probe && self.env.network != NetworkType::Offline {
                    self.local_backoff_until_ms =
                        now_ms.saturating_add(FAILOVER_FAST_PROBE_MS as i64);
                }
            }
            UploadOutcome::PayloadTooLarge { failed_body_len } => {
                self.install_learned_cap_413(*failed_body_len, now_ms);
                self.recompute_state(now_ms, true);
                self.bump_wake();
            }
            UploadOutcome::SchemaInvalid { .. } => {
                let tripped = if schema_cb_already_recorded {
                    self.is_schema_circuit_open()
                } else {
                    self.record_schema_outcome(true)
                };
                if tripped {
                    self.cwnd = 1;
                    self.enter_local_backoff(now_ms, rng);
                } else {
                    self.recompute_state(now_ms, has_more_pending);
                    self.bump_wake();
                }
            }
            UploadOutcome::AuthOrKeyExpired { error_code } => {
                self.cwnd = 1;
                // KEY_UNKNOWN cannot be fixed by refreshing bearer token -> enter bounded local backoff
                if error_code.as_deref() == Some("KEY_UNKNOWN") {
                    if fl.endpoint_epoch == self.endpoint_epoch
                        && fl.failure_round == self.failure_round
                    {
                        self.failure_round = self.failure_round.saturating_add(1);
                        self.enter_local_backoff(now_ms, rng);
                    } else {
                        self.recompute_state(now_ms, true);
                        self.bump_wake();
                    }
                    return;
                }

                // Deduplicate concurrent 401s sharing an outdated token_gen!
                if fl.auth_token_gen < current_auth_token_gen {
                    self.recompute_state(now_ms, true);
                    self.bump_wake();
                    return;
                }
                if self.last_auth_err_token_gen == Some(fl.auth_token_gen)
                    && self.auth_paused_for_gen == Some(fl.auth_token_gen)
                {
                    self.bump_wake();
                    return;
                }

                self.last_auth_err_token_gen = Some(fl.auth_token_gen);
                self.consecutive_auth_refreshes = self.consecutive_auth_refreshes.saturating_add(1);
                if self.consecutive_auth_refreshes > MAX_CONSECUTIVE_AUTH_REFRESH {
                    self.auth_paused_for_gen = None;
                    self.enter_local_backoff(now_ms, rng);
                } else {
                    self.auth_paused_for_gen = Some(fl.auth_token_gen);
                    self.state = SchedulerState::PausedAuth;
                    self.bump_wake();
                }
            }
        }
    }

    fn recompute_state(&mut self, now_ms: i64, has_more_pending: bool) {
        if self.env.network == NetworkType::Offline {
            self.state = SchedulerState::PausedOffline;
        } else if self.auth_paused_for_gen.is_some() {
            self.state = SchedulerState::PausedAuth;
        } else if now_ms < self.server_retry_not_before_ms.max(self.local_backoff_until_ms) {
            self.state = SchedulerState::Backoff;
        } else if !self.in_flight.is_empty() {
            self.state = SchedulerState::Uploading;
        } else if has_more_pending {
            self.state = SchedulerState::Waiting;
        } else {
            self.state = SchedulerState::Idle;
        }
    }

    pub fn is_schema_circuit_open(&self) -> bool {
        let err_count = self.recent_schema_outcomes.iter().filter(|&&b| b).count();
        err_count >= SCHEMA_CB_TRIP_THRESHOLD
    }

    /// Compute the next deterministic scheduling action and atomically reserve a slot
    /// when returning `SchedulerPlan::TryDispatch`.
    pub fn next_plan_and_reserve(
        &mut self,
        now_ms: i64,
        stats: &StorageStats,
        cfg: &RuntimeConfig,
    ) -> SchedulerPlan {
        let wg = self.wake_gen();

        if self.purging {
            return SchedulerPlan::Wait { delay_ms: 50, wake_gen: wg };
        }

        let min_active_rem = self.min_active_remaining_ms(now_ms);

        if self.env.network == NetworkType::Offline {
            self.state = SchedulerState::PausedOffline;
            return match min_active_rem {
                Some(rem) => SchedulerPlan::Wait { delay_ms: rem, wake_gen: wg },
                None => SchedulerPlan::Idle { wake_gen: wg },
            };
        }

        if self.auth_paused_for_gen.is_some() {
            self.state = SchedulerState::PausedAuth;
            return SchedulerPlan::RefreshAuth;
        }

        // Respect both server Retry-After AND local backoff
        let wait_until = self.server_retry_not_before_ms.max(self.local_backoff_until_ms);
        if now_ms < wait_until {
            let delay = (wait_until - now_ms) as u64;
            let delay_ms = min_active_rem.map_or(delay, |r| delay.min(r));
            return SchedulerPlan::Wait { delay_ms, wake_gen: wg };
        }

        // Check whether it is time to probe primary (index 0) after running on fallback
        if self.endpoints.len() > 1
            && self.active_endpoint_idx != 0
            && self.primary_probe_owner.is_none()
        {
            if let Some(failed_at) = self.failed_over_at_ms {
                if now_ms.saturating_sub(failed_at) >= PRIMARY_PROBE_INTERVAL_MS {
                    self.primary_probe_pending = true;
                }
            }
        }

        // If a primary probe is pending, stop filling fallback slots and wait for active slots to drain
        if self.primary_probe_pending && self.active_slot_count() > 0 {
            return SchedulerPlan::Wait {
                delay_ms: min_active_rem.unwrap_or(50),
                wake_gen: wg,
            };
        }

        // Dynamic concurrency cap (env_cap == 0 is strictly respected; never lifted to 1!)
        let env_cap = self.effective_max_concurrency(cfg);
        let p0 = stats.by_priority.first().copied().unwrap_or_default();
        let p1 = stats.by_priority.get(1).copied().unwrap_or_default();
        let p2 = stats.by_priority.get(2).copied().unwrap_or_default();
        let p3 = stats.by_priority.get(3).copied().unwrap_or_default();

        // Soak OPT #1: Wi-Fi/Ethernet cold-start warm-up when real backlog (>= 256 KiB and >= 2 Core segments) is waiting
        let core_unleased = p0
            .unleased_segments
            .saturating_add(p1.unleased_segments)
            .saturating_add(p2.unleased_segments);
        if self.cwnd == 1
            && env_cap >= 2
            && self.consecutive_failures == 0
            && core_unleased >= 2
            && stats.total_disk_bytes >= 256 * 1024
            && !self.env.low_power_mode
            && matches!(self.env.network, NetworkType::Wifi | NetworkType::Ethernet)
        {
            self.cwnd = 2;
        }

        let target_slots = if env_cap == 0 { 0 } else { self.cwnd.min(env_cap).max(1) };
        if self.active_slot_count() >= target_slots {
            return match min_active_rem {
                Some(rem) => SchedulerPlan::Wait { delay_ms: rem, wake_gen: wg },
                None => SchedulerPlan::Idle { wake_gen: wg },
            };
        }

        // Check dispatchable (unleased or active) data!
        let has_core_data = (p0.active_events > 0 || p0.unleased_segments > 0)
            || (p1.active_events > 0 || p1.unleased_segments > 0)
            || (p2.active_events > 0 || p2.unleased_segments > 0)
            || stats.pending_status_syncs > 0;
        let has_be_data = p3.active_events > 0 || p3.unleased_segments > 0;
        if !has_core_data && (!has_be_data || !self.is_best_effort_allowed_env(cfg)) {
            if let Some(rem) = min_active_rem {
                return SchedulerPlan::Wait { delay_ms: rem, wake_gen: wg };
            }
            if stats.leased_segments > 0 {
                return SchedulerPlan::Wait { delay_ms: 50, wake_gen: wg };
            }
            self.state = SchedulerState::Idle;
            self.critical_debounce_deadline_ms = None;
            if !has_core_data {
                self.background_flush_pending = false;
            }
            if !has_be_data {
                self.be_first_eligible_at_ms = None;
            }
            return SchedulerPlan::Idle { wake_gen: wg };
        }

        let mut core_eligible_bits = 0u8;
        let mut core_need_seal_first = false;
        let mut earliest_wait_ms: Option<u64> = None;

        // Check Critical (p0)
        if p0.active_events > 0 || p0.unleased_segments > 0 {
            let deadline = self.critical_debounce_deadline_ms.unwrap_or(now_ms);
            if self.background_flush_pending || now_ms >= deadline {
                core_eligible_bits |= 1 << 0;
                if p0.active_events > 0 {
                    core_need_seal_first = true;
                }
            } else {
                let d = (deadline - now_ms) as u64;
                earliest_wait_ms = Some(earliest_wait_ms.map_or(d, |cur| cur.min(d)));
            }
        }

        // Check Urgent (p1)
        if p1.active_events > 0 || p1.unleased_segments > 0 {
            let mult = if self.env.low_power_mode { 2 } else { 1 };
            let interval = cfg.urgent_interval_ms.saturating_mul(mult);
            let due_at = self.last_send_at_ms[1].saturating_add(interval as i64);
            let total_bytes = u64::from(p1.active_bytes).saturating_add(p1.unleased_bytes);
            let threshold_hit = p1.active_events >= cfg.urgent_count_threshold
                || total_bytes >= u64::from(cfg.urgent_bytes_threshold);
            if self.background_flush_pending || threshold_hit || now_ms >= due_at {
                core_eligible_bits |= 1 << 1;
                if p1.active_events > 0 {
                    core_need_seal_first = true;
                }
            } else {
                let d = (due_at - now_ms) as u64;
                earliest_wait_ms = Some(earliest_wait_ms.map_or(d, |cur| cur.min(d)));
            }
        }

        // Check Normal (p2)
        if p2.active_events > 0 || p2.unleased_segments > 0 {
            let wifi_blocked = cfg.wifi_only_normal
                && !matches!(self.env.network, NetworkType::Wifi | NetworkType::Ethernet);
            if !wifi_blocked {
                let mult = if self.env.low_power_mode { 4 } else { 1 };
                let interval = cfg.normal_interval_ms.saturating_mul(mult);
                let due_at = self.last_send_at_ms[2].saturating_add(interval as i64);
                let total_bytes = u64::from(p2.active_bytes).saturating_add(p2.unleased_bytes);
                let threshold_hit = p2.active_events >= cfg.normal_count_threshold
                    || total_bytes >= u64::from(cfg.normal_bytes_threshold);
                if self.background_flush_pending || threshold_hit || now_ms >= due_at {
                    core_eligible_bits |= 1 << 2;
                    if p2.active_events > 0 {
                        core_need_seal_first = true;
                    }
                } else {
                    let d = (due_at - now_ms) as u64;
                    earliest_wait_ms = Some(earliest_wait_ms.map_or(d, |cur| cur.min(d)));
                }
            }
        }

        if stats.pending_status_syncs > 0 {
            core_eligible_bits |= PriorityMask::CORE_ONLY.0;
        }

        // Evaluate BestEffort (p3) under STRICT YIELD + ANTI-STARVATION rules:
        // - Paused in Background / LowPowerMode / CellularSlow / Offline / kill_switch >= 1.
        // - Global BestEffort concurrency (reserved + in_flight + completing) strictly <= 1 slot,
        //   single batch <= 128 KiB.
        // - Core ALWAYS takes priority when core_eligible_bits != 0, EXCEPT:
        //   1) When Core is NOT under disk pressure (< 50% max_disk_bytes) and BE waited >=
        //      best_effort_max_starve_ms, grant BE 1 short slot so steady Critical/Urgent streams
        //      never starve BE into 25% sub-quota eviction.
        //   2) When core_eligible_bits == 0 and multi-slot headroom exists (leaving >= 1 slot free
        //      for Core whenever Core has pending data), let BE piggyback 1 spare slot!
        let mut be_ready = false;
        let mut be_starved = false;
        let mut be_need_seal_first = false;
        let core_disk_bytes = p0
            .sealed_bytes
            .saturating_add(p1.sealed_bytes)
            .saturating_add(p2.sealed_bytes);
        let core_under_pressure = core_disk_bytes >= cfg.max_disk_bytes / 2;
        let core_unleased_segs = p0
            .unleased_segments
            .saturating_add(p1.unleased_segments)
            .saturating_add(p2.unleased_segments);

        if has_be_data && self.is_best_effort_allowed_env(cfg) {
            let interval = cfg.best_effort_interval_ms;
            let due_at = self
                .last_send_at_ms
                .get(3)
                .copied()
                .unwrap_or(0)
                .saturating_add(interval as i64);
            let total_bytes = u64::from(p3.active_bytes).saturating_add(p3.unleased_bytes);
            let threshold_hit = p3.active_events >= cfg.best_effort_count_threshold
                || total_bytes >= u64::from(cfg.best_effort_bytes_threshold)
                || p3.unleased_segments >= 2;
            if threshold_hit || now_ms >= due_at {
                // Record first eligible timestamp (never reset by subsequent BE arrivals!)
                let first_el = *self.be_first_eligible_at_ms.get_or_insert(now_ms);
                be_ready = true;
                if p3.active_events > 0 {
                    be_need_seal_first = true;
                }
                if !core_under_pressure
                    && cfg.best_effort_max_starve_ms > 0
                    && now_ms.saturating_sub(first_el) >= cfg.best_effort_max_starve_ms as i64
                {
                    be_starved = true;
                }
            } else if core_eligible_bits == 0 {
                let d = (due_at - now_ms) as u64;
                earliest_wait_ms = Some(earliest_wait_ms.map_or(d, |cur| cur.min(d)));
            }
        } else if !has_be_data {
            self.be_first_eligible_at_ms = None;
        }

        // Choose domain: Core wins unless BE hit anti-starvation floor (while Core < 50% disk)
        // OR Core has no immediately eligible work and spare slot headroom exists.
        let dispatch_choice: Option<(DispatchDomain, u8, bool)> =
            if be_starved && self.active_best_effort_slots() == 0 {
                Some((
                    DispatchDomain::BestEffort,
                    PriorityMask::BEST_EFFORT_ONLY.0,
                    be_need_seal_first,
                ))
            } else if core_eligible_bits != 0 {
                Some((DispatchDomain::Core, core_eligible_bits, core_need_seal_first))
            } else if be_ready && !core_under_pressure && self.active_best_effort_slots() == 0 {
                // Cold-start `cwnd == 1`: allow 1 BE batch when no Core data is waiting;
                // under multi-slot (`target_slots >= 2`), allow 1 BE spare slot while keeping
                // >= 1 slot headroom for Core whenever Core has data.
                let slot_allowed = if !has_core_data {
                    true
                } else {
                    target_slots >= 2
                        && self.active_slot_count() + 1 < target_slots
                        && core_unleased_segs <= 2
                };
                if slot_allowed {
                    Some((
                        DispatchDomain::BestEffort,
                        PriorityMask::BEST_EFFORT_ONLY.0,
                        be_need_seal_first,
                    ))
                } else {
                    None
                }
            } else {
                None
            };

        if let Some((domain, eligible_bits, need_seal_first)) = dispatch_choice {
            let (mut budget, timeout_ms) =
                self.adaptive_budget_with_backlog(cfg, now_ms, stats.total_disk_bytes);
            if domain == DispatchDomain::BestEffort {
                // Elastic BE wire cap: 128 KiB whenever Core has any data; up to 256 KiB on clean
                // Foreground Wi-Fi/Ethernet when Core is completely idle!
                let be_cap = if !has_core_data
                    && !self.env.low_power_mode
                    && self.env.lifecycle == AppLifecycle::Foreground
                    && matches!(self.env.network, NetworkType::Wifi | NetworkType::Ethernet)
                {
                    cfg.best_effort_max_envelope_bytes
                        .saturating_mul(2)
                        .min(cfg.max_envelope_bytes)
                } else {
                    cfg.best_effort_max_envelope_bytes
                };
                budget = budget.min(be_cap);
            }
            // Enforce total wire byte budget across concurrent slots
            if self.active_slot_count() > 0 {
                let used = self.total_committed_and_reserved_bytes();
                let rem_bytes = MAX_TOTAL_IN_FLIGHT_BYTES.saturating_sub(used);
                if rem_bytes < MIN_LEARNED_ENVELOPE_BYTES {
                    return SchedulerPlan::Wait {
                        delay_ms: min_active_rem.unwrap_or(50),
                        wake_gen: wg,
                    };
                }
                budget = budget.min(rem_bytes);
            }

            let is_primary_probe = self.primary_probe_pending;
            let (endpoint_idx, endpoint_url) = if is_primary_probe && !self.endpoints.is_empty() {
                (0usize, self.endpoints.first().cloned().unwrap_or_default())
            } else {
                (self.active_endpoint_idx, self.active_endpoint())
            };

            let res_id = self.next_res_id;
            self.next_res_id = self.next_res_id.saturating_add(1);
            let lease_ttl_ms = u64::from(timeout_ms).saturating_add(15_000);
            let expires_at_ms = now_ms.saturating_add(lease_ttl_ms as i64);

            if is_primary_probe {
                self.primary_probe_pending = false;
                self.primary_probe_owner = Some(PrimaryProbeOwner::Reservation(res_id));
            }

            let max_segments = if self.force_single_segment_next {
                self.force_single_segment_next = false;
                Some(1)
            } else {
                None
            };

            self.reservations.insert(
                res_id,
                DispatchReservation {
                    res_id,
                    purge_epoch: self.purge_epoch,
                    domain,
                    reserved_bytes: budget,
                    endpoint_url: endpoint_url.clone(),
                    endpoint_idx,
                    endpoint_epoch: self.endpoint_epoch,
                    failure_round: self.failure_round,
                    is_primary_probe,
                    expires_at_ms,
                },
            );

            return SchedulerPlan::TryDispatch {
                res_id,
                purge_epoch: self.purge_epoch,
                domain,
                eligible: PriorityMask(eligible_bits),
                max_envelope_bytes: budget,
                timeout_ms,
                background_safe: domain == DispatchDomain::Core
                    && (self.background_flush_pending
                        || matches!(
                            self.env.lifecycle,
                            AppLifecycle::Background | AppLifecycle::Terminating
                        )),
                need_seal_first,
                max_segments,
                endpoint_url,
                endpoint_idx,
                endpoint_epoch: self.endpoint_epoch,
                failure_round: self.failure_round,
                is_primary_probe,
            };
        }

        let combined_wait = match (earliest_wait_ms, min_active_rem) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (Some(a), None) => Some(a),
            (None, Some(b)) => Some(b),
            (None, None) => None,
        };

        match combined_wait {
            Some(delay_ms) => {
                if self.in_flight.is_empty() {
                    self.state = SchedulerState::Waiting;
                }
                SchedulerPlan::Wait { delay_ms, wake_gen: wg }
            }
            None => {
                self.state = SchedulerState::Idle;
                SchedulerPlan::Idle { wake_gen: wg }
            }
        }
    }
}
