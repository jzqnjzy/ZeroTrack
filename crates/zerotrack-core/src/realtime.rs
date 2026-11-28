//! Bounded Wait-Free Realtime Logging Ring (`Priority::BestEffort`) for RTC / hard-realtime threads.
//!
//! Design invariants (v1.4, incorporating Codex P0-2..P0-5, P1-1, P1-10, P1-11, P2-1, P2-2):
//! - **Zero mutexes, zero heap allocations, zero syscalls** on the producer hot path (`try_push_*`).
//! - **64-bit monotonic ticket sequence (`AtomicU64`)** eliminates 32-bit wrap-around ABA even on
//!   32-bit ARMv7 (`armeabi-v7a`) targets (`> 11.7M years` at 50k eps).
//! - **Disjoint per-slot `UnsafeCell<u8>` raw pointer access** (never constructs `&mut [u8]` over
//!   the full slab); all fallible checks execute BEFORE claiming a slot via CAS; only infallible
//!   copies run between CAS win and `seq.store(pos + 1, Release)`.
//! - **Single atomic 64-bit `control_word`** packs `(open_and_consent: bit 0, session_epoch: bits 1..63)`
//!   so producer reads `(allowed, session_epoch)` atomically with zero consent/epoch race.
//! - **Decoupled `RealtimeProducerState`**: external C/Swift/Kotlin `ZtRealtimeProducerHandle`
//!   holds `Arc<RealtimeProducerState>` without retaining `ZeroTrackCore`, eliminating owner/drain
//!   drop cycles and returning `RealtimePushStatus::Closed` safely after shutdown.

use std::cell::UnsafeCell;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::Arc;

use arc_swap::ArcSwap;
use zerotrack_proto::{fnv1a_32, TableId, MAX_TABLE_NAME_LEN};

pub const DEFAULT_REALTIME_RING_SLOTS: usize = 1024; // 2^10
pub const DEFAULT_REALTIME_MAX_PAYLOAD_BYTES: usize = 4096; // 4 KiB -> 1024 * 4 KiB = 4.00 MiB
pub const MIN_REALTIME_RING_SLOTS: usize = 64;
pub const MAX_REALTIME_RING_SLOTS: usize = 16_384;
pub const MIN_REALTIME_PAYLOAD_BYTES: usize = 256;
pub const MAX_REALTIME_PAYLOAD_BYTES: usize = 16 * 1024;
/// Hard ceiling on total pre-allocated payload slab RAM (`ring_slots * max_payload_bytes <= 16 MiB`).
pub const MAX_REALTIME_SLAB_BYTES: usize = 16 * 1024 * 1024;
pub const DEFAULT_REALTIME_MAX_CAS_RETRIES: u32 = 8;
pub const DEFAULT_REALTIME_DRAIN_BATCH: usize = 128;
pub const MAX_REALTIME_REGISTERED_TABLES: usize = 128;
pub const MAX_REALTIME_TABLE_DICT_BYTES: usize = 8 * 1024;
pub const REALTIME_DROP_SUMMARY_TABLE: &str = "_zt_realtime_drop_summary";

const CONTROL_OPEN_CONSENT_BIT: u64 = 1;
const CONTROL_EPOCH_SHIFT: u32 = 1;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RealtimeConfig {
    /// Opt-in flag (default `false`: zero extra RAM and zero background drain thread when disabled).
    pub enabled: bool,
    /// Power-of-two slot count across all lanes (default `1024`).
    pub ring_slots: usize,
    /// Max payload bytes per realtime event (default `4096` = 4 KiB).
    pub max_payload_bytes: usize,
    /// Number of independent ring lanes (`1` = shared MPSC, `2..=4` = isolated audio/video/net lanes).
    pub lane_count: usize,
    /// Pre-touch metadata & payload pages at startup to avoid first-write page faults on RTC threads.
    pub prefault_pages: bool,
    /// Bounded CAS retry cap per `try_push` (default `8`, range `1..=32`).
    pub max_cas_retries: u32,
    /// Max events drained per wake cycle (default `128`).
    pub drain_batch_size: usize,
    /// Drain poll interval when ring had data or `HeadNotReady` (default `10 ms`).
    pub drain_active_interval_ms: u64,
    /// Drain poll interval when ring is empty (default `50 ms`).
    pub drain_idle_interval_ms: u64,
    /// Background token-bucket rate cap: events/sec (`0` = unlimited, default `2000`).
    pub max_events_per_sec: u32,
    /// Background token-bucket rate cap: plaintext bytes/sec (`0` = unlimited, default `1 MiB/s`).
    pub max_bytes_per_sec: u32,
    /// Drop summary emission interval (`0` = disabled, default `10_000 ms`).
    pub drop_summary_interval_ms: u64,
}

impl Default for RealtimeConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            ring_slots: DEFAULT_REALTIME_RING_SLOTS,
            max_payload_bytes: DEFAULT_REALTIME_MAX_PAYLOAD_BYTES,
            lane_count: 1,
            prefault_pages: true,
            max_cas_retries: DEFAULT_REALTIME_MAX_CAS_RETRIES,
            drain_batch_size: DEFAULT_REALTIME_DRAIN_BATCH,
            drain_active_interval_ms: 10,
            drain_idle_interval_ms: 50,
            max_events_per_sec: 2_000,
            max_bytes_per_sec: 1024 * 1024,
            drop_summary_interval_ms: 10_000,
        }
    }
}

impl RealtimeConfig {
    /// P2-1 checked arithmetic budget validation.
    pub fn validate(&self) -> Result<(), &'static str> {
        if !self.enabled {
            return Ok(());
        }
        if !(1..=4).contains(&self.lane_count) || !self.lane_count.is_power_of_two() {
            return Err("realtime lane_count must be 1, 2, or 4");
        }
        if !(MIN_REALTIME_RING_SLOTS..=MAX_REALTIME_RING_SLOTS).contains(&self.ring_slots)
            || !self.ring_slots.is_power_of_two()
        {
            return Err("realtime ring_slots must be a power of two in 64..=16384");
        }
        let per_lane_slots = self.ring_slots / self.lane_count;
        if per_lane_slots < 16 || !per_lane_slots.is_power_of_two() {
            return Err("realtime slots per lane must be a power of two >= 16");
        }
        if !(MIN_REALTIME_PAYLOAD_BYTES..=MAX_REALTIME_PAYLOAD_BYTES)
            .contains(&self.max_payload_bytes)
        {
            return Err("realtime max_payload_bytes must be in 256..=16384");
        }
        let total_slab = self
            .ring_slots
            .checked_mul(self.max_payload_bytes)
            .ok_or("realtime slab byte size overflow")?;
        if total_slab > MAX_REALTIME_SLAB_BYTES {
            return Err("realtime total payload slab exceeds 16 MiB hard cap");
        }
        if !(1..=32).contains(&self.max_cas_retries) {
            return Err("realtime max_cas_retries must be in 1..=32");
        }
        if self.drain_batch_size == 0 || self.drain_batch_size > self.ring_slots {
            return Err("realtime drain_batch_size must be in 1..=ring_slots");
        }
        if self.drain_active_interval_ms < 1
            || self.drain_idle_interval_ms < self.drain_active_interval_ms
        {
            return Err("invalid realtime drain intervals");
        }
        // P2-1: If byte rate limiting is enabled, 1-second burst must be >= max_payload_bytes
        // so valid max-size realtime events are never permanently starved!
        if self.max_bytes_per_sec > 0 && (self.max_bytes_per_sec as usize) < self.max_payload_bytes
        {
            return Err("realtime max_bytes_per_sec must be 0 or >= max_payload_bytes");
        }
        Ok(())
    }
}

/// Synchronous producer return codes (P1-11: strictly separated from async drain outcomes!).
#[repr(i32)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RealtimePushStatus {
    Enqueued = 0,
    DroppedRingFull = 1,
    DroppedOversize = 2,
    DroppedContended = 3,
    DroppedConsentDisabled = 4,
    DroppedInvalidArg = 5,
    Closed = 6,
    NotEnabled = 7,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RealtimeStatsSnapshot {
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

#[derive(Default)]
pub(crate) struct RealtimeAtomicStats {
    pub enqueued: AtomicU64,
    pub drained_committed: AtomicU64,
    pub dropped_ring_full: AtomicU64,
    pub dropped_oversize: AtomicU64,
    pub dropped_contended: AtomicU64,
    pub dropped_consent_disabled: AtomicU64,
    pub dropped_closed: AtomicU64,
    pub dropped_invalid_arg: AtomicU64,
    pub dropped_rate_limited: AtomicU64,
    pub dropped_filtered: AtomicU64,
    pub dropped_store_err: AtomicU64,
    /// Updated ONLY by the single background consumer to eliminate producer cache-line contention (P2-1).
    pub high_watermark: AtomicU32,
}

impl RealtimeAtomicStats {
    pub fn snapshot(&self, ring_capacity: u32) -> RealtimeStatsSnapshot {
        RealtimeStatsSnapshot {
            enqueued: self.enqueued.load(Ordering::Relaxed),
            drained_committed: self.drained_committed.load(Ordering::Relaxed),
            dropped_ring_full: self.dropped_ring_full.load(Ordering::Relaxed),
            dropped_oversize: self.dropped_oversize.load(Ordering::Relaxed),
            dropped_contended: self.dropped_contended.load(Ordering::Relaxed),
            dropped_consent_disabled: self.dropped_consent_disabled.load(Ordering::Relaxed),
            dropped_closed: self.dropped_closed.load(Ordering::Relaxed),
            dropped_invalid_arg: self.dropped_invalid_arg.load(Ordering::Relaxed),
            dropped_rate_limited: self.dropped_rate_limited.load(Ordering::Relaxed),
            dropped_filtered: self.dropped_filtered.load(Ordering::Relaxed),
            dropped_store_err: self.dropped_store_err.load(Ordering::Relaxed),
            ring_capacity,
            high_watermark: self.high_watermark.load(Ordering::Relaxed),
        }
    }
}

#[repr(align(64))]
struct CachePadded<T>(T);

#[repr(align(64))]
struct SlotMeta {
    /// 64-bit Vyukov ticket sequence (P0-4):
    /// - Free for generation `pos`: `seq == pos`
    /// - Ready for consumer at `pos`: `seq == pos + 1`
    /// - Recycled after consumer copy: `seq == pos + capacity`
    seq: AtomicU64,
    timestamp_ms: UnsafeCell<i64>,
    session_epoch: UnsafeCell<u64>,
    table_id: UnsafeCell<u32>,
    table_name_len: UnsafeCell<u8>,
    payload_len: UnsafeCell<u16>,
    table_name: UnsafeCell<[u8; MAX_TABLE_NAME_LEN]>,
}

/// Private encapsulated storage holding per-slot metadata and contiguous payload slab.
///
/// # Safety Invariants (P0-5)
/// - Every slot `idx = (pos & mask)` has at most ONE active writer (the producer that won the
///   unique ticket `pos` via `head.compare_exchange_weak` while `slot.seq == pos`) OR ONE active
///   reader (the sole consumer when `slot.seq == tail + 1`), NEVER both simultaneously.
/// - All payload accesses use disjoint raw pointer offsets `[idx * max_payload .. +len]` from
///   `payload_slab.as_ptr()` and NEVER construct `&mut [u8]` over the full slab.
/// - Producer completes all fallible validation before winning CAS, performs only infallible
///   `ptr::copy_nonoverlapping` and scalar writes, then publishes with `Ordering::Release`.
/// - Consumer copies all slot fields and payload bytes into its own scratch buffer BEFORE
///   recycling the slot with `slot.seq.store(tail + capacity, Ordering::Release)`.
struct RingLane {
    capacity: u64,
    mask: usize,
    max_payload_bytes: usize,
    max_cas_retries: u32,
    head: CachePadded<AtomicU64>,
    tail: CachePadded<AtomicU64>,
    slots: Box<[SlotMeta]>,
    payload_slab: Box<[UnsafeCell<u8>]>,
}

// Safety: Disjoint slot ownership is strictly enforced by the Acquire/Release sequence protocol
// documented on `RingLane` above; `Sync` allows concurrent producers + single consumer.
unsafe impl Sync for RingLane {}
unsafe impl Send for RingLane {}

pub(crate) struct OwnedRealtimeItem {
    pub timestamp_ms: i64,
    pub session_epoch: u64,
    pub table_id: TableId,
    /// `None` means pre-registered `table_id` (resolve from `RealtimeTableRegistry`).
    pub inline_table_name: Option<String>,
    pub payload: Vec<u8>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PopStatus {
    Popped,
    Empty,
    /// Producer claimed `head` via CAS but was preempted before `Release` (P1-1: never steal!).
    HeadNotReady,
}

impl RingLane {
    fn new(capacity: usize, max_payload_bytes: usize, max_cas_retries: u32, prefault: bool) -> Self {
        let mut slots = Vec::with_capacity(capacity);
        for i in 0..capacity {
            slots.push(SlotMeta {
                seq: AtomicU64::new(i as u64),
                timestamp_ms: UnsafeCell::new(0),
                session_epoch: UnsafeCell::new(0),
                table_id: UnsafeCell::new(0),
                table_name_len: UnsafeCell::new(0),
                payload_len: UnsafeCell::new(0),
                table_name: UnsafeCell::new([0u8; MAX_TABLE_NAME_LEN]),
            });
        }
        let slab_len = capacity.saturating_mul(max_payload_bytes);
        let mut slab = Vec::with_capacity(slab_len);
        for _ in 0..slab_len {
            slab.push(UnsafeCell::new(0u8));
        }
        if prefault {
            // Touch one byte per 4 KiB page at initialization so RTC threads avoid minor page faults.
            let mut off = 0usize;
            while off < slab.len() {
                if let Some(cell) = slab.get(off) {
                    // Safety: exclusive ownership during `new()` before sharing `&self`.
                    unsafe {
                        *cell.get() = 0;
                    }
                }
                off = off.saturating_add(4096);
            }
        }
        Self {
            capacity: capacity as u64,
            mask: capacity.saturating_sub(1),
            max_payload_bytes,
            max_cas_retries,
            head: CachePadded(AtomicU64::new(0)),
            tail: CachePadded(AtomicU64::new(0)),
            slots: slots.into_boxed_slice(),
            payload_slab: slab.into_boxed_slice(),
        }
    }

    /// Bounded non-blocking push (`<= max_cas_retries` CAS attempts, zero heap alloc, zero syscall).
    fn try_push(
        &self,
        session_epoch: u64,
        table_id: TableId,
        inline_table_name: Option<&[u8]>,
        payload: &[u8],
        timestamp_ms: i64,
        stats: &RealtimeAtomicStats,
    ) -> RealtimePushStatus {
        // All fallible checks execute strictly BEFORE claiming a slot!
        if payload.len() > self.max_payload_bytes {
            stats.dropped_oversize.fetch_add(1, Ordering::Relaxed);
            return RealtimePushStatus::DroppedOversize;
        }
        let tname_len = match inline_table_name {
            Some(b) => {
                if b.is_empty() || b.len() > MAX_TABLE_NAME_LEN {
                    stats.dropped_invalid_arg.fetch_add(1, Ordering::Relaxed);
                    return RealtimePushStatus::DroppedInvalidArg;
                }
                b.len() as u8
            }
            None => 0u8,
        };

        let mut retries = 0u32;
        let mut pos = self.head.0.load(Ordering::Relaxed);
        loop {
            let idx = (pos as usize) & self.mask;
            let Some(slot) = self.slots.get(idx) else {
                stats.dropped_invalid_arg.fetch_add(1, Ordering::Relaxed);
                return RealtimePushStatus::DroppedInvalidArg;
            };
            let seq = slot.seq.load(Ordering::Acquire);
            let diff = seq.wrapping_sub(pos) as i64;
            if diff == 0 {
                match self.head.0.compare_exchange_weak(
                    pos,
                    pos.wrapping_add(1),
                    Ordering::Relaxed,
                    Ordering::Relaxed,
                ) {
                    Ok(_) => {
                        // Exclusive slot ownership acquired; infallible copy into disjoint region!
                        let slab_offset = idx.saturating_mul(self.max_payload_bytes);
                        // Safety: `slot` and `payload_slab[slab_offset..slab_offset + payload.len()]`
                        // are exclusively owned by this producer until `slot.seq.store(Release)`.
                        unsafe {
                            *slot.timestamp_ms.get() = timestamp_ms;
                            *slot.session_epoch.get() = session_epoch;
                            *slot.table_id.get() = table_id;
                            *slot.table_name_len.get() = tname_len;
                            *slot.payload_len.get() = payload.len() as u16;
                            if let Some(tb) = inline_table_name {
                                let dst_t = (*slot.table_name.get()).as_mut_ptr();
                                std::ptr::copy_nonoverlapping(tb.as_ptr(), dst_t, tb.len());
                            }
                            if !payload.is_empty() {
                                let dst_p = self.payload_slab.as_ptr().add(slab_offset) as *mut u8;
                                std::ptr::copy_nonoverlapping(
                                    payload.as_ptr(),
                                    dst_p,
                                    payload.len(),
                                );
                            }
                        }
                        slot.seq.store(pos.wrapping_add(1), Ordering::Release);
                        stats.enqueued.fetch_add(1, Ordering::Relaxed);
                        return RealtimePushStatus::Enqueued;
                    }
                    Err(actual) => pos = actual,
                }
            } else if diff < 0 {
                stats.dropped_ring_full.fetch_add(1, Ordering::Relaxed);
                return RealtimePushStatus::DroppedRingFull;
            } else {
                pos = self.head.0.load(Ordering::Relaxed);
            }
            retries = retries.saturating_add(1);
            if retries >= self.max_cas_retries {
                stats.dropped_contended.fetch_add(1, Ordering::Relaxed);
                return RealtimePushStatus::DroppedContended;
            }
        }
    }

    fn approx_depth(&self) -> u32 {
        let h = self.head.0.load(Ordering::Relaxed);
        let t = self.tail.0.load(Ordering::Relaxed);
        h.saturating_sub(t).min(self.capacity) as u32
    }

    /// Single-consumer pop into consumer-owned `out` buffer BEFORE releasing the slot.
    fn try_pop(&self, out: &mut Vec<OwnedRealtimeItem>) -> PopStatus {
        let pos = self.tail.0.load(Ordering::Relaxed);
        let idx = (pos as usize) & self.mask;
        let Some(slot) = self.slots.get(idx) else {
            return PopStatus::Empty;
        };
        let seq = slot.seq.load(Ordering::Acquire);
        let expected = pos.wrapping_add(1);
        if seq != expected {
            let h = self.head.0.load(Ordering::Relaxed);
            return if h == pos { PopStatus::Empty } else { PopStatus::HeadNotReady };
        }

        // Copy EVERYTHING into consumer-owned memory BEFORE recycling the slot!
        let item = unsafe {
            let timestamp_ms = *slot.timestamp_ms.get();
            let session_epoch = *slot.session_epoch.get();
            let table_id = *slot.table_id.get();
            let tname_len = (*slot.table_name_len.get() as usize).min(MAX_TABLE_NAME_LEN);
            let payload_len = (*slot.payload_len.get() as usize).min(self.max_payload_bytes);
            let inline_table_name = if tname_len > 0 {
                let src_t = (*slot.table_name.get()).as_ptr();
                let mut tbuf = vec![0u8; tname_len];
                std::ptr::copy_nonoverlapping(src_t, tbuf.as_mut_ptr(), tname_len);
                String::from_utf8(tbuf).ok()
            } else {
                None
            };
            let mut payload = vec![0u8; payload_len];
            if payload_len > 0 {
                let slab_offset = idx.saturating_mul(self.max_payload_bytes);
                let src_p = self.payload_slab.as_ptr().add(slab_offset) as *const u8;
                std::ptr::copy_nonoverlapping(src_p, payload.as_mut_ptr(), payload_len);
            }
            OwnedRealtimeItem {
                timestamp_ms,
                session_epoch,
                table_id,
                inline_table_name,
                payload,
            }
        };

        // Release slot back to producers strictly AFTER all reads have completed!
        self.tail.0.store(pos.wrapping_add(1), Ordering::Relaxed);
        slot.seq
            .store(pos.wrapping_add(self.capacity), Ordering::Release);
        out.push(item);
        PopStatus::Popped
    }
}

#[derive(Default, Clone)]
pub(crate) struct RealtimeTableRegistry {
    pub by_id: HashMap<TableId, String>,
    pub total_bytes: usize,
}

/// Decoupled shared state held by `ZeroTrackCore`, `drain_thread`, and external C/Swift/Kotlin
/// `ZtRealtimeProducerHandle`s (P0-2: never retains `ZeroTrackCore` so drop/join is acyclic!).
pub struct RealtimeProducerState {
    cfg: RealtimeConfig,
    /// Bit 0 = open_and_consent, bits 1..63 = session_epoch (P0-3 single atomic snapshot).
    control_word: CachePadded<AtomicU64>,
    /// Permanently set `true` when client closes or admission is closed before handle release.
    closed: AtomicBool,
    /// Optional remote kill switch level (`0=normal, 1=pause_upload, 2=drop_drain, 3=close_admission`).
    kill_switch: AtomicU32,
    lanes: Box<[RingLane]>,
    pub(crate) stats: RealtimeAtomicStats,
    pub(crate) tables: ArcSwap<RealtimeTableRegistry>,
}

impl RealtimeProducerState {
    pub(crate) fn new(cfg: RealtimeConfig, initial_epoch: u64, consent_open: bool) -> Result<Self, &'static str> {
        cfg.validate()?;
        let per_lane = cfg.ring_slots / cfg.lane_count;
        let mut lanes = Vec::with_capacity(cfg.lane_count);
        for _ in 0..cfg.lane_count {
            lanes.push(RingLane::new(
                per_lane,
                cfg.max_payload_bytes,
                cfg.max_cas_retries,
                cfg.prefault_pages,
            ));
        }
        let cw = Self::pack_control(initial_epoch, consent_open);
        Ok(Self {
            cfg,
            control_word: CachePadded(AtomicU64::new(cw)),
            closed: AtomicBool::new(false),
            kill_switch: AtomicU32::new(0),
            lanes: lanes.into_boxed_slice(),
            stats: RealtimeAtomicStats::default(),
            tables: ArcSwap::from_pointee(RealtimeTableRegistry::default()),
        })
    }

    #[inline]
    pub(crate) fn pack_control(epoch: u64, open_and_consent: bool) -> u64 {
        (epoch << CONTROL_EPOCH_SHIFT) | if open_and_consent { CONTROL_OPEN_CONSENT_BIT } else { 0 }
    }

    #[inline]
    pub(crate) fn unpack_control(word: u64) -> (u64, bool) {
        (word >> CONTROL_EPOCH_SHIFT, (word & CONTROL_OPEN_CONSENT_BIT) != 0)
    }

    pub(crate) fn set_control(&self, epoch: u64, open_and_consent: bool) {
        let word = Self::pack_control(epoch, open_and_consent);
        self.control_word.0.store(word, Ordering::Release);
    }

    pub fn close_admission(&self) {
        self.closed.store(true, Ordering::Release);
        // Clear bit 0 while preserving epoch
        let _ = self
            .control_word
            .0
            .fetch_and(!CONTROL_OPEN_CONSENT_BIT, Ordering::Release);
    }

    pub(crate) fn set_kill_switch(&self, level: u8) {
        self.kill_switch.store(u32::from(level), Ordering::Release);
    }

    pub(crate) fn kill_switch(&self) -> u8 {
        self.kill_switch.load(Ordering::Acquire) as u8
    }

    pub fn config(&self) -> &RealtimeConfig {
        &self.cfg
    }

    pub fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    /// Tier-1 hard-realtime push using a pre-registered `table_id` (zero UTF-8/FNV/table copy).
    /// `lane_hint`: selects isolated lane `lane_hint % lane_count` (e.g. 0=audio, 1=video, 2=net).
    /// `timestamp_ms`: Unix epoch ms supplied by caller, or `0` to let background drain stamp Unix ms.
    pub fn try_push_id(
        &self,
        table_id: TableId,
        payload: &[u8],
        timestamp_ms: i64,
        lane_hint: usize,
    ) -> RealtimePushStatus {
        if self.closed.load(Ordering::Acquire) || self.kill_switch.load(Ordering::Relaxed) >= 3 {
            self.stats.dropped_closed.fetch_add(1, Ordering::Relaxed);
            return RealtimePushStatus::Closed;
        }
        let (epoch, allowed) = Self::unpack_control(self.control_word.0.load(Ordering::Acquire));
        if !allowed {
            self.stats
                .dropped_consent_disabled
                .fetch_add(1, Ordering::Relaxed);
            return RealtimePushStatus::DroppedConsentDisabled;
        }
        let lane_idx = lane_hint % self.lanes.len();
        let Some(lane) = self.lanes.get(lane_idx) else {
            return RealtimePushStatus::NotEnabled;
        };
        lane.try_push(epoch, table_id, None, payload, timestamp_ms, &self.stats)
    }

    /// Non-blocking push with inline `table_name` UTF-8 bytes (no pre-registration required).
    pub fn try_push_named(
        &self,
        table_name: &str,
        payload: &[u8],
        timestamp_ms: i64,
        lane_hint: usize,
    ) -> RealtimePushStatus {
        if self.closed.load(Ordering::Acquire) || self.kill_switch.load(Ordering::Relaxed) >= 3 {
            self.stats.dropped_closed.fetch_add(1, Ordering::Relaxed);
            return RealtimePushStatus::Closed;
        }
        let (epoch, allowed) = Self::unpack_control(self.control_word.0.load(Ordering::Acquire));
        if !allowed {
            self.stats
                .dropped_consent_disabled
                .fetch_add(1, Ordering::Relaxed);
            return RealtimePushStatus::DroppedConsentDisabled;
        }
        let tb = table_name.as_bytes();
        if tb.is_empty() || tb.len() > MAX_TABLE_NAME_LEN {
            self.stats.dropped_invalid_arg.fetch_add(1, Ordering::Relaxed);
            return RealtimePushStatus::DroppedInvalidArg;
        }
        let table_id = fnv1a_32(tb);
        let lane_idx = lane_hint % self.lanes.len();
        let Some(lane) = self.lanes.get(lane_idx) else {
            return RealtimePushStatus::NotEnabled;
        };
        lane.try_push(epoch, table_id, Some(tb), payload, timestamp_ms, &self.stats)
    }

    pub fn stats_snapshot(&self) -> RealtimeStatsSnapshot {
        self.stats.snapshot(self.cfg.ring_slots as u32)
    }

    /// Single-consumer round-robin drain across all lanes, updating `high_watermark` on consumer side.
    pub(crate) fn drain_into(
        &self,
        out: &mut Vec<OwnedRealtimeItem>,
        max_items: usize,
        rr_cursor: &mut usize,
    ) -> (usize, bool) {
        let mut total_depth = 0u32;
        for lane in self.lanes.iter() {
            total_depth = total_depth.saturating_add(lane.approx_depth());
        }
        let prev_hwm = self.stats.high_watermark.load(Ordering::Relaxed);
        if total_depth > prev_hwm {
            self.stats.high_watermark.store(total_depth, Ordering::Relaxed);
        }

        let lane_count = self.lanes.len();
        let mut popped = 0usize;
        let mut saw_head_not_ready = false;
        let mut consecutive_non_pop = 0usize;

        while popped < max_items && consecutive_non_pop < lane_count {
            let idx = *rr_cursor % lane_count;
            *rr_cursor = rr_cursor.wrapping_add(1);
            if let Some(lane) = self.lanes.get(idx) {
                match lane.try_pop(out) {
                    PopStatus::Popped => {
                        popped = popped.saturating_add(1);
                        consecutive_non_pop = 0;
                    }
                    PopStatus::HeadNotReady => {
                        saw_head_not_ready = true;
                        consecutive_non_pop = consecutive_non_pop.saturating_add(1);
                    }
                    PopStatus::Empty => {
                        consecutive_non_pop = consecutive_non_pop.saturating_add(1);
                    }
                }
            } else {
                break;
            }
        }
        (popped, saw_head_not_ready)
    }
}

/// Owned handle returned to callers (Rust / C / Swift / Kotlin) for Tier-1 hard-realtime logging.
/// Holding this handle keeps `RealtimeProducerState` alive without preventing `ZeroTrackCore` drop.
#[derive(Clone)]
pub struct RealtimeProducerHandle {
    state: Arc<RealtimeProducerState>,
}

impl RealtimeProducerHandle {
    pub(crate) fn new(state: Arc<RealtimeProducerState>) -> Self {
        Self { state }
    }

    pub fn close_admission(&self) {
        self.state.close_admission();
    }

    pub fn try_push_id(
        &self,
        table_id: TableId,
        payload: &[u8],
        timestamp_ms: i64,
        lane_hint: usize,
    ) -> RealtimePushStatus {
        self.state
            .try_push_id(table_id, payload, timestamp_ms, lane_hint)
    }

    pub fn try_push_named(
        &self,
        table_name: &str,
        payload: &[u8],
        timestamp_ms: i64,
        lane_hint: usize,
    ) -> RealtimePushStatus {
        self.state
            .try_push_named(table_name, payload, timestamp_ms, lane_hint)
    }

    pub fn stats(&self) -> RealtimeStatsSnapshot {
        self.state.stats_snapshot()
    }
}

/// Dual-dimension token bucket (events/sec + bytes/sec) running exclusively on `drain_thread`.
pub(crate) struct RealtimeTokenBucket {
    max_eps: f64,
    max_bps: f64,
    ev_tokens: f64,
    byte_tokens: f64,
    last_refill_ms: i64,
}

impl RealtimeTokenBucket {
    pub fn new(max_events_per_sec: u32, max_bytes_per_sec: u32, now_ms: i64) -> Self {
        let max_eps = f64::from(max_events_per_sec);
        let max_bps = f64::from(max_bytes_per_sec);
        Self {
            max_eps,
            max_bps,
            ev_tokens: max_eps,
            byte_tokens: max_bps,
            last_refill_ms: now_ms,
        }
    }

    pub fn allow(&mut self, payload_bytes: usize, now_ms: i64) -> bool {
        if now_ms > self.last_refill_ms {
            let dt_sec = ((now_ms - self.last_refill_ms) as f64 / 1000.0).min(1.0);
            if self.max_eps > 0.0 {
                self.ev_tokens = (self.ev_tokens + dt_sec * self.max_eps).min(self.max_eps);
            }
            if self.max_bps > 0.0 {
                self.byte_tokens = (self.byte_tokens + dt_sec * self.max_bps).min(self.max_bps);
            }
            self.last_refill_ms = now_ms;
        }
        let need_bytes = payload_bytes.max(1) as f64;
        if self.max_eps > 0.0 && self.ev_tokens < 1.0 {
            return false;
        }
        if self.max_bps > 0.0 && self.byte_tokens < need_bytes {
            return false;
        }
        if self.max_eps > 0.0 {
            self.ev_tokens -= 1.0;
        }
        if self.max_bps > 0.0 {
            self.byte_tokens -= need_bytes;
        }
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::thread;

    #[test]
    fn ring_config_rejects_oversized_slab_and_starving_byte_bucket() {
        let bad_slab = RealtimeConfig {
            enabled: true,
            ring_slots: 16_384,
            max_payload_bytes: 16 * 1024, // 256 MiB > 16 MiB hard cap
            ..RealtimeConfig::default()
        };
        assert!(bad_slab.validate().is_err());

        let bad_bucket = RealtimeConfig {
            enabled: true,
            max_payload_bytes: 4096,
            max_bytes_per_sec: 2048, // < 4096!
            ..RealtimeConfig::default()
        };
        assert!(bad_bucket.validate().is_err());

        let ok_default = RealtimeConfig { enabled: true, ..RealtimeConfig::default() };
        assert!(ok_default.validate().is_ok());
    }

    #[test]
    fn ring_8_producers_waitfree_correctness_and_oversize_full_drops() {
        let cfg = RealtimeConfig {
            enabled: true,
            ring_slots: 256,
            max_payload_bytes: 4096,
            lane_count: 1,
            prefault_pages: true,
            ..RealtimeConfig::default()
        };
        let state = Arc::new(RealtimeProducerState::new(cfg, 1, true).unwrap_or_else(|e| panic!("{e}")));

        // Oversize 4097 B rejected immediately
        let oversize = vec![0xAAu8; 4097];
        assert_eq!(
            state.try_push_id(123, &oversize, 1000, 0),
            RealtimePushStatus::DroppedOversize
        );

        // Fill all 256 slots without draining -> 257th immediately returns DroppedRingFull
        for i in 0..256u32 {
            let p = i.to_le_bytes();
            assert_eq!(state.try_push_id(77, &p, 1000 + i64::from(i), 0), RealtimePushStatus::Enqueued);
        }
        assert_eq!(
            state.try_push_id(77, b"overflow", 2000, 0),
            RealtimePushStatus::DroppedRingFull
        );

        // Drain all 256 and verify exact payload integrity
        let mut out = Vec::new();
        let mut rr = 0usize;
        let (popped, hnr) = state.drain_into(&mut out, 300, &mut rr);
        assert_eq!(popped, 256);
        assert!(!hnr);
        for (i, item) in out.iter().enumerate() {
            assert_eq!(item.table_id, 77);
            assert_eq!(item.payload.as_slice(), &(i as u32).to_le_bytes());
        }

        // 8-thread concurrent producer stress + 1 consumer
        let done = Arc::new(AtomicBool::new(false));
        let mut handles = Vec::new();
        for tid in 0..8u32 {
            let st = Arc::clone(&state);
            handles.push(thread::spawn(move || {
                let mut ok = 0u64;
                for seq in 0..5_000u32 {
                    let mut buf = [0u8; 16];
                    buf[0..4].copy_from_slice(&tid.to_le_bytes());
                    buf[4..8].copy_from_slice(&seq.to_le_bytes());
                    buf[8..16].copy_from_slice(&0xDEAD_BEEF_CAFE_BABEu64.to_le_bytes());
                    if st.try_push_id(99, &buf, 5000, tid as usize) == RealtimePushStatus::Enqueued {
                        ok += 1;
                    }
                }
                ok
            }));
        }

        let st_c = Arc::clone(&state);
        let done_c = Arc::clone(&done);
        let consumer = thread::spawn(move || {
            let mut total = 0u64;
            let mut rr_c = 0usize;
            let mut scratch = Vec::with_capacity(128);
            loop {
                scratch.clear();
                let (n, _) = st_c.drain_into(&mut scratch, 128, &mut rr_c);
                for it in &scratch {
                    assert_eq!(it.payload.len(), 16);
                    assert_eq!(it.payload.get(8..16), Some(&0xDEAD_BEEF_CAFE_BABEu64.to_le_bytes()[..]));
                }
                total += n as u64;
                if n == 0 && done_c.load(Ordering::Acquire) {
                    // Final drain pass
                    scratch.clear();
                    let (n2, _) = st_c.drain_into(&mut scratch, 256, &mut rr_c);
                    total += n2 as u64;
                    if n2 == 0 {
                        break;
                    }
                } else if n == 0 {
                    thread::yield_now();
                }
            }
            total
        });

        let mut total_enqueued = 0u64;
        for h in handles {
            total_enqueued += h.join().unwrap_or(0);
        }
        done.store(true, Ordering::Release);
        let total_popped = consumer.join().unwrap_or(0);
        assert_eq!(total_enqueued, total_popped);

        // Close admission -> returns Closed safely
        state.close_admission();
        assert_eq!(state.try_push_id(99, b"after_close", 9000, 0), RealtimePushStatus::Closed);
    }
}
