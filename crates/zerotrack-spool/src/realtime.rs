use std::cell::UnsafeCell;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicU8, AtomicUsize, Ordering};
use std::sync::Arc;

use crate::frame::{MAX_PAYLOAD_LEN, MAX_USER_ID_LEN};

const SLOT_EMPTY: u8 = 0;
const SLOT_WRITING: u8 = 1;
const SLOT_READY: u8 = 2;
const SLOT_READING: u8 = 3;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum RealtimePushStatus {
    Enqueued = 0,
    DroppedRingFull = 1,
    DroppedOversize = 2,
    DroppedContended = 3,
    DroppedInvalidArg = 4,
    Closed = 5,
}

#[derive(Debug, Clone)]
pub struct RealtimeConfig {
    pub enabled: bool,
    pub lane_count: u8,
    pub ring_slots_per_lane: usize,
    pub max_payload_bytes: usize,
    pub max_cas_retries: u8,
    pub drain_batch_size: usize,
    pub drain_interval_ms: u64,
    pub drop_summary_interval_ms: u64,
}

impl Default for RealtimeConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            lane_count: 2,
            ring_slots_per_lane: 1024,
            max_payload_bytes: 4096,
            max_cas_retries: 8,
            drain_batch_size: 256,
            drain_interval_ms: 10,
            drop_summary_interval_ms: 10_000,
        }
    }
}

#[derive(Debug, Clone, Copy, Default)]
pub struct RealtimeStats {
    pub enqueued: u64,
    pub drained_committed: u64,
    pub dropped_ring_full: u64,
    pub dropped_oversize: u64,
    pub dropped_contended: u64,
    pub dropped_invalid_arg: u64,
    pub dropped_closed: u64,
    pub dropped_store_err: u64,
}

#[derive(Debug, Clone)]
pub struct DrainedRealtimeEvent {
    pub table_id: u32,
    pub event_time_ms: i64,
    pub user_id: String,
    pub payload: Vec<u8>,
}

struct SlotInner {
    table_id: u32,
    event_time_ms: i64,
    user_id_len: u16,
    payload_len: u32,
    user_id: [u8; MAX_USER_ID_LEN],
    payload: Vec<u8>,
}

struct Slot {
    state: AtomicU8,
    inner: UnsafeCell<SlotInner>,
}

// SAFETY: Access to `inner` is exclusively synchronized by atomic state transitions
// `EMPTY -> WRITING -> READY -> READING -> EMPTY` with Acquire/Release ordering.
unsafe impl Sync for Slot {}

struct Lane {
    slots: Vec<Slot>,
    mask: usize,
    head: AtomicUsize,
    tail: AtomicUsize,
}

impl Lane {
    fn new(ring_slots: usize, max_payload_bytes: usize) -> Self {
        let cap = ring_slots.next_power_of_two().clamp(16, 65_536);
        let mut slots = Vec::with_capacity(cap);
        for _ in 0..cap {
            slots.push(Slot {
                state: AtomicU8::new(SLOT_EMPTY),
                inner: UnsafeCell::new(SlotInner {
                    table_id: 0,
                    event_time_ms: 0,
                    user_id_len: 0,
                    payload_len: 0,
                    user_id: [0u8; MAX_USER_ID_LEN],
                    payload: vec![0u8; max_payload_bytes],
                }),
            });
        }
        Self {
            slots,
            mask: cap - 1,
            head: AtomicUsize::new(0),
            tail: AtomicUsize::new(0),
        }
    }

    fn try_push(
        &self,
        table_id: u32,
        user_id: &str,
        payload: &[u8],
        event_time_ms: i64,
        max_cas_retries: u8,
    ) -> RealtimePushStatus {
        let mut retries = 0u8;
        loop {
            let tail = self.tail.load(Ordering::Relaxed);
            let head = self.head.load(Ordering::Acquire);
            if tail.wrapping_sub(head) >= self.slots.len() {
                return RealtimePushStatus::DroppedRingFull;
            }
            match self.tail.compare_exchange_weak(
                tail,
                tail.wrapping_add(1),
                Ordering::AcqRel,
                Ordering::Relaxed,
            ) {
                Ok(_) => {
                    let idx = tail & self.mask;
                    let Some(slot) = self.slots.get(idx) else {
                        return RealtimePushStatus::DroppedContended;
                    };
                    if slot
                        .state
                        .compare_exchange(
                            SLOT_EMPTY,
                            SLOT_WRITING,
                            Ordering::Acquire,
                            Ordering::Relaxed,
                        )
                        .is_err()
                    {
                        return RealtimePushStatus::DroppedRingFull;
                    }
                    // SAFETY: We own the exclusive `SLOT_WRITING` transition for this slot.
                    unsafe {
                        let inner = &mut *slot.inner.get();
                        inner.table_id = table_id;
                        inner.event_time_ms = event_time_ms;
                        let u_bytes = user_id.as_bytes();
                        let u_len = u_bytes.len().min(MAX_USER_ID_LEN);
                        inner.user_id_len = u_len as u16;
                        if let Some(dst) = inner.user_id.get_mut(0..u_len) {
                            if let Some(src) = u_bytes.get(0..u_len) {
                                dst.copy_from_slice(src);
                            }
                        }
                        let p_len = payload.len();
                        inner.payload_len = p_len as u32;
                        if let Some(dst) = inner.payload.get_mut(0..p_len) {
                            dst.copy_from_slice(payload);
                        }
                    }
                    slot.state.store(SLOT_READY, Ordering::Release);
                    return RealtimePushStatus::Enqueued;
                }
                Err(_) => {
                    retries = retries.saturating_add(1);
                    if retries >= max_cas_retries {
                        return RealtimePushStatus::DroppedContended;
                    }
                    std::hint::spin_loop();
                }
            }
        }
    }

    fn drain_into(&self, out: &mut Vec<DrainedRealtimeEvent>, max_items: usize) -> usize {
        let mut drained = 0usize;
        while drained < max_items {
            let head = self.head.load(Ordering::Relaxed);
            let tail = self.tail.load(Ordering::Acquire);
            if head == tail {
                break;
            }
            let idx = head & self.mask;
            let Some(slot) = self.slots.get(idx) else {
                break;
            };
            if slot
                .state
                .compare_exchange(
                    SLOT_READY,
                    SLOT_READING,
                    Ordering::Acquire,
                    Ordering::Relaxed,
                )
                .is_err()
            {
                // Producer is still finishing `SLOT_WRITING`; stop here and drain on next tick.
                break;
            }
            // SAFETY: Exclusive `SLOT_READING` ownership.
            let ev = unsafe {
                let inner = &*slot.inner.get();
                let u_len = (inner.user_id_len as usize).min(MAX_USER_ID_LEN);
                let u_str = inner
                    .user_id
                    .get(0..u_len)
                    .and_then(|b| std::str::from_utf8(b).ok())
                    .unwrap_or("")
                    .to_string();
                let p_len = (inner.payload_len as usize).min(inner.payload.len());
                let payload = inner
                    .payload
                    .get(0..p_len)
                    .map(|b| b.to_vec())
                    .unwrap_or_default();
                DrainedRealtimeEvent {
                    table_id: inner.table_id,
                    event_time_ms: inner.event_time_ms,
                    user_id: u_str,
                    payload,
                }
            };
            slot.state.store(SLOT_EMPTY, Ordering::Release);
            self.head.store(head.wrapping_add(1), Ordering::Release);
            out.push(ev);
            drained += 1;
        }
        drained
    }
}

pub(crate) struct RealtimeRingShared {
    lanes: Vec<Lane>,
    max_payload_bytes: usize,
    max_cas_retries: u8,
    closed: AtomicBool,
    active_producers: AtomicU32,
    enqueued: AtomicU64,
    drained_committed: AtomicU64,
    dropped_ring_full: AtomicU64,
    dropped_oversize: AtomicU64,
    dropped_contended: AtomicU64,
    dropped_invalid_arg: AtomicU64,
    dropped_closed: AtomicU64,
    dropped_store_err: AtomicU64,
}

impl RealtimeRingShared {
    pub(crate) fn new(cfg: &RealtimeConfig) -> Self {
        let n_lanes = cfg.lane_count.clamp(1, 4) as usize;
        let max_payload = cfg.max_payload_bytes.clamp(64, MAX_PAYLOAD_LEN);
        let lanes = (0..n_lanes)
            .map(|_| Lane::new(cfg.ring_slots_per_lane, max_payload))
            .collect();
        Self {
            lanes,
            max_payload_bytes: max_payload,
            max_cas_retries: cfg.max_cas_retries.clamp(1, 32),
            closed: AtomicBool::new(false),
            active_producers: AtomicU32::new(0),
            enqueued: AtomicU64::new(0),
            drained_committed: AtomicU64::new(0),
            dropped_ring_full: AtomicU64::new(0),
            dropped_oversize: AtomicU64::new(0),
            dropped_contended: AtomicU64::new(0),
            dropped_invalid_arg: AtomicU64::new(0),
            dropped_closed: AtomicU64::new(0),
            dropped_store_err: AtomicU64::new(0),
        }
    }

    pub(crate) fn close_admission(&self) {
        self.closed.store(true, Ordering::Release);
    }

    pub(crate) fn active_producers(&self) -> u32 {
        self.active_producers.load(Ordering::Acquire)
    }

    pub(crate) fn drain_batch(&self, out: &mut Vec<DrainedRealtimeEvent>, max_items: usize) -> usize {
        let mut total = 0usize;
        for lane in &self.lanes {
            if total >= max_items {
                break;
            }
            total += lane.drain_into(out, max_items - total);
        }
        total
    }

    pub(crate) fn record_committed(&self, n: u64) {
        self.drained_committed.fetch_add(n, Ordering::Relaxed);
    }

    pub(crate) fn record_store_err(&self, n: u64) {
        self.dropped_store_err.fetch_add(n, Ordering::Relaxed);
    }

    pub(crate) fn stats(&self) -> RealtimeStats {
        RealtimeStats {
            enqueued: self.enqueued.load(Ordering::Relaxed),
            drained_committed: self.drained_committed.load(Ordering::Relaxed),
            dropped_ring_full: self.dropped_ring_full.load(Ordering::Relaxed),
            dropped_oversize: self.dropped_oversize.load(Ordering::Relaxed),
            dropped_contended: self.dropped_contended.load(Ordering::Relaxed),
            dropped_invalid_arg: self.dropped_invalid_arg.load(Ordering::Relaxed),
            dropped_closed: self.dropped_closed.load(Ordering::Relaxed),
            dropped_store_err: self.dropped_store_err.load(Ordering::Relaxed),
        }
    }
}

/// Decoupled, lock-free Tier-1 producer handle for RTC audio/video forwarding threads.
/// Never allocates on the heap and never takes a mutex.
#[derive(Clone)]
pub struct RealtimeProducerHandle {
    pub(crate) shared: Arc<RealtimeRingShared>,
}

impl RealtimeProducerHandle {
    pub fn close_admission(&self) {
        self.shared.close_admission();
    }

    pub fn stats(&self) -> RealtimeStats {
        self.shared.stats()
    }

    /// Push a UTF-8 JSON/text payload into the lock-free multi-lane RingBuffer.
    /// Does NOT assign `event_seq` (preserving exact Core sequence conservation!).
    pub fn track_id(
        &self,
        table_id: u32,
        user_id: &str,
        payload: &[u8],
        event_time_ms: i64,
        lane_hint: usize,
    ) -> RealtimePushStatus {
        if self.shared.closed.load(Ordering::Acquire) {
            self.shared.dropped_closed.fetch_add(1, Ordering::Relaxed);
            return RealtimePushStatus::Closed;
        }
        if table_id == 0 || user_id.len() > MAX_USER_ID_LEN || std::str::from_utf8(payload).is_err()
        {
            self.shared
                .dropped_invalid_arg
                .fetch_add(1, Ordering::Relaxed);
            return RealtimePushStatus::DroppedInvalidArg;
        }
        if payload.len() > self.shared.max_payload_bytes {
            self.shared.dropped_oversize.fetch_add(1, Ordering::Relaxed);
            return RealtimePushStatus::DroppedOversize;
        }

        self.shared.active_producers.fetch_add(1, Ordering::AcqRel);
        let status = if self.shared.closed.load(Ordering::Acquire) {
            self.shared.dropped_closed.fetch_add(1, Ordering::Relaxed);
            RealtimePushStatus::Closed
        } else {
            let lane_idx = lane_hint % self.shared.lanes.len().max(1);
            match self.shared.lanes.get(lane_idx) {
                Some(lane) => {
                    let st = lane.try_push(
                        table_id,
                        user_id,
                        payload,
                        event_time_ms,
                        self.shared.max_cas_retries,
                    );
                    match st {
                        RealtimePushStatus::Enqueued => {
                            self.shared.enqueued.fetch_add(1, Ordering::Relaxed);
                        }
                        RealtimePushStatus::DroppedRingFull => {
                            self.shared
                                .dropped_ring_full
                                .fetch_add(1, Ordering::Relaxed);
                        }
                        RealtimePushStatus::DroppedContended => {
                            self.shared
                                .dropped_contended
                                .fetch_add(1, Ordering::Relaxed);
                        }
                        _ => {}
                    }
                    st
                }
                None => RealtimePushStatus::DroppedInvalidArg,
            }
        };
        self.shared.active_producers.fetch_sub(1, Ordering::Release);
        status
    }
}
