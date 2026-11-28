use std::sync::atomic::{AtomicI64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use parking_lot::Mutex;

pub trait Clock: Send + Sync {
    fn now_ms(&self) -> i64;
}

pub trait Rng: Send + Sync {
    fn next_u64(&self) -> u64;
    fn fill_bytes(&self, dst: &mut [u8]);
}

#[derive(Debug, Default)]
pub struct SystemClock;

impl Clock for SystemClock {
    fn now_ms(&self) -> i64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis() as i64)
            .unwrap_or(0)
    }
}

#[derive(Debug, Default)]
pub struct OsRng;

impl Rng for OsRng {
    fn next_u64(&self) -> u64 {
        let mut b = [0u8; 8];
        let _ = getrandom::getrandom(&mut b);
        u64::from_le_bytes(b)
    }

    fn fill_bytes(&self, dst: &mut [u8]) {
        let _ = getrandom::getrandom(dst);
    }
}

/// Deterministic virtual clock for simulation testing.
#[derive(Debug)]
pub struct MockClock {
    now: AtomicI64,
}

impl MockClock {
    pub fn new(initial_ms: i64) -> Self {
        Self { now: AtomicI64::new(initial_ms) }
    }

    pub fn advance_ms(&self, delta_ms: i64) {
        self.now.fetch_add(delta_ms, Ordering::SeqCst);
    }

    pub fn set_ms(&self, ts_ms: i64) {
        self.now.store(ts_ms, Ordering::SeqCst);
    }
}

impl Clock for MockClock {
    fn now_ms(&self) -> i64 {
        self.now.load(Ordering::SeqCst)
    }
}

/// Deterministic xorshift64* PRNG for simulation testing.
#[derive(Debug)]
pub struct SeededRng {
    state: Mutex<u64>,
}

impl SeededRng {
    pub fn new(seed: u64) -> Self {
        Self {
            state: Mutex::new(if seed == 0 { 0x9E37_79B9_7F4A_7C15 } else { seed }),
        }
    }
}

impl Rng for SeededRng {
    fn next_u64(&self) -> u64 {
        let mut s = self.state.lock();
        let mut x = *s;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        *s = x;
        x.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }

    fn fill_bytes(&self, dst: &mut [u8]) {
        let mut idx = 0usize;
        while idx < dst.len() {
            let bytes = self.next_u64().to_le_bytes();
            let take = (dst.len() - idx).min(8);
            if let (Some(d), Some(s)) = (dst.get_mut(idx..idx + take), bytes.get(..take)) {
                d.copy_from_slice(s);
            }
            idx += take;
        }
    }
}
