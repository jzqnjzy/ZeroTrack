use std::cell::Cell;
use std::collections::HashMap;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::os::fd::AsRawFd;
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicI32, AtomicU64, Ordering};
use std::sync::Arc;
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use memmap2::MmapMut;
use parking_lot::{Condvar, Mutex};
use thiserror::Error;

use crate::frame::{
    canonical_frame_len, encode_frame_into_slice, FrameError, FrameInput, Priority,
    FLAG_REALTIME_ORIGIN, MAX_TABLE_NAME_LEN,
};
use crate::meta::{
    atomic_write_file, current_hostname, hex_encode_16, load_or_create_host_install_id,
    now_utc_ms, random_uuid_v4, sanitize_name, sync_dir, BootMeta, BOOT_META_SCHEMA_VER,
};
use crate::realtime::{
    DrainedRealtimeEvent, RealtimeConfig, RealtimeProducerHandle, RealtimeRingShared, RealtimeStats,
};
use crate::spawn::{ensure_daemon_spawned, poke_notify_socket};

/// Active segment cap strictly below `zerotrack-proto` 1 MiB segment raw limit (P0-4).
pub const DEFAULT_SEGMENT_MAX_BYTES: usize = 512 * 1024;
pub const MAX_ALLOWED_SEGMENT_BYTES: usize = 900 * 1024;
const CRITICAL_SEAL_DEBOUNCE_MS: u64 = 10;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DurabilityMode {
    /// Process-crash / SIGKILL zero-loss within quota (OS Page Cache via mmap).
    Standard,
    /// Power-loss durable: calls `fdatasync(file)` & `fsync(dir)` before returning `Ok`.
    Durable,
}

#[derive(Debug, Clone)]
pub struct SpoolConfig {
    pub root_dir: PathBuf,
    pub service: String,
    pub app_id: String,
    pub process_tag: String,
    pub key_id: u16,
    pub default_endpoints: Vec<String>,
    pub durability: DurabilityMode,
    pub segment_max_bytes: usize,
    pub seal_interval_ms: u64,
    /// Pre-write soft disk quota for this service dir (SDK NEVER unlinks segments; P0-8).
    pub max_service_disk_bytes: u64,
    pub realtime: RealtimeConfig,
    /// Optional Auto-Spawn (single-UID unmanaged mode via `posix_spawn` + `zerotrack-launcher`).
    pub auto_spawn_daemon: bool,
    pub launcher_bin_path: PathBuf,
    pub daemon_bin_path: PathBuf,
    pub daemon_config_path: Option<PathBuf>,
    pub auto_exit_idle_secs: u64,
}

impl Default for SpoolConfig {
    fn default() -> Self {
        let uid = unsafe { libc::geteuid() };
        Self {
            root_dir: PathBuf::from(format!("/var/spool/zerotrack-{uid}")),
            service: "default-service".into(),
            app_id: "zerotrack-srv".into(),
            process_tag: "main".into(),
            key_id: 1,
            default_endpoints: Vec::new(),
            durability: DurabilityMode::Standard,
            segment_max_bytes: DEFAULT_SEGMENT_MAX_BYTES,
            seal_interval_ms: 500,
            max_service_disk_bytes: 2 * 1024 * 1024 * 1024,
            realtime: RealtimeConfig::default(),
            auto_spawn_daemon: false,
            launcher_bin_path: PathBuf::from("/usr/local/libexec/zerotrack-launcher"),
            daemon_bin_path: PathBuf::from("/usr/local/bin/zerotrack-daemon"),
            daemon_config_path: None,
            auto_exit_idle_secs: 600,
        }
    }
}

#[derive(Debug, Error)]
pub enum SpoolError {
    #[error("frame encoding error: {0}")]
    Frame(#[from] FrameError),
    #[error("I/O error: {0}")]
    Io(#[from] io::Error),
    #[error("spool handle inherited across fork() (owner pid={owner}, current pid={current}); call ZeroTrackSpool::init() in child")]
    ForkedProcess { owner: u32, current: u32 },
    #[error("spool is closed")]
    Closed,
    #[error("service spool quota exceeded ({used_bytes} >= {limit_bytes})")]
    QuotaExceeded { used_bytes: u64, limit_bytes: u64 },
    #[error("invalid argument: {0}")]
    InvalidArg(String),
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CloseReport {
    pub sealed_segments: usize,
    pub rt_drained: u64,
    pub rt_remaining_approx: bool,
    pub last_event_seq: u64,
    pub completed_within_timeout: bool,
    pub elapsed_ms: u64,
}

/// Pre-allocated, zero-syscall `mmap` active segment.
/// On Linux uses `posix_fallocate` to commit physical blocks upfront (prevents `SIGBUS` on ENOSPC).
/// On seal, unmaps -> truncates to exact `bytes_written` -> atomically renames to `.zsp.sealed`.
struct ActiveMmapSegment {
    seg_id: u64,
    path: PathBuf,
    file: File,
    mmap: MmapMut,
    capacity: usize,
    bytes_written: usize,
    frame_count: u32,
    opened_at: Instant,
}

struct WriterState {
    closed: bool,
    next_event_seq: u64,
    next_seg_id: u64,
    active: [Option<ActiveMmapSegment>; Priority::COUNT],
}

/// Global lock-free panic FD slot (P0-9: Panic Hook NEVER acquires Spool mutex or calls `tracing`).
static PANIC_EMERGENCY_FD: AtomicI32 = AtomicI32::new(-1);
static PANIC_HOOK_INSTALLED: AtomicBool = AtomicBool::new(false);

thread_local! {
    static IN_PANIC_HOOK: Cell<bool> = const { Cell::new(false) };
}

pub struct ZeroTrackSpool {
    owner_pid: u32,
    cfg: SpoolConfig,
    install_id: [u8; 16],
    boot_id: [u8; 16],
    boot_dir: PathBuf,
    control_dir: PathBuf,
    notify_sock: PathBuf,
    /// Held exclusively (`flock(LOCK_EX)`) for the entire lifetime of this boot (P0-1).
    _writer_lock: File,
    panic_file: File,
    writer: Arc<Mutex<WriterState>>,
    /// Lock-free cached service disk usage updated asynchronously by background flusher thread!
    cached_service_bytes: Arc<AtomicU64>,
    table_registry: Arc<Mutex<HashMap<u32, String>>>,
    table_ids_by_name: Mutex<HashMap<String, u32>>,
    next_table_id: Mutex<u32>,
    rt_shared: Option<Arc<RealtimeRingShared>>,
    stop_flag: Arc<AtomicBool>,
    flusher_wake: Arc<(Mutex<bool>, Condvar)>,
    flusher_join: Mutex<Option<JoinHandle<()>>>,
}

impl ZeroTrackSpool {
    /// Initialize a new `ZeroTrackSpool` boot using Staging -> `flock` -> Atomic Publish (P0-1).
    pub fn init(mut cfg: SpoolConfig) -> Result<Self, SpoolError> {
        if cfg.app_id.trim().is_empty() {
            return Err(SpoolError::InvalidArg("app_id must not be empty".into()));
        }
        cfg.service = sanitize_name(&cfg.service, "default-service");
        cfg.process_tag = sanitize_name(&cfg.process_tag, "main");
        cfg.segment_max_bytes = cfg
            .segment_max_bytes
            .clamp(4 * 1024, MAX_ALLOWED_SEGMENT_BYTES);
        cfg.seal_interval_ms = cfg.seal_interval_ms.clamp(20, 60_000);

        let control_dir = cfg.root_dir.join("control");
        let spool_base = cfg.root_dir.join("spool");
        let service_dir = spool_base.join(&cfg.service);
        let staging_root = service_dir.join(".staging");
        fs::create_dir_all(&control_dir)?;
        fs::create_dir_all(&staging_root)?;

        // P0-4: Atomic publish-if-absent host_install_id (never overwrites concurrent winner)
        let install_id = load_or_create_host_install_id(&control_dir)?;
        let boot_id = random_uuid_v4()?;
        let install_id_hex = hex_encode_16(&install_id);
        let boot_id_hex = hex_encode_16(&boot_id);
        let owner_pid = std::process::id();

        // P0-1: Create invisible staging dir, acquire writer.lock EX BEFORE publishing!
        let [r0, r1, r2, r3, ..] = boot_id;
        let rand_tag = u32::from_le_bytes([r0, r1, r2, r3]);
        let staging_dir = staging_root.join(format!("p{owner_pid}_{rand_tag:08x}"));
        fs::create_dir(&staging_dir)?;

        let lock_path = staging_dir.join("writer.lock");
        let writer_lock = OpenOptions::new()
            .create_new(true)
            .read(true)
            .write(true)
            .custom_flags(libc::O_CLOEXEC)
            .open(&lock_path)?;
        // SAFETY: `writer_lock` is a valid open fd.
        let flock_rc =
            unsafe { libc::flock(writer_lock.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
        if flock_rc != 0 {
            let _ = fs::remove_dir_all(&staging_dir);
            return Err(SpoolError::Io(io::Error::last_os_error()));
        }

        // Pre-open lock-free emergency panic fd (`O_CLOEXEC | O_APPEND`) inside staging dir
        let panic_path = staging_dir.join(".panic.emergency");
        let panic_file = OpenOptions::new()
            .create(true)
            .append(true)
            .custom_flags(libc::O_CLOEXEC)
            .open(&panic_path)?;

        let meta = BootMeta {
            schema_ver: BOOT_META_SCHEMA_VER,
            app_id: cfg.app_id.clone(),
            install_id_hex,
            boot_id_hex: boot_id_hex.clone(),
            key_id: cfg.key_id,
            service: cfg.service.clone(),
            process_tag: cfg.process_tag.clone(),
            host: current_hostname(),
            pid: owner_pid,
            created_at_ms: now_utc_ms(),
            default_endpoints: cfg.default_endpoints.clone(),
        };
        let meta_bytes = serde_json::to_vec_pretty(&meta)
            .map_err(|e| SpoolError::InvalidArg(format!("serialize meta.json: {e}")))?;
        atomic_write_file(&staging_dir.join("meta.json"), &meta_bytes)?;
        sync_dir(&staging_dir)?;

        // Atomic publish: rename staging_dir -> <service>/<process_tag>__<boot_id_hex>
        let boot_dir = service_dir.join(format!("{}__{boot_id_hex}", cfg.process_tag));
        if boot_dir.exists() {
            let _ = fs::remove_dir_all(&staging_dir);
            return Err(SpoolError::Io(io::Error::new(
                io::ErrorKind::AlreadyExists,
                "boot directory collision",
            )));
        }
        fs::rename(&staging_dir, &boot_dir)?;
        sync_dir(&service_dir)?;

        if cfg.auto_spawn_daemon {
            let _ = ensure_daemon_spawned(
                &control_dir,
                &cfg.launcher_bin_path,
                &cfg.daemon_bin_path,
                &cfg.root_dir,
                cfg.daemon_config_path.as_deref(),
                cfg.auto_exit_idle_secs,
            );
        }

        let initial_bytes = dir_size_bytes(&service_dir);
        let cached_service_bytes = Arc::new(AtomicU64::new(initial_bytes));

        let notify_sock = control_dir.join(".notify.sock");
        let writer = Arc::new(Mutex::new(WriterState {
            closed: false,
            next_event_seq: 1,
            next_seg_id: 1,
            active: [None, None, None, None],
        }));

        let rt_shared = if cfg.realtime.enabled {
            Some(Arc::new(RealtimeRingShared::new(&cfg.realtime)))
        } else {
            None
        };
        let table_registry = Arc::new(Mutex::new(HashMap::new()));
        let stop_flag = Arc::new(AtomicBool::new(false));
        let flusher_wake = Arc::new((Mutex::new(false), Condvar::new()));

        let join = Self::spawn_flusher_thread(
            &cfg,
            boot_dir.clone(),
            service_dir,
            control_dir.clone(),
            notify_sock.clone(),
            Arc::clone(&writer),
            Arc::clone(&cached_service_bytes),
            Arc::clone(&table_registry),
            rt_shared.clone(),
            Arc::clone(&stop_flag),
            Arc::clone(&flusher_wake),
        )?;

        Ok(Self {
            owner_pid,
            cfg,
            install_id,
            boot_id,
            boot_dir,
            control_dir,
            notify_sock,
            _writer_lock: writer_lock,
            panic_file,
            writer,
            cached_service_bytes,
            table_registry,
            table_ids_by_name: Mutex::new(HashMap::new()),
            next_table_id: Mutex::new(1),
            rt_shared,
            stop_flag,
            flusher_wake,
            flusher_join: Mutex::new(Some(join)),
        })
    }

    pub fn install_id(&self) -> [u8; 16] {
        self.install_id
    }

    pub fn boot_id(&self) -> [u8; 16] {
        self.boot_id
    }

    pub fn boot_dir(&self) -> &Path {
        &self.boot_dir
    }

    pub fn control_dir(&self) -> &Path {
        &self.control_dir
    }

    /// Check that we have not been inherited across `fork()` (P0-2).
    #[inline]
    fn check_owner_pid(&self) -> Result<(), SpoolError> {
        let cur = std::process::id();
        if cur != self.owner_pid {
            return Err(SpoolError::ForkedProcess {
                owner: self.owner_pid,
                current: cur,
            });
        }
        Ok(())
    }

    pub fn register_table(&self, table_name: &str) -> Result<u32, SpoolError> {
        self.check_owner_pid()?;
        if table_name.is_empty() || table_name.len() > MAX_TABLE_NAME_LEN {
            return Err(SpoolError::Frame(FrameError::InvalidTableLen(
                table_name.len(),
            )));
        }
        if table_name.starts_with("_zt_") {
            return Err(SpoolError::InvalidArg(
                "table name prefix `_zt_` is reserved for ZeroTrack internal telemetry".into(),
            ));
        }
        let mut by_name = self.table_ids_by_name.lock();
        if let Some(&id) = by_name.get(table_name) {
            return Ok(id);
        }
        let mut next_id = self.next_table_id.lock();
        let id = *next_id;
        *next_id = next_id.saturating_add(1);
        by_name.insert(table_name.to_string(), id);
        self.table_registry.lock().insert(id, table_name.to_string());
        Ok(id)
    }

    pub fn realtime_handle(&self) -> Option<RealtimeProducerHandle> {
        self.rt_shared.as_ref().map(|shared| RealtimeProducerHandle {
            shared: Arc::clone(shared),
        })
    }

    pub fn realtime_stats(&self) -> RealtimeStats {
        self.rt_shared
            .as_ref()
            .map(|r| r.stats())
            .unwrap_or_default()
    }

    /// Core channel track (`Critical` / `Urgent` / `Normal`):
    /// - Zero heap allocation, zero `write(2)` syscall (direct user-space encode into active mmap).
    /// - Lock-free pre-write quota check via `AtomicU64` (never runs `read_dir` under lock!).
    /// - Process-crash / `SIGKILL` zero-loss (data written straight to OS Page Cache).
    pub fn track(
        &self,
        table: &str,
        user_id: &str,
        payload: &[u8],
        priority: Priority,
    ) -> Result<u64, SpoolError> {
        self.track_at(table, user_id, payload, priority, now_utc_ms())
    }

    /// Core channel track with explicit event capture timestamp (`event_time_ms`, UTC epoch ms).
    /// If `event_time_ms <= 0`, falls back to `now_utc_ms()`.
    pub fn track_at(
        &self,
        table: &str,
        user_id: &str,
        payload: &[u8],
        priority: Priority,
        event_time_ms: i64,
    ) -> Result<u64, SpoolError> {
        self.check_owner_pid()?;
        if priority == Priority::BestEffort {
            return Err(SpoolError::InvalidArg(
                "BestEffort events must use realtime_handle()".into(),
            ));
        }
        if table.starts_with("_zt_") {
            return Err(SpoolError::InvalidArg(
                "table name prefix `_zt_` is reserved for ZeroTrack internal telemetry".into(),
            ));
        }

        // Validate frame dimensions & UTF-8 BEFORE taking commit lock!
        if std::str::from_utf8(payload).is_err() {
            return Err(SpoolError::Frame(FrameError::InvalidUtf8));
        }
        let frame_len = canonical_frame_len(table.len(), user_id.len(), payload.len())?;

        // Lock-free pre-write quota check (P0-8: SDK NEVER unlinks published segments)
        if priority != Priority::Critical {
            let used = self.cached_service_bytes.load(Ordering::Relaxed);
            if used >= self.cfg.max_service_disk_bytes {
                return Err(SpoolError::QuotaExceeded {
                    used_bytes: used,
                    limit_bytes: self.cfg.max_service_disk_bytes,
                });
            }
        }

        let ts_ms = if event_time_ms > 0 {
            event_time_ms
        } else {
            now_utc_ms()
        };
        let (seq, rotated) = {
            let mut st = self.writer.lock();
            if st.closed {
                return Err(SpoolError::Closed);
            }
            let seq = st.next_event_seq;
            let input = FrameInput {
                priority,
                flags: 0,
                event_seq: seq,
                event_time_ms: ts_ms,
                table,
                user_id,
                payload,
            };
            let rotated = Self::append_frame_mmap_locked(
                &mut st,
                &self.boot_dir,
                &self.cfg,
                &self.cached_service_bytes,
                priority,
                frame_len,
                &input,
            )?;
            (seq, rotated)
        };

        if rotated {
            poke_notify_socket(&self.notify_sock);
        } else if priority == Priority::Critical {
            // Wake flusher immediately so Critical `p0` seals within <= 10ms without blocking caller
            let (lock, cv) = &*self.flusher_wake;
            if let Some(mut guard) = lock.try_lock() {
                *guard = true;
                cv.notify_one();
            }
        }
        Ok(seq)
    }

    /// Explicitly seal all non-empty active segments into immutable `.zsp.sealed` files.
    pub fn flush(&self) -> Result<usize, SpoolError> {
        self.check_owner_pid()?;
        let mut st = self.writer.lock();
        if st.closed {
            return Err(SpoolError::Closed);
        }
        let sealed = Self::seal_all_locked(&mut st, &self.boot_dir, &self.cfg)?;
        if sealed > 0 {
            poke_notify_socket(&self.notify_sock);
        }
        Ok(sealed)
    }

    /// Install a lock-free, reentrancy-guarded, zero-heap-allocation panic hook writing best-effort
    /// to the pre-opened `.panic.emergency` fd (P0-9).
    pub fn install_panic_hook(&self) {
        PANIC_EMERGENCY_FD.store(self.panic_file.as_raw_fd(), Ordering::Release);
        if PANIC_HOOK_INSTALLED.swap(true, Ordering::AcqRel) {
            return;
        }
        let prev = std::panic::take_hook();
        std::panic::set_hook(Box::new(move |info| {
            let already_in = IN_PANIC_HOOK.with(|c| {
                let was = c.get();
                c.set(true);
                was
            });
            if !already_in {
                let fd = PANIC_EMERGENCY_FD.load(Ordering::Acquire);
                if fd >= 0 {
                    write_panic_emergency_fd(fd, info);
                }
                IN_PANIC_HOOK.with(|c| c.set(false));
            }
            prev(info);
        }));
    }

    /// Graceful close following strict ordering (P2-3):
    /// 1) Close RT admission -> 2) Wait/drain RT ring within timeout -> 3) Seal all active segments.
    pub fn flush_and_close(&self, timeout: Duration) -> CloseReport {
        let t0 = Instant::now();
        let deadline = t0 + timeout;
        if let Some(ref rt) = self.rt_shared {
            rt.close_admission();
            while rt.active_producers() > 0 && Instant::now() < deadline {
                thread::yield_now();
            }
        }

        self.stop_flag.store(true, Ordering::Release);
        {
            let (lock, cv) = &*self.flusher_wake;
            let mut flag = lock.lock();
            *flag = true;
            cv.notify_all();
        }
        if let Some(handle) = self.flusher_join.lock().take() {
            let _ = handle.join();
        }

        let mut rt_drained = 0u64;
        if let Some(ref rt) = self.rt_shared {
            let mut batch = Vec::new();
            while Instant::now() < deadline {
                batch.clear();
                let n = rt.drain_batch(&mut batch, 256);
                if n == 0 {
                    break;
                }
                let committed = Self::commit_rt_batch(
                    &self.writer,
                    &self.cached_service_bytes,
                    &self.table_registry,
                    &self.boot_dir,
                    &self.cfg,
                    &batch,
                );
                rt.record_committed(committed as u64);
                rt_drained += committed as u64;
                if committed < n {
                    rt.record_store_err((n - committed) as u64);
                    break;
                }
            }
        }

        let (sealed_segments, last_event_seq) = {
            let mut st = self.writer.lock();
            let sealed = Self::seal_all_locked(&mut st, &self.boot_dir, &self.cfg).unwrap_or(0);
            st.closed = true;
            (sealed, st.next_event_seq.saturating_sub(1))
        };

        let my_fd = self.panic_file.as_raw_fd();
        let _ = PANIC_EMERGENCY_FD.compare_exchange(my_fd, -1, Ordering::AcqRel, Ordering::Relaxed);
        if sealed_segments > 0 {
            poke_notify_socket(&self.notify_sock);
        }

        let elapsed = t0.elapsed();
        CloseReport {
            sealed_segments,
            rt_drained,
            rt_remaining_approx: elapsed >= timeout,
            last_event_seq,
            completed_within_timeout: elapsed < timeout,
            elapsed_ms: elapsed.as_millis() as u64,
        }
    }

    fn open_active_mmap_segment(
        st: &mut WriterState,
        boot_dir: &Path,
        priority: Priority,
        capacity: usize,
    ) -> Result<(), SpoolError> {
        let seg_id = st.next_seg_id;
        st.next_seg_id = seg_id.saturating_add(1);
        let path = boot_dir.join(format!("p{}_{seg_id:010}.zsp", priority.as_u8()));
        let file = OpenOptions::new()
            .create_new(true)
            .read(true)
            .write(true)
            .custom_flags(libc::O_CLOEXEC)
            .open(&path)?;

        // Pre-allocate exact zeroed capacity so subsequent mmap stores NEVER SIGBUS on ENOSPC!
        preallocate_zeroed_file(&file, capacity as u64)?;
        // SAFETY: `file` is exclusively owned by this single writer, pre-allocated to `capacity`,
        // and never truncated while `mmap` is alive.
        let mmap = unsafe { MmapMut::map_mut(&file)? };

        let idx = priority.as_u8() as usize;
        if let Some(slot) = st.active.get_mut(idx) {
            *slot = Some(ActiveMmapSegment {
                seg_id,
                path,
                file,
                mmap,
                capacity,
                bytes_written: 0,
                frame_count: 0,
                opened_at: Instant::now(),
            });
        }
        Ok(())
    }

    fn append_frame_mmap_locked(
        st: &mut WriterState,
        boot_dir: &Path,
        cfg: &SpoolConfig,
        cached_service_bytes: &AtomicU64,
        priority: Priority,
        frame_len: usize,
        input: &FrameInput<'_>,
    ) -> Result<bool, SpoolError> {
        let idx = priority.as_u8() as usize;
        let mut rotated = false;

        let must_rotate = st
            .active
            .get(idx)
            .and_then(Option::as_ref)
            .map(|s| s.bytes_written > 0 && s.bytes_written + frame_len > s.capacity)
            .unwrap_or(false);
        if must_rotate {
            Self::seal_priority_locked(st, boot_dir, cfg, priority)?;
            rotated = true;
        }

        let need_open = st.active.get(idx).and_then(Option::as_ref).is_none();
        if need_open {
            let cap = cfg.segment_max_bytes.max(frame_len);
            Self::open_active_mmap_segment(st, boot_dir, priority, cap)?;
        }

        let seg = st
            .active
            .get_mut(idx)
            .and_then(Option::as_mut)
            .ok_or_else(|| SpoolError::InvalidArg("invalid priority index".into()))?;

        let start = seg.bytes_written;
        let end = start + frame_len;
        let dst = seg
            .mmap
            .get_mut(start..end)
            .ok_or_else(|| SpoolError::InvalidArg("mmap slice out of bounds".into()))?;
        encode_frame_into_slice(dst, input)?;
        // Advance `next_event_seq` IMMEDIATELY at the publication point into active mmap so
        // any subsequent `flush_range` or `seal_priority_locked` failure can NEVER reuse `event_seq`!
        st.next_event_seq = st.next_event_seq.max(input.event_seq.saturating_add(1));

        if cfg.durability == DurabilityMode::Durable {
            if let Err(e) = seg.mmap.flush_range(start, frame_len) {
                let _ = Self::seal_priority_locked(st, boot_dir, cfg, priority);
                return Err(SpoolError::Io(e));
            }
        }

        seg.bytes_written = end;
        seg.frame_count = seg.frame_count.saturating_add(1);
        let full = seg.bytes_written + 44 > seg.capacity;
        cached_service_bytes.fetch_add(frame_len as u64, Ordering::Relaxed);

        if full {
            Self::seal_priority_locked(st, boot_dir, cfg, priority)?;
            rotated = true;
        }
        Ok(rotated)
    }

    fn seal_priority_locked(
        st: &mut WriterState,
        boot_dir: &Path,
        cfg: &SpoolConfig,
        priority: Priority,
    ) -> Result<bool, SpoolError> {
        let idx = priority.as_u8() as usize;
        let Some(seg) = st.active.get_mut(idx).and_then(Option::take) else {
            return Ok(false);
        };
        let bytes_written = seg.bytes_written;
        let path = seg.path;
        let seg_id = seg.seg_id;
        let file = seg.file;

        // Drop mmap BEFORE truncating file to exact `bytes_written`!
        drop(seg.mmap);

        if bytes_written == 0 {
            drop(file);
            let _ = fs::remove_file(&path);
            return Ok(false);
        }

        // Truncate trailing zeroed pre-allocated slack so `.zsp.sealed` has exact canonical length!
        file.set_len(bytes_written as u64)?;
        if cfg.durability == DurabilityMode::Durable {
            file.sync_all()?;
        }
        drop(file);

        let sealed_path = boot_dir.join(format!("p{}_{seg_id:010}.zsp.sealed", priority.as_u8()));
        fs::rename(&path, &sealed_path)?;
        if cfg.durability == DurabilityMode::Durable {
            sync_dir(boot_dir)?;
        }
        Ok(true)
    }

    fn seal_all_locked(
        st: &mut WriterState,
        boot_dir: &Path,
        cfg: &SpoolConfig,
    ) -> Result<usize, SpoolError> {
        let mut count = 0usize;
        for p in [
            Priority::Critical,
            Priority::Urgent,
            Priority::Normal,
            Priority::BestEffort,
        ] {
            if Self::seal_priority_locked(st, boot_dir, cfg, p)? {
                count += 1;
            }
        }
        Ok(count)
    }

    /// Commit a drained Realtime batch strictly by complete-frame prefix directly into `p3` mmap (P0-2).
    fn commit_rt_batch(
        writer: &Arc<Mutex<WriterState>>,
        cached_service_bytes: &AtomicU64,
        table_registry: &Arc<Mutex<HashMap<u32, String>>>,
        boot_dir: &Path,
        cfg: &SpoolConfig,
        events: &[DrainedRealtimeEvent],
    ) -> usize {
        if events.is_empty() {
            return 0;
        }
        if cached_service_bytes.load(Ordering::Relaxed) >= cfg.max_service_disk_bytes {
            return 0;
        }
        let table_names: HashMap<u32, String> = table_registry.lock().clone();
        let mut st = writer.lock();
        if st.closed {
            return 0;
        }

        let mut committed = 0usize;
        for ev in events {
            let Some(table) = table_names.get(&ev.table_id) else {
                continue;
            };
            let Ok(frame_len) =
                canonical_frame_len(table.len(), ev.user_id.len(), ev.payload.len())
            else {
                continue;
            };
            let seq = st.next_event_seq;
            let input = FrameInput {
                priority: Priority::BestEffort,
                flags: FLAG_REALTIME_ORIGIN,
                event_seq: seq,
                event_time_ms: ev.event_time_ms,
                table,
                user_id: &ev.user_id,
                payload: &ev.payload,
            };
            if Self::append_frame_mmap_locked(
                &mut st,
                boot_dir,
                cfg,
                cached_service_bytes,
                Priority::BestEffort,
                frame_len,
                &input,
            )
            .is_err()
            {
                break;
            }
            committed += 1;
        }
        committed
    }

    #[allow(clippy::too_many_arguments)]
    fn spawn_flusher_thread(
        cfg: &SpoolConfig,
        boot_dir: PathBuf,
        service_dir: PathBuf,
        control_dir: PathBuf,
        notify_sock: PathBuf,
        writer: Arc<Mutex<WriterState>>,
        cached_service_bytes: Arc<AtomicU64>,
        table_registry: Arc<Mutex<HashMap<u32, String>>>,
        rt_shared: Option<Arc<RealtimeRingShared>>,
        stop_flag: Arc<AtomicBool>,
        wake: Arc<(Mutex<bool>, Condvar)>,
    ) -> Result<JoinHandle<()>, SpoolError> {
        let cfg_clone = cfg.clone();
        thread::Builder::new()
            .name("zt-spool-flush".into())
            .spawn(move || {
                // SAFETY: Lowering priority of background flusher is safe.
                unsafe {
                    let _ = libc::setpriority(libc::PRIO_PROCESS, 0, 10);
                }
                let mut rt_buf: Vec<DrainedRealtimeEvent> = Vec::with_capacity(256);
                let mut last_daemon_probe = Instant::now();
                let mut last_quota_scan = Instant::now();
                let mut last_drop_summary = Instant::now();
                let mut last_drop_total = 0u64;

                let tick_ms = if rt_shared.is_some() {
                    cfg_clone.realtime.drain_interval_ms.clamp(5, 50)
                } else {
                    CRITICAL_SEAL_DEBOUNCE_MS
                };

                while !stop_flag.load(Ordering::Acquire) {
                    // 1. Adaptive drain of Realtime Wait-Free RingBuffer into `p3` mmap:
                    //    When a full batch is drained (burst traffic), continue draining up to 16 batches
                    //    immediately without sleeping `drain_interval_ms`, while bounding per-tick work so
                    //    `Critical` time-based sealing (<= 10ms) is never starved.
                    if let Some(ref rt) = rt_shared {
                        let batch_cap = cfg_clone.realtime.drain_batch_size.max(1);
                        for _ in 0..16 {
                            rt_buf.clear();
                            let n = rt.drain_batch(&mut rt_buf, batch_cap);
                            if n == 0 {
                                break;
                            }
                            let committed = Self::commit_rt_batch(
                                &writer,
                                &cached_service_bytes,
                                &table_registry,
                                &boot_dir,
                                &cfg_clone,
                                &rt_buf,
                            );
                            rt.record_committed(committed as u64);
                            if committed < n {
                                rt.record_store_err((n - committed) as u64);
                                break;
                            }
                            if n < batch_cap {
                                break;
                            }
                        }

                        if cfg_clone.realtime.drop_summary_interval_ms > 0
                            && last_drop_summary.elapsed()
                                >= Duration::from_millis(
                                    cfg_clone.realtime.drop_summary_interval_ms,
                                )
                        {
                            last_drop_summary = Instant::now();
                            let stats = rt.stats();
                            let cur_drops = stats.dropped_ring_full
                                + stats.dropped_oversize
                                + stats.dropped_contended
                                + stats.dropped_invalid_arg
                                + stats.dropped_closed
                                + stats.dropped_store_err;
                            if cur_drops > last_drop_total {
                                let delta = cur_drops - last_drop_total;
                                let summary = format!(
                                    "{{\"delta_dropped\":{delta},\"ring_full\":{},\"oversize\":{},\"contended\":{},\"invalid_arg\":{},\"closed\":{},\"store_err\":{}}}",
                                    stats.dropped_ring_full,
                                    stats.dropped_oversize,
                                    stats.dropped_contended,
                                    stats.dropped_invalid_arg,
                                    stats.dropped_closed,
                                    stats.dropped_store_err
                                );
                                if let Ok(flen) = canonical_frame_len(
                                    "_zt_realtime_drop_summary".len(),
                                    0,
                                    summary.len(),
                                ) {
                                    let mut st = writer.lock();
                                    if !st.closed {
                                        let seq = st.next_event_seq;
                                        let input = FrameInput {
                                            priority: Priority::Normal,
                                            flags: 0,
                                            event_seq: seq,
                                            event_time_ms: now_utc_ms(),
                                            table: "_zt_realtime_drop_summary",
                                            user_id: "",
                                            payload: summary.as_bytes(),
                                        };
                                        if Self::append_frame_mmap_locked(
                                            &mut st,
                                            &boot_dir,
                                            &cfg_clone,
                                            &cached_service_bytes,
                                            Priority::Normal,
                                            flen,
                                            &input,
                                        )
                                        .is_ok()
                                        {
                                            last_drop_total = cur_drops;
                                        }
                                    }
                                }
                            }
                        }
                    }

                    // 2. Time-based sealing (`p0` Critical seals in <= 10ms; others in `seal_interval_ms`)
                    let mut sealed_any = false;
                    {
                        let mut st = writer.lock();
                        if !st.closed {
                            let normal_age = Duration::from_millis(cfg_clone.seal_interval_ms);
                            let crit_age = Duration::from_millis(CRITICAL_SEAL_DEBOUNCE_MS);
                            for p in [
                                Priority::Critical,
                                Priority::Urgent,
                                Priority::Normal,
                                Priority::BestEffort,
                            ] {
                                let idx = p.as_u8() as usize;
                                let max_age = if p == Priority::Critical {
                                    crit_age
                                } else {
                                    normal_age
                                };
                                let due = st
                                    .active
                                    .get(idx)
                                    .and_then(Option::as_ref)
                                    .map(|s| s.bytes_written > 0 && s.opened_at.elapsed() >= max_age)
                                    .unwrap_or(false);
                                if due
                                    && Self::seal_priority_locked(&mut st, &boot_dir, &cfg_clone, p)
                                        .unwrap_or(false)
                                {
                                    sealed_any = true;
                                }
                            }
                        }
                    }
                    if sealed_any {
                        poke_notify_socket(&notify_sock);
                    }

                    // 3. Refresh service disk quota counter COMPLETELY OUTSIDE writer mutex!
                    if last_quota_scan.elapsed() >= Duration::from_millis(500) {
                        last_quota_scan = Instant::now();
                        let actual = dir_size_bytes(&service_dir);
                        cached_service_bytes.store(actual, Ordering::Relaxed);
                    }

                    // 4. 15s lightweight Auto-Spawn liveness check when enabled (P1-3).
                    if cfg_clone.auto_spawn_daemon
                        && last_daemon_probe.elapsed() >= Duration::from_secs(15)
                    {
                        last_daemon_probe = Instant::now();
                        let _ = ensure_daemon_spawned(
                            &control_dir,
                            &cfg_clone.launcher_bin_path,
                            &cfg_clone.daemon_bin_path,
                            &cfg_clone.root_dir,
                            cfg_clone.daemon_config_path.as_deref(),
                            cfg_clone.auto_exit_idle_secs,
                        );
                    }

                    let (lock, cv) = &*wake;
                    let mut guard = lock.lock();
                    if !*guard && !stop_flag.load(Ordering::Acquire) {
                        cv.wait_for(&mut guard, Duration::from_millis(tick_ms));
                    }
                    *guard = false;
                }
            })
            .map_err(SpoolError::Io)
    }
}

impl Drop for ZeroTrackSpool {
    fn drop(&mut self) {
        if std::process::id() == self.owner_pid {
            let _ = self.flush_and_close(Duration::from_secs(2));
        }
    }
}

/// Pre-allocate exact zero-filled backing space so `mmap` writes never trigger `SIGBUS` on ENOSPC.
fn preallocate_zeroed_file(mut file: &File, size: u64) -> io::Result<()> {
    #[cfg(target_os = "linux")]
    {
        // SAFETY: `file` is a valid open writable file descriptor.
        let rc = unsafe { libc::posix_fallocate(file.as_raw_fd(), 0, size as libc::off_t) };
        if rc == 0 {
            return Ok(());
        }
        let err_code = if rc < 0 {
            io::Error::last_os_error().raw_os_error().unwrap_or(libc::EIO)
        } else {
            rc
        };
        // Fallback to explicit zero-block write if filesystem returns EOPNOTSUPP/EINVAL.
        if err_code != libc::EOPNOTSUPP && err_code != libc::EINVAL {
            return Err(io::Error::from_raw_os_error(err_code));
        }
    }
    // Materialize real backing blocks instead of creating a sparse file via `set_len` alone,
    // so full disks fail gracefully here with ENOSPC rather than raising SIGBUS on mmap writes.
    let zeros = [0u8; 64 * 1024];
    let mut remaining = size;
    while remaining > 0 {
        let chunk = remaining.min(zeros.len() as u64) as usize;
        file.write_all(&zeros[..chunk])?;
        remaining -= chunk as u64;
    }
    Ok(())
}

fn dir_size_bytes(dir: &Path) -> u64 {
    let Ok(rd) = fs::read_dir(dir) else {
        return 0;
    };
    let mut sum = 0u64;
    for entry in rd.flatten() {
        let p = entry.path();
        if let Ok(md) = entry.metadata() {
            if md.is_dir() {
                sum = sum.saturating_add(dir_size_bytes(&p));
            } else {
                sum = sum.saturating_add(md.len());
            }
        }
    }
    sum
}

/// Lock-free, bounded stack-buffer writer for Panic Hook (P0-9). Zero heap allocation!
fn write_panic_emergency_fd(fd: i32, info: &dyn std::fmt::Display) {
    const SUFFIX: &[u8] = b"\"}\n";
    struct StackBuf {
        buf: [u8; 2048],
        len: usize,
    }
    impl std::fmt::Write for StackBuf {
        fn write_str(&mut self, s: &str) -> std::fmt::Result {
            let max_len = self.buf.len() - SUFFIX.len();
            let mut utf8_tmp = [0u8; 4];
            for ch in s.chars() {
                if ch == '"' || ch == '\\' {
                    if self.len + 2 > max_len {
                        break;
                    }
                    if let Some(slot) = self.buf.get_mut(self.len) {
                        *slot = b'\\';
                    }
                    self.len += 1;
                    if let Some(slot) = self.buf.get_mut(self.len) {
                        *slot = ch as u8;
                    }
                    self.len += 1;
                } else if ch == '\n' || ch == '\r' {
                    if self.len + 1 > max_len {
                        break;
                    }
                    if let Some(slot) = self.buf.get_mut(self.len) {
                        *slot = b' ';
                    }
                    self.len += 1;
                } else if (ch as u32) >= 0x20 {
                    let encoded = ch.encode_utf8(&mut utf8_tmp).as_bytes();
                    if self.len + encoded.len() > max_len {
                        break;
                    }
                    if let Some(dst) = self.buf.get_mut(self.len..self.len + encoded.len()) {
                        dst.copy_from_slice(encoded);
                        self.len += encoded.len();
                    }
                }
            }
            Ok(())
        }
    }

    let ts = now_utc_ms();
    let pid = std::process::id();
    let mut sb = StackBuf {
        buf: [0u8; 2048],
        len: 0,
    };
    let mut raw_header = [0u8; 96];
    struct RawBuf<'a>(&'a mut [u8], usize);
    impl std::fmt::Write for RawBuf<'_> {
        fn write_str(&mut self, s: &str) -> std::fmt::Result {
            for b in s.bytes() {
                if let Some(slot) = self.0.get_mut(self.1) {
                    *slot = b;
                    self.1 += 1;
                }
            }
            Ok(())
        }
    }
    let mut hdr = RawBuf(&mut raw_header, 0);
    let _ = std::fmt::Write::write_fmt(
        &mut hdr,
        format_args!("{{\"ts\":{ts},\"pid\":{pid},\"panic\":\""),
    );
    let hdr_len = hdr.1;
    if let (Some(dst), Some(src)) = (sb.buf.get_mut(0..hdr_len), raw_header.get(0..hdr_len)) {
        dst.copy_from_slice(src);
        sb.len = hdr_len;
    }
    let _ = std::fmt::Write::write_fmt(&mut sb, format_args!("{info}"));
    if let Some(dst) = sb.buf.get_mut(sb.len..sb.len + SUFFIX.len()) {
        dst.copy_from_slice(SUFFIX);
        sb.len += SUFFIX.len();
    }

    // SAFETY: Direct POSIX write to pre-opened append-only fd; zero locks, zero malloc.
    unsafe {
        let _ = libc::write(fd, sb.buf.as_ptr().cast::<libc::c_void>(), sb.len);
    }
}
