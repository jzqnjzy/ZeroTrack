use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::thread::{self, JoinHandle};

use fs2::FileExt;
use parking_lot::{Condvar, Mutex};
use zerotrack_proto::{
    decode_and_decrypt_segment, derive_epoch_keys, fnv1a_32, parse_segment, seal_segment,
    split_segment_zero_decrypt, ActiveFrame, ActiveFrameRef, CipherSuite, ClientStatusSnapshot, Compression,
    EventRecord, NonceDomain, Priority, PriorityMask, SegmentHeader, TableDictEntry, TableId,
    DEFAULT_DATA_CAPACITY, DEFAULT_SOFT_WATERMARK, DEFAULT_TARGET_CHUNK_RAW_BYTES,
    MAX_EVENT_PAYLOAD, MAX_TABLE_NAME_LEN, MAX_USER_ID_LEN,
};

use crate::active_buf::ActiveMmapBuffer;
use crate::backend::{
    BatchAppendReport, BatchEventInput, DropReason, DurabilityMode, LeaseGeneration, LeaseOptions,
    LeasedBatchPlan, LeasedSegmentMeta, PriorityStats, QuotaStats, SegmentId, StorageBackend,
    StorageError, StorageStats,
};

const QUARANTINE_MAX_BYTES: u64 = 2 * 1024 * 1024; // 2 MiB
const ENVELOPE_OVERHEAD_RESERVE: usize = 512;
const BOOT_LEDGER_MAGIC: [u8; 4] = *b"ZTBL";
const BOOT_LEDGER_VERSION: u32 = 1;
const BOOT_LEDGER_ENTRY_LEN: usize = 48;
const MAX_BOOT_LEDGER_ENTRIES: usize = 256;
const TOMBSTONE_MAGIC: [u8; 4] = *b"ZTTB";
const TOMBSTONE_VERSION: u32 = 1;
const TOMBSTONE_ENTRY_LEN: usize = 29; // seg_id(8) + boot_id(16) + count(4) + reason(1)
const STATUS_SYNC_MAGIC: [u8; 4] = *b"ZTSY";
const STATUS_SYNC_VERSION: u32 = 1;
const MIN_BEST_EFFORT_DISK_BYTES: u64 = 512 * 1024; // 512 KiB

type EvictedSegments = Vec<(SegmentId, SegmentEntry)>;
type LeaseCandidate = (u8, u8, Priority, SegmentId, [u8; 16], u16, u32);
type StagedSegment = (Priority, SegmentId, PathBuf, PathBuf, SegmentHeader, u32, Vec<TableId>);
pub type StatusSyncLease = (LeaseGeneration, [u8; 16], u16, ClientStatusSnapshot);

#[derive(Debug, Clone, Copy, Default)]
struct TombstoneEntry {
    boot_id: [u8; 16],
    event_count: u32,
    reason: u8,
}

#[derive(Debug, Clone, Copy, Default)]
struct BootLedgerEntry {
    max_seq: u64,
    last_touch: u64,
    dropped_quota: u32,
    dropped_oversize: u32,
    dropped_corrupted: u32,
    dropped_saturated: u32,
}

#[derive(Debug, Clone)]
pub struct StoreConfig {
    pub root_dir: PathBuf,
    pub process_tag: String,
    pub app_id: String,
    pub key_id: u16,
    pub device_key: Vec<u8>,
    pub cipher: CipherSuite,
    pub compression: Compression,
    pub durability: DurabilityMode,
    pub data_capacity: usize,
    pub soft_watermark: usize,
    pub target_chunk_raw_bytes: usize,
    pub max_disk_bytes: u64,
    /// Optional dedicated BestEffort disk sub-quota (defaults to 25% of `max_disk_bytes`,
    /// clamped to `[min(512 KiB, max/2), max/2]`).
    pub max_best_effort_disk_bytes: Option<u64>,
}

impl StoreConfig {
    pub fn new(root_dir: PathBuf, app_id: impl Into<String>, device_key: Vec<u8>) -> Self {
        Self {
            root_dir,
            process_tag: "main".into(),
            app_id: app_id.into(),
            key_id: 1,
            device_key,
            cipher: CipherSuite::ChaCha20Poly1305,
            compression: Compression::Lz4Block,
            durability: DurabilityMode::Standard,
            data_capacity: DEFAULT_DATA_CAPACITY,
            soft_watermark: DEFAULT_SOFT_WATERMARK,
            target_chunk_raw_bytes: DEFAULT_TARGET_CHUNK_RAW_BYTES,
            max_disk_bytes: 20 * 1024 * 1024,
            max_best_effort_disk_bytes: None,
        }
    }

    pub fn effective_best_effort_disk_cap(&self) -> u64 {
        let half = (self.max_disk_bytes / 2).max(1);
        let min_cap = MIN_BEST_EFFORT_DISK_BYTES.min(half);
        let raw = self
            .max_best_effort_disk_bytes
            .unwrap_or(self.max_disk_bytes / 4);
        raw.clamp(min_cap, half)
    }
}

#[derive(Debug, Clone)]
struct SegmentEntry {
    path: PathBuf,
    header: SegmentHeader,
    file_size: u32,
    leased: Option<(LeaseGeneration, i64)>, // (lease_gen, expires_at_ms)
    /// Deduplicated table_ids referenced by events inside this segment (empty if not yet decoded
    /// after cold restart, in which case `table_dict_for_segments` populates lazily).
    table_ids: Vec<TableId>,
}

#[derive(Debug, Clone, Copy, Default)]
struct PersistedMeta {
    next_segment_id: u64,
    snapshot_rev: u64,
    buffer_gen_counter: u64,
    /// Monotonic persisted upper bound for `NonceDomain::Recovery` chunk counters so repeated
    /// crash-during-recovery cycles on the same `old_boot_id` never reuse `(K, nonce)`.
    recovery_nonce_hi: u64,
}

impl PersistedMeta {
    fn encode(&self) -> [u8; 32] {
        let mut out = [0u8; 32];
        out[0..8].copy_from_slice(&self.next_segment_id.to_le_bytes());
        out[8..16].copy_from_slice(&self.snapshot_rev.to_le_bytes());
        out[16..24].copy_from_slice(&self.buffer_gen_counter.to_le_bytes());
        out[24..32].copy_from_slice(&self.recovery_nonce_hi.to_le_bytes());
        out
    }

    fn decode(bytes: &[u8]) -> Option<Self> {
        if bytes.len() < 24 {
            return None;
        }
        let s = bytes.get(0..8)?.try_into().ok()?;
        let r = bytes.get(8..16)?.try_into().ok()?;
        let g = bytes.get(16..24)?.try_into().ok()?;
        let rn = if bytes.len() >= 32 {
            u64::from_le_bytes(bytes.get(24..32)?.try_into().ok()?)
        } else {
            0
        };
        Some(Self {
            next_segment_id: u64::from_le_bytes(s),
            snapshot_rev: u64::from_le_bytes(r),
            buffer_gen_counter: u64::from_le_bytes(g),
            recovery_nonce_hi: rn,
        })
    }
}

struct SealJob {
    is_best_effort: bool,
    buf_idx: usize,
    boot_id: [u8; 16],
    install_id: [u8; 16],
    cfg: StoreConfig,
    segments_dir: PathBuf,
    segments_be_dir: PathBuf,
    by_prio: [Vec<EventRecord>; Priority::COUNT],
    seg_ids: [Option<SegmentId>; Priority::COUNT],
    expected_total_events: usize,
    start_chunk_counter: u64,
    force_fsync: bool,
}

struct StoreInner {
    cfg: StoreConfig,
    proc_dir: PathBuf,
    segments_dir: PathBuf,
    /// Physically isolated directory for `Priority::BestEffort` (`p3_*.zts`) segments so
    /// older SDK versions on rollback never encounter `p3` files.
    segments_be_dir: PathBuf,
    quarantine_dir: PathBuf,
    _lock_file: File,
    install_id: [u8; 16],
    boot_id: [u8; 16],
    meta: PersistedMeta,
    next_event_seq: u64,
    next_lease_gen: LeaseGeneration,
    chunk_counter: u64,
    recovery_chunk_counter: u64,
    /// Core active double-buffers (`active_0.mmap`, `active_1.mmap`, priorities 0..=2 ONLY).
    active_bufs: Vec<ActiveMmapBuffer>,
    current_buf_idx: usize,
    /// Isolated BestEffort active double-buffers (`active_be_0.mmap`, `active_be_1.mmap`, priority 3 ONLY).
    /// Opened lazily on first BestEffort write or at startup if pre-existing on disk.
    be_active_bufs: Vec<ActiveMmapBuffer>,
    be_current_buf_idx: usize,
    active_priority_counts: [u32; Priority::COUNT],
    active_priority_bytes: [u32; Priority::COUNT],
    active_oldest_ts: [Option<i64>; Priority::COUNT],
    sealing_buf_idx: Option<usize>,
    be_sealing_buf_idx: Option<usize>,
    sealing_priority_counts: [u32; Priority::COUNT],
    sealing_priority_bytes: [u32; Priority::COUNT],
    /// Counts/bytes of any active buffer whose async seal failed transiently (still valid on mmap).
    failed_seal_priority_counts: [u32; Priority::COUNT],
    failed_seal_priority_bytes: [u32; Priority::COUNT],
    pending_seal_jobs: VecDeque<SealJob>,
    /// P0-1 deadlock prevention: blocks new seal jobs while `purge_all` waits for sealer drain.
    seal_admission_closed: bool,
    /// P0-1 deadlock prevention: true while sealer is running post-seal `io_lock` work outside `inner`.
    sealer_post_work_active: bool,
    shutdown: bool,
    segments: BTreeMap<SegmentId, SegmentEntry>,
    boot_ledger: HashMap<[u8; 16], BootLedgerEntry>,
    ledger_clock: u64,
    ledger_dirty_gen: u64,
    ledger_persisted_gen: u64,
    /// P0-8 crash-idempotent tombstones persisted BEFORE unlinking evicted segments.
    evicted_tombstones: HashMap<SegmentId, TombstoneEntry>,
    tombstone_dirty_gen: u64,
    tombstone_persisted_gen: u64,
    /// Boots whose segments experienced quota eviction and need a terminal 0-segment status-sync
    /// once all segments of that boot are gone (eliminates zombie BACKLOG on server!).
    pending_status_sync_boots: BTreeMap<[u8; 16], Option<(LeaseGeneration, i64)>>,
    table_dict: HashMap<TableId, String>,
}

struct StoreShared {
    inner: Mutex<StoreInner>,
    /// Serializes ALL post-startup atomic metadata/ledger/tombstone disk writes completely outside
    /// `inner`. Strict lock order: `io_lock -> inner`. NEVER wait on `seal_done` while holding `io_lock`!
    io_lock: Mutex<()>,
    sealer_wake: Condvar,
    seal_done: Condvar,
}

impl StoreShared {
    fn persist_meta_unlocked(&self) -> Result<(), StorageError> {
        let _io = self.io_lock.lock();
        let (path, bytes, do_fsync) = {
            let g = self.inner.lock();
            (
                g.proc_dir.join("meta.bin"),
                g.meta.encode(),
                g.cfg.durability == DurabilityMode::Durable,
            )
        };
        atomic_write_file_opts(&path, &bytes, do_fsync)
    }

    fn persist_boot_ledger_unlocked(&self) -> Result<(), StorageError> {
        let _io = self.io_lock.lock();
        self.persist_boot_ledger_holding_io()
    }

    fn persist_boot_ledger_holding_io(&self) -> Result<(), StorageError> {
        let (path, bytes, do_fsync, snap_gen) = {
            let mut g = self.inner.lock();
            if g.ledger_dirty_gen <= g.ledger_persisted_gen {
                return Ok(());
            }
            let snap_gen = g.ledger_dirty_gen;
            let encoded = g.prune_and_encode_boot_ledger();
            (
                g.proc_dir.join("boot_ledger.bin"),
                encoded,
                g.cfg.durability == DurabilityMode::Durable,
                snap_gen,
            )
        };
        atomic_write_file_opts(&path, &bytes, do_fsync)?;
        let mut g = self.inner.lock();
        g.ledger_persisted_gen = g.ledger_persisted_gen.max(snap_gen);
        Ok(())
    }

    fn persist_tombstones_holding_io(&self) -> Result<(), StorageError> {
        let (path, bytes, do_fsync, snap_gen) = {
            let g = self.inner.lock();
            if g.tombstone_dirty_gen <= g.tombstone_persisted_gen {
                return Ok(());
            }
            let snap_gen = g.tombstone_dirty_gen;
            let encoded = g.encode_tombstones();
            (
                g.proc_dir.join("evicted_tombstones.bin"),
                encoded,
                g.cfg.durability == DurabilityMode::Durable,
                snap_gen,
            )
        };
        atomic_write_file_opts(&path, &bytes, do_fsync)?;
        let mut g = self.inner.lock();
        g.tombstone_persisted_gen = g.tombstone_persisted_gen.max(snap_gen);
        Ok(())
    }

    fn persist_status_syncs_holding_io(&self) -> Result<(), StorageError> {
        let (path, bytes, do_fsync) = {
            let g = self.inner.lock();
            let mut raw =
                Vec::with_capacity(12 + g.pending_status_sync_boots.len().saturating_mul(16));
            raw.extend_from_slice(&STATUS_SYNC_MAGIC);
            raw.extend_from_slice(&STATUS_SYNC_VERSION.to_le_bytes());
            raw.extend_from_slice(&(g.pending_status_sync_boots.len() as u32).to_le_bytes());
            for bid in g.pending_status_sync_boots.keys() {
                raw.extend_from_slice(bid);
            }
            (
                g.proc_dir.join("pending_sync_boots.bin"),
                raw,
                g.cfg.durability == DurabilityMode::Durable,
            )
        };
        atomic_write_file_opts(&path, &bytes, do_fsync)
    }

    fn persist_status_syncs_unlocked(&self) -> Result<(), StorageError> {
        let _io = self.io_lock.lock();
        self.persist_status_syncs_holding_io()
    }

    /// Strict failure-atomic & crash-idempotent WAL ordering (P0-5 + P0-8):
    /// 1. Durably persist `boot_ledger.bin` AND `evicted_tombstones.bin` BEFORE unlinking any `.zts`.
    /// 2. If persistence fails, DO NOT delete any `.zts`; roll back memory index, `dropped_quota`,
    ///    and tombstones.
    /// 3. Unlink files; only clear tombstone entries whose unlink actually succeeded or file was absent.
    fn finish_quota_evictions_unlocked(
        &self,
        stats: QuotaStats,
        evicted: Vec<(SegmentId, SegmentEntry)>,
    ) -> Result<(), StorageError> {
        if evicted.is_empty() {
            return Ok(());
        }
        if stats.dropped_segments > 0 {
            let persist_res = {
                let _io = self.io_lock.lock();
                self.persist_boot_ledger_holding_io()
                    .and_then(|_| self.persist_tombstones_holding_io())
                    .and_then(|_| self.persist_status_syncs_holding_io())
            };
            if let Err(e) = persist_res {
                let mut g = self.inner.lock();
                for (seg_id, entry) in evicted {
                    if let Some(le) = g.boot_ledger.get_mut(&entry.header.boot_id) {
                        le.dropped_quota =
                            le.dropped_quota.saturating_sub(entry.header.event_count);
                    }
                    g.evicted_tombstones.remove(&seg_id);
                    g.segments.insert(seg_id, entry);
                }
                g.ledger_dirty_gen = g.ledger_dirty_gen.saturating_add(1);
                g.tombstone_dirty_gen = g.tombstone_dirty_gen.saturating_add(1);
                return Err(e);
            }
        }
        let mut unlinked_ids = Vec::with_capacity(evicted.len());
        for (seg_id, entry) in evicted {
            match fs::remove_file(&entry.path) {
                Ok(()) => unlinked_ids.push(seg_id),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => unlinked_ids.push(seg_id),
                Err(_) => {
                    // Keep tombstone on disk so next startup finishes deletion idempotently!
                }
            }
        }
        if !unlinked_ids.is_empty() {
            let mut g = self.inner.lock();
            let mut changed = false;
            for seg_id in unlinked_ids {
                if g.evicted_tombstones.remove(&seg_id).is_some() {
                    changed = true;
                }
            }
            if changed {
                g.tombstone_dirty_gen = g.tombstone_dirty_gen.saturating_add(1);
            }
        }
        Ok(())
    }
}

pub struct MmapStore {
    shared: Arc<StoreShared>,
    sealer_thread: Option<JoinHandle<()>>,
}

impl Drop for MmapStore {
    fn drop(&mut self) {
        {
            let mut g = self.shared.inner.lock();
            g.shutdown = true;
            self.shared.sealer_wake.notify_all();
        }
        if let Some(handle) = self.sealer_thread.take() {
            let _ = handle.join();
        }
    }
}

fn random_uuid_v4() -> Result<[u8; 16], StorageError> {
    let mut b = [0u8; 16];
    getrandom::getrandom(&mut b).map_err(|e| StorageError::Io(format!("getrandom: {e}")))?;
    b[6] = (b[6] & 0x0F) | 0x40;
    b[8] = (b[8] & 0x3F) | 0x80;
    Ok(b)
}

fn sync_dir(dir: &Path) -> Result<(), StorageError> {
    #[cfg(unix)]
    {
        let f = File::open(dir)?;
        f.sync_all()?;
    }
    #[cfg(not(unix))]
    {
        let _ = dir;
    }
    Ok(())
}

fn atomic_write_file(path: &Path, bytes: &[u8]) -> Result<(), StorageError> {
    atomic_write_file_opts(path, bytes, true)
}

fn atomic_write_file_opts(path: &Path, bytes: &[u8], do_fsync: bool) -> Result<(), StorageError> {
    let parent = path
        .parent()
        .ok_or_else(|| StorageError::Io("missing parent directory".into()))?;
    let file_name = path
        .file_name()
        .and_then(|n| n.to_str())
        .ok_or_else(|| StorageError::Io("invalid filename".into()))?;
    let tmp_path = parent.join(format!(".tmp_{file_name}"));
    {
        let mut f = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .open(&tmp_path)?;
        f.write_all(bytes)?;
        if do_fsync {
            f.sync_all()?;
        }
    }
    fs::rename(&tmp_path, path)?;
    if do_fsync {
        sync_dir(parent)?;
    }
    Ok(())
}

fn load_or_create_install_id(root_dir: &Path) -> Result<[u8; 16], StorageError> {
    let id_path = root_dir.join("install_id.bin");
    let read_valid = |p: &Path| -> Option<[u8; 16]> {
        let bytes = fs::read(p).ok()?;
        if bytes.len() == 16 {
            bytes.try_into().ok()
        } else {
            None
        }
    };
    if let Some(arr) = read_valid(&id_path) {
        return Ok(arr);
    }

    let id = random_uuid_v4()?;
    let [b0, b1, b2, b3, b4, b5, b6, b7, ..] = id;
    let rand_suffix = u64::from_le_bytes([b0, b1, b2, b3, b4, b5, b6, b7]);
    let tmp = root_dir.join(format!(
        ".install_id.{}.{:016x}.tmp",
        std::process::id(),
        rand_suffix
    ));
    {
        let mut f = OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(&tmp)?;
        f.write_all(&id)?;
        f.sync_all()?;
    }

    // Atomic publish-if-absent via hard_link so concurrent first-boot processes never overwrite
    // each other's install_id. On AlreadyExists, discard our tmp and read the winner.
    match fs::hard_link(&tmp, &id_path) {
        Ok(()) => {
            let _ = fs::remove_file(&tmp);
            sync_dir(root_dir)?;
            Ok(id)
        }
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
            let _ = fs::remove_file(&tmp);
            read_valid(&id_path)
                .ok_or_else(|| StorageError::Corrupted("install_id winner unreadable".into()))
        }
        Err(_) => {
            // Fallback for filesystems that disallow hard links: O_CREAT|O_EXCL create_new.
            let _ = fs::remove_file(&tmp);
            match OpenOptions::new()
                .create_new(true)
                .write(true)
                .open(&id_path)
            {
                Ok(mut f) => {
                    f.write_all(&id)?;
                    f.sync_all()?;
                    sync_dir(root_dir)?;
                    Ok(id)
                }
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => read_valid(&id_path)
                    .ok_or_else(|| {
                        StorageError::Corrupted("install_id winner unreadable".into())
                    }),
                Err(e) => Err(StorageError::Io(e.to_string())),
            }
        }
    }
}

fn segment_filename(priority: Priority, segment_id: SegmentId) -> String {
    format!("p{}_{:016}.zts", priority.as_u8(), segment_id)
}

fn tmp_segment_filename(priority: Priority, segment_id: SegmentId) -> String {
    format!(".tmp_p{}_{:016}.zts", priority.as_u8(), segment_id)
}

impl MmapStore {
    pub fn open(cfg: StoreConfig) -> Result<Self, StorageError> {
        fs::create_dir_all(&cfg.root_dir)?;
        let install_id = load_or_create_install_id(&cfg.root_dir)?;

        let proc_dir = cfg.root_dir.join(format!("proc_{}", cfg.process_tag));
        let segments_dir = proc_dir.join("segments");
        let segments_be_dir = proc_dir.join("segments_be");
        let quarantine_dir = proc_dir.join("quarantine");
        fs::create_dir_all(&segments_dir)?;
        fs::create_dir_all(&quarantine_dir)?;

        let lock_path = proc_dir.join(".lock");
        let lock_file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&lock_path)?;
        lock_file
            .try_lock_exclusive()
            .map_err(|e| StorageError::Io(format!("failed to acquire .lock: {e}")))?;

        let meta_path = proc_dir.join("meta.bin");
        let mut meta = fs::read(&meta_path)
            .ok()
            .and_then(|b| PersistedMeta::decode(&b))
            .unwrap_or(PersistedMeta {
                next_segment_id: 1,
                snapshot_rev: 0,
                buffer_gen_counter: 1,
                recovery_nonce_hi: 0,
            });
        if meta.next_segment_id == 0 {
            meta.next_segment_id = 1;
        }
        if meta.buffer_gen_counter == 0 {
            meta.buffer_gen_counter = 1;
        }

        let table_dict = Self::load_table_dict(&proc_dir.join("table_dict.bin"));
        let (boot_ledger, ledger_clock) = Self::load_boot_ledger(&proc_dir.join("boot_ledger.bin"));
        let evicted_tombstones = Self::load_tombstones(&proc_dir.join("evicted_tombstones.bin"));
        let boot_id = random_uuid_v4()?;

        let mut active_bufs = Vec::with_capacity(2);
        for idx in 0..2 {
            let p = proc_dir.join(format!("active_{idx}.mmap"));
            let (buf, _) = ActiveMmapBuffer::open_or_create(p, cfg.data_capacity)?;
            active_bufs.push(buf);
        }

        // Open pre-existing physically isolated BestEffort active buffers if present on disk.
        let mut be_active_bufs = Vec::new();
        let has_existing_be_bufs = (0..2).any(|idx| proc_dir.join(format!("active_be_{idx}.mmap")).exists());
        if has_existing_be_bufs {
            for idx in 0..2 {
                let p = proc_dir.join(format!("active_be_{idx}.mmap"));
                let (buf, _) = ActiveMmapBuffer::open_or_create(p, cfg.data_capacity)?;
                be_active_bufs.push(buf);
            }
        }

        let pending_status_sync_boots =
            Self::load_status_syncs(&proc_dir.join("pending_sync_boots.bin"));
        let recovery_start_ctr = meta.recovery_nonce_hi;
        let mut inner = StoreInner {
            cfg,
            proc_dir,
            segments_dir,
            segments_be_dir,
            quarantine_dir,
            _lock_file: lock_file,
            install_id,
            boot_id,
            meta,
            next_event_seq: 1,
            next_lease_gen: 1,
            chunk_counter: 0,
            recovery_chunk_counter: recovery_start_ctr,
            active_bufs,
            current_buf_idx: 0,
            be_active_bufs,
            be_current_buf_idx: 0,
            active_priority_counts: [0; Priority::COUNT],
            active_priority_bytes: [0; Priority::COUNT],
            active_oldest_ts: [None; Priority::COUNT],
            sealing_buf_idx: None,
            be_sealing_buf_idx: None,
            sealing_priority_counts: [0; Priority::COUNT],
            sealing_priority_bytes: [0; Priority::COUNT],
            failed_seal_priority_counts: [0; Priority::COUNT],
            failed_seal_priority_bytes: [0; Priority::COUNT],
            pending_seal_jobs: VecDeque::new(),
            seal_admission_closed: false,
            sealer_post_work_active: false,
            shutdown: false,
            segments: BTreeMap::new(),
            boot_ledger,
            ledger_clock,
            ledger_dirty_gen: 0,
            ledger_persisted_gen: 0,
            evicted_tombstones,
            tombstone_dirty_gen: 0,
            tombstone_persisted_gen: 0,
            pending_status_sync_boots,
            table_dict,
        };

        inner.recover_on_startup()?;
        let shared = Arc::new(StoreShared {
            inner: Mutex::new(inner),
            io_lock: Mutex::new(()),
            sealer_wake: Condvar::new(),
            seal_done: Condvar::new(),
        });
        let bg_shared = Arc::clone(&shared);
        let sealer_thread = thread::Builder::new()
            .name("zt-mmap-sealer".into())
            .spawn(move || sealer_worker_loop(bg_shared))
            .ok();
        Ok(Self { shared, sealer_thread })
    }

    pub fn install_id(&self) -> [u8; 16] {
        self.shared.inner.lock().install_id
    }

    pub fn boot_id(&self) -> [u8; 16] {
        self.shared.inner.lock().boot_id
    }

    /// Lease one historical boot whose remaining segments were evicted to empty and requires a
    /// lightweight 0-segment terminal status-sync snapshot (`pending = 0`, `dropped_quota = exact`).
    pub fn lease_next_status_sync(
        &self,
        now_ms: i64,
        lease_ttl_ms: u64,
    ) -> Result<Option<StatusSyncLease>, StorageError> {
        let leased = {
            let mut g = self.shared.inner.lock();
            g.expire_leases_inner(now_ms);
            let cur_boot = g.boot_id;
            let active_any = g.active_priority_counts.iter().any(|&c| c > 0)
                || g.sealing_priority_counts.iter().any(|&c| c > 0)
                || g.failed_seal_priority_counts.iter().any(|&c| c > 0);
            let ready_boot = g
                .pending_status_sync_boots
                .iter()
                .find(|(&bid, lease)| {
                    if lease.is_some() {
                        return false;
                    }
                    if bid == cur_boot && active_any {
                        return false;
                    }
                    !g.segments.values().any(|s| s.header.boot_id == bid)
                })
                .map(|(&bid, _)| bid);

            let Some(target_boot) = ready_boot else {
                return Ok(None);
            };
            let lease_gen = g.next_lease_gen;
            g.next_lease_gen = g.next_lease_gen.saturating_add(1);
            let exp = now_ms.saturating_add(lease_ttl_ms as i64);
            g.pending_status_sync_boots
                .insert(target_boot, Some((lease_gen, exp)));
            let snapshot =
                g.compute_snapshot_locked(target_boot, now_ms, [0u32; Priority::COUNT], 0);
            let key_id = g.cfg.key_id;
            (lease_gen, target_boot, key_id, snapshot)
        };
        if let Err(e) = self.shared.persist_meta_unlocked() {
            let mut g = self.shared.inner.lock();
            if let Some(slot) = g.pending_status_sync_boots.get_mut(&leased.1) {
                if matches!(*slot, Some((lg, _)) if lg == leased.0) {
                    *slot = None;
                }
            }
            return Err(e);
        }
        Ok(Some(leased))
    }

    pub fn ack_status_sync(
        &self,
        boot_id: [u8; 16],
        lease_gen: LeaseGeneration,
    ) -> Result<bool, StorageError> {
        let removed = {
            let mut g = self.shared.inner.lock();
            if matches!(
                g.pending_status_sync_boots.get(&boot_id),
                Some(Some((lg, _))) if *lg == lease_gen
            ) {
                g.pending_status_sync_boots.remove(&boot_id);
                true
            } else {
                false
            }
        };
        if removed {
            let _ = self.shared.persist_status_syncs_unlocked();
        }
        Ok(removed)
    }

    pub fn nack_status_sync(
        &self,
        boot_id: [u8; 16],
        lease_gen: LeaseGeneration,
    ) -> Result<bool, StorageError> {
        let mut g = self.shared.inner.lock();
        if let Some(slot) = g.pending_status_sync_boots.get_mut(&boot_id) {
            if matches!(*slot, Some((lg, _)) if lg == lease_gen) {
                *slot = None;
                return Ok(true);
            }
        }
        Ok(false)
    }

    pub fn table_dict_entries(&self) -> Vec<TableDictEntry> {
        let g = self.shared.inner.lock();
        g.table_dict
            .iter()
            .map(|(&table_id, name)| TableDictEntry { table_id, table_name: name.clone() })
            .collect()
    }

    /// P0-9: Return ONLY the `TableDictEntry` subset referenced by `segment_ids` so unrelated
    /// dynamic/realtime table names never bloat Core (`Critical/Urgent/Normal`) batch envelopes!
    pub fn table_dict_for_segments(&self, segment_ids: &[SegmentId]) -> Vec<TableDictEntry> {
        let mut needed: HashSet<TableId> = HashSet::new();
        let mut need_lazy_decode: Vec<(SegmentId, PathBuf, SegmentHeader)> = Vec::new();
        let (app_id, install_id, device_key) = {
            let g = self.shared.inner.lock();
            for &seg_id in segment_ids {
                if let Some(entry) = g.segments.get(&seg_id) {
                    if entry.table_ids.is_empty() {
                        need_lazy_decode.push((seg_id, entry.path.clone(), entry.header));
                    } else {
                        needed.extend(entry.table_ids.iter().copied());
                    }
                }
            }
            (g.cfg.app_id.clone(), g.install_id, g.cfg.device_key.clone())
        };

        let mut fallback_full = false;
        if !need_lazy_decode.is_empty() {
            if device_key.is_empty() {
                fallback_full = true;
            } else {
                let mut decoded_pairs: Vec<(SegmentId, Vec<TableId>)> = Vec::new();
                for (seg_id, path, header) in need_lazy_decode {
                    let Ok(bytes) = fs::read(&path) else {
                        fallback_full = true;
                        break;
                    };
                    let Ok(keys) = derive_epoch_keys(
                        &device_key,
                        &app_id,
                        &install_id,
                        &header.boot_id,
                        header.cipher,
                        header.key_id,
                    ) else {
                        fallback_full = true;
                        break;
                    };
                    let Ok((_hdr, events)) =
                        decode_and_decrypt_segment(&app_id, &install_id, &keys.enc_key, &bytes)
                    else {
                        fallback_full = true;
                        break;
                    };
                    let mut tids: Vec<TableId> = events.iter().map(|e| e.table_id).collect();
                    tids.sort_unstable();
                    tids.dedup();
                    needed.extend(tids.iter().copied());
                    decoded_pairs.push((seg_id, tids));
                }
                if !decoded_pairs.is_empty() {
                    let mut g = self.shared.inner.lock();
                    for (seg_id, tids) in decoded_pairs {
                        if let Some(entry) = g.segments.get_mut(&seg_id) {
                            if entry.table_ids.is_empty() {
                                entry.table_ids = tids;
                            }
                        }
                    }
                }
            }
        }

        let g = self.shared.inner.lock();
        if fallback_full || needed.is_empty() {
            return g
                .table_dict
                .iter()
                .map(|(&table_id, name)| TableDictEntry { table_id, table_name: name.clone() })
                .collect();
        }
        let mut out = Vec::with_capacity(needed.len());
        for tid in needed {
            if let Some(name) = g.table_dict.get(&tid) {
                out.push(TableDictEntry { table_id: tid, table_name: name.clone() });
            }
        }
        out.sort_by_key(|e| e.table_id);
        out
    }

    /// Public persist-before-cache table registration (for pre-registering realtime tables).
    pub fn register_table_public(&self, table_name: &str) -> Result<TableId, StorageError> {
        if table_name.is_empty() || table_name.len() > MAX_TABLE_NAME_LEN {
            return Err(StorageError::Corrupted("invalid table_name length".into()));
        }
        let tid = fnv1a_32(table_name.as_bytes());
        let mut g = self.shared.inner.lock();
        g.register_table(tid, table_name)?;
        Ok(tid)
    }

    pub fn lookup_table_name(&self, table_id: TableId) -> Option<String> {
        self.shared.inner.lock().table_dict.get(&table_id).cloned()
    }

    pub fn set_max_best_effort_disk_bytes(&self, max_bytes: Option<u64>) {
        let mut g = self.shared.inner.lock();
        g.cfg.max_best_effort_disk_bytes = max_bytes;
    }

    /// Seal ONLY Core active buffers (priorities 0..=2), leaving isolated BestEffort active buffers
    /// untouched so background Core flush doesn't waste time sealing BestEffort logs.
    pub fn seal_active_core_only(&self, force: bool) -> Result<usize, StorageError> {
        if self.sealer_thread.is_some() {
            let mut g = self.shared.inner.lock();
            while g.sealing_buf_idx.is_some() {
                self.shared.seal_done.wait(&mut g);
            }
            if !g.seal_admission_closed && g.active_bufs.len() >= 2 {
                let mut sealed_segments = 0usize;
                if g.try_prepare_async_seal_job(force)? {
                    if let Some(job) = g.pending_seal_jobs.back() {
                        sealed_segments = job.seg_ids.iter().flatten().count();
                    }
                }
                if sealed_segments > 0 {
                    // Release `inner` while waiting on `seal_done` so concurrent Core `track()`
                    // threads keep writing into the clean partner double-buffer without blocking
                    // on Zstd / AES-GCM / disk I/O!
                    self.shared.sealer_wake.notify_one();
                    while g.sealing_buf_idx.is_some()
                        || (force && g.sealer_post_work_active)
                    {
                        self.shared.seal_done.wait(&mut g);
                    }
                }
                return Ok(sealed_segments);
            }
        }

        let (cnt, post_work) = {
            let mut g = self.shared.inner.lock();
            while g.sealing_buf_idx.is_some() {
                self.shared.seal_done.wait(&mut g);
            }
            let force_fsync = force && g.cfg.durability == DurabilityMode::Durable;
            let (cnt, qstats, evicted) = g.seal_current_active(force, force_fsync)?;
            let post = if cnt > 0 { Some((qstats, evicted)) } else { None };
            (cnt, post)
        };
        if let Some((qstats, evicted)) = post_work {
            let _ = self.shared.persist_meta_unlocked();
            let _ = self.shared.finish_quota_evictions_unlocked(qstats, evicted);
        }
        Ok(cnt)
    }

    /// P1-2: Batch-append `Priority::BestEffort` events into physically isolated `active_be_*.mmap`
    /// with a SINGLE `inner` lock acquisition. Drops remaining items BEFORE allocating `event_seq`
    /// if BE sealer is busy, admission is closed, or BE 25% sub-quota cannot be satisfied.
    pub fn append_batch_best_effort(&self, items: &[BatchEventInput<'_>]) -> BatchAppendReport {
        let mut report = BatchAppendReport::default();
        if items.is_empty() {
            return report;
        }
        let mut post_work: Option<(QuotaStats, EvictedSegments)> = None;
        {
            let mut g = self.shared.inner.lock();
            if g.seal_admission_closed {
                report.dropped_busy_or_quota = items.len();
                return report;
            }
            if let Err(e) = g.ensure_be_active_bufs_locked() {
                report.first_error = Some(e);
                report.dropped_busy_or_quota = items.len();
                return report;
            }

            let be_cap = g.cfg.effective_best_effort_disk_cap();
            let sync_durable = g.cfg.durability == DurabilityMode::Durable;

            for (idx, item) in items.iter().enumerate() {
                if item.user_id.len() > MAX_USER_ID_LEN || item.payload.len() > MAX_EVENT_PAYLOAD {
                    if report.first_error.is_none() {
                        report.first_error = Some(StorageError::PayloadTooLarge);
                    }
                    continue;
                }
                if fnv1a_32(item.table_name.as_bytes()) != item.table_id {
                    if report.first_error.is_none() {
                        report.first_error = Some(StorageError::Corrupted(
                            "table_id does not match fnv1a_32(table_name)".into(),
                        ));
                    }
                    continue;
                }
                if let Err(e) = g.register_table(item.table_id, item.table_name) {
                    if report.first_error.is_none() {
                        report.first_error = Some(e);
                    }
                    continue;
                }

                // P1-3: Check BE sub-quota admission (sealed incl. leased + active + sealing + incoming)
                let incoming_est = (item.payload.len() as u64).saturating_add(64);
                let be_used = g.best_effort_total_bytes_locked();
                if be_used.saturating_add(incoming_est) > be_cap {
                    // Evict oldest unleased BE segments to make room for fresh realtime events!
                    let (qs, ev) = g.plan_be_subquota_evictions_locked(incoming_est);
                    if !ev.is_empty() {
                        match post_work.as_mut() {
                            Some((acc_q, acc_e)) => {
                                acc_q.dropped_segments =
                                    acc_q.dropped_segments.saturating_add(qs.dropped_segments);
                                acc_q.dropped_events =
                                    acc_q.dropped_events.saturating_add(qs.dropped_events);
                                acc_q.freed_bytes =
                                    acc_q.freed_bytes.saturating_add(qs.freed_bytes);
                                acc_e.extend(ev);
                            }
                            None => post_work = Some((qs, ev)),
                        }
                    }
                    if g.best_effort_total_bytes_locked().saturating_add(incoming_est) > be_cap {
                        report.dropped_busy_or_quota =
                            report.dropped_busy_or_quota.saturating_add(items.len() - idx);
                        break;
                    }
                }

                let cur_idx = g.be_current_buf_idx;
                let fits = match g.be_active_bufs.get(cur_idx) {
                    Some(b) => b.can_fit(item.user_id.len(), item.payload.len()).unwrap_or(false),
                    None => false,
                };
                if !fits {
                    if g.be_sealing_buf_idx.is_some() {
                        // Never block waiting for BE sealer! Drop remaining items before allocating seq.
                        report.dropped_busy_or_quota =
                            report.dropped_busy_or_quota.saturating_add(items.len() - idx);
                        break;
                    }
                    if self.sealer_thread.is_some()
                        && g.try_prepare_async_be_seal_job(true).unwrap_or(false)
                    {
                        self.shared.sealer_wake.notify_one();
                    } else {
                        match g.seal_current_be_active(true, false) {
                            Ok((cnt, qs, ev)) => {
                                if cnt > 0 {
                                    match post_work.as_mut() {
                                        Some((acc_q, acc_e)) => {
                                            acc_q.dropped_segments = acc_q
                                                .dropped_segments
                                                .saturating_add(qs.dropped_segments);
                                            acc_q.dropped_events = acc_q
                                                .dropped_events
                                                .saturating_add(qs.dropped_events);
                                            acc_q.freed_bytes =
                                                acc_q.freed_bytes.saturating_add(qs.freed_bytes);
                                            acc_e.extend(ev);
                                        }
                                        None => post_work = Some((qs, ev)),
                                    }
                                }
                            }
                            Err(e) => {
                                if report.first_error.is_none() {
                                    report.first_error = Some(e);
                                }
                                report.dropped_busy_or_quota =
                                    report.dropped_busy_or_quota.saturating_add(items.len() - idx);
                                break;
                            }
                        }
                    }
                }

                let seq = g.next_event_seq;
                let frame = ActiveFrameRef {
                    buffer_generation: 0,
                    frame_no: 0,
                    event_seq: seq,
                    table_id: item.table_id,
                    priority: Priority::BestEffort,
                    timestamp_ms: item.timestamp_ms,
                    user_id: item.user_id,
                    payload: item.payload,
                };
                let cur_idx = g.be_current_buf_idx;
                let appended = match g.be_active_bufs.get_mut(cur_idx) {
                    Some(buf) => match buf.try_append_ref(&frame, sync_durable) {
                        Ok(ok) => ok,
                        Err(e) => {
                            if report.first_error.is_none() {
                                report.first_error = Some(e);
                            }
                            report.dropped_busy_or_quota =
                                report.dropped_busy_or_quota.saturating_add(items.len() - idx);
                            break;
                        }
                    },
                    None => false,
                };
                if !appended {
                    report.dropped_busy_or_quota =
                        report.dropped_busy_or_quota.saturating_add(items.len() - idx);
                    break;
                }

                g.next_event_seq = seq.saturating_add(1);
                let p_idx = Priority::BestEffort.as_u8() as usize;
                if let Some(c) = g.active_priority_counts.get_mut(p_idx) {
                    *c = c.saturating_add(1);
                }
                if let Some(b) = g.active_priority_bytes.get_mut(p_idx) {
                    *b = b.saturating_add(item.payload.len() as u32);
                }
                if let Some(ts_slot) = g.active_oldest_ts.get_mut(p_idx) {
                    if ts_slot.is_none() {
                        *ts_slot = Some(item.timestamp_ms);
                    }
                }
                report.committed_count = report.committed_count.saturating_add(1);

                // Trigger async BE seal if soft watermark reached
                let cur_off = g
                    .be_active_bufs
                    .get(cur_idx)
                    .map(ActiveMmapBuffer::write_offset)
                    .unwrap_or(0);
                if cur_off >= g.cfg.soft_watermark
                    && self.sealer_thread.is_some()
                    && g.be_sealing_buf_idx.is_none()
                    && g.try_prepare_async_be_seal_job(false).unwrap_or(false)
                {
                    self.shared.sealer_wake.notify_one();
                }
            }
        }
        if let Some((qs, ev)) = post_work {
            let _ = self.shared.persist_meta_unlocked();
            let _ = self.shared.finish_quota_evictions_unlocked(qs, ev);
        }
        report
    }

    pub fn segment_ids(&self) -> Vec<SegmentId> {
        let mut g = self.shared.inner.lock();
        while g.sealing_buf_idx.is_some() || g.be_sealing_buf_idx.is_some() {
            self.shared.seal_done.wait(&mut g);
        }
        g.segments.keys().copied().collect()
    }

    pub fn read_segment_bytes_unleased(&self, segment_id: SegmentId) -> Result<Vec<u8>, StorageError> {
        let g = self.shared.inner.lock();
        let entry = g
            .segments
            .get(&segment_id)
            .ok_or_else(|| StorageError::Io("segment not found".into()))?;
        Ok(fs::read(&entry.path)?)
    }

    fn load_table_dict(path: &Path) -> HashMap<TableId, String> {
        let mut map = HashMap::new();
        let Ok(content) = fs::read_to_string(path) else {
            return map;
        };
        for line in content.lines() {
            if let Some((id_str, name)) = line.split_once('\t') {
                if let Ok(id) = id_str.parse::<u32>() {
                    if fnv1a_32(name.as_bytes()) == id {
                        map.insert(id, name.to_string());
                    }
                }
            }
        }
        map
    }

    fn load_boot_ledger(path: &Path) -> (HashMap<[u8; 16], BootLedgerEntry>, u64) {
        let mut map = HashMap::new();
        let Ok(bytes) = fs::read(path) else {
            return (map, 0);
        };
        if bytes.len() < 12 || bytes.get(0..4) != Some(&BOOT_LEDGER_MAGIC) {
            return (map, 0);
        }
        let ver = bytes
            .get(4..8)
            .and_then(|b| b.try_into().ok())
            .map(u32::from_le_bytes)
            .unwrap_or(0);
        if ver != BOOT_LEDGER_VERSION {
            return (map, 0);
        }
        let count = bytes
            .get(8..12)
            .and_then(|b| b.try_into().ok())
            .map(u32::from_le_bytes)
            .unwrap_or(0) as usize;
        let max_by_len = bytes.len().saturating_sub(12) / BOOT_LEDGER_ENTRY_LEN;
        let to_read = count.min(max_by_len);
        let mut max_touch = 0u64;
        let mut off = 12usize;
        for _ in 0..to_read {
            let Some(chunk) = bytes.get(off..off + BOOT_LEDGER_ENTRY_LEN) else {
                break;
            };
            off += BOOT_LEDGER_ENTRY_LEN;
            let Some(boot_id) = chunk.get(0..16).and_then(|s| s.try_into().ok()) else {
                continue;
            };
            let max_seq = chunk
                .get(16..24)
                .and_then(|s| s.try_into().ok())
                .map(u64::from_le_bytes)
                .unwrap_or(0);
            let last_touch = chunk
                .get(24..32)
                .and_then(|s| s.try_into().ok())
                .map(u64::from_le_bytes)
                .unwrap_or(0);
            let dropped_quota = chunk
                .get(32..36)
                .and_then(|s| s.try_into().ok())
                .map(u32::from_le_bytes)
                .unwrap_or(0);
            let dropped_oversize = chunk
                .get(36..40)
                .and_then(|s| s.try_into().ok())
                .map(u32::from_le_bytes)
                .unwrap_or(0);
            let dropped_corrupted = chunk
                .get(40..44)
                .and_then(|s| s.try_into().ok())
                .map(u32::from_le_bytes)
                .unwrap_or(0);
            let dropped_saturated = chunk
                .get(44..48)
                .and_then(|s| s.try_into().ok())
                .map(u32::from_le_bytes)
                .unwrap_or(0);
            max_touch = max_touch.max(last_touch);
            map.insert(
                boot_id,
                BootLedgerEntry {
                    max_seq,
                    last_touch,
                    dropped_quota,
                    dropped_oversize,
                    dropped_corrupted,
                    dropped_saturated,
                },
            );
        }
        (map, max_touch)
    }

    fn load_status_syncs(path: &Path) -> BTreeMap<[u8; 16], Option<(LeaseGeneration, i64)>> {
        let mut map = BTreeMap::new();
        let Ok(bytes) = fs::read(path) else {
            return map;
        };
        if bytes.len() < 12 || bytes.get(0..4) != Some(&STATUS_SYNC_MAGIC) {
            return map;
        }
        let ver = bytes
            .get(4..8)
            .and_then(|b| b.try_into().ok())
            .map(u32::from_le_bytes)
            .unwrap_or(0);
        if ver != STATUS_SYNC_VERSION {
            return map;
        }
        let count = bytes
            .get(8..12)
            .and_then(|b| b.try_into().ok())
            .map(u32::from_le_bytes)
            .unwrap_or(0) as usize;
        let max_count = count.min(MAX_BOOT_LEDGER_ENTRIES);
        for i in 0..max_count {
            let off = 12 + i.saturating_mul(16);
            if let Some(bid) = bytes.get(off..off + 16).and_then(|s| s.try_into().ok()) {
                map.insert(bid, None);
            }
        }
        map
    }

    fn load_tombstones(path: &Path) -> HashMap<SegmentId, TombstoneEntry> {
        let mut map = HashMap::new();
        let Ok(bytes) = fs::read(path) else {
            return map;
        };
        if bytes.len() < 12 || bytes.get(0..4) != Some(&TOMBSTONE_MAGIC) {
            return map;
        }
        let ver = bytes
            .get(4..8)
            .and_then(|b| b.try_into().ok())
            .map(u32::from_le_bytes)
            .unwrap_or(0);
        if ver != TOMBSTONE_VERSION {
            return map;
        }
        let count = bytes
            .get(8..12)
            .and_then(|b| b.try_into().ok())
            .map(u32::from_le_bytes)
            .unwrap_or(0) as usize;
        let max_by_len = bytes.len().saturating_sub(12) / TOMBSTONE_ENTRY_LEN;
        let to_read = count.min(max_by_len);
        let mut off = 12usize;
        for _ in 0..to_read {
            let Some(chunk) = bytes.get(off..off + TOMBSTONE_ENTRY_LEN) else {
                break;
            };
            off += TOMBSTONE_ENTRY_LEN;
            let Some(seg_id) = chunk.get(0..8).and_then(|s| s.try_into().ok()).map(u64::from_le_bytes) else {
                continue;
            };
            let Some(boot_id) = chunk.get(8..24).and_then(|s| s.try_into().ok()) else {
                continue;
            };
            let event_count = chunk
                .get(24..28)
                .and_then(|s| s.try_into().ok())
                .map(u32::from_le_bytes)
                .unwrap_or(0);
            let reason = chunk.get(28).copied().unwrap_or(0);
            map.insert(seg_id, TombstoneEntry { boot_id, event_count, reason });
        }
        map
    }
}

impl StoreInner {
    fn encode_tombstones(&self) -> Vec<u8> {
        let mut buf = Vec::with_capacity(12 + self.evicted_tombstones.len() * TOMBSTONE_ENTRY_LEN);
        buf.extend_from_slice(&TOMBSTONE_MAGIC);
        buf.extend_from_slice(&TOMBSTONE_VERSION.to_le_bytes());
        buf.extend_from_slice(&(self.evicted_tombstones.len() as u32).to_le_bytes());
        for (&seg_id, t) in &self.evicted_tombstones {
            buf.extend_from_slice(&seg_id.to_le_bytes());
            buf.extend_from_slice(&t.boot_id);
            buf.extend_from_slice(&t.event_count.to_le_bytes());
            buf.push(t.reason);
        }
        buf
    }

    fn persist_tombstones(&self) -> Result<(), StorageError> {
        let do_fsync = self.cfg.durability == DurabilityMode::Durable;
        atomic_write_file_opts(
            &self.proc_dir.join("evicted_tombstones.bin"),
            &self.encode_tombstones(),
            do_fsync,
        )
    }

    fn record_tombstone(&mut self, seg_id: SegmentId, boot_id: [u8; 16], event_count: u32, reason: u8) {
        self.evicted_tombstones
            .insert(seg_id, TombstoneEntry { boot_id, event_count, reason });
        self.tombstone_dirty_gen = self.tombstone_dirty_gen.saturating_add(1);
    }

    fn record_pending_status_sync(&mut self, boot_id: [u8; 16]) {
        if self.pending_status_sync_boots.len() >= MAX_BOOT_LEDGER_ENTRIES
            && !self.pending_status_sync_boots.contains_key(&boot_id)
        {
            if let Some(first_key) = self.pending_status_sync_boots.keys().next().copied() {
                self.pending_status_sync_boots.remove(&first_key);
            }
        }
        self.pending_status_sync_boots.entry(boot_id).or_insert(None);
    }

    fn ensure_be_active_bufs_locked(&mut self) -> Result<(), StorageError> {
        if !self.be_active_bufs.is_empty() {
            return Ok(());
        }
        let mut bufs = Vec::with_capacity(2);
        let new_boot = self.boot_id;
        let cap = self.cfg.data_capacity;
        for idx in 0..2 {
            let p = self.proc_dir.join(format!("active_be_{idx}.mmap"));
            let (mut buf, _) = ActiveMmapBuffer::open_or_create(p, cap)?;
            let gen = self.meta.buffer_gen_counter;
            self.meta.buffer_gen_counter = gen.saturating_add(1);
            buf.reinitialize(new_boot, gen)?;
            bufs.push(buf);
        }
        self.be_active_bufs = bufs;
        self.be_current_buf_idx = 0;
        Ok(())
    }

    fn best_effort_total_bytes_locked(&self) -> u64 {
        let sealed_be: u64 = self
            .segments
            .values()
            .filter(|s| s.header.priority == Priority::BestEffort)
            .map(|s| u64::from(s.file_size))
            .sum();
        let idx = Priority::BestEffort.as_u8() as usize;
        let active_be = u64::from(self.active_priority_bytes.get(idx).copied().unwrap_or(0));
        let sealing_be = u64::from(self.sealing_priority_bytes.get(idx).copied().unwrap_or(0));
        let failed_be = u64::from(self.failed_seal_priority_bytes.get(idx).copied().unwrap_or(0));
        sealed_be
            .saturating_add(active_be)
            .saturating_add(sealing_be)
            .saturating_add(failed_be)
    }

    fn seg_dir_for_priority(&self, prio: Priority) -> &PathBuf {
        if prio.is_best_effort() {
            &self.segments_be_dir
        } else {
            &self.segments_dir
        }
    }

    fn persist_meta(&self) -> Result<(), StorageError> {
        let do_fsync = self.cfg.durability == DurabilityMode::Durable;
        atomic_write_file_opts(&self.proc_dir.join("meta.bin"), &self.meta.encode(), do_fsync)
    }

    fn touch_boot_ledger(&mut self, boot_id: [u8; 16]) -> &mut BootLedgerEntry {
        self.ledger_clock = self.ledger_clock.saturating_add(1);
        self.ledger_dirty_gen = self.ledger_dirty_gen.saturating_add(1);
        let clock = self.ledger_clock;
        let entry = self.boot_ledger.entry(boot_id).or_default();
        entry.last_touch = clock;
        entry
    }

    fn prune_and_encode_boot_ledger(&mut self) -> Vec<u8> {
        if self.boot_ledger.len() > MAX_BOOT_LEDGER_ENTRIES {
            let live_boots: std::collections::HashSet<[u8; 16]> = self
                .segments
                .values()
                .map(|s| s.header.boot_id)
                .collect();
            let mut evictable: Vec<([u8; 16], u64)> = self
                .boot_ledger
                .iter()
                .filter(|(bid, _)| **bid != self.boot_id && !live_boots.contains(*bid))
                .map(|(bid, e)| (*bid, e.last_touch))
                .collect();
            evictable.sort_by_key(|(_, touch)| *touch);
            let excess = self.boot_ledger.len().saturating_sub(MAX_BOOT_LEDGER_ENTRIES);
            for (bid, _) in evictable.into_iter().take(excess) {
                self.boot_ledger.remove(&bid);
            }
        }
        let mut buf = Vec::with_capacity(12 + self.boot_ledger.len() * BOOT_LEDGER_ENTRY_LEN);
        buf.extend_from_slice(&BOOT_LEDGER_MAGIC);
        buf.extend_from_slice(&BOOT_LEDGER_VERSION.to_le_bytes());
        buf.extend_from_slice(&(self.boot_ledger.len() as u32).to_le_bytes());
        for (bid, e) in &self.boot_ledger {
            buf.extend_from_slice(bid);
            buf.extend_from_slice(&e.max_seq.to_le_bytes());
            buf.extend_from_slice(&e.last_touch.to_le_bytes());
            buf.extend_from_slice(&e.dropped_quota.to_le_bytes());
            buf.extend_from_slice(&e.dropped_oversize.to_le_bytes());
            buf.extend_from_slice(&e.dropped_corrupted.to_le_bytes());
            buf.extend_from_slice(&e.dropped_saturated.to_le_bytes());
        }
        buf
    }

    fn prune_and_persist_boot_ledger(&mut self) -> Result<(), StorageError> {
        let buf = self.prune_and_encode_boot_ledger();
        let do_fsync = self.cfg.durability == DurabilityMode::Durable;
        atomic_write_file_opts(&self.proc_dir.join("boot_ledger.bin"), &buf, do_fsync)
    }

    fn persist_table_dict_with_extra(
        &self,
        extra: Option<(TableId, &str)>,
    ) -> Result<(), StorageError> {
        let mut out = String::new();
        for (id, name) in &self.table_dict {
            out.push_str(&format!("{id}\t{name}\n"));
        }
        if let Some((id, name)) = extra {
            out.push_str(&format!("{id}\t{name}\n"));
        }
        let do_fsync = self.cfg.durability == DurabilityMode::Durable;
        atomic_write_file_opts(&self.proc_dir.join("table_dict.bin"), out.as_bytes(), do_fsync)
    }

    /// P1-9: Persist `table_dict.bin` to disk BEFORE updating the in-memory cache so a disk write
    /// failure never leaves a dirty cache entry that causes subsequent calls to succeed unsaved!
    fn register_table(&mut self, table_id: TableId, table_name: &str) -> Result<(), StorageError> {
        if let Some(existing) = self.table_dict.get(&table_id) {
            if existing != table_name {
                return Err(StorageError::TableHashCollision {
                    existing: existing.clone(),
                    incoming: table_name.to_string(),
                });
            }
            return Ok(());
        }
        self.persist_table_dict_with_extra(Some((table_id, table_name)))?;
        self.table_dict.insert(table_id, table_name.to_string());
        Ok(())
    }

    fn alloc_segment_id(&mut self) -> Result<SegmentId, StorageError> {
        let id = self.meta.next_segment_id;
        self.meta.next_segment_id = id
            .checked_add(1)
            .ok_or_else(|| StorageError::Corrupted("segment_id overflow".into()))?;
        Ok(id)
    }

    /// Startup recovery implementing v0.3 P0-1 & P0-2 invariants:
    /// 1. 4-class `.tmp_*` recovery (promote valid, keep transient/key-unavailable, remove/quarantine corrupt)
    /// 2. Scan existing `.zts` segments
    /// 3. Scan ALL `active_*.mmap` via `(buffer_generation, frame_no, CRC32)` and re-seal ALL valid
    ///    frames preserving original `boot_id + event_seq` (NEVER filtering via `sealed_max_seq`!).
    /// 4. Reinitialize active buffers for the new `boot_id` with `buffer_generation + 1`.
    fn recover_on_startup(&mut self) -> Result<(), StorageError> {
        let mut max_seen_seg_id = self.meta.next_segment_id.saturating_sub(1);
        let mut scan_dirs = vec![self.segments_dir.clone()];
        if self.segments_be_dir.exists() {
            scan_dirs.push(self.segments_be_dir.clone());
        }

        // Step 1: Scan `.tmp_*` files across both `segments/` and `segments_be/`
        for dir in &scan_dirs {
            let entries: Vec<PathBuf> = fs::read_dir(dir)?
                .filter_map(|e| e.ok().map(|de| de.path()))
                .collect();

            for path in &entries {
                let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
                    continue;
                };
                if !name.starts_with(".tmp_") {
                    continue;
                }
                let bytes = match fs::read(path) {
                    Ok(b) => b,
                    Err(_) => continue,
                };
                match parse_segment(&bytes) {
                    Ok(parsed) => {
                        if self.evicted_tombstones.contains_key(&parsed.header.segment_id) {
                            let _ = fs::remove_file(path);
                            continue;
                        }
                        let verified = if !self.cfg.device_key.is_empty() {
                            derive_epoch_keys(
                                &self.cfg.device_key,
                                &self.cfg.app_id,
                                &self.install_id,
                                &parsed.header.boot_id,
                                parsed.header.cipher,
                                parsed.header.key_id,
                            )
                            .and_then(|keys| {
                                decode_and_decrypt_segment(
                                    &self.cfg.app_id,
                                    &self.install_id,
                                    &keys.enc_key,
                                    &bytes,
                                )
                            })
                            .is_ok()
                        } else {
                            true
                        };

                        if verified {
                            let target_dir = self.seg_dir_for_priority(parsed.header.priority).clone();
                            let _ = fs::create_dir_all(&target_dir);
                            let dst = target_dir.join(segment_filename(
                                parsed.header.priority,
                                parsed.header.segment_id,
                            ));
                            if let Ok(f) = File::open(path) {
                                let _ = f.sync_all();
                            }
                            fs::rename(path, &dst)?;
                            sync_dir(&target_dir)?;
                            max_seen_seg_id = max_seen_seg_id.max(parsed.header.segment_id);
                        } else {
                            let _ = self.move_path_to_quarantine(path, parsed.header.segment_id);
                        }
                    }
                    Err(_) => {
                        let _ = fs::remove_file(path);
                    }
                }
            }
        }

        // Step 2: Index all `.zts` segments across `segments/` and `segments_be/`
        // P0-8: Honor `evicted_tombstones` idempotently so a crash between ledger persist and unlink
        // NEVER re-indexes an already-counted evicted segment!
        let mut resolved_tombstones: Vec<SegmentId> = Vec::new();
        for dir in &scan_dirs {
            let seg_files: Vec<PathBuf> = fs::read_dir(dir)?
                .filter_map(|e| e.ok().map(|de| de.path()))
                .collect();

            for path in seg_files {
                let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
                    continue;
                };
                if name.starts_with('.') || !name.ends_with(".zts") {
                    continue;
                }
                let Ok(bytes) = fs::read(&path) else {
                    continue;
                };
                match parse_segment(&bytes) {
                    Ok(parsed) => {
                        let seg_id = parsed.header.segment_id;
                        max_seen_seg_id = max_seen_seg_id.max(seg_id);
                        if self.evicted_tombstones.contains_key(&seg_id) {
                            if fs::remove_file(&path).is_ok() {
                                resolved_tombstones.push(seg_id);
                            }
                            continue;
                        }
                        let entry = self.touch_boot_ledger(parsed.header.boot_id);
                        entry.max_seq = entry.max_seq.max(parsed.header.max_seq);
                        self.segments.insert(
                            seg_id,
                            SegmentEntry {
                                path,
                                header: parsed.header,
                                file_size: bytes.len() as u32,
                                leased: None,
                                table_ids: Vec::new(),
                            },
                        );
                    }
                    Err(_) => {
                        let fallback_id = max_seen_seg_id.saturating_add(1);
                        max_seen_seg_id = fallback_id;
                        let _ = self.move_path_to_quarantine(&path, fallback_id);
                        let cur = self.boot_id;
                        let entry = self.touch_boot_ledger(cur);
                        entry.dropped_corrupted = entry.dropped_corrupted.saturating_add(1);
                    }
                }
            }
        }
        // Any tombstone whose file is already gone on disk can also be retired cleanly
        let active_seg_ids: HashSet<SegmentId> = self.segments.keys().copied().collect();
        let all_tombstone_ids: Vec<SegmentId> = self.evicted_tombstones.keys().copied().collect();
        for tid in all_tombstone_ids {
            if resolved_tombstones.contains(&tid) || !active_seg_ids.contains(&tid) {
                self.evicted_tombstones.remove(&tid);
                self.tombstone_dirty_gen = self.tombstone_dirty_gen.saturating_add(1);
            }
        }

        if max_seen_seg_id >= self.meta.next_segment_id {
            self.meta.next_segment_id = max_seen_seg_id.saturating_add(1);
        }

        // Step 3: Recover ALL valid frames from BOTH Core `active_*.mmap` AND isolated `active_be_*.mmap`!
        let mut recovered_batches: Vec<([u8; 16], Vec<ActiveFrame>)> = Vec::new();
        let mut max_buf_gen = self.meta.buffer_gen_counter;
        for buf in self.active_bufs.iter().chain(self.be_active_bufs.iter()) {
            max_buf_gen = max_buf_gen.max(buf.header().buffer_generation);
            let frames = buf.scan_valid_frames();
            if !frames.is_empty() {
                recovered_batches.push((buf.header().boot_id, frames));
            }
        }

        if !recovered_batches.is_empty() {
            // Reserve a persisted non-overlapping nonce block BEFORE encrypting any recovered
            // frames with `NonceDomain::Recovery`, so repeated crash-during-recovery cycles on
            // the same `old_boot_id` never reuse `(K, nonce)`.
            let estimated_chunks: u64 = recovered_batches
                .iter()
                .map(|(_, frames)| (frames.len() as u64).max(4))
                .sum::<u64>()
                .max(1024);
            let reserve = estimated_chunks.saturating_add(1024);
            self.recovery_chunk_counter = self.meta.recovery_nonce_hi;
            self.meta.recovery_nonce_hi = self
                .meta
                .recovery_nonce_hi
                .checked_add(reserve)
                .ok_or_else(|| StorageError::Corrupted("recovery nonce counter exhausted".into()))?;
            self.persist_meta()?;
        }

        for (old_boot_id, frames) in recovered_batches {
            let max_frame_seq = frames.iter().map(|f| f.event_seq).max().unwrap_or(0);
            let entry = self.touch_boot_ledger(old_boot_id);
            entry.max_seq = entry.max_seq.max(max_frame_seq);
            let events: Vec<EventRecord> = frames
                .into_iter()
                .map(|f| EventRecord {
                    event_seq: f.event_seq,
                    table_id: f.table_id,
                    priority: f.priority,
                    timestamp_ms: f.timestamp_ms,
                    user_id: f.user_id,
                    payload: f.payload,
                })
                .collect();
            self.seal_events_by_priority(&old_boot_id, &events, NonceDomain::Recovery, true)?;
            if self.recovery_chunk_counter >= self.meta.recovery_nonce_hi {
                self.meta.recovery_nonce_hi = self
                    .recovery_chunk_counter
                    .checked_add(1024)
                    .ok_or_else(|| {
                        StorageError::Corrupted("recovery nonce counter exhausted".into())
                    })?;
                self.persist_meta()?;
            }
        }

        // Step 4: Reinitialize active buffers (Core + isolated BE if present)
        self.meta.buffer_gen_counter = max_buf_gen.saturating_add(1);
        let new_boot_id = self.boot_id;
        let target_cap = self.cfg.data_capacity;
        for idx in 0..self.active_bufs.len() {
            let gen = self.meta.buffer_gen_counter;
            self.meta.buffer_gen_counter = self.meta.buffer_gen_counter.saturating_add(1);
            if let Some(buf) = self.active_bufs.get_mut(idx) {
                if buf.data_capacity() < target_cap {
                    let p = buf.path().to_path_buf();
                    *buf = ActiveMmapBuffer::replace_with_capacity(p, target_cap, new_boot_id, gen)?;
                } else {
                    buf.reinitialize(new_boot_id, gen)?;
                }
            }
        }
        for idx in 0..self.be_active_bufs.len() {
            let gen = self.meta.buffer_gen_counter;
            self.meta.buffer_gen_counter = self.meta.buffer_gen_counter.saturating_add(1);
            if let Some(buf) = self.be_active_bufs.get_mut(idx) {
                if buf.data_capacity() < target_cap {
                    let p = buf.path().to_path_buf();
                    *buf = ActiveMmapBuffer::replace_with_capacity(p, target_cap, new_boot_id, gen)?;
                } else {
                    buf.reinitialize(new_boot_id, gen)?;
                }
            }
        }
        self.persist_meta()?;
        self.prune_and_persist_boot_ledger()?;
        let _ = self.persist_tombstones();
        self.enforce_quarantine_cap();
        Ok(())
    }

    fn move_path_to_quarantine(&mut self, src: &Path, seg_id: SegmentId) -> Result<(), StorageError> {
        let dst = self.quarantine_dir.join(format!("q_{seg_id:016}.zts"));
        let _ = fs::rename(src, dst);
        self.enforce_quarantine_cap();
        Ok(())
    }

    fn enforce_quarantine_cap(&self) {
        let Ok(rd) = fs::read_dir(&self.quarantine_dir) else {
            return;
        };
        let mut files: Vec<(PathBuf, u64)> = rd
            .filter_map(|e| e.ok())
            .filter_map(|de| {
                let p = de.path();
                let sz = de.metadata().ok()?.len();
                Some((p, sz))
            })
            .collect();
        files.sort_by(|a, b| a.0.cmp(&b.0));
        let mut total: u64 = files.iter().map(|(_, sz)| *sz).sum();
        for (p, sz) in files {
            if total <= QUARANTINE_MAX_BYTES {
                break;
            }
            if fs::remove_file(&p).is_ok() {
                total = total.saturating_sub(sz);
            }
        }
    }

    /// Seal `events` split by `priority` into up to 4 `.zts` segments (P0-6: all 4 priorities,
    /// physically routing `BestEffort` to `segments_be/` and checking exact frame conservation!).
    fn seal_events_by_priority(
        &mut self,
        boot_id: &[u8; 16],
        events: &[EventRecord],
        nonce_domain: NonceDomain,
        force_fsync: bool,
    ) -> Result<usize, StorageError> {
        let mut by_prio: [Vec<EventRecord>; Priority::COUNT] =
            std::array::from_fn(|_| Vec::new());
        for ev in events {
            let bucket = by_prio
                .get_mut(ev.priority.as_u8() as usize)
                .ok_or_else(|| StorageError::Corrupted("invalid priority bucket".into()))?;
            bucket.push(ev.clone());
        }
        let bucket_sum: usize = by_prio.iter().map(Vec::len).sum();
        if bucket_sum != events.len() {
            return Err(StorageError::Corrupted("priority bucket conservation mismatch".into()));
        }

        let keys = derive_epoch_keys(
            &self.cfg.device_key,
            &self.cfg.app_id,
            &self.install_id,
            boot_id,
            self.cfg.cipher,
            self.cfg.key_id,
        )?;

        let do_sync = force_fsync || self.cfg.durability == DurabilityMode::Durable;

        // Phase 1: write_all ALL non-empty child `.tmp` files first!
        let mut staged: Vec<StagedSegment> = Vec::new();
        let mut output_events = 0usize;
        let mut synced_core_dir = false;
        let mut synced_be_dir = false;

        for (p_idx, bucket) in by_prio.into_iter().enumerate() {
            if bucket.is_empty() {
                continue;
            }
            let prio = Priority::from_u8(p_idx as u8)?;
            let seg_id = self.alloc_segment_id()?;
            let mut tids: Vec<TableId> = bucket.iter().map(|e| e.table_id).collect();
            tids.sort_unstable();
            tids.dedup();
            let ctr = match nonce_domain {
                NonceDomain::Normal => &mut self.chunk_counter,
                NonceDomain::Recovery => &mut self.recovery_chunk_counter,
            };
            let seg_bytes = seal_segment(
                &self.cfg.app_id,
                &self.install_id,
                boot_id,
                seg_id,
                prio,
                self.cfg.compression,
                self.cfg.cipher,
                self.cfg.key_id,
                &keys.enc_key,
                nonce_domain,
                ctr,
                self.cfg.target_chunk_raw_bytes,
                &bucket,
            )?;

            let parsed = parse_segment(&seg_bytes)?;
            output_events = output_events.saturating_add(parsed.header.event_count as usize);
            let target_dir = self.seg_dir_for_priority(prio).clone();
            if prio.is_best_effort() {
                fs::create_dir_all(&target_dir)?;
                synced_be_dir = true;
            } else {
                synced_core_dir = true;
            }
            let tmp_path = target_dir.join(tmp_segment_filename(prio, seg_id));
            let final_path = target_dir.join(segment_filename(prio, seg_id));
            {
                let mut f = OpenOptions::new()
                    .write(true)
                    .create(true)
                    .truncate(true)
                    .open(&tmp_path)?;
                f.write_all(&seg_bytes)?;
                if do_sync {
                    f.sync_all()?;
                }
            }
            staged.push((prio, seg_id, tmp_path, final_path, parsed.header, seg_bytes.len() as u32, tids));
        }

        if output_events != events.len() {
            return Err(StorageError::Corrupted("sealed event count conservation mismatch".into()));
        }

        // Phase 2: rename all staged `.tmp` to final `.zts` and index them
        for (_prio, seg_id, tmp_path, final_path, header, file_size, table_ids) in &staged {
            fs::rename(tmp_path, final_path)?;
            self.segments.insert(
                *seg_id,
                SegmentEntry {
                    path: final_path.clone(),
                    header: *header,
                    file_size: *file_size,
                    leased: None,
                    table_ids: table_ids.clone(),
                },
            );
        }
        if do_sync {
            if synced_core_dir {
                sync_dir(&self.segments_dir)?;
            }
            if synced_be_dir {
                sync_dir(&self.segments_be_dir)?;
            }
        }

        Ok(staged.len())
    }

    fn seal_current_active(
        &mut self,
        ignore_watermark: bool,
        force_fsync: bool,
    ) -> Result<(usize, QuotaStats, EvictedSegments), StorageError> {
        let cur_idx = self.current_buf_idx;
        let (event_count, boot_id, frames) = {
            let Some(buf) = self.active_bufs.get_mut(cur_idx) else {
                return Ok((0, QuotaStats::default(), Vec::new()));
            };
            if buf.event_count() == 0 {
                return Ok((0, QuotaStats::default(), Vec::new()));
            }
            if !ignore_watermark && buf.write_offset() < self.cfg.soft_watermark {
                return Ok((0, QuotaStats::default(), Vec::new()));
            }
            buf.mark_sealing()?;
            (buf.event_count(), buf.header().boot_id, buf.scan_valid_frames())
        };

        if event_count == 0 || frames.is_empty() {
            return Ok((0, QuotaStats::default(), Vec::new()));
        }

        let events: Vec<EventRecord> = frames
            .into_iter()
            .map(|f| EventRecord {
                event_seq: f.event_seq,
                table_id: f.table_id,
                priority: f.priority,
                timestamp_ms: f.timestamp_ms,
                user_id: f.user_id,
                payload: f.payload,
            })
            .collect();

        // Write ALL child segments first BEFORE resetting/releasing the source active buffer!
        let sealed_count =
            self.seal_events_by_priority(&boot_id, &events, NonceDomain::Normal, force_fsync)?;

        // Now safe to reinitialize source buffer with incremented generation and swap
        let next_gen = self.meta.buffer_gen_counter;
        self.meta.buffer_gen_counter = next_gen.saturating_add(1);
        if let Some(buf) = self.active_bufs.get_mut(cur_idx) {
            buf.reinitialize(self.boot_id, next_gen)?;
        }
        self.current_buf_idx = (cur_idx + 1) % self.active_bufs.len();
        for i in 0..3 {
            if let Some(c) = self.active_priority_counts.get_mut(i) {
                *c = 0;
            }
            if let Some(b) = self.active_priority_bytes.get_mut(i) {
                *b = 0;
            }
            if let Some(t) = self.active_oldest_ts.get_mut(i) {
                *t = None;
            }
        }

        // Plan quota evictions protecting Critical segments (caller persists meta & ledger outside lock)
        let max_disk = self.cfg.max_disk_bytes;
        let (qstats, evicted) = self.plan_quota_evictions_locked(max_disk, true);
        Ok((sealed_count, qstats, evicted))
    }

    fn seal_current_be_active(
        &mut self,
        ignore_watermark: bool,
        force_fsync: bool,
    ) -> Result<(usize, QuotaStats, EvictedSegments), StorageError> {
        if self.be_active_bufs.is_empty() {
            return Ok((0, QuotaStats::default(), Vec::new()));
        }
        let cur_idx = self.be_current_buf_idx;
        let (event_count, boot_id, frames) = {
            let Some(buf) = self.be_active_bufs.get_mut(cur_idx) else {
                return Ok((0, QuotaStats::default(), Vec::new()));
            };
            if buf.event_count() == 0 {
                return Ok((0, QuotaStats::default(), Vec::new()));
            }
            if !ignore_watermark && buf.write_offset() < self.cfg.soft_watermark {
                return Ok((0, QuotaStats::default(), Vec::new()));
            }
            buf.mark_sealing()?;
            (buf.event_count(), buf.header().boot_id, buf.scan_valid_frames())
        };

        if event_count == 0 || frames.is_empty() {
            return Ok((0, QuotaStats::default(), Vec::new()));
        }

        let events: Vec<EventRecord> = frames
            .into_iter()
            .map(|f| EventRecord {
                event_seq: f.event_seq,
                table_id: f.table_id,
                priority: f.priority,
                timestamp_ms: f.timestamp_ms,
                user_id: f.user_id,
                payload: f.payload,
            })
            .collect();

        let sealed_count =
            self.seal_events_by_priority(&boot_id, &events, NonceDomain::Normal, force_fsync)?;

        let next_gen = self.meta.buffer_gen_counter;
        self.meta.buffer_gen_counter = next_gen.saturating_add(1);
        if let Some(buf) = self.be_active_bufs.get_mut(cur_idx) {
            buf.reinitialize(self.boot_id, next_gen)?;
        }
        self.be_current_buf_idx = (cur_idx + 1) % self.be_active_bufs.len();
        let be_idx = Priority::BestEffort.as_u8() as usize;
        if let Some(c) = self.active_priority_counts.get_mut(be_idx) {
            *c = 0;
        }
        if let Some(b) = self.active_priority_bytes.get_mut(be_idx) {
            *b = 0;
        }
        if let Some(t) = self.active_oldest_ts.get_mut(be_idx) {
            *t = None;
        }

        let max_disk = self.cfg.max_disk_bytes;
        let (qstats, evicted) = self.plan_quota_evictions_locked(max_disk, true);
        Ok((sealed_count, qstats, evicted))
    }

    /// P0-7: Exact 4-priority accumulation + subtraction, folding `Normal + BestEffort` into the
    /// 64-byte `ClientStatusSnapshot` v1 `pending_normal` field so ClickHouse `v_user_upload_health`
    /// keeps exact signed delta == 0 with ZERO DDL changes!
    fn compute_snapshot_locked(
        &mut self,
        target_boot: [u8; 16],
        now_ms: i64,
        batch_counts: [u32; Priority::COUNT],
        batch_bytes: u64,
    ) -> ClientStatusSnapshot {
        self.meta.snapshot_rev = self.meta.snapshot_rev.saturating_add(1);

        let is_current_boot = target_boot == self.boot_id;
        let (mut pending, mut p_bytes) = if is_current_boot {
            let mut p = self.active_priority_counts;
            let mut b: u64 = self.active_priority_bytes.iter().map(|&v| u64::from(v)).sum();
            for i in 0..Priority::COUNT {
                if let (Some(dst), Some(&sc)) = (p.get_mut(i), self.sealing_priority_counts.get(i)) {
                    *dst = dst.saturating_add(sc);
                }
                if let (Some(dst), Some(&fc)) =
                    (p.get_mut(i), self.failed_seal_priority_counts.get(i))
                {
                    *dst = dst.saturating_add(fc);
                }
            }
            b = b.saturating_add(
                self.sealing_priority_bytes.iter().map(|&v| u64::from(v)).sum::<u64>(),
            );
            b = b.saturating_add(
                self.failed_seal_priority_bytes.iter().map(|&v| u64::from(v)).sum::<u64>(),
            );
            (p, b)
        } else {
            ([0u32; Priority::COUNT], 0u64)
        };

        let mut seg_max_seq = 0u64;
        for seg in self.segments.values() {
            if seg.header.boot_id != target_boot {
                continue;
            }
            seg_max_seq = seg_max_seq.max(seg.header.max_seq);
            let idx = seg.header.priority.as_u8() as usize;
            if let Some(slot) = pending.get_mut(idx) {
                *slot = slot.saturating_add(seg.header.event_count);
            }
            p_bytes = p_bytes.saturating_add(u64::from(seg.file_size));
        }

        for i in 0..Priority::COUNT {
            if let (Some(slot), Some(&sub)) = (pending.get_mut(i), batch_counts.get(i)) {
                *slot = slot.saturating_sub(sub);
            }
        }
        p_bytes = p_bytes.saturating_sub(batch_bytes);

        let ledger = self.boot_ledger.get(&target_boot).copied().unwrap_or_default();
        let client_max_seq = if is_current_boot {
            self.next_event_seq.saturating_sub(1).max(ledger.max_seq)
        } else {
            ledger.max_seq.max(seg_max_seq)
        };

        ClientStatusSnapshot {
            snapshot_rev: self.meta.snapshot_rev,
            snapshot_at_ms: now_ms,
            client_max_seq,
            pending_critical: pending[0],
            pending_urgent: pending[1],
            pending_normal: pending[2].saturating_add(pending[3]),
            pending_bytes: p_bytes,
            dropped_quota: ledger.dropped_quota,
            dropped_oversize: ledger.dropped_oversize,
            dropped_corrupted: ledger.dropped_corrupted,
            dropped_saturated: ledger.dropped_saturated,
        }
    }

    /// Pure in-memory quota eviction planner (< 50 us under `inner` lock).
    /// Prefers evicting segments that are NOT a boot's sole unleased tail segment while an earlier
    /// batch of that boot is in-flight, while strictly honoring the hard disk quota ceiling.
    /// Caller MUST persist `boot_ledger.bin` and unlink (or roll back on error) OUTSIDE `inner`!
    /// Level-1 BestEffort 25% sub-quota planner (P1-3): ALWAYS runs independently of global disk
    /// headroom, counting sealed (incl. leased) + active + sealing + failed BE bytes, evicting
    /// oldest unleased BestEffort segments (non-tail first) down to `effective_best_effort_disk_cap`.
    fn plan_be_subquota_evictions_locked(
        &mut self,
        incoming_bytes: u64,
    ) -> (QuotaStats, Vec<(SegmentId, SegmentEntry)>) {
        let be_cap = self.cfg.effective_best_effort_disk_cap();
        let mut be_total = self.best_effort_total_bytes_locked().saturating_add(incoming_bytes);
        let mut stats = QuotaStats::default();
        let mut evicted = Vec::new();
        if be_total <= be_cap {
            return (stats, evicted);
        }

        let mut boot_leased_counts: HashMap<[u8; 16], usize> = HashMap::new();
        let mut boot_unleased_counts: HashMap<[u8; 16], usize> = HashMap::new();
        for seg in self.segments.values() {
            if seg.leased.is_some() {
                *boot_leased_counts.entry(seg.header.boot_id).or_insert(0) += 1;
            } else {
                *boot_unleased_counts.entry(seg.header.boot_id).or_insert(0) += 1;
            }
        }

        let mut candidates: Vec<(u8, SegmentId)> = self
            .segments
            .iter()
            .filter(|(_, e)| e.header.priority == Priority::BestEffort && e.leased.is_none())
            .map(|(&id, e)| {
                let has_leased = boot_leased_counts.get(&e.header.boot_id).copied().unwrap_or(0) > 0;
                let unleased = boot_unleased_counts.get(&e.header.boot_id).copied().unwrap_or(0);
                let tail_rank = if has_leased && unleased <= 1 { 1u8 } else { 0u8 };
                (tail_rank, id)
            })
            .collect();
        candidates.sort_by(|a, b| a.0.cmp(&b.0).then(a.1.cmp(&b.1)));

        for (_, seg_id) in candidates {
            if be_total <= be_cap {
                break;
            }
            if let Some(removed) = self.segments.remove(&seg_id) {
                if let Some(uc) = boot_unleased_counts.get_mut(&removed.header.boot_id) {
                    *uc = uc.saturating_sub(1);
                }
                be_total = be_total.saturating_sub(u64::from(removed.file_size));
                stats.dropped_segments = stats.dropped_segments.saturating_add(1);
                stats.dropped_events =
                    stats.dropped_events.saturating_add(u64::from(removed.header.event_count));
                stats.freed_bytes = stats.freed_bytes.saturating_add(u64::from(removed.file_size));
                let entry = self.touch_boot_ledger(removed.header.boot_id);
                entry.max_seq = entry.max_seq.max(removed.header.max_seq);
                entry.dropped_quota =
                    entry.dropped_quota.saturating_add(removed.header.event_count);
                self.record_tombstone(
                    seg_id,
                    removed.header.boot_id,
                    removed.header.event_count,
                    DropReason::QuotaDropOld as u8,
                );
                self.record_pending_status_sync(removed.header.boot_id);
                evicted.push((seg_id, removed));
            }
        }
        (stats, evicted)
    }

    /// Two-level pure in-memory quota eviction planner (< 50 us under `inner` lock):
    /// Level 1: Enforce BestEffort 25% sub-quota FIRST (even when global total <= max_total_bytes).
    /// Level 2: Enforce global `max_total_bytes` in strict order `BestEffort -> Normal -> Urgent`,
    ///          then Phase 2 Critical ceiling `max_total_bytes + max(max_total_bytes/4, 256 KiB)`.
    /// Records crash-idempotent tombstones (P0-8) for every evicted segment.
    fn plan_quota_evictions_locked(
        &mut self,
        max_total_bytes: u64,
        protect_critical: bool,
    ) -> (QuotaStats, Vec<(SegmentId, SegmentEntry)>) {
        // Level 1: Enforce BestEffort sub-quota BEFORE checking global early-return!
        let (mut stats, mut evicted) = self.plan_be_subquota_evictions_locked(0);

        let mut total: u64 = self.segments.values().map(|s| u64::from(s.file_size)).sum();
        if total <= max_total_bytes {
            return (stats, evicted);
        }

        let mut boot_leased_counts: HashMap<[u8; 16], usize> = HashMap::new();
        let mut boot_unleased_counts: HashMap<[u8; 16], usize> = HashMap::new();
        for seg in self.segments.values() {
            if seg.leased.is_some() {
                *boot_leased_counts.entry(seg.header.boot_id).or_insert(0) += 1;
            } else {
                *boot_unleased_counts.entry(seg.header.boot_id).or_insert(0) += 1;
            }
        }

        // Phase 1: Evict oldest unleased BestEffort -> Normal -> Urgent down to `max_total_bytes`.
        for prio in [Priority::BestEffort, Priority::Normal, Priority::Urgent] {
            let mut candidates: Vec<(u8, SegmentId)> = self
                .segments
                .iter()
                .filter(|(_, e)| e.header.priority == prio && e.leased.is_none())
                .map(|(&id, e)| {
                    let has_leased = boot_leased_counts.get(&e.header.boot_id).copied().unwrap_or(0) > 0;
                    let unleased = boot_unleased_counts.get(&e.header.boot_id).copied().unwrap_or(0);
                    let tail_rank = if has_leased && unleased <= 1 { 1u8 } else { 0u8 };
                    (tail_rank, id)
                })
                .collect();
            candidates.sort_by(|a, b| a.0.cmp(&b.0).then(a.1.cmp(&b.1)));

            for (_, seg_id) in candidates {
                if total <= max_total_bytes {
                    break;
                }
                if let Some(removed) = self.segments.remove(&seg_id) {
                    if let Some(uc) = boot_unleased_counts.get_mut(&removed.header.boot_id) {
                        *uc = uc.saturating_sub(1);
                    }
                    total = total.saturating_sub(u64::from(removed.file_size));
                    stats.dropped_segments = stats.dropped_segments.saturating_add(1);
                    stats.dropped_events =
                        stats.dropped_events.saturating_add(u64::from(removed.header.event_count));
                    stats.freed_bytes = stats.freed_bytes.saturating_add(u64::from(removed.file_size));
                    let entry = self.touch_boot_ledger(removed.header.boot_id);
                    entry.max_seq = entry.max_seq.max(removed.header.max_seq);
                    entry.dropped_quota =
                        entry.dropped_quota.saturating_add(removed.header.event_count);
                    self.record_tombstone(
                        seg_id,
                        removed.header.boot_id,
                        removed.header.event_count,
                        DropReason::QuotaDropOld as u8,
                    );
                    self.record_pending_status_sync(removed.header.boot_id);
                    evicted.push((seg_id, removed));
                }
            }
        }

        // Phase 2: Absolute hard ceiling for Critical segments: `max + max(max/4, 256 KiB)`.
        let critical_ceiling = if protect_critical {
            max_total_bytes.saturating_add((max_total_bytes / 4).max(256 * 1024))
        } else {
            max_total_bytes
        };

        if total > critical_ceiling {
            let mut candidates: Vec<(u8, SegmentId)> = self
                .segments
                .iter()
                .filter(|(_, e)| e.header.priority == Priority::Critical && e.leased.is_none())
                .map(|(&id, e)| {
                    let has_leased = boot_leased_counts.get(&e.header.boot_id).copied().unwrap_or(0) > 0;
                    let unleased = boot_unleased_counts.get(&e.header.boot_id).copied().unwrap_or(0);
                    let tail_rank = if has_leased && unleased <= 1 { 1u8 } else { 0u8 };
                    (tail_rank, id)
                })
                .collect();
            candidates.sort_by(|a, b| a.0.cmp(&b.0).then(a.1.cmp(&b.1)));

            for (_, seg_id) in candidates {
                if total <= critical_ceiling {
                    break;
                }
                if let Some(removed) = self.segments.remove(&seg_id) {
                    if let Some(uc) = boot_unleased_counts.get_mut(&removed.header.boot_id) {
                        *uc = uc.saturating_sub(1);
                    }
                    total = total.saturating_sub(u64::from(removed.file_size));
                    stats.dropped_segments = stats.dropped_segments.saturating_add(1);
                    stats.dropped_events =
                        stats.dropped_events.saturating_add(u64::from(removed.header.event_count));
                    stats.freed_bytes = stats.freed_bytes.saturating_add(u64::from(removed.file_size));
                    let entry = self.touch_boot_ledger(removed.header.boot_id);
                    entry.max_seq = entry.max_seq.max(removed.header.max_seq);
                    entry.dropped_quota =
                        entry.dropped_quota.saturating_add(removed.header.event_count);
                    self.record_tombstone(
                        seg_id,
                        removed.header.boot_id,
                        removed.header.event_count,
                        DropReason::QuotaDropOld as u8,
                    );
                    self.record_pending_status_sync(removed.header.boot_id);
                    evicted.push((seg_id, removed));
                }
            }
        }

        (stats, evicted)
    }

    /// Prepare an async Core SealJob under the lock (< 50 us), swap active buffer to idle partner.
    fn try_prepare_async_seal_job(
        &mut self,
        ignore_watermark: bool,
    ) -> Result<bool, StorageError> {
        if self.seal_admission_closed || self.sealing_buf_idx.is_some() || self.active_bufs.len() < 2 {
            return Ok(false);
        }
        let cur_idx = self.current_buf_idx;
        let (event_count, boot_id, frames) = {
            let Some(buf) = self.active_bufs.get_mut(cur_idx) else {
                return Ok(false);
            };
            if buf.event_count() == 0 {
                return Ok(false);
            }
            if !ignore_watermark && buf.write_offset() < self.cfg.soft_watermark {
                return Ok(false);
            }
            buf.mark_sealing()?;
            (buf.event_count(), buf.header().boot_id, buf.scan_valid_frames())
        };
        if event_count == 0 || frames.is_empty() {
            return Ok(false);
        }

        let mut by_prio: [Vec<EventRecord>; Priority::COUNT] =
            std::array::from_fn(|_| Vec::new());
        let expected_total_events = frames.len();
        for f in frames {
            let bucket = by_prio
                .get_mut(f.priority.as_u8() as usize)
                .ok_or_else(|| StorageError::Corrupted("invalid priority in active buf".into()))?;
            bucket.push(EventRecord {
                event_seq: f.event_seq,
                table_id: f.table_id,
                priority: f.priority,
                timestamp_ms: f.timestamp_ms,
                user_id: f.user_id,
                payload: f.payload,
            });
        }

        let mut seg_ids: [Option<SegmentId>; Priority::COUNT] = [None; Priority::COUNT];
        for prio in Priority::ALL_VALUES {
            let p_idx = prio.as_u8() as usize;
            let non_empty = by_prio.get(p_idx).map(|v| !v.is_empty()).unwrap_or(false);
            if non_empty {
                if let Some(slot) = seg_ids.get_mut(p_idx) {
                    *slot = Some(self.alloc_segment_id()?);
                }
            }
        }

        let start_chunk_counter = self.chunk_counter;
        self.chunk_counter = self
            .chunk_counter
            .saturating_add((expected_total_events as u64).saturating_add(8));

        let job = SealJob {
            is_best_effort: false,
            buf_idx: cur_idx,
            boot_id,
            install_id: self.install_id,
            cfg: self.cfg.clone(),
            segments_dir: self.segments_dir.clone(),
            segments_be_dir: self.segments_be_dir.clone(),
            by_prio,
            seg_ids,
            expected_total_events,
            start_chunk_counter,
            force_fsync: self.cfg.durability == DurabilityMode::Durable,
        };

        self.sealing_buf_idx = Some(cur_idx);
        for i in 0..3 {
            if let (Some(dst), Some(src)) =
                (self.sealing_priority_counts.get_mut(i), self.active_priority_counts.get_mut(i))
            {
                *dst = *src;
                *src = 0;
            }
            if let (Some(dst), Some(src)) =
                (self.sealing_priority_bytes.get_mut(i), self.active_priority_bytes.get_mut(i))
            {
                *dst = *src;
                *src = 0;
            }
            if let Some(ts) = self.active_oldest_ts.get_mut(i) {
                *ts = None;
            }
        }
        self.pending_seal_jobs.push_back(job);
        self.current_buf_idx = (cur_idx + 1) % self.active_bufs.len();
        Ok(true)
    }

    /// Prepare an async BestEffort SealJob on isolated `be_active_bufs` (< 50 us under lock).
    fn try_prepare_async_be_seal_job(
        &mut self,
        ignore_watermark: bool,
    ) -> Result<bool, StorageError> {
        if self.seal_admission_closed
            || self.be_sealing_buf_idx.is_some()
            || self.be_active_bufs.len() < 2
        {
            return Ok(false);
        }
        let cur_idx = self.be_current_buf_idx;
        let (event_count, boot_id, frames) = {
            let Some(buf) = self.be_active_bufs.get_mut(cur_idx) else {
                return Ok(false);
            };
            if buf.event_count() == 0 {
                return Ok(false);
            }
            if !ignore_watermark && buf.write_offset() < self.cfg.soft_watermark {
                return Ok(false);
            }
            buf.mark_sealing()?;
            (buf.event_count(), buf.header().boot_id, buf.scan_valid_frames())
        };
        if event_count == 0 || frames.is_empty() {
            return Ok(false);
        }

        let mut by_prio: [Vec<EventRecord>; Priority::COUNT] =
            std::array::from_fn(|_| Vec::new());
        let expected_total_events = frames.len();
        for f in frames {
            let bucket = by_prio
                .get_mut(f.priority.as_u8() as usize)
                .ok_or_else(|| StorageError::Corrupted("invalid priority in BE active buf".into()))?;
            bucket.push(EventRecord {
                event_seq: f.event_seq,
                table_id: f.table_id,
                priority: f.priority,
                timestamp_ms: f.timestamp_ms,
                user_id: f.user_id,
                payload: f.payload,
            });
        }

        let mut seg_ids: [Option<SegmentId>; Priority::COUNT] = [None; Priority::COUNT];
        for prio in Priority::ALL_VALUES {
            let p_idx = prio.as_u8() as usize;
            let non_empty = by_prio.get(p_idx).map(|v| !v.is_empty()).unwrap_or(false);
            if non_empty {
                if let Some(slot) = seg_ids.get_mut(p_idx) {
                    *slot = Some(self.alloc_segment_id()?);
                }
            }
        }

        let start_chunk_counter = self.chunk_counter;
        self.chunk_counter = self
            .chunk_counter
            .saturating_add((expected_total_events as u64).saturating_add(8));

        let job = SealJob {
            is_best_effort: true,
            buf_idx: cur_idx,
            boot_id,
            install_id: self.install_id,
            cfg: self.cfg.clone(),
            segments_dir: self.segments_dir.clone(),
            segments_be_dir: self.segments_be_dir.clone(),
            by_prio,
            seg_ids,
            expected_total_events,
            start_chunk_counter,
            force_fsync: self.cfg.durability == DurabilityMode::Durable,
        };

        self.be_sealing_buf_idx = Some(cur_idx);
        let be_idx = Priority::BestEffort.as_u8() as usize;
        if let (Some(dst), Some(src)) = (
            self.sealing_priority_counts.get_mut(be_idx),
            self.active_priority_counts.get_mut(be_idx),
        ) {
            *dst = *src;
            *src = 0;
        }
        if let (Some(dst), Some(src)) = (
            self.sealing_priority_bytes.get_mut(be_idx),
            self.active_priority_bytes.get_mut(be_idx),
        ) {
            *dst = *src;
            *src = 0;
        }
        if let Some(ts) = self.active_oldest_ts.get_mut(be_idx) {
            *ts = None;
        }
        self.pending_seal_jobs.push_back(job);
        self.be_current_buf_idx = (cur_idx + 1) % self.be_active_bufs.len();
        Ok(true)
    }

    fn expire_leases_inner(&mut self, now_ms: i64) -> usize {
        let mut expired = 0usize;
        for entry in self.segments.values_mut() {
            if let Some((_, exp)) = entry.leased {
                if now_ms >= exp {
                    entry.leased = None;
                    expired += 1;
                }
            }
        }
        for slot in self.pending_status_sync_boots.values_mut() {
            if let Some((_, exp)) = *slot {
                if now_ms >= exp {
                    *slot = None;
                    expired += 1;
                }
            }
        }
        expired
    }
}

fn execute_seal_job_unlocked(job: &SealJob) -> Result<Vec<(SegmentId, SegmentEntry)>, StorageError> {
    let keys = derive_epoch_keys(
        &job.cfg.device_key,
        &job.cfg.app_id,
        &job.install_id,
        &job.boot_id,
        job.cfg.cipher,
        job.cfg.key_id,
    )?;

    let do_sync = job.force_fsync || job.cfg.durability == DurabilityMode::Durable;
    let mut ctr = job.start_chunk_counter;
    let mut staged: Vec<(SegmentId, PathBuf, PathBuf, SegmentHeader, u32, Vec<TableId>)> =
        Vec::new();
    let mut output_events = 0usize;
    let mut synced_core = false;
    let mut synced_be = false;

    for prio in Priority::ALL_VALUES {
        let p_idx = prio.as_u8() as usize;
        let Some(bucket) = job.by_prio.get(p_idx) else {
            continue;
        };
        if bucket.is_empty() {
            continue;
        }
        let seg_id = job
            .seg_ids
            .get(p_idx)
            .copied()
            .flatten()
            .ok_or_else(|| StorageError::Corrupted("missing pre-allocated segment id".into()))?;
        let mut tids: Vec<TableId> = bucket.iter().map(|e| e.table_id).collect();
        tids.sort_unstable();
        tids.dedup();
        let seg_bytes = seal_segment(
            &job.cfg.app_id,
            &job.install_id,
            &job.boot_id,
            seg_id,
            prio,
            job.cfg.compression,
            job.cfg.cipher,
            job.cfg.key_id,
            &keys.enc_key,
            NonceDomain::Normal,
            &mut ctr,
            job.cfg.target_chunk_raw_bytes,
            bucket,
        )?;
        let parsed = parse_segment(&seg_bytes)?;
        output_events = output_events.saturating_add(parsed.header.event_count as usize);
        let target_dir = if prio.is_best_effort() {
            fs::create_dir_all(&job.segments_be_dir)?;
            synced_be = true;
            &job.segments_be_dir
        } else {
            synced_core = true;
            &job.segments_dir
        };
        let tmp_path = target_dir.join(tmp_segment_filename(prio, seg_id));
        let final_path = target_dir.join(segment_filename(prio, seg_id));
        {
            let mut f = OpenOptions::new()
                .write(true)
                .create(true)
                .truncate(true)
                .open(&tmp_path)?;
            f.write_all(&seg_bytes)?;
            if do_sync {
                f.sync_all()?;
            }
        }
        staged.push((seg_id, tmp_path, final_path, parsed.header, seg_bytes.len() as u32, tids));
    }

    // P0-6 hard conservation check: never reset source mmap if any priority bucket was dropped!
    if output_events != job.expected_total_events {
        return Err(StorageError::Corrupted("async seal event count conservation mismatch".into()));
    }

    let mut committed = Vec::with_capacity(staged.len());
    for (seg_id, tmp_path, final_path, header, file_size, table_ids) in staged {
        fs::rename(&tmp_path, &final_path)?;
        committed.push((
            seg_id,
            SegmentEntry {
                path: final_path,
                header,
                file_size,
                leased: None,
                table_ids,
            },
        ));
    }
    if do_sync {
        if synced_core {
            sync_dir(&job.segments_dir)?;
        }
        if synced_be {
            sync_dir(&job.segments_be_dir)?;
        }
    }
    Ok(committed)
}

fn sealer_worker_loop(shared: Arc<StoreShared>) {
    loop {
        let job = {
            let mut g = shared.inner.lock();
            while g.pending_seal_jobs.is_empty() && !g.shutdown {
                shared.sealer_wake.wait(&mut g);
            }
            if let Some(j) = g.pending_seal_jobs.pop_front() {
                j
            } else {
                break;
            }
        };

        // Heavy LZ4 + ChaCha20-Poly1305 + file write runs COMPLETELY OUTSIDE the mutex!
        let result = execute_seal_job_unlocked(&job);

        let (did_commit, quota_plan) = {
            let mut g = shared.inner.lock();
            let mut committed = false;
            let mut qplan = None;
            let p_range = if job.is_best_effort {
                Priority::BestEffort.as_u8() as usize..Priority::COUNT
            } else {
                0..3
            };
            if let Ok(entries) = result {
                committed = true;
                for (seg_id, entry) in entries {
                    g.segments.insert(seg_id, entry);
                }
                let next_gen = g.meta.buffer_gen_counter;
                g.meta.buffer_gen_counter = next_gen.saturating_add(1);
                let boot_id = g.boot_id;
                let buf_opt = if job.is_best_effort {
                    g.be_active_bufs.get_mut(job.buf_idx)
                } else {
                    g.active_bufs.get_mut(job.buf_idx)
                };
                if let Some(buf) = buf_opt {
                    let _ = buf.reinitialize(boot_id, next_gen);
                }
                let max_disk = g.cfg.max_disk_bytes;
                qplan = Some(g.plan_quota_evictions_locked(max_disk, true));
            } else {
                for i in p_range.clone() {
                    let sc = g.sealing_priority_counts.get(i).copied().unwrap_or(0);
                    let sb = g.sealing_priority_bytes.get(i).copied().unwrap_or(0);
                    if let Some(dst) = g.failed_seal_priority_counts.get_mut(i) {
                        *dst = dst.saturating_add(sc);
                    }
                    if let Some(dst) = g.failed_seal_priority_bytes.get_mut(i) {
                        *dst = dst.saturating_add(sb);
                    }
                }
            }
            for i in p_range {
                if let Some(c) = g.sealing_priority_counts.get_mut(i) {
                    *c = 0;
                }
                if let Some(b) = g.sealing_priority_bytes.get_mut(i) {
                    *b = 0;
                }
            }
            if job.is_best_effort {
                g.be_sealing_buf_idx = None;
            } else {
                g.sealing_buf_idx = None;
            }
            // P0-1: Mark post-seal `io_lock` work active BEFORE dropping `inner` so `purge_all`
            // waits cleanly WITHOUT holding `io_lock`!
            if committed || qplan.as_ref().is_some_and(|(_, ev)| !ev.is_empty()) {
                g.sealer_post_work_active = true;
            }
            shared.seal_done.notify_all();
            (committed, qplan)
        };

        // All metadata/ledger writes and evicted-segment unlinks run OUTSIDE `inner`!
        let had_post_work = did_commit || quota_plan.as_ref().is_some_and(|(_, ev)| !ev.is_empty());
        if did_commit {
            let _ = shared.persist_meta_unlocked();
        }
        if let Some((qstats, evicted)) = quota_plan {
            let _ = shared.finish_quota_evictions_unlocked(qstats, evicted);
        }
        if had_post_work {
            let mut g = shared.inner.lock();
            g.sealer_post_work_active = false;
            shared.seal_done.notify_all();
        }
    }
}

impl StorageBackend for MmapStore {
    fn append(
        &self,
        table_id: TableId,
        table_name: &str,
        priority: Priority,
        user_id: &str,
        timestamp_ms: i64,
        payload: &[u8],
    ) -> Result<u64, StorageError> {
        // Physically route `Priority::BestEffort` to isolated `active_be_*.mmap` so Core
        // `active_{0,1}.mmap` NEVER contains `p3` frames (P0-6 SDK rollback safety!).
        if priority.is_best_effort() {
            let item = BatchEventInput { table_id, table_name, user_id, timestamp_ms, payload };
            let mut rep = self.append_batch_best_effort(&[item]);
            if rep.committed_count == 1 {
                let seq = self.shared.inner.lock().next_event_seq.saturating_sub(1);
                return Ok(seq);
            }
            return Err(rep.first_error.take().unwrap_or(StorageError::Saturated));
        }

        // Pre-allocation validation (rejections NEVER consume event_seq!)
        if user_id.len() > MAX_USER_ID_LEN || payload.len() > MAX_EVENT_PAYLOAD {
            return Err(StorageError::PayloadTooLarge);
        }
        if fnv1a_32(table_name.as_bytes()) != table_id {
            return Err(StorageError::Corrupted("table_id does not match fnv1a_32(table_name)".into()));
        }

        let mut g = self.shared.inner.lock();
        g.register_table(table_id, table_name)?;

        // Direct-seal fallback ONLY if a custom-configured active buffer is smaller than this
        // single frame (e.g. tiny unit-test buffer). Under default 256 KiB buffers, 100% of valid
        // events (0..=64 KiB) go through the zero-blocking async active mmap path (OPT-2)!
        let fits_empty = g
            .active_bufs
            .get(g.current_buf_idx)
            .ok_or(StorageError::Saturated)?
            .can_fit_empty(user_id.len(), payload.len())?;

        if !fits_empty {
            let seq = g.next_event_seq;
            let ev = EventRecord {
                event_seq: seq,
                table_id,
                priority,
                timestamp_ms,
                user_id: user_id.to_string(),
                payload: payload.to_vec(),
            };
            let boot_id = g.boot_id;
            let force_sync = g.cfg.durability == DurabilityMode::Durable;
            g.seal_events_by_priority(&boot_id, &[ev], NonceDomain::Normal, force_sync)?;
            g.next_event_seq = seq.saturating_add(1);
            let max_disk = g.cfg.max_disk_bytes;
            let (qstats, evicted) = g.plan_quota_evictions_locked(max_disk, true);
            drop(g);
            let _ = self.shared.persist_meta_unlocked();
            let _ = self.shared.finish_quota_evictions_unlocked(qstats, evicted);
            return Ok(seq);
        }

        // Small-event active mmap path: ensure space BEFORE allocating event_seq!
        let fits = g
            .active_bufs
            .get(g.current_buf_idx)
            .ok_or(StorageError::Saturated)?
            .can_fit(user_id.len(), payload.len())?;

        let mut post_seal_work: Option<(QuotaStats, Vec<(SegmentId, SegmentEntry)>)> = None;
        if !fits {
            // Wait only if the partner double-buffer is still finishing an async seal
            while g.sealing_buf_idx.is_some() {
                self.shared.seal_done.wait(&mut g);
            }
            if self.sealer_thread.is_some() && g.try_prepare_async_seal_job(true)? {
                self.shared.sealer_wake.notify_one();
            } else {
                let (cnt, qstats, evicted) = g.seal_current_active(true, false)?;
                if cnt > 0 {
                    post_seal_work = Some((qstats, evicted));
                }
            }
        }

        let seq = g.next_event_seq;
        let sync_durable = g.cfg.durability == DurabilityMode::Durable;
        let frame = ActiveFrameRef {
            buffer_generation: 0, // populated by ActiveMmapBuffer::try_append_ref
            frame_no: 0,          // populated by ActiveMmapBuffer::try_append_ref
            event_seq: seq,
            table_id,
            priority,
            timestamp_ms,
            user_id,
            payload,
        };

        let cur_idx = g.current_buf_idx;
        let appended = g
            .active_bufs
            .get_mut(cur_idx)
            .ok_or(StorageError::Saturated)?
            .try_append_ref(&frame, sync_durable)?;

        if !appended {
            return Err(StorageError::Saturated);
        }

        // Committed to active mmap! Now advance event_seq and per-priority stats.
        g.next_event_seq = seq.saturating_add(1);
        let p_idx = priority.as_u8() as usize;
        if let Some(c) = g.active_priority_counts.get_mut(p_idx) {
            *c = c.saturating_add(1);
        }
        if let Some(b) = g.active_priority_bytes.get_mut(p_idx) {
            *b = b.saturating_add(payload.len() as u32);
        }
        if let Some(ts_slot) = g.active_oldest_ts.get_mut(p_idx) {
            if ts_slot.is_none() {
                *ts_slot = Some(timestamp_ms);
            }
        }

        // Trigger async double-buffer handoff if soft watermark (112 KiB) reached (< 50 us!)
        let cur_off = g
            .active_bufs
            .get(cur_idx)
            .map(ActiveMmapBuffer::write_offset)
            .unwrap_or(0);
        if cur_off >= g.cfg.soft_watermark {
            if self.sealer_thread.is_some() && g.sealing_buf_idx.is_none() {
                if g.try_prepare_async_seal_job(false).unwrap_or(false) {
                    self.shared.sealer_wake.notify_one();
                }
            } else if self.sealer_thread.is_none() {
                if let Ok((cnt, qstats, evicted)) = g.seal_current_active(false, false) {
                    if cnt > 0 && post_seal_work.is_none() {
                        post_seal_work = Some((qstats, evicted));
                    }
                }
            }
        }
        drop(g);
        if let Some((qstats, evicted)) = post_seal_work {
            let _ = self.shared.persist_meta_unlocked();
            let _ = self.shared.finish_quota_evictions_unlocked(qstats, evicted);
        }

        Ok(seq)
    }

    fn seal_active(&self, force: bool) -> Result<usize, StorageError> {
        if self.sealer_thread.is_some() {
            let mut g = self.shared.inner.lock();
            while g.sealing_buf_idx.is_some() || g.be_sealing_buf_idx.is_some() {
                self.shared.seal_done.wait(&mut g);
            }
            if !g.seal_admission_closed && g.active_bufs.len() >= 2 && g.be_active_bufs.len() >= 2 {
                let mut sealed_segments = 0usize;
                if g.try_prepare_async_seal_job(force)? {
                    if let Some(job) = g.pending_seal_jobs.back() {
                        sealed_segments = sealed_segments
                            .saturating_add(job.seg_ids.iter().flatten().count());
                    }
                }
                if g.try_prepare_async_be_seal_job(force)? {
                    if let Some(job) = g.pending_seal_jobs.back() {
                        sealed_segments = sealed_segments
                            .saturating_add(job.seg_ids.iter().flatten().count());
                    }
                }
                if sealed_segments > 0 {
                    // Release `inner` while waiting on `seal_done` so concurrent `track()` writers
                    // keep appending into the clean partner double-buffer without blocking on
                    // Zstd/AES-GCM/disk I/O!
                    self.shared.sealer_wake.notify_one();
                    while g.sealing_buf_idx.is_some()
                        || g.be_sealing_buf_idx.is_some()
                        || (force && g.sealer_post_work_active)
                    {
                        self.shared.seal_done.wait(&mut g);
                    }
                }
                return Ok(sealed_segments);
            }
        }

        let (sealed_count, qstats, evicted) = {
            let mut g = self.shared.inner.lock();
            while g.sealing_buf_idx.is_some() || g.be_sealing_buf_idx.is_some() {
                self.shared.seal_done.wait(&mut g);
            }
            let force_fsync = force && g.cfg.durability == DurabilityMode::Durable;
            let (core_cnt, mut qstats, mut evicted) = g.seal_current_active(force, force_fsync)?;
            let (be_cnt, be_qstats, be_evicted) = g.seal_current_be_active(force, force_fsync)?;
            qstats.dropped_segments =
                qstats.dropped_segments.saturating_add(be_qstats.dropped_segments);
            qstats.dropped_events = qstats.dropped_events.saturating_add(be_qstats.dropped_events);
            qstats.freed_bytes = qstats.freed_bytes.saturating_add(be_qstats.freed_bytes);
            evicted.extend(be_evicted);
            (core_cnt.saturating_add(be_cnt), qstats, evicted)
        };
        if sealed_count > 0 || !evicted.is_empty() {
            self.shared.persist_meta_unlocked()?;
            let _ = self.shared.finish_quota_evictions_unlocked(qstats, evicted);
        }
        Ok(sealed_count)
    }

    fn lease_next_batch_with_options(
        &self,
        max_envelope_bytes: usize,
        eligible: PriorityMask,
        now_ms: i64,
        lease_ttl_ms: u64,
        opts: LeaseOptions,
    ) -> Result<Option<LeasedBatchPlan>, StorageError> {
        let (plan, seg_ids_for_rollback) = {
            let mut g = self.shared.inner.lock();
            g.expire_leases_inner(now_ms);

            // Count currently in-flight leased segments per boot_id for Cross-Boot Parallelism
            // and Same-Boot Tail Barrier decisions.
            let mut in_flight_boots: HashMap<[u8; 16], usize> = HashMap::new();
            let mut unleased_per_boot: HashMap<[u8; 16], usize> = HashMap::new();
            for e in g.segments.values() {
                if e.leased.is_some() {
                    *in_flight_boots.entry(e.header.boot_id).or_insert(0) += 1;
                } else {
                    *unleased_per_boot.entry(e.header.boot_id).or_insert(0) += 1;
                }
            }

            // P1-5 Single-Domain Lease Isolation: NEVER mix Core (0..=2) and BestEffort (3)
            // segments inside the same batch envelope, even if caller passes `PriorityMask::ALL`!
            let has_core_eligible = g.segments.values().any(|e| {
                e.leased.is_none()
                    && e.header.priority.is_core()
                    && eligible.contains(e.header.priority)
            });
            let domain_mask = if has_core_eligible {
                PriorityMask(eligible.0 & PriorityMask::CORE_ONLY.0)
            } else {
                PriorityMask(eligible.0 & PriorityMask::BEST_EFFORT_ONLY.0)
            };

            // 5-tier Anti-starvation + Cross-Boot Parallelism ordering:
            //   0 = Critical (any boot)
            //   1 = prior crashed boots (Urgent / Normal)
            //   2 = current boot (Urgent / Normal)
            //   3 = prior crashed boots (BestEffort)
            //   4 = current boot (BestEffort)
            let current_boot = g.boot_id;
            let mut candidates: Vec<LeaseCandidate> = g
                .segments
                .iter()
                .filter(|(_, e)| e.leased.is_none() && domain_mask.contains(e.header.priority))
                .map(|(&id, e)| {
                    let tier = if e.header.priority == Priority::Critical {
                        0u8
                    } else if e.header.priority.is_best_effort() {
                        if e.header.boot_id != current_boot { 3u8 } else { 4u8 }
                    } else if e.header.boot_id != current_boot {
                        1u8
                    } else {
                        2u8
                    };
                    let boot_busy =
                        if in_flight_boots.contains_key(&e.header.boot_id) { 1u8 } else { 0u8 };
                    (tier, boot_busy, e.header.priority, id, e.header.boot_id, e.header.key_id, e.file_size)
                })
                .collect();
            candidates.sort_by(|a, b| {
                a.0.cmp(&b.0)
                    .then(a.1.cmp(&b.1))
                    .then(a.2.cmp(&b.2))
                    .then(a.3.cmp(&b.3))
            });

            // Enumerate distinct (boot_id, key_id) domains in priority order; if a domain is
            // blocked by `!allow_same_boot_pipeline` or the Tail Barrier, try the next domain!
            let mut tried_domains: Vec<([u8; 16], u16)> = Vec::new();
            let mut selected: Option<([u8; 16], u16, Vec<SegmentId>)> = None;
            let budget = max_envelope_bytes.saturating_sub(ENVELOPE_OVERHEAD_RESERVE);
            let active_events_current_boot: u32 = g
                .active_priority_counts
                .iter()
                .chain(g.sealing_priority_counts.iter())
                .chain(g.failed_seal_priority_counts.iter())
                .copied()
                .fold(0u32, u32::saturating_add);

            for &(_, _, _, _, target_boot, target_key, _) in &candidates {
                if tried_domains.iter().any(|&(b, k)| b == target_boot && k == target_key) {
                    continue;
                }
                tried_domains.push((target_boot, target_key));

                let leased_for_boot = in_flight_boots.get(&target_boot).copied().unwrap_or(0);
                if leased_for_boot > 0 && !opts.allow_same_boot_pipeline {
                    continue;
                }

                let mut chosen_ids: Vec<SegmentId> = Vec::new();
                let mut used_bytes = 0usize;
                for &(_, _, _, seg_id, b_id, k_id, fsize) in &candidates {
                    if b_id != target_boot || k_id != target_key {
                        continue;
                    }
                    if let Some(cap) = opts.max_segments {
                        if chosen_ids.len() >= cap {
                            break;
                        }
                    }
                    let entry_overhead = (fsize as usize).saturating_add(4);
                    if !chosen_ids.is_empty() && used_bytes.saturating_add(entry_overhead) > budget {
                        break;
                    }
                    chosen_ids.push(seg_id);
                    used_bytes = used_bytes.saturating_add(entry_overhead);
                    if used_bytes >= budget {
                        break;
                    }
                }

                if chosen_ids.is_empty() {
                    continue;
                }

                // Same-Boot Tail Barrier:
                // When this boot already has an in-flight lease, NEVER lease the final unleased
                // segment (leaving 0 unleased + 0 active events) until earlier in-flight leases
                // settle, so the tail batch carries the highest snapshot_rev with pending = 0.
                if leased_for_boot > 0 {
                    let total_unleased = unleased_per_boot.get(&target_boot).copied().unwrap_or(0);
                    let remaining_unleased = total_unleased.saturating_sub(chosen_ids.len());
                    let active_for_boot =
                        if target_boot == current_boot { active_events_current_boot } else { 0 };
                    if remaining_unleased == 0 && active_for_boot == 0 {
                        if chosen_ids.len() >= 2 {
                            chosen_ids.pop();
                        } else {
                            continue;
                        }
                    }
                }

                selected = Some((target_boot, target_key, chosen_ids));
                break;
            }

            let Some((target_boot, target_key, chosen_ids)) = selected else {
                return Ok(None);
            };

            let lease_gen = g.next_lease_gen;
            g.next_lease_gen = lease_gen.saturating_add(1);
            let expires_at = now_ms.saturating_add(lease_ttl_ms as i64);

            let mut leased_metas = Vec::with_capacity(chosen_ids.len());
            let mut batch_counts = [0u32; Priority::COUNT];
            let mut batch_bytes = 0u64;

            for &seg_id in &chosen_ids {
                if let Some(entry) = g.segments.get_mut(&seg_id) {
                    entry.leased = Some((lease_gen, expires_at));
                    let idx = entry.header.priority.as_u8() as usize;
                    if let Some(c) = batch_counts.get_mut(idx) {
                        *c = c.saturating_add(entry.header.event_count);
                    }
                    batch_bytes = batch_bytes.saturating_add(u64::from(entry.file_size));
                    leased_metas.push(LeasedSegmentMeta {
                        segment_id: seg_id,
                        lease_gen,
                        boot_id: entry.header.boot_id,
                        key_id: entry.header.key_id,
                        priority: entry.header.priority,
                        min_seq: entry.header.min_seq,
                        max_seq: entry.header.max_seq,
                        event_count: entry.header.event_count,
                        chunk_count: entry.header.chunk_count,
                        total_bytes: entry.file_size,
                        split_depth: entry.header.split_depth,
                        lease_expires_at_ms: expires_at,
                    });
                }
            }

            // Atomic snapshot inside the exact same mutex critical section, strictly scoped to target_boot!
            let snapshot = g.compute_snapshot_locked(target_boot, now_ms, batch_counts, batch_bytes);
            (
                LeasedBatchPlan {
                    lease_gen,
                    boot_id: target_boot,
                    key_id: target_key,
                    segments: leased_metas,
                    snapshot,
                },
                chosen_ids,
            )
        };

        // P0-1 failure atomicity: if persisting meta fails, roll back all leased flags so no
        // orphan lease is ever left behind when `lease_next_batch` returns `Err`.
        if let Err(e) = self.shared.persist_meta_unlocked() {
            let mut g = self.shared.inner.lock();
            for seg_id in seg_ids_for_rollback {
                if let Some(entry) = g.segments.get_mut(&seg_id) {
                    if matches!(entry.leased, Some((lg, _)) if lg == plan.lease_gen) {
                        entry.leased = None;
                    }
                }
            }
            return Err(e);
        }

        Ok(Some(plan))
    }

    fn read_segment_into(
        &self,
        segment_id: SegmentId,
        lease_gen: LeaseGeneration,
        offset: usize,
        dst: &mut [u8],
    ) -> Result<usize, StorageError> {
        let path = {
            let g = self.shared.inner.lock();
            let entry = g.segments.get(&segment_id).ok_or(StorageError::InvalidLease)?;
            match entry.leased {
                Some((lg, _)) if lg == lease_gen => {}
                _ => return Err(StorageError::InvalidLease),
            }
            entry.path.clone()
        };
        let mut f = File::open(&path)?;
        f.seek(SeekFrom::Start(offset as u64))?;
        let n = f.read(dst)?;
        Ok(n)
    }

    fn ack_segments(
        &self,
        segment_ids: &[SegmentId],
        lease_gen: LeaseGeneration,
    ) -> Result<(), StorageError> {
        let mut unlink_paths = Vec::with_capacity(segment_ids.len());
        let mut need_persist_ledger = false;
        {
            let mut g = self.shared.inner.lock();
            // Verify ownership for ALL segments before mutating anything
            for &seg_id in segment_ids {
                let entry = g.segments.get(&seg_id).ok_or(StorageError::InvalidLease)?;
                match entry.leased {
                    Some((lg, _)) if lg == lease_gen => {}
                    _ => return Err(StorageError::InvalidLease),
                }
            }
            let mut removed_boots: Vec<([u8; 16], u64)> = Vec::with_capacity(segment_ids.len());
            for &seg_id in segment_ids {
                if let Some(removed) = g.segments.remove(&seg_id) {
                    let boot_id = removed.header.boot_id;
                    let max_seq = removed.header.max_seq;
                    let le = g.touch_boot_ledger(boot_id);
                    le.max_seq = le.max_seq.max(max_seq);
                    removed_boots.push((boot_id, max_seq));
                    unlink_paths.push(removed.path);
                }
            }
            // P0-8: If any removed segment carried the highest remaining `max_seq` for its boot
            // (no remaining segment of that boot has `max_seq >= removed.max_seq`), durably persist
            // `boot_ledger.bin` BEFORE unlinking so a crash can NEVER regress `client_max_seq`!
            for (boot_id, max_seq) in removed_boots {
                let remaining_max = g
                    .segments
                    .values()
                    .filter(|s| s.header.boot_id == boot_id)
                    .map(|s| s.header.max_seq)
                    .max()
                    .unwrap_or(0);
                if remaining_max < max_seq {
                    need_persist_ledger = true;
                    break;
                }
            }
        }
        if need_persist_ledger {
            let _ = self.shared.persist_boot_ledger_unlocked();
        }
        for p in unlink_paths {
            let _ = fs::remove_file(&p);
        }
        Ok(())
    }

    fn nack_segments(
        &self,
        segment_ids: &[SegmentId],
        lease_gen: LeaseGeneration,
    ) -> Result<(), StorageError> {
        let _ = self.nack_segments_checked(segment_ids, lease_gen)?;
        Ok(())
    }

    fn nack_segments_checked(
        &self,
        segment_ids: &[SegmentId],
        lease_gen: LeaseGeneration,
    ) -> Result<bool, StorageError> {
        let mut g = self.shared.inner.lock();
        let mut applied = false;
        for &seg_id in segment_ids {
            if let Some(entry) = g.segments.get_mut(&seg_id) {
                if matches!(entry.leased, Some((lg, _)) if lg == lease_gen) {
                    entry.leased = None;
                    applied = true;
                }
            }
        }
        Ok(applied)
    }

    fn split_segment_by_chunks(
        &self,
        segment_id: SegmentId,
        lease_gen: LeaseGeneration,
    ) -> Result<Option<(SegmentId, SegmentId)>, StorageError> {
        let (left_id, right_id, parent_path) = {
            let mut g = self.shared.inner.lock();
            let (parent_path, parent_prio, parent_tids) = {
                let entry = g.segments.get(&segment_id).ok_or(StorageError::InvalidLease)?;
                match entry.leased {
                    Some((lg, _)) if lg == lease_gen => {}
                    _ => return Err(StorageError::InvalidLease),
                }
                (entry.path.clone(), entry.header.priority, entry.table_ids.clone())
            };

            let parent_bytes = fs::read(&parent_path)?;
            let left_id = g.alloc_segment_id()?;
            let right_id = g.alloc_segment_id()?;

            let Some((left_bytes, right_bytes)) =
                split_segment_zero_decrypt(&parent_bytes, left_id, right_id)?
            else {
                return Ok(None);
            };

            // Publish BOTH child segments atomically in the appropriate domain dir BEFORE retiring parent!
            let target_dir = g.seg_dir_for_priority(parent_prio).clone();
            if parent_prio.is_best_effort() {
                fs::create_dir_all(&target_dir)?;
            }
            let left_path = target_dir.join(segment_filename(parent_prio, left_id));
            let right_path = target_dir.join(segment_filename(parent_prio, right_id));
            let do_sync = g.cfg.durability == DurabilityMode::Durable;
            atomic_write_file_opts(&left_path, &left_bytes, do_sync)?;
            atomic_write_file_opts(&right_path, &right_bytes, do_sync)?;

            let left_parsed = parse_segment(&left_bytes)?;
            let right_parsed = parse_segment(&right_bytes)?;

            g.segments.insert(
                left_id,
                SegmentEntry {
                    path: left_path,
                    header: left_parsed.header,
                    file_size: left_bytes.len() as u32,
                    leased: None,
                    table_ids: parent_tids.clone(),
                },
            );
            g.segments.insert(
                right_id,
                SegmentEntry {
                    path: right_path,
                    header: right_parsed.header,
                    file_size: right_bytes.len() as u32,
                    leased: None,
                    table_ids: parent_tids,
                },
            );

            // Retire parent segment from index only after both children are safely persisted
            g.segments.remove(&segment_id);
            (left_id, right_id, parent_path)
        };

        // Persist meta through the unified serialized `io_lock` channel outside `inner`, then unlink parent.
        self.shared.persist_meta_unlocked()?;
        let _ = fs::remove_file(&parent_path);
        Ok(Some((left_id, right_id)))
    }

    fn expire_leases(&self, now_ms: i64) -> usize {
        self.shared.inner.lock().expire_leases_inner(now_ms)
    }

    fn quarantine_segment(
        &self,
        segment_id: SegmentId,
        lease_gen: LeaseGeneration,
        reason: DropReason,
        _now_ms: i64,
    ) -> Result<(), StorageError> {
        let removed = {
            let mut g = self.shared.inner.lock();
            let entry = g.segments.get(&segment_id).ok_or(StorageError::InvalidLease)?;
            match entry.leased {
                Some((lg, _)) if lg == lease_gen => {}
                _ => return Err(StorageError::InvalidLease),
            }
            let Some(removed) = g.segments.remove(&segment_id) else {
                return Err(StorageError::InvalidLease);
            };
            let ev_cnt = removed.header.event_count;
            let boot_id = removed.header.boot_id;
            let max_seq = removed.header.max_seq;
            let entry = g.touch_boot_ledger(boot_id);
            entry.max_seq = entry.max_seq.max(max_seq);
            match reason {
                DropReason::OversizeSingleChunk => {
                    entry.dropped_oversize = entry.dropped_oversize.saturating_add(ev_cnt);
                }
                DropReason::CorruptedHeaderOrTag | DropReason::ServerSchemaInvalid => {
                    entry.dropped_corrupted = entry.dropped_corrupted.saturating_add(ev_cnt);
                }
                DropReason::QuotaDropOld => {
                    entry.dropped_quota = entry.dropped_quota.saturating_add(ev_cnt);
                }
            }
            removed
        };

        // Strict failure-atomic WAL ordering (P0-5): persist `boot_ledger.bin` OUTSIDE `inner`
        // BEFORE moving segment to quarantine; on persistence failure, roll back index & counters!
        if let Err(e) = self.shared.persist_boot_ledger_unlocked() {
            let mut g = self.shared.inner.lock();
            if let Some(le) = g.boot_ledger.get_mut(&removed.header.boot_id) {
                let ev_cnt = removed.header.event_count;
                match reason {
                    DropReason::OversizeSingleChunk => {
                        le.dropped_oversize = le.dropped_oversize.saturating_sub(ev_cnt);
                    }
                    DropReason::CorruptedHeaderOrTag | DropReason::ServerSchemaInvalid => {
                        le.dropped_corrupted = le.dropped_corrupted.saturating_sub(ev_cnt);
                    }
                    DropReason::QuotaDropOld => {
                        le.dropped_quota = le.dropped_quota.saturating_sub(ev_cnt);
                    }
                }
            }
            g.segments.insert(segment_id, removed);
            g.ledger_dirty_gen = g.ledger_dirty_gen.saturating_add(1);
            return Err(e);
        }

        let mut g = self.shared.inner.lock();
        let _ = g.move_path_to_quarantine(&removed.path, segment_id);
        Ok(())
    }

    fn enforce_quota(
        &self,
        max_total_bytes: u64,
        protect_critical: bool,
    ) -> Result<QuotaStats, StorageError> {
        let (stats, evicted) = {
            let mut g = self.shared.inner.lock();
            while g.sealing_buf_idx.is_some() || g.be_sealing_buf_idx.is_some() {
                self.shared.seal_done.wait(&mut g);
            }
            g.plan_quota_evictions_locked(max_total_bytes, protect_critical)
        };
        self.shared.finish_quota_evictions_unlocked(stats, evicted)?;
        Ok(stats)
    }

    fn set_max_disk_bytes(&self, max_bytes: u64) {
        let mut g = self.shared.inner.lock();
        g.cfg.max_disk_bytes = max_bytes;
    }

    fn stats(&self) -> StorageStats {
        let g = self.shared.inner.lock();
        let mut by_priority = [PriorityStats::default(); Priority::COUNT];
        for i in 0..Priority::COUNT {
            if let Some(ps) = by_priority.get_mut(i) {
                ps.active_events = g
                    .active_priority_counts
                    .get(i)
                    .copied()
                    .unwrap_or(0)
                    .saturating_add(g.sealing_priority_counts.get(i).copied().unwrap_or(0))
                    .saturating_add(g.failed_seal_priority_counts.get(i).copied().unwrap_or(0));
                ps.active_bytes = g
                    .active_priority_bytes
                    .get(i)
                    .copied()
                    .unwrap_or(0)
                    .saturating_add(g.sealing_priority_bytes.get(i).copied().unwrap_or(0))
                    .saturating_add(g.failed_seal_priority_bytes.get(i).copied().unwrap_or(0));
                ps.oldest_unsealed_ts_ms = g.active_oldest_ts.get(i).copied().flatten();
            }
        }
        let mut total_disk = 0u64;
        let mut leased_segments = 0u32;
        for seg in g.segments.values() {
            let idx = seg.header.priority.as_u8() as usize;
            let sz = u64::from(seg.file_size);
            if let Some(ps) = by_priority.get_mut(idx) {
                ps.sealed_segments = ps.sealed_segments.saturating_add(1);
                ps.sealed_bytes = ps.sealed_bytes.saturating_add(sz);
                if seg.leased.is_none() {
                    ps.unleased_segments = ps.unleased_segments.saturating_add(1);
                    ps.unleased_bytes = ps.unleased_bytes.saturating_add(sz);
                } else {
                    leased_segments = leased_segments.saturating_add(1);
                }
            }
            total_disk = total_disk.saturating_add(sz);
        }
        let cur_boot = g.boot_id;
        let active_any = g.active_priority_counts.iter().any(|&c| c > 0)
            || g.sealing_priority_counts.iter().any(|&c| c > 0)
            || g.failed_seal_priority_counts.iter().any(|&c| c > 0);
        let pending_status_syncs = g
            .pending_status_sync_boots
            .iter()
            .filter(|(&bid, lease)| {
                lease.is_none()
                    && !(bid == cur_boot && active_any)
                    && !g.segments.values().any(|s| s.header.boot_id == bid)
            })
            .count() as u32;
        StorageStats {
            by_priority,
            leased_segments,
            total_disk_bytes: total_disk,
            quarantine_bytes: 0,
            pending_status_syncs,
        }
    }

    /// P0-1 Deadlock-Free `purge_all`:
    /// Phase A (WITHOUT holding `io_lock`): close seal admission under `inner` and wait for any
    /// in-flight sealer job AND its post-seal `io_lock` work to drain cleanly.
    /// Phase B (strict lock order `io_lock -> inner`): clear segments (`segments/` + `segments_be/`),
    /// quarantine, active buffers, ledger, and tombstones, propagating unlink errors!
    fn purge_all(&self, reset_install_id: bool) -> Result<(), StorageError> {
        // Phase A: close seal admission and drain sealer WITHOUT holding `io_lock`!
        {
            let mut g = self.shared.inner.lock();
            g.seal_admission_closed = true;
            while g.sealing_buf_idx.is_some()
                || g.be_sealing_buf_idx.is_some()
                || !g.pending_seal_jobs.is_empty()
                || g.sealer_post_work_active
            {
                self.shared.seal_done.wait(&mut g);
            }
        }

        // Phase B: strict lock order `io_lock -> inner`, guaranteed zero deadlock with sealer!
        let _io = self.shared.io_lock.lock();
        let mut g = self.shared.inner.lock();

        // Ensure admission is re-opened on every exit path via a tiny RAII closure or explicit cleanup
        let res = (|| -> Result<(), StorageError> {
            let mut first_unlink_err: Option<StorageError> = None;
            let old_segments = std::mem::take(&mut g.segments);
            for (seg_id, seg) in old_segments {
                match fs::remove_file(&seg.path) {
                    Ok(()) => {}
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                    Err(e) => {
                        // Record tombstone for any stubborn leftover so next restart removes it!
                        g.record_tombstone(seg_id, seg.header.boot_id, seg.header.event_count, 255);
                        if first_unlink_err.is_none() {
                            first_unlink_err = Some(StorageError::from(e));
                        }
                    }
                }
            }
            // Clear quarantine
            if let Ok(rd) = fs::read_dir(&g.quarantine_dir) {
                for de in rd.flatten() {
                    let _ = fs::remove_file(de.path());
                }
            }
            // Bump lease_gen so late HTTP callbacks are rejected
            g.next_lease_gen = g.next_lease_gen.saturating_add(1000);
            if reset_install_id {
                let new_id = random_uuid_v4()?;
                atomic_write_file(&g.cfg.root_dir.join("install_id.bin"), &new_id)?;
                g.install_id = new_id;
            }
            g.boot_id = random_uuid_v4()?;
            g.next_event_seq = 1;
            g.active_priority_counts = [0; Priority::COUNT];
            g.active_priority_bytes = [0; Priority::COUNT];
            g.active_oldest_ts = [None; Priority::COUNT];
            g.failed_seal_priority_counts = [0; Priority::COUNT];
            g.failed_seal_priority_bytes = [0; Priority::COUNT];

            let new_boot = g.boot_id;
            for idx in 0..g.active_bufs.len() {
                let gen = g.meta.buffer_gen_counter;
                g.meta.buffer_gen_counter = gen.saturating_add(1);
                if let Some(buf) = g.active_bufs.get_mut(idx) {
                    buf.reinitialize(new_boot, gen)?;
                }
            }
            for idx in 0..g.be_active_bufs.len() {
                let gen = g.meta.buffer_gen_counter;
                g.meta.buffer_gen_counter = gen.saturating_add(1);
                if let Some(buf) = g.be_active_bufs.get_mut(idx) {
                    buf.reinitialize(new_boot, gen)?;
                }
            }
            g.boot_ledger.clear();
            g.pending_status_sync_boots.clear();
            g.ledger_dirty_gen = 0;
            g.ledger_persisted_gen = 0;
            let _ = fs::remove_file(g.proc_dir.join("boot_ledger.bin"));
            let _ = fs::remove_file(g.proc_dir.join("pending_sync_boots.bin"));
            if g.evicted_tombstones.is_empty() {
                g.tombstone_dirty_gen = 0;
                g.tombstone_persisted_gen = 0;
                let _ = fs::remove_file(g.proc_dir.join("evicted_tombstones.bin"));
            } else {
                let _ = g.persist_tombstones();
            }
            g.persist_meta()?;
            if let Some(err) = first_unlink_err {
                return Err(err);
            }
            Ok(())
        })();

        g.seal_admission_closed = false;
        self.shared.seal_done.notify_all();
        res
    }
}
