use std::collections::HashMap;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::os::fd::AsRawFd;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use parking_lot::Mutex;
use reqwest::Client;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use zerotrack_proto::{
    derive_epoch_keys, encode_envelope, encode_status_sync_envelope, fnv1a_32, parse_segment,
    seal_segment, split_segment_zero_decrypt, BatchEnvelopeInput, CipherSuite,
    ClientStatusSnapshot, Compression, EventRecord, NonceDomain, Priority as ProtoPriority,
    StatusSyncEnvelopeInput, TableDictEntry, MAX_SEGMENT_RAW_LEN,
};
use zerotrack_spool::{
    hex_decode_16, hex_encode_16, now_utc_ms, parse_segment_frames, random_uuid_v4, sync_dir,
    BootMeta, DecodedFrame, Priority as SpoolPriority,
};

use crate::control::DaemonMetricsSnapshot;
use crate::manifest::{build_seq_ranges, BootManifest, PendingZtsRecord, NONCE_RESERVE_BLOCK};

const TARGET_CHUNK_RAW_BYTES: usize = 64 * 1024;
const MAX_ENVELOPE_RAW_SLICE: usize = 800 * 1024; // strictly below MAX_SEGMENT_RAW_LEN (1 MiB)
const DEFAULT_MAX_ENVELOPE_SEGMENTS: usize = 64;
const DEFAULT_MAX_ENVELOPE_BYTES: usize = 256 * 1024;
const DEFAULT_PRIMARY_FAILBACK_BATCHES: u32 = 3;
const DEFAULT_PRIMARY_FAILBACK_SECS: u64 = 60;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DaemonConfig {
    pub root_dir: PathBuf,
    pub primary_endpoint: Option<String>,
    #[serde(default)]
    pub fallback_endpoints: Vec<String>,
    /// Key table mapping `(app_id, key_id)` -> 32-byte key.
    #[serde(skip)]
    pub app_keys: HashMap<(String, u16), Vec<u8>>,
    /// Optional single-key fallback when `app_keys` is empty (explicit dev/single-app mode only).
    /// Empty by default so unknown `(app_id, key_id)` fails closed instead of using a test key!
    #[serde(skip)]
    pub default_device_key: Vec<u8>,
    pub max_service_disk_bytes: u64,
    pub host_max_disk_bytes: u64,
    pub auto_exit_idle_secs: u64,
    pub tick_interval_ms: u64,
    pub metrics_bind: Option<String>,
    /// Enable in-memory `nonce_audit` trail (for tests/diagnostics only; disabled in production to prevent unbounded memory growth).
    #[serde(default)]
    pub enable_nonce_audit: bool,
    /// Probe primary endpoint again after this many consecutive successful fallback batches (0 = time-only).
    #[serde(default = "default_primary_failback_batches")]
    pub primary_failback_batches: u32,
    /// Probe primary endpoint again after this many seconds on a fallback endpoint.
    #[serde(default = "default_primary_failback_secs")]
    pub primary_failback_secs: u64,
}

fn default_primary_failback_batches() -> u32 {
    DEFAULT_PRIMARY_FAILBACK_BATCHES
}

fn default_primary_failback_secs() -> u64 {
    DEFAULT_PRIMARY_FAILBACK_SECS
}

impl Default for DaemonConfig {
    fn default() -> Self {
        let uid = unsafe { libc::geteuid() };
        Self {
            root_dir: PathBuf::from(format!("/var/spool/zerotrack-{uid}")),
            primary_endpoint: None,
            fallback_endpoints: Vec::new(),
            app_keys: HashMap::new(),
            default_device_key: Vec::new(),
            max_service_disk_bytes: 2 * 1024 * 1024 * 1024,
            host_max_disk_bytes: 8 * 1024 * 1024 * 1024,
            auto_exit_idle_secs: 600,
            tick_interval_ms: 100,
            metrics_bind: None,
            enable_nonce_audit: false,
            primary_failback_batches: DEFAULT_PRIMARY_FAILBACK_BATCHES,
            primary_failback_secs: DEFAULT_PRIMARY_FAILBACK_SECS,
        }
    }
}

struct LiveBootRuntime {
    boot_dir: PathBuf,
    manifest_path: PathBuf,
    manifest: BootManifest,
    /// In-memory nonce counter initialized strictly from `manifest.nonce_reserved_hi` on load
    /// so every daemon restart burns unused remainder and NEVER reuses `(K, nonce)` (P0-5)!
    nonce_cursor: u64,
    endpoint_idx: usize,
    failover_since: Option<Instant>,
    fallback_success_streak: u32,
    max_envelope_segments: usize,
    max_envelope_bytes: usize,
    backoff_until: Option<Instant>,
    backoff_ms: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct NonceAuditRecord {
    pub boot_id: [u8; 16],
    pub key_id: u16,
    pub domain: u32,
    pub counter: u64,
}

pub struct DaemonEngine {
    cfg: DaemonConfig,
    http: Client,
    spool_base: PathBuf,
    control_dir: PathBuf,
    state_dir: PathBuf,
    sealed_zts_dir: PathBuf,
    quarantine_dir: PathBuf,
    trash_dir: PathBuf,
    boots: HashMap<String, LiveBootRuntime>,
    metrics: Arc<Mutex<DaemonMetricsSnapshot>>,
    last_activity: Instant,
    /// Optional audit trail of every newly encrypted `(boot_id, key_id, domain, counter)` for tests.
    pub nonce_audit: Vec<NonceAuditRecord>,
}

impl DaemonEngine {
    pub fn new(cfg: DaemonConfig, metrics: Arc<Mutex<DaemonMetricsSnapshot>>) -> io::Result<Self> {
        let spool_base = cfg.root_dir.join("spool");
        let control_dir = cfg.root_dir.join("control");
        let state_dir = control_dir.join("state");
        let sealed_zts_dir = control_dir.join("sealed_zts");
        let quarantine_dir = control_dir.join("quarantine");
        let trash_dir = control_dir.join(".trash");

        for d in [
            &spool_base,
            &control_dir,
            &state_dir,
            &sealed_zts_dir,
            &quarantine_dir,
            &trash_dir,
        ] {
            fs::create_dir_all(d)?;
        }

        // Clean any leftover `.trash/` entries from an interrupted previous daemon crash.
        if let Ok(rd) = fs::read_dir(&trash_dir) {
            for e in rd.flatten() {
                let _ = fs::remove_dir_all(e.path());
            }
        }

        let http = Client::builder()
            .timeout(Duration::from_secs(15))
            .connect_timeout(Duration::from_secs(4))
            .build()
            .map_err(|e| io::Error::other(format!("reqwest client: {e}")))?;

        Ok(Self {
            cfg,
            http,
            spool_base,
            control_dir,
            state_dir,
            sealed_zts_dir,
            quarantine_dir,
            trash_dir,
            boots: HashMap::new(),
            metrics,
            last_activity: Instant::now(),
            nonce_audit: Vec::new(),
        })
    }

    pub fn metrics_snapshot(&self) -> DaemonMetricsSnapshot {
        self.metrics.lock().clone()
    }

    pub fn should_idle_exit(&self) -> bool {
        if self.cfg.auto_exit_idle_secs == 0 {
            return false;
        }
        self.boots.is_empty()
            && self.last_activity.elapsed() >= Duration::from_secs(self.cfg.auto_exit_idle_secs)
    }

    /// Execute one complete discovery -> seal -> evict -> upload -> orphan-reap pass.
    /// Returns `true` if any work was performed.
    pub async fn tick_once(&mut self) -> io::Result<bool> {
        let mut did_work = false;
        self.discover_published_boots()?;

        let boot_keys: Vec<String> = self.boots.keys().cloned().collect();
        let mut reaped_keys: Vec<String> = Vec::new();

        for bkey in boot_keys {
            // If an operator removed a broken/empty boot_dir externally and it has no pending .zts, prune it cleanly.
            if self
                .boots
                .get(&bkey)
                .is_some_and(|rt| !rt.boot_dir.exists() && rt.manifest.pending_zts.is_empty())
            {
                reaped_keys.push(bkey);
                continue;
            }
            match self.tick_single_boot(&bkey).await {
                Ok((worked, reaped)) => {
                    if worked {
                        did_work = true;
                    }
                    if reaped {
                        reaped_keys.push(bkey);
                    }
                }
                Err(e) => {
                    // Isolate single-boot errors (e.g. unknown key_id PermissionDenied or single-boot IO)
                    // so one misconfigured or broken boot NEVER starves healthy boots on the same host!
                    if let Some(rt) = self.boots.get_mut(&bkey) {
                        rt.backoff_until =
                            Some(Instant::now() + Duration::from_millis(rt.backoff_ms));
                        rt.backoff_ms = (rt.backoff_ms * 2).min(30_000);
                    }
                    self.metrics.lock().boot_errors += 1;
                    let _ = e;
                }
            }
        }

        for k in reaped_keys {
            self.boots.remove(&k);
        }

        // Enforce host-wide disk quota across ALL active boots combined (Issue #11a).
        if self.enforce_host_quota()? {
            did_work = true;
        }

        // Update live metrics
        let backlog_bytes: u64 = self
            .boots
            .values()
            .map(|rt| rt.manifest.pending_counts_by_priority(None).1)
            .sum();
        {
            let mut m = self.metrics.lock();
            m.active_boots = self.boots.len();
            m.spool_backlog_bytes = backlog_bytes;
        }
        if did_work || !self.boots.is_empty() {
            self.last_activity = Instant::now();
        }
        Ok(did_work)
    }

    async fn tick_single_boot(&mut self, bkey: &str) -> io::Result<(bool, bool)> {
        let mut did_work = false;
        // Skip boot while in error/retry backoff when no sealed work is pending (or during fatal key error backoff)
        if self
            .boots
            .get(bkey)
            .is_some_and(|rt| rt.backoff_until.is_some_and(|t| Instant::now() < t))
        {
            // Still allow sealing new .zsp if key is valid, only skip upload; wait — if backoff was triggered
            // by a seal error (like PermissionDenied), ingest_sealed_zsp will also skip until backoff expires.
            let has_pending = self
                .boots
                .get(bkey)
                .is_some_and(|rt| !rt.manifest.pending_zts.is_empty());
            if !has_pending {
                return Ok((false, false));
            }
        }

        // P0-1: Probe `writer.lock` and HOLD the exclusive lock continuously if acquired!
        let orphan_lock = self.try_acquire_orphan_lock(bkey);
        let is_orphan = orphan_lock.is_some();

        // 1. Ingest immutable `.zsp.sealed` segments (always safe for live & orphan boots)
        if self.ingest_sealed_zsp_for_boot(bkey)? {
            did_work = true;
        }

        // 2. If writer is confirmed dead (we hold `writer.lock` EX), ingest remaining active
        //    `.zsp` tails (truncated-tail tolerant) and `.panic.emergency`!
        if is_orphan && self.ingest_orphan_tails_for_boot(bkey)? {
            did_work = true;
        }

        // 3. Single-authority quota eviction (P0-8: daemon ONLY deletes unleased sealed `.zts`)
        if self.enforce_quota_for_boot(bkey)? {
            did_work = true;
        }

        // 4. Single-in-flight-per-boot ordered upload (P0-3 / P0-4 / P0-6)
        if self.upload_next_for_boot(bkey).await? {
            did_work = true;
        }

        // 5. Orphan final reaping ONLY when 100% drained & acked, STILL holding `writer.lock` EX!
        let mut reaped = false;
        if let Some(held_lock) = orphan_lock {
            let ready_to_reap = self.boots.get(bkey).is_some_and(|rt| {
                rt.manifest.pending_zts.is_empty()
                    && !rt.manifest.needs_terminal_status_sync
                    && rt.manifest.active_zsp_ingested
                    && rt.manifest.panic_imported
            });
            if ready_to_reap {
                self.reap_orphan_boot(bkey, held_lock)?;
                reaped = true;
                did_work = true;
            }
        }
        Ok((did_work, reaped))
    }

    fn discover_published_boots(&mut self) -> io::Result<()> {
        let Ok(svc_rd) = fs::read_dir(&self.spool_base) else {
            return Ok(());
        };
        for svc_entry in svc_rd.flatten() {
            let svc_path = svc_entry.path();
            if !svc_path.is_dir() {
                continue;
            }
            let Ok(boot_rd) = fs::read_dir(&svc_path) else {
                continue;
            };
            for boot_entry in boot_rd.flatten() {
                let name = boot_entry.file_name().to_string_lossy().into_owned();
                // P0-1: Strictly ignore `.staging` and hidden control folders!
                if name.starts_with('.') {
                    continue;
                }
                let boot_dir = boot_entry.path();
                if !boot_dir.is_dir() {
                    continue;
                }
                let meta_path = boot_dir.join("meta.json");
                let lock_path = boot_dir.join("writer.lock");
                if !meta_path.exists() || !lock_path.exists() {
                    continue;
                }
                let Ok(meta_bytes) = fs::read(&meta_path) else {
                    continue;
                };
                let Ok(meta) = serde_json::from_slice::<BootMeta>(&meta_bytes) else {
                    continue;
                };
                if self.boots.contains_key(&meta.boot_id_hex) {
                    continue;
                }

                let manifest_path = BootManifest::path_for(&self.state_dir, &meta.boot_id_hex);
                let manifest = match BootManifest::load(&manifest_path)? {
                    Some(existing) => existing,
                    None => {
                        let m = BootManifest::new(
                            meta.app_id,
                            meta.install_id_hex,
                            meta.boot_id_hex.clone(),
                            meta.key_id,
                            meta.service,
                            meta.process_tag,
                            meta.default_endpoints,
                        );
                        m.save_atomic(&manifest_path)?;
                        m
                    }
                };
                // P0-5: Always resume nonce_cursor from persisted `nonce_reserved_hi`!
                let nonce_cursor = manifest.nonce_reserved_hi;
                self.boots.insert(
                    meta.boot_id_hex,
                    LiveBootRuntime {
                        boot_dir,
                        manifest_path,
                        manifest,
                        nonce_cursor,
                        endpoint_idx: 0,
                        failover_since: None,
                        fallback_success_streak: 0,
                        max_envelope_segments: DEFAULT_MAX_ENVELOPE_SEGMENTS,
                        max_envelope_bytes: DEFAULT_MAX_ENVELOPE_BYTES,
                        backoff_until: None,
                        backoff_ms: 200,
                    },
                );
            }
        }
        Ok(())
    }

    fn try_acquire_orphan_lock(&self, boot_key: &str) -> Option<File> {
        let rt = self.boots.get(boot_key)?;
        let lock_path = rt.boot_dir.join("writer.lock");
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&lock_path)
            .ok()?;
        // SAFETY: `file` is a valid open descriptor on stable inode `writer.lock`.
        let rc = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
        if rc == 0 {
            Some(file)
        } else {
            None
        }
    }

    fn resolve_device_key(&self, app_id: &str, key_id: u16) -> io::Result<Vec<u8>> {
        if let Some(k) = self.cfg.app_keys.get(&(app_id.to_string(), key_id)) {
            if k.len() == 32 {
                return Ok(k.clone());
            }
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("invalid key length {} for ({app_id}, {key_id})", k.len()),
            ));
        }
        // Fail-closed: only allow `default_device_key` when `app_keys` is explicitly empty AND a 32-byte key was configured.
        if self.cfg.app_keys.is_empty() && self.cfg.default_device_key.len() == 32 {
            return Ok(self.cfg.default_device_key.clone());
        }
        Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            format!("unknown key_id={key_id} for app_id={app_id}"),
        ))
    }

    fn resolve_endpoints(&self, manifest: &BootManifest) -> Vec<String> {
        let mut eps = Vec::new();
        if let Some(ref pri) = self.cfg.primary_endpoint {
            eps.push(pri.clone());
        }
        for fb in &self.cfg.fallback_endpoints {
            if !eps.contains(fb) {
                eps.push(fb.clone());
            }
        }
        if eps.is_empty() {
            eps.extend(manifest.default_endpoints.iter().cloned());
        }
        eps
    }

    fn ingest_sealed_zsp_for_boot(&mut self, boot_key: &str) -> io::Result<bool> {
        let (boot_dir, already_done) = match self.boots.get(boot_key) {
            Some(rt) => (rt.boot_dir.clone(), rt.manifest.processed_zsp.clone()),
            None => return Ok(false),
        };

        let mut sealed_files: Vec<(String, PathBuf)> = fs::read_dir(&boot_dir)?
            .flatten()
            .filter_map(|e| {
                let name = e.file_name().to_string_lossy().into_owned();
                if name.ends_with(".zsp.sealed") && !already_done.contains(&name) {
                    Some((name, e.path()))
                } else {
                    None
                }
            })
            .collect();
        sealed_files.sort_by(|a, b| a.0.cmp(&b.0));

        let mut any = false;
        for (name, path) in sealed_files {
            let bytes = match fs::read(&path) {
                Ok(b) => b,
                Err(e) if e.kind() == io::ErrorKind::NotFound => continue,
                Err(e) => return Err(e),
            };
            // P1-1: Sealed segments MUST parse strictly; corruption moves to quarantine!
            match parse_segment_frames(&bytes, false) {
                Ok(parsed) => {
                    self.seal_frames_into_zts(boot_key, &name, &parsed.frames)?;
                    // Only unlink source `.zsp.sealed` AFTER immutable `.zts` + manifest fsynced!
                    let unlinked = match fs::remove_file(&path) {
                        Ok(()) => true,
                        Err(e) if e.kind() == io::ErrorKind::NotFound => true,
                        Err(_) => false,
                    };
                    if unlinked {
                        let _ = sync_dir(&boot_dir);
                        if let Some(rt) = self.boots.get_mut(boot_key) {
                            let before = rt.manifest.processed_zsp.len();
                            rt.manifest
                                .processed_zsp
                                .retain(|p| p != &name && boot_dir.join(p).exists());
                            if rt.manifest.processed_zsp.len() != before {
                                rt.manifest.save_atomic(&rt.manifest_path)?;
                            }
                        }
                    }
                    any = true;
                }
                Err(_) => {
                    let q_dst = self
                        .quarantine_dir
                        .join(format!("{boot_key}__{name}"));
                    let moved = fs::rename(&path, &q_dst).is_ok();
                    if let Some(rt) = self.boots.get_mut(boot_key) {
                        if !moved {
                            rt.manifest.processed_zsp.push(name);
                        } else {
                            rt.manifest
                                .processed_zsp
                                .retain(|p| p != &name && boot_dir.join(p).exists());
                        }
                        rt.manifest.save_atomic(&rt.manifest_path)?;
                    }
                    self.metrics.lock().quarantined_segments += 1;
                    any = true;
                }
            }
        }
        Ok(any)
    }

    fn ingest_orphan_tails_for_boot(&mut self, boot_key: &str) -> io::Result<bool> {
        let (boot_dir, active_done, panic_done) = match self.boots.get(boot_key) {
            Some(rt) => (
                rt.boot_dir.clone(),
                rt.manifest.active_zsp_ingested,
                rt.manifest.panic_imported,
            ),
            None => return Ok(false),
        };
        let mut any = false;

        if !active_done {
            let mut active_files: Vec<(String, PathBuf)> = fs::read_dir(&boot_dir)?
                .flatten()
                .filter_map(|e| {
                    let name = e.file_name().to_string_lossy().into_owned();
                    if name.ends_with(".zsp") {
                        Some((name, e.path()))
                    } else {
                        None
                    }
                })
                .collect();
            active_files.sort_by(|a, b| a.0.cmp(&b.0));

            for (name, path) in active_files {
                let bytes = fs::read(&path)?;
                if !bytes.is_empty() {
                    // P1-1: Orphan active segment recovers valid prefix and notes truncated tail.
                    let parsed = parse_segment_frames(&bytes, true)
                        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?;
                    if !parsed.frames.is_empty() {
                        self.seal_frames_into_zts(boot_key, &name, &parsed.frames)?;
                    }
                    if parsed.truncated_tail_bytes > 0 {
                        if let Some(rt) = self.boots.get_mut(boot_key) {
                            rt.manifest.dropped_corrupted =
                                rt.manifest.dropped_corrupted.saturating_add(1);
                        }
                    }
                }
                let _ = fs::remove_file(&path);
                any = true;
            }
            if let Some(rt) = self.boots.get_mut(boot_key) {
                rt.manifest.active_zsp_ingested = true;
                rt.manifest.save_atomic(&rt.manifest_path)?;
            }
        }

        if !panic_done {
            let panic_path = boot_dir.join(".panic.emergency");
            if panic_path.exists() {
                if let Ok(raw) = fs::read(&panic_path) {
                    let mut next_seq = self
                        .boots
                        .get(boot_key)
                        .map(|rt| rt.manifest.max_seq_seen.saturating_add(1))
                        .unwrap_or(1);
                    let mut frames = Vec::new();
                    for raw_line in raw.split(|&b| b == b'\n') {
                        let trimmed = trim_ascii_bytes(raw_line);
                        if trimmed.is_empty() {
                            continue;
                        }
                        // Recover line-by-line (never discard valid lines because another line had truncated UTF-8)
                        // and preserve the original panic `ts` field when present!
                        let line_str = String::from_utf8_lossy(trimmed).into_owned();
                        let event_time_ms = serde_json::from_str::<Value>(&line_str)
                            .ok()
                            .and_then(|v| v.get("ts").and_then(Value::as_i64))
                            .unwrap_or_else(now_utc_ms);
                        frames.push(DecodedFrame {
                            priority: SpoolPriority::Critical,
                            flags: zerotrack_spool::FLAG_PANIC_FRAME,
                            event_seq: next_seq,
                            event_time_ms,
                            table: "_zt_panic_emergency".to_string(),
                            user_id: String::new(),
                            payload: line_str.into_bytes(),
                        });
                        next_seq = next_seq.saturating_add(1);
                    }
                    if !frames.is_empty() {
                        self.seal_frames_into_zts(boot_key, ".panic.emergency", &frames)?;
                        any = true;
                    }
                }
                let _ = fs::remove_file(&panic_path);
                if let Some(rt) = self.boots.get_mut(boot_key) {
                    rt.manifest
                        .processed_zsp
                        .retain(|p| p != ".panic.emergency" && boot_dir.join(p).exists());
                }
            }
            if let Some(rt) = self.boots.get_mut(boot_key) {
                rt.manifest.panic_imported = true;
                rt.manifest.save_atomic(&rt.manifest_path)?;
            }
        }
        Ok(any)
    }

    /// Seal ZSP1 frames grouped by single priority into immutable `.zts` ciphertext files,
    /// persisting `nonce_reserved_hi` BEFORE encrypting any chunk in a new block (P0-5)!
    fn seal_frames_into_zts(
        &mut self,
        boot_key: &str,
        source_zsp: &str,
        frames: &[DecodedFrame],
    ) -> io::Result<()> {
        if frames.is_empty() {
            if let Some(rt) = self.boots.get_mut(boot_key) {
                rt.manifest.processed_zsp.push(source_zsp.to_string());
                rt.manifest.save_atomic(&rt.manifest_path)?;
            }
            return Ok(());
        }

        // Partition strictly by single priority (P0-4: proto segment requires uniform priority)
        let mut by_prio: [Vec<&DecodedFrame>; 4] = [Vec::new(), Vec::new(), Vec::new(), Vec::new()];
        for f in frames {
            if let Some(bucket) = by_prio.get_mut(f.priority.as_u8() as usize) {
                bucket.push(f);
            }
        }

        let (app_id, install_id, boot_id, key_id) = {
            let rt = self
                .boots
                .get(boot_key)
                .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "boot vanished"))?;
            let inst = hex_decode_16(&rt.manifest.install_id_hex)
                .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "bad install_id"))?;
            let boot = hex_decode_16(&rt.manifest.boot_id_hex)
                .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "bad boot_id"))?;
            (rt.manifest.app_id.clone(), inst, boot, rt.manifest.key_id)
        };
        let device_key = self.resolve_device_key(&app_id, key_id)?;
        let epoch_keys = derive_epoch_keys(
            &device_key,
            &app_id,
            &install_id,
            &boot_id,
            CipherSuite::ChaCha20Poly1305,
            key_id,
        )
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?;

        let mut new_records: Vec<PendingZtsRecord> = Vec::new();
        let mut local_max_seq = 0u64;
        let mut local_last_uid = String::new();

        for (p_idx, bucket) in by_prio.into_iter().enumerate() {
            if bucket.is_empty() {
                continue;
            }
            let proto_prio = ProtoPriority::from_u8(p_idx as u8)
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?;

            // Split into <= 800 KiB raw slices so each `.zts` is strictly below MAX_SEGMENT_RAW_LEN (1 MiB)
            let mut slice_start = 0usize;
            while slice_start < bucket.len() {
                let mut raw_acc = 0usize;
                let mut slice_end = slice_start;
                while slice_end < bucket.len() {
                    if let Some(f) = bucket.get(slice_end) {
                        let est = 48 + f.table.len() + f.user_id.len() + f.payload.len();
                        if slice_end > slice_start
                            && raw_acc + est > MAX_ENVELOPE_RAW_SLICE.min(MAX_SEGMENT_RAW_LEN)
                        {
                            break;
                        }
                        raw_acc += est;
                    }
                    slice_end += 1;
                }
                let sub = bucket
                    .get(slice_start..slice_end)
                    .ok_or_else(|| io::Error::other("bucket slice bounds"))?;
                slice_start = slice_end;

                let mut table_map: HashMap<u32, String> = HashMap::new();
                let mut events = Vec::with_capacity(sub.len());
                let mut min_seq = u64::MAX;
                let mut max_seq = 0u64;
                for f in sub {
                    let tid = fnv1a_32(f.table.as_bytes());
                    table_map.entry(tid).or_insert_with(|| f.table.clone());
                    min_seq = min_seq.min(f.event_seq);
                    max_seq = max_seq.max(f.event_seq);
                    local_max_seq = local_max_seq.max(f.event_seq);
                    if !f.user_id.is_empty() {
                        local_last_uid.clone_from(&f.user_id);
                    }
                    events.push(EventRecord {
                        event_seq: f.event_seq,
                        table_id: tid,
                        priority: proto_prio,
                        timestamp_ms: f.event_time_ms,
                        user_id: f.user_id.clone(),
                        payload: f.payload.clone(),
                    });
                }

                // Compute EXACT chunk count matching `zerotrack_proto::seal_segment` partition logic
                // BEFORE reserving persisted nonce upper bound (prevents AEAD nonce reuse on restart!).
                let needed_chunks =
                    count_exact_chunks(&events, TARGET_CHUNK_RAW_BYTES).max(1) as u64;
                let (seg_id, mut ctr, reserved_hi) = {
                    let rt = self
                        .boots
                        .get_mut(boot_key)
                        .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "boot vanished"))?;
                    if rt.nonce_cursor.saturating_add(needed_chunks) > rt.manifest.nonce_reserved_hi
                    {
                        let add = needed_chunks.max(NONCE_RESERVE_BLOCK);
                        rt.manifest.nonce_reserved_hi = rt
                            .manifest
                            .nonce_reserved_hi
                            .checked_add(add)
                            .ok_or_else(|| io::Error::other("nonce counter exhausted"))?;
                        // CRITICAL: fsync reservation to disk BEFORE encrypting a single byte!
                        rt.manifest.save_atomic(&rt.manifest_path)?;
                    }
                    let id = rt.manifest.next_zts_seg_id;
                    rt.manifest.next_zts_seg_id = id.saturating_add(1);
                    (id, rt.nonce_cursor, rt.manifest.nonce_reserved_hi)
                };

                let start_ctr = ctr;
                let seg_bytes = seal_segment(
                    &app_id,
                    &install_id,
                    &boot_id,
                    seg_id,
                    proto_prio,
                    Compression::Lz4Block,
                    CipherSuite::ChaCha20Poly1305,
                    key_id,
                    &epoch_keys.enc_key,
                    NonceDomain::Normal,
                    &mut ctr,
                    TARGET_CHUNK_RAW_BYTES,
                    &events,
                )
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?;

                // Hard cryptographic safety post-condition: actual consumed counter must NEVER exceed persisted `nonce_reserved_hi`!
                if ctr > reserved_hi {
                    return Err(io::Error::other(format!(
                        "nonce reservation invariant violated: consumed {ctr} > reserved_hi {reserved_hi}"
                    )));
                }

                if self.cfg.enable_nonce_audit {
                    for used_c in start_ctr..ctr {
                        self.nonce_audit.push(NonceAuditRecord {
                            boot_id,
                            key_id,
                            domain: NonceDomain::Normal as u32,
                            counter: used_c,
                        });
                    }
                }
                if let Some(rt) = self.boots.get_mut(boot_key) {
                    rt.nonce_cursor = ctr;
                }

                let zts_filename = format!("{boot_key}_p{p_idx}_{seg_id:010}.zts");
                let zts_path = self.sealed_zts_dir.join(&zts_filename);
                write_file_fsync(&zts_path, &seg_bytes)?;
                sync_dir(&self.sealed_zts_dir)?;

                let mut table_dict: Vec<(u32, String)> = table_map.into_iter().collect();
                table_dict.sort_by_key(|(id, _)| *id);
                let seq_ranges = build_seq_ranges(events.iter().map(|e| e.event_seq));

                new_records.push(PendingZtsRecord {
                    zts_seg_id: seg_id,
                    zts_filename,
                    source_zsp: source_zsp.to_string(),
                    priority: p_idx as u8,
                    min_seq,
                    max_seq,
                    seq_ranges,
                    event_count: events.len() as u32,
                    file_size: seg_bytes.len() as u32,
                    table_dict,
                    batch_digest_hex: None,
                });
            }
        }

        if let Some(rt) = self.boots.get_mut(boot_key) {
            rt.manifest.max_seq_seen = rt.manifest.max_seq_seen.max(local_max_seq);
            if !local_last_uid.is_empty() {
                rt.manifest.last_user_id = local_last_uid;
            }
            rt.manifest.processed_zsp.push(source_zsp.to_string());
            let sealed_n = new_records.len() as u64;
            rt.manifest.pending_zts.extend(new_records);
            rt.manifest.save_atomic(&rt.manifest_path)?;
            self.metrics.lock().segments_sealed_zts += sealed_n;
        }
        Ok(())
    }

    /// Single-authority quota eviction (P0-8): ONLY `zerotrack-daemon` deletes `.zts` segments,
    /// recording evicted seq ranges in the same atomic manifest commit BEFORE unlinking!
    fn enforce_quota_for_boot(&mut self, boot_key: &str) -> io::Result<bool> {
        let cap = self
            .cfg
            .max_service_disk_bytes
            .min(self.cfg.host_max_disk_bytes);
        let Some(rt) = self.boots.get_mut(boot_key) else {
            return Ok(false);
        };
        let mut total_bytes = rt.manifest.pending_counts_by_priority(None).1;
        if total_bytes <= cap {
            return Ok(false);
        }

        let mut evicted_files: Vec<String> = Vec::new();
        let mut evicted_events = 0u64;
        // Evict oldest lowest-priority first (p3 -> p2 -> p1), protecting p0 Critical!
        for target_prio in [3u8, 2u8, 1u8] {
            while total_bytes > cap {
                let pos = rt
                    .manifest
                    .pending_zts
                    .iter()
                    .position(|r| r.priority == target_prio);
                let Some(idx) = pos else {
                    break;
                };
                let rec = rt.manifest.pending_zts.remove(idx);
                total_bytes = total_bytes.saturating_sub(rec.file_size as u64);
                rt.manifest.dropped_quota = rt
                    .manifest
                    .dropped_quota
                    .saturating_add(rec.event_count);
                rt.manifest.record_evicted_ranges(&rec.effective_seq_ranges());
                evicted_events += rec.event_count as u64;
                evicted_files.push(rec.zts_filename);
            }
        }

        if evicted_files.is_empty() {
            return Ok(false);
        }
        if rt.manifest.pending_zts.is_empty() {
            rt.manifest.needs_terminal_status_sync = true;
        }
        // Persist atomic manifest BEFORE unlinking any evicted `.zts` file!
        rt.manifest.save_atomic(&rt.manifest_path)?;
        for fname in evicted_files {
            let _ = fs::remove_file(self.sealed_zts_dir.join(fname));
        }
        let _ = sync_dir(&self.sealed_zts_dir);
        self.metrics.lock().events_evicted_quota += evicted_events;
        Ok(true)
    }

    /// Host-wide quota eviction across ALL boots combined so multiple concurrent services/boots
    /// can never collectively exceed `host_max_disk_bytes` (Issue #11a).
    fn enforce_host_quota(&mut self) -> io::Result<bool> {
        let host_cap = self.cfg.host_max_disk_bytes;
        let mut host_total: u64 = self
            .boots
            .values()
            .map(|rt| rt.manifest.pending_counts_by_priority(None).1)
            .sum();
        if host_total <= host_cap {
            return Ok(false);
        }

        let mut modified_boots: Vec<String> = Vec::new();
        let mut evicted_files: Vec<String> = Vec::new();
        let mut evicted_events = 0u64;

        // Evict lowest priority first (p3 -> p2 -> p1) across all boots, protecting p0 Critical.
        for target_prio in [3u8, 2u8, 1u8] {
            while host_total > host_cap {
                // Pick the boot with the largest pending bytes that still has a segment of `target_prio`.
                let victim_key = self
                    .boots
                    .iter()
                    .filter(|(_, rt)| {
                        rt.manifest
                            .pending_zts
                            .iter()
                            .any(|r| r.priority == target_prio)
                    })
                    .max_by_key(|(_, rt)| rt.manifest.pending_counts_by_priority(None).1)
                    .map(|(k, _)| k.clone());
                let Some(bkey) = victim_key else {
                    break;
                };
                if let Some(rt) = self.boots.get_mut(&bkey) {
                    if let Some(idx) = rt
                        .manifest
                        .pending_zts
                        .iter()
                        .position(|r| r.priority == target_prio)
                    {
                        let rec = rt.manifest.pending_zts.remove(idx);
                        host_total = host_total.saturating_sub(rec.file_size as u64);
                        rt.manifest.dropped_quota = rt
                            .manifest
                            .dropped_quota
                            .saturating_add(rec.event_count);
                        rt.manifest.record_evicted_ranges(&rec.effective_seq_ranges());
                        if rt.manifest.pending_zts.is_empty() {
                            rt.manifest.needs_terminal_status_sync = true;
                        }
                        evicted_events += rec.event_count as u64;
                        evicted_files.push(rec.zts_filename);
                        if !modified_boots.contains(&bkey) {
                            modified_boots.push(bkey);
                        }
                    }
                }
            }
        }

        if evicted_files.is_empty() {
            return Ok(false);
        }
        // Persist EVERY modified boot manifest BEFORE unlinking any evicted `.zts` file!
        for bkey in modified_boots {
            if let Some(rt) = self.boots.get(&bkey) {
                rt.manifest.save_atomic(&rt.manifest_path)?;
            }
        }
        for fname in evicted_files {
            let _ = fs::remove_file(self.sealed_zts_dir.join(fname));
        }
        let _ = sync_dir(&self.sealed_zts_dir);
        self.metrics.lock().events_evicted_quota += evicted_events;
        Ok(true)
    }

    /// Upload the next batch for `boot_key` (strictly single in-flight per boot -> P0-3).
    async fn upload_next_for_boot(&mut self, boot_key: &str) -> io::Result<bool> {
        let (endpoints, ep_idx, should_wait, probing_primary) = match self.boots.get(boot_key) {
            Some(rt) => {
                let wait = rt.backoff_until.is_some_and(|t| Instant::now() < t);
                let eps = self.resolve_endpoints(&rt.manifest);
                let should_probe_primary = rt.endpoint_idx != 0
                    && eps.len() > 1
                    && ((self.cfg.primary_failback_batches > 0
                        && rt.fallback_success_streak >= self.cfg.primary_failback_batches)
                        || (self.cfg.primary_failback_secs > 0
                            && rt.failover_since.is_some_and(|since| {
                                since.elapsed() >= Duration::from_secs(self.cfg.primary_failback_secs)
                            })));
                let active_idx = if should_probe_primary { 0 } else { rt.endpoint_idx };
                (eps, active_idx, wait, should_probe_primary)
            }
            None => return Ok(false),
        };
        if should_wait || endpoints.is_empty() {
            return Ok(false);
        }

        // Select up to `rt.max_envelope_segments` highest-priority pending `.zts` segments
        // (capped at `rt.max_envelope_bytes` combined) for the SAME boot into 1 single-domain BatchEnvelope.
        let selected_indices: Vec<usize> = self
            .boots
            .get(boot_key)
            .map(|rt| {
                let max_segs = rt.max_envelope_segments.max(1);
                let max_bytes = rt.max_envelope_bytes.max(1);
                let mut picked = Vec::new();
                let mut bytes_acc = 0usize;
                for p in [0u8, 1u8, 2u8, 3u8] {
                    for (idx, rec) in rt.manifest.pending_zts.iter().enumerate() {
                        if rec.priority != p {
                            continue;
                        }
                        let sz = rec.file_size as usize;
                        if !picked.is_empty()
                            && (picked.len() >= max_segs || bytes_acc + sz > max_bytes)
                        {
                            break;
                        }
                        picked.push(idx);
                        bytes_acc += sz;
                    }
                    if !picked.is_empty() && (picked.len() >= max_segs || bytes_acc >= max_bytes) {
                        break;
                    }
                }
                picked
            })
            .unwrap_or_default();

        let is_terminal_sync = selected_indices.is_empty()
            && self
                .boots
                .get(boot_key)
                .is_some_and(|rt| rt.manifest.needs_terminal_status_sync);

        if selected_indices.is_empty() && !is_terminal_sync {
            return Ok(false);
        }

        let endpoint = endpoints
            .get(ep_idx % endpoints.len())
            .cloned()
            .unwrap_or_default();

        // Build BatchEnvelope from immutable `.zts` bytes (ZERO re-encryption on retry!)
        let (encoded, seg_ids, zts_filenames, event_count, max_seq) = {
            let rt = self
                .boots
                .get_mut(boot_key)
                .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "boot vanished"))?;
            let install_id = hex_decode_16(&rt.manifest.install_id_hex)
                .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "bad install_id"))?;
            let boot_id = hex_decode_16(&rt.manifest.boot_id_hex)
                .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "bad boot_id"))?;
            let app_id = rt.manifest.app_id.clone();
            let key_id = rt.manifest.key_id;
            let device_key = if let Some(k) = self.cfg.app_keys.get(&(app_id.clone(), key_id)) {
                if k.len() == 32 {
                    k.clone()
                } else {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("invalid key length {} for ({app_id}, {key_id})", k.len()),
                    ));
                }
            } else if self.cfg.app_keys.is_empty() && self.cfg.default_device_key.len() == 32 {
                self.cfg.default_device_key.clone()
            } else {
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    format!("unknown key_id={key_id} for app_id={app_id}"),
                ));
            };
            let epoch_keys = derive_epoch_keys(
                &device_key,
                &app_id,
                &install_id,
                &boot_id,
                CipherSuite::ChaCha20Poly1305,
                key_id,
            )
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?;

            rt.manifest.snapshot_rev = rt.manifest.snapshot_rev.saturating_add(1);
            let snap_rev = rt.manifest.snapshot_rev;

            let attempt_id = random_uuid_v4()?;
            let client_ts_ms = now_utc_ms();

            if !selected_indices.is_empty() {
                let mut segs_vec: Vec<Vec<u8>> = Vec::with_capacity(selected_indices.len());
                let mut seg_ids: Vec<u64> = Vec::with_capacity(selected_indices.len());
                let mut zts_filenames: Vec<String> = Vec::with_capacity(selected_indices.len());
                let mut dict_map: HashMap<u32, String> = HashMap::new();
                let mut total_ev = 0u32;
                let mut batch_max_seq = 0u64;

                for &idx in &selected_indices {
                    let rec = rt
                        .manifest
                        .pending_zts
                        .get(idx)
                        .cloned()
                        .ok_or_else(|| io::Error::other("pending_zts idx"))?;
                    let seg_bytes = fs::read(self.sealed_zts_dir.join(&rec.zts_filename))?;
                    segs_vec.push(seg_bytes);
                    seg_ids.push(rec.zts_seg_id);
                    zts_filenames.push(rec.zts_filename);
                    total_ev = total_ev.saturating_add(rec.event_count);
                    batch_max_seq = batch_max_seq.max(rec.max_seq);
                    for (tid, tname) in rec.table_dict {
                        dict_map.entry(tid).or_insert(tname);
                    }
                }

                let mut counts = [0u32; 4];
                let mut pending_bytes = 0u64;
                for rec in &rt.manifest.pending_zts {
                    if seg_ids.contains(&rec.zts_seg_id) {
                        continue;
                    }
                    if let Some(slot) = counts.get_mut(rec.priority as usize) {
                        *slot = slot.saturating_add(rec.event_count);
                    }
                    pending_bytes = pending_bytes.saturating_add(rec.file_size as u64);
                }

                let snapshot = ClientStatusSnapshot {
                    snapshot_rev: snap_rev,
                    snapshot_at_ms: client_ts_ms,
                    client_max_seq: rt.manifest.max_seq_seen,
                    pending_critical: counts[0],
                    pending_urgent: counts[1],
                    pending_normal: counts[2].saturating_add(counts[3]),
                    pending_bytes,
                    dropped_quota: rt.manifest.dropped_quota,
                    dropped_oversize: rt.manifest.dropped_oversize,
                    dropped_corrupted: rt.manifest.dropped_corrupted,
                    dropped_saturated: rt.manifest.dropped_saturated,
                };
                let mut dict: Vec<TableDictEntry> = dict_map
                    .into_iter()
                    .map(|(id, name)| TableDictEntry {
                        table_id: id,
                        table_name: name,
                    })
                    .collect();
                dict.sort_by_key(|e| e.table_id);

                let env_in = BatchEnvelopeInput {
                    app_id: &app_id,
                    install_id,
                    boot_id,
                    key_id,
                    attempt_id,
                    client_ts_ms,
                    auth_token: b"",
                    table_dict: &dict,
                    snapshot,
                    segments: &segs_vec,
                };
                let enc = encode_envelope(&env_in, &epoch_keys.auth_key)
                    .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?;
                let dig_hex = hex_encode_32(&enc.batch_digest);
                for &idx in &selected_indices {
                    if let Some(slot) = rt.manifest.pending_zts.get_mut(idx) {
                        slot.batch_digest_hex = Some(dig_hex.clone());
                    }
                }
                rt.manifest.save_atomic(&rt.manifest_path)?;
                (enc, seg_ids, zts_filenames, total_ev, batch_max_seq)
            } else {
                let snapshot = ClientStatusSnapshot {
                    snapshot_rev: snap_rev,
                    snapshot_at_ms: client_ts_ms,
                    client_max_seq: rt.manifest.max_seq_seen,
                    pending_critical: 0,
                    pending_urgent: 0,
                    pending_normal: 0,
                    pending_bytes: 0,
                    dropped_quota: rt.manifest.dropped_quota,
                    dropped_oversize: rt.manifest.dropped_oversize,
                    dropped_corrupted: rt.manifest.dropped_corrupted,
                    dropped_saturated: rt.manifest.dropped_saturated,
                };
                let sync_uid = rt.manifest.last_user_id.clone();
                let sync_in = StatusSyncEnvelopeInput {
                    app_id: &app_id,
                    install_id,
                    boot_id,
                    key_id,
                    attempt_id,
                    client_ts_ms,
                    auth_token: b"",
                    user_id: &sync_uid,
                    snapshot,
                };
                let enc = encode_status_sync_envelope(&sync_in, &epoch_keys.auth_key)
                    .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?;
                rt.manifest.save_atomic(&rt.manifest_path)?;
                (enc, Vec::new(), Vec::new(), 0, rt.manifest.max_seq_seen)
            }
        };

        let expected_digest = hex_encode_32(&encoded.batch_digest);
        let wire_len = encoded.wire_bytes.len();
        let resp = self
            .http
            .post(&endpoint)
            .header(
                "Content-Type",
                "application/vnd.zerotrack.envelope+octet-stream",
            )
            .body(encoded.wire_bytes)
            .send()
            .await;

        match resp {
            Ok(r) => {
                let code = r.status().as_u16();
                if code == 200 {
                    if let Ok(body_text) = r.text().await {
                        if let Ok(json) = serde_json::from_str::<Value>(&body_text) {
                            if json["acked_batch_digest"].as_str() == Some(expected_digest.as_str())
                            {
                                let _ = max_seq;
                                if let Some(rt) = self.boots.get_mut(boot_key) {
                                    rt.backoff_until = None;
                                    rt.backoff_ms = 200;
                                    if ep_idx == 0 {
                                        // Primary succeeded (or failback probe succeeded): restore primary!
                                        rt.endpoint_idx = 0;
                                        rt.failover_since = None;
                                        rt.fallback_success_streak = 0;
                                    } else {
                                        rt.fallback_success_streak =
                                            rt.fallback_success_streak.saturating_add(1);
                                    }
                                    if !seg_ids.is_empty() {
                                        let mut acked_ranges = Vec::new();
                                        rt.manifest.pending_zts.retain(|r| {
                                            if seg_ids.contains(&r.zts_seg_id) {
                                                acked_ranges.extend(r.effective_seq_ranges());
                                                false
                                            } else {
                                                true
                                            }
                                        });
                                        rt.manifest.record_acked_ranges(&acked_ranges);
                                    } else {
                                        rt.manifest.needs_terminal_status_sync = false;
                                    }
                                    rt.manifest.save_atomic(&rt.manifest_path)?;
                                }
                                if !zts_filenames.is_empty() {
                                    for fname in zts_filenames {
                                        let _ = fs::remove_file(self.sealed_zts_dir.join(fname));
                                    }
                                    let _ = sync_dir(&self.sealed_zts_dir);
                                }
                                let mut m = self.metrics.lock();
                                m.batches_acked += 1;
                                m.events_acked += event_count as u64;
                                return Ok(true);
                            }
                        }
                    }
                    self.record_retry_backoff(boot_key, endpoints.len(), false, probing_primary);
                    Ok(false)
                } else if code == 413 {
                    // Issue #10: If this was a multi-segment envelope, shrink the envelope budget FIRST
                    // instead of immediately splitting or quarantining a valid single-chunk segment!
                    if seg_ids.len() > 1 {
                        if let Some(rt) = self.boots.get_mut(boot_key) {
                            rt.max_envelope_segments = (seg_ids.len() / 2).max(1);
                            rt.max_envelope_bytes = (wire_len / 2).max(1);
                        }
                        self.metrics.lock().batches_retried += 1;
                        return Ok(true);
                    }
                    if let Some(&sid) = seg_ids.first() {
                        self.handle_413_zero_reencrypt_split(boot_key, sid)?;
                        return Ok(true);
                    }
                    self.record_retry_backoff(boot_key, endpoints.len(), false, probing_primary);
                    Ok(false)
                } else {
                    self.record_retry_backoff(
                        boot_key,
                        endpoints.len(),
                        endpoints.len() > 1,
                        probing_primary,
                    );
                    Ok(false)
                }
            }
            Err(_) => {
                self.record_retry_backoff(
                    boot_key,
                    endpoints.len(),
                    endpoints.len() > 1,
                    probing_primary,
                );
                Ok(false)
            }
        }
    }

    fn record_retry_backoff(
        &mut self,
        boot_key: &str,
        endpoint_count: usize,
        rotate_ep: bool,
        probing_primary: bool,
    ) {
        if let Some(rt) = self.boots.get_mut(boot_key) {
            if probing_primary {
                // Failback probe failed; stay on current fallback and reset failback timer/counter.
                rt.failover_since = Some(Instant::now());
                rt.fallback_success_streak = 0;
            } else if rotate_ep && endpoint_count > 1 {
                rt.endpoint_idx = (rt.endpoint_idx + 1) % endpoint_count;
                if rt.endpoint_idx != 0 {
                    rt.failover_since = Some(Instant::now());
                    rt.fallback_success_streak = 0;
                } else {
                    rt.failover_since = None;
                    rt.fallback_success_streak = 0;
                }
            }
            rt.backoff_until = Some(Instant::now() + Duration::from_millis(rt.backoff_ms));
            rt.backoff_ms = (rt.backoff_ms * 2).min(30_000);
        }
        self.metrics.lock().batches_retried += 1;
    }

    /// Zero-reencryption 413 split reusing `zerotrack_proto::split_segment_zero_decrypt` (P0-5).
    fn handle_413_zero_reencrypt_split(
        &mut self,
        boot_key: &str,
        seg_id: u64,
    ) -> io::Result<()> {
        let Some(rt) = self.boots.get_mut(boot_key) else {
            return Ok(());
        };
        let Some(pos) = rt
            .manifest
            .pending_zts
            .iter()
            .position(|r| r.zts_seg_id == seg_id)
        else {
            return Ok(());
        };
        let orig = rt.manifest.pending_zts[pos].clone();
        let orig_path = self.sealed_zts_dir.join(&orig.zts_filename);
        let orig_bytes = fs::read(&orig_path)?;

        let left_id = rt.manifest.next_zts_seg_id;
        let right_id = left_id.saturating_add(1);
        let Some((left_bytes, right_bytes)) =
            split_segment_zero_decrypt(&orig_bytes, left_id, right_id)
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?
        else {
            // Single indivisible chunk: quarantine rather than infinite retry loop
            let _ = fs::rename(&orig_path, self.quarantine_dir.join(&orig.zts_filename));
            rt.manifest.pending_zts.remove(pos);
            rt.manifest.dropped_oversize = rt
                .manifest
                .dropped_oversize
                .saturating_add(orig.event_count);
            if rt.manifest.pending_zts.is_empty() {
                rt.manifest.needs_terminal_status_sync = true;
            }
            rt.manifest.save_atomic(&rt.manifest_path)?;
            return Ok(());
        };

        rt.manifest.next_zts_seg_id = right_id.saturating_add(1);
        let left_parsed = parse_segment(&left_bytes)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?;
        let right_parsed = parse_segment(&right_bytes)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?;

        let left_name = format!("{boot_key}_p{}_{left_id:010}.zts", orig.priority);
        let right_name = format!("{boot_key}_p{}_{right_id:010}.zts", orig.priority);
        write_file_fsync(&self.sealed_zts_dir.join(&left_name), &left_bytes)?;
        write_file_fsync(&self.sealed_zts_dir.join(&right_name), &right_bytes)?;
        sync_dir(&self.sealed_zts_dir)?;

        let orig_ranges = orig.effective_seq_ranges();
        let left_ranges = clip_ranges(
            &orig_ranges,
            left_parsed.header.min_seq,
            left_parsed.header.max_seq,
        );
        let right_ranges = clip_ranges(
            &orig_ranges,
            right_parsed.header.min_seq,
            right_parsed.header.max_seq,
        );

        let left_rec = PendingZtsRecord {
            zts_seg_id: left_id,
            zts_filename: left_name,
            source_zsp: orig.source_zsp.clone(),
            priority: orig.priority,
            min_seq: left_parsed.header.min_seq,
            max_seq: left_parsed.header.max_seq,
            seq_ranges: left_ranges,
            event_count: left_parsed.header.event_count,
            file_size: left_bytes.len() as u32,
            table_dict: orig.table_dict.clone(),
            batch_digest_hex: None,
        };
        let right_rec = PendingZtsRecord {
            zts_seg_id: right_id,
            zts_filename: right_name,
            source_zsp: orig.source_zsp,
            priority: orig.priority,
            min_seq: right_parsed.header.min_seq,
            max_seq: right_parsed.header.max_seq,
            seq_ranges: right_ranges,
            event_count: right_parsed.header.event_count,
            file_size: right_bytes.len() as u32,
            table_dict: orig.table_dict,
            batch_digest_hex: None,
        };

        rt.manifest.pending_zts.remove(pos);
        rt.manifest.pending_zts.insert(pos, right_rec);
        rt.manifest.pending_zts.insert(pos, left_rec);
        rt.manifest.save_atomic(&rt.manifest_path)?;
        let _ = fs::remove_file(&orig_path);
        let _ = sync_dir(&self.sealed_zts_dir);
        self.metrics.lock().batches_split_413 += 1;
        Ok(())
    }

    /// Reap fully drained orphan boot while STILL holding stable inode `writer.lock` EX (P0-1)!
    fn reap_orphan_boot(&mut self, boot_key: &str, held_lock: File) -> io::Result<()> {
        let Some(rt) = self.boots.get(boot_key) else {
            return Ok(());
        };
        let trash_dst = self.trash_dir.join(format!("{boot_key}_{}", now_utc_ms()));
        fs::rename(&rt.boot_dir, &trash_dst)?;
        if let Some(parent) = rt.boot_dir.parent() {
            let _ = sync_dir(parent);
        }
        let _ = fs::remove_file(&rt.manifest_path);
        let _ = fs::remove_dir_all(&trash_dst);
        drop(held_lock); // Release writer.lock ONLY after boot_dir has been moved and deleted!
        self.metrics.lock().orphan_boots_reaped += 1;
        Ok(())
    }

    pub fn control_dir(&self) -> &Path {
        &self.control_dir
    }
}

fn write_file_fsync(path: &Path, data: &[u8]) -> io::Result<()> {
    let mut f = OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(true)
        .open(path)?;
    f.write_all(data)?;
    f.sync_all()
}

fn hex_encode_32(bytes: &[u8; 32]) -> String {
    let mut s = String::with_capacity(64);
    for b in bytes {
        let _ = std::fmt::Write::write_fmt(&mut s, format_args!("{b:02x}"));
    }
    s
}

pub fn generate_instance_id() -> String {
    zerotrack_spool::random_uuid_v4()
        .map(|u| hex_encode_16(&u))
        .unwrap_or_else(|_| format!("pid{}", std::process::id()))
}

/// Exact micro-chunk count mirroring `zerotrack_proto::seal_segment` partitioning rules.
fn count_exact_chunks(events: &[EventRecord], target_chunk_raw_bytes: usize) -> usize {
    const RECORD_FIXED_HEADER_LEN: usize = 27; // seq(8)+table_id(4)+prio(1)+ts(8)+uid_len(2)+payload_len(4)
    if events.is_empty() {
        return 0;
    }
    let target = target_chunk_raw_bytes.max(1);
    let mut chunks = 1usize;
    let mut start = 0usize;
    let mut cur_bytes = 0usize;
    for (idx, ev) in events.iter().enumerate() {
        let rec_len = RECORD_FIXED_HEADER_LEN + ev.user_id.len() + ev.payload.len();
        if idx > start && cur_bytes.saturating_add(rec_len) > target {
            chunks += 1;
            start = idx;
            cur_bytes = 0;
        }
        cur_bytes = cur_bytes.saturating_add(rec_len);
    }
    chunks
}

fn trim_ascii_bytes(mut s: &[u8]) -> &[u8] {
    while let Some(&first) = s.first() {
        if first.is_ascii_whitespace() {
            s = &s[1..];
        } else {
            break;
        }
    }
    while let Some(&last) = s.last() {
        if last.is_ascii_whitespace() {
            s = &s[..s.len() - 1];
        } else {
            break;
        }
    }
    s
}

fn clip_ranges(ranges: &[(u64, u64)], min_seq: u64, max_seq: u64) -> Vec<(u64, u64)> {
    let mut out = Vec::new();
    for &(lo, hi) in ranges {
        if hi < min_seq || lo > max_seq {
            continue;
        }
        out.push((lo.max(min_seq), hi.min(max_seq)));
    }
    out
}
