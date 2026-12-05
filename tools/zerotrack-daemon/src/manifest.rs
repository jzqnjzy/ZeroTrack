use std::fs;
use std::io;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use zerotrack_spool::atomic_write_file;

/// Block size reserved and fsynced BEFORE encrypting the first chunk in a block (P0-5).
pub const NONCE_RESERVE_BLOCK: u64 = 1024;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PendingZtsRecord {
    pub zts_seg_id: u64,
    pub zts_filename: String,
    pub source_zsp: String,
    pub priority: u8,
    pub min_seq: u64,
    pub max_seq: u64,
    #[serde(default)]
    pub seq_ranges: Vec<(u64, u64)>,
    pub event_count: u32,
    pub file_size: u32,
    pub table_dict: Vec<(u32, String)>,
    #[serde(default)]
    pub batch_digest_hex: Option<String>,
}

/// Single-file atomic per-boot state ledger persisted under `<control>/state/<boot_id>.manifest.json`.
/// Closes P0-3 (contiguous prefix ACK), P0-5 (persisted nonce upper bound + immutable ciphertext
/// manifest), and P0-8 (atomic single-file eviction ledger).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BootManifest {
    pub schema_ver: u32,
    pub app_id: String,
    pub install_id_hex: String,
    pub boot_id_hex: String,
    pub key_id: u16,
    pub service: String,
    pub process_tag: String,
    #[serde(default)]
    pub default_endpoints: Vec<String>,
    /// Persisted exclusive upper bound for `NonceDomain::Normal` chunk counters.
    /// On daemon restart, encryption ALWAYS resumes at `nonce_reserved_hi` (burning unused
    /// remainder), mathematically preventing ChaCha20-Poly1305 `(K, nonce)` reuse!
    pub nonce_reserved_hi: u64,
    pub next_zts_seg_id: u64,
    pub snapshot_rev: u64,
    pub max_seq_seen: u64,
    pub contiguous_acked_seq: u64,
    #[serde(default)]
    pub acked_seq_ranges: Vec<(u64, u64)>,
    pub last_user_id: String,
    pub dropped_quota: u32,
    pub dropped_oversize: u32,
    pub dropped_corrupted: u32,
    pub dropped_saturated: u32,
    #[serde(default)]
    pub evicted_seq_ranges: Vec<(u64, u64)>,
    #[serde(default)]
    pub processed_zsp: Vec<String>,
    #[serde(default)]
    pub pending_zts: Vec<PendingZtsRecord>,
    #[serde(default)]
    pub needs_terminal_status_sync: bool,
    #[serde(default)]
    pub active_zsp_ingested: bool,
    #[serde(default)]
    pub panic_imported: bool,
}

impl BootManifest {
    pub fn new(
        app_id: String,
        install_id_hex: String,
        boot_id_hex: String,
        key_id: u16,
        service: String,
        process_tag: String,
        default_endpoints: Vec<String>,
    ) -> Self {
        Self {
            schema_ver: 1,
            app_id,
            install_id_hex,
            boot_id_hex,
            key_id,
            service,
            process_tag,
            default_endpoints,
            nonce_reserved_hi: 0,
            next_zts_seg_id: 1,
            snapshot_rev: 0,
            max_seq_seen: 0,
            contiguous_acked_seq: 0,
            acked_seq_ranges: Vec::new(),
            last_user_id: String::new(),
            dropped_quota: 0,
            dropped_oversize: 0,
            dropped_corrupted: 0,
            dropped_saturated: 0,
            evicted_seq_ranges: Vec::new(),
            processed_zsp: Vec::new(),
            pending_zts: Vec::new(),
            needs_terminal_status_sync: false,
            active_zsp_ingested: false,
            panic_imported: false,
        }
    }

    pub fn path_for(state_dir: &Path, boot_id_hex: &str) -> PathBuf {
        state_dir.join(format!("{boot_id_hex}.manifest.json"))
    }

    pub fn load(path: &Path) -> io::Result<Option<Self>> {
        if !path.exists() {
            return Ok(None);
        }
        let bytes = fs::read(path)?;
        let m: Self = serde_json::from_slice(&bytes)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, format!("bad manifest: {e}")))?;
        Ok(Some(m))
    }

    pub fn save_atomic(&self, path: &Path) -> io::Result<()> {
        let bytes = serde_json::to_vec_pretty(self)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
        atomic_write_file(path, &bytes)
    }

    pub fn pending_counts_by_priority(&self, exclude_seg_id: Option<u64>) -> ([u32; 4], u64) {
        let mut counts = [0u32; 4];
        let mut total_bytes = 0u64;
        for rec in &self.pending_zts {
            if Some(rec.zts_seg_id) == exclude_seg_id {
                continue;
            }
            if let Some(slot) = counts.get_mut(rec.priority as usize) {
                *slot = slot.saturating_add(rec.event_count);
            }
            total_bytes = total_bytes.saturating_add(rec.file_size as u64);
        }
        (counts, total_bytes)
    }

    /// Record exact ACKed sequence ranges and advance `contiguous_acked_seq` strictly across
    /// gap-free prefixes starting at `contiguous_acked_seq + 1`.
    pub fn record_acked_ranges(&mut self, ranges: &[(u64, u64)]) {
        if ranges.is_empty() {
            return;
        }
        for &(lo, hi) in ranges {
            if lo == 0 || hi < lo {
                continue;
            }
            if hi <= self.contiguous_acked_seq {
                continue;
            }
            let clamped_lo = lo.max(self.contiguous_acked_seq.saturating_add(1));
            self.acked_seq_ranges.push((clamped_lo, hi));
        }
        coalesce_ranges(&mut self.acked_seq_ranges);
        let mut consumed = 0usize;
        for &(lo, hi) in &self.acked_seq_ranges {
            if lo <= self.contiguous_acked_seq.saturating_add(1) {
                self.contiguous_acked_seq = self.contiguous_acked_seq.max(hi);
                consumed += 1;
            } else {
                break;
            }
        }
        if consumed > 0 {
            self.acked_seq_ranges.drain(0..consumed);
        }
    }

    /// Record exact evicted sequence ranges without swallowing interleaved higher-priority seqs.
    pub fn record_evicted_ranges(&mut self, ranges: &[(u64, u64)]) {
        for &(lo, hi) in ranges {
            if lo > 0 && hi >= lo {
                self.evicted_seq_ranges.push((lo, hi));
            }
        }
        coalesce_ranges(&mut self.evicted_seq_ranges);
    }
}

impl PendingZtsRecord {
    pub fn effective_seq_ranges(&self) -> Vec<(u64, u64)> {
        if !self.seq_ranges.is_empty() {
            self.seq_ranges.clone()
        } else if self.min_seq > 0 && self.max_seq >= self.min_seq {
            vec![(self.min_seq, self.max_seq)]
        } else {
            Vec::new()
        }
    }
}

/// Convert an arbitrary sequence list into minimal sorted, coalesced `(lo, hi)` inclusive ranges.
pub fn build_seq_ranges(seqs: impl IntoIterator<Item = u64>) -> Vec<(u64, u64)> {
    let mut vals: Vec<u64> = seqs.into_iter().filter(|&s| s > 0).collect();
    if vals.is_empty() {
        return Vec::new();
    }
    vals.sort_unstable();
    vals.dedup();
    let mut out = Vec::new();
    let mut start = vals[0];
    let mut prev = vals[0];
    for s in vals.into_iter().skip(1) {
        if s == prev.saturating_add(1) {
            prev = s;
        } else {
            out.push((start, prev));
            start = s;
            prev = s;
        }
    }
    out.push((start, prev));
    out
}

pub fn coalesce_ranges(ranges: &mut Vec<(u64, u64)>) {
    if ranges.len() <= 1 {
        return;
    }
    ranges.sort_unstable_by_key(|&(lo, hi)| (lo, hi));
    let mut merged: Vec<(u64, u64)> = Vec::with_capacity(ranges.len());
    for (lo, hi) in ranges.drain(..) {
        if let Some(last) = merged.last_mut() {
            if lo <= last.1.saturating_add(1) {
                last.1 = last.1.max(hi);
                continue;
            }
        }
        merged.push((lo, hi));
    }
    *ranges = merged;
}
