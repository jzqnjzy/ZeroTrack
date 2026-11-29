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
}
