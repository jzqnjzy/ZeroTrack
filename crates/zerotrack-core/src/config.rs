use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use zerotrack_proto::{verify_config_signature, ProtoError, PROTOCOL_VERSION};

pub const MIN_DISK_BYTES: u64 = 2 * 1024 * 1024; // 2 MiB
pub const MAX_DISK_BYTES: u64 = 100 * 1024 * 1024; // 100 MiB
pub const MIN_ENVELOPE_BYTES: usize = 32 * 1024; // 32 KiB
pub const MAX_ENVELOPE_BYTES: usize = 1024 * 1024; // 1 MiB
pub const MIN_NORMAL_INTERVAL_MS: u64 = 5_000;
pub const MAX_NORMAL_INTERVAL_MS: u64 = 3_600_000;
pub const MIN_URGENT_INTERVAL_MS: u64 = 1_000;
pub const MAX_URGENT_INTERVAL_MS: u64 = 300_000;
pub const MIN_UPLOAD_CONCURRENCY: u8 = 1;
pub const DEFAULT_UPLOAD_CONCURRENCY: u8 = 3;
pub const MAX_UPLOAD_CONCURRENCY: u8 = 4;
pub const MIN_BEST_EFFORT_INTERVAL_MS: u64 = 5_000;
pub const MAX_BEST_EFFORT_INTERVAL_MS: u64 = 3_600_000;
pub const DEFAULT_BEST_EFFORT_MAX_ENVELOPE_BYTES: usize = 128 * 1024; // 128 KiB short batches

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RuntimeConfig {
    pub config_epoch: u64,
    pub config_version: u64,
    pub expires_at_ms: Option<i64>,
    pub critical_debounce_ms: u64,
    pub urgent_interval_ms: u64,
    pub normal_interval_ms: u64,
    pub urgent_count_threshold: u32,
    pub urgent_bytes_threshold: u32,
    pub normal_count_threshold: u32,
    pub normal_bytes_threshold: u32,
    /// Priority::BestEffort (3) scheduling controls (strictly yields to Core priorities 0..=2).
    pub best_effort_interval_ms: u64,
    pub best_effort_count_threshold: u32,
    pub best_effort_bytes_threshold: u32,
    pub best_effort_max_envelope_bytes: usize,
    pub wifi_only_best_effort: bool,
    /// Optional anti-starvation floor when only Normal (p2) competes (`0` = never preempt; default `300_000 ms`).
    /// NEVER preempts Critical (p0) or Urgent (p1).
    pub best_effort_max_starve_ms: u64,
    /// Remote kill switch for realtime channel (`0=normal, 1=pause_upload, 2=drop_drain, 3=close_admission`).
    pub realtime_kill_switch: u8,
    pub max_envelope_bytes: usize,
    pub max_disk_bytes: u64,
    /// Maximum concurrent in-flight upload window under Wi-Fi/Ethernet (`1..=4`, default `3`).
    pub max_upload_concurrency: u8,
    /// Allow multiple concurrent in-flight batches for the same `boot_id` (protected by Tail Barrier).
    pub allow_same_boot_pipeline: bool,
    /// Basis points in `0..=10000` (10000 = 100% sampled). Critical is always exempt!
    pub sample_rate_bps: u16,
    pub disabled_tables: BTreeSet<String>,
    pub wifi_only_normal: bool,
    /// Optional remote-updated endpoint list (empty = keep locally configured endpoints).
    pub endpoints: Vec<String>,
}

impl Default for RuntimeConfig {
    fn default() -> Self {
        Self {
            config_epoch: 0,
            config_version: 0,
            expires_at_ms: None,
            critical_debounce_ms: 300,
            urgent_interval_ms: 5_000,
            normal_interval_ms: 30_000,
            urgent_count_threshold: 20,
            urgent_bytes_threshold: 32 * 1024,
            normal_count_threshold: 100,
            normal_bytes_threshold: 112 * 1024,
            best_effort_interval_ms: 10_000,
            best_effort_count_threshold: 128,
            best_effort_bytes_threshold: 64 * 1024,
            best_effort_max_envelope_bytes: DEFAULT_BEST_EFFORT_MAX_ENVELOPE_BYTES,
            wifi_only_best_effort: false,
            best_effort_max_starve_ms: 10_000,
            realtime_kill_switch: 0,
            max_envelope_bytes: 256 * 1024,
            max_disk_bytes: 20 * 1024 * 1024,
            max_upload_concurrency: DEFAULT_UPLOAD_CONCURRENCY,
            allow_same_boot_pipeline: true,
            sample_rate_bps: 10_000,
            disabled_tables: BTreeSet::new(),
            wifi_only_normal: false,
            endpoints: Vec::new(),
        }
    }
}

impl RuntimeConfig {
    pub fn is_expired(&self, now_ms: i64) -> bool {
        matches!(self.expires_at_ms, Some(exp) if now_ms >= exp)
    }

    pub fn effective(&self, now_ms: i64) -> Self {
        if self.is_expired(now_ms) {
            // Expired remote config falls back to defaults while preserving persisted anti-rollback version.
            Self {
                config_epoch: self.config_epoch,
                config_version: self.config_version,
                ..Self::default()
            }
        } else {
            self.clone()
        }
    }
}

/// Wire payload for RFC 8785 (JCS) signed piggyback config (SMART_UPLOAD_PROTOCOL.md §6).
/// Uses strictly integer/string/boolean fields (no floats) for cross-language canonical determinism.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct SignedConfigPayload {
    pub app_id: String,
    pub protocol_version: u8,
    pub config_epoch: u64,
    pub config_version: u64,
    pub issued_at_ms: i64,
    pub expires_at_ms: i64,
    pub normal_interval_ms: u64,
    pub urgent_interval_ms: u64,
    pub max_envelope_bytes: usize,
    pub max_disk_bytes: u64,
    pub sample_rate_bps: u16,
    pub disabled_tables: Vec<String>,
    pub wifi_only_normal: bool,
    /// Optional dynamic multi-endpoint list (omitted from JCS JSON when empty for backward compatibility).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub endpoints: Vec<String>,
    /// Optional max concurrent upload window (`1..=4`; omitted from JCS JSON when None for backward compatibility).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_upload_concurrency: Option<u8>,
    /// Optional BestEffort interval ms (omitted from JCS when None to preserve legacy signature bytes).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub best_effort_interval_ms: Option<u64>,
    /// Optional Wi-Fi-only flag for BestEffort (omitted from JCS when None).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wifi_only_best_effort: Option<bool>,
    /// Optional realtime kill switch (`0..=3`, omitted from JCS when None).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub realtime_kill_switch: Option<u8>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct SignedConfigEnvelope {
    pub signing_key_id: u16,
    pub signature_ed25519_hex: String,
    pub payload: SignedConfigPayload,
}

/// Deterministic RFC 8785 (JCS) canonical JSON serialization for `SignedConfigPayload`
/// (keys strictly sorted lexicographically by UTF-16 code units, no extra whitespace, no floats).
pub fn canonical_jcs_config_payload(p: &SignedConfigPayload) -> Result<Vec<u8>, ProtoError> {
    let mut map = serde_json::Map::new();
    map.insert("app_id".into(), serde_json::Value::String(p.app_id.clone()));
    if let Some(be_iv) = p.best_effort_interval_ms {
        map.insert("best_effort_interval_ms".into(), serde_json::Value::from(be_iv));
    }
    map.insert("config_epoch".into(), serde_json::Value::from(p.config_epoch));
    map.insert("config_version".into(), serde_json::Value::from(p.config_version));
    map.insert(
        "disabled_tables".into(),
        serde_json::Value::Array(
            p.disabled_tables
                .iter()
                .map(|s| serde_json::Value::String(s.clone()))
                .collect(),
        ),
    );
    if !p.endpoints.is_empty() {
        map.insert(
            "endpoints".into(),
            serde_json::Value::Array(
                p.endpoints
                    .iter()
                    .map(|s| serde_json::Value::String(s.clone()))
                    .collect(),
            ),
        );
    }
    map.insert("expires_at_ms".into(), serde_json::Value::from(p.expires_at_ms));
    map.insert("issued_at_ms".into(), serde_json::Value::from(p.issued_at_ms));
    map.insert("max_disk_bytes".into(), serde_json::Value::from(p.max_disk_bytes));
    map.insert(
        "max_envelope_bytes".into(),
        serde_json::Value::from(p.max_envelope_bytes as u64),
    );
    if let Some(conc) = p.max_upload_concurrency {
        map.insert("max_upload_concurrency".into(), serde_json::Value::from(conc));
    }
    map.insert(
        "normal_interval_ms".into(),
        serde_json::Value::from(p.normal_interval_ms),
    );
    map.insert(
        "protocol_version".into(),
        serde_json::Value::from(p.protocol_version),
    );
    if let Some(ks) = p.realtime_kill_switch {
        map.insert("realtime_kill_switch".into(), serde_json::Value::from(ks));
    }
    map.insert("sample_rate_bps".into(), serde_json::Value::from(p.sample_rate_bps));
    map.insert(
        "urgent_interval_ms".into(),
        serde_json::Value::from(p.urgent_interval_ms),
    );
    if let Some(wifi_be) = p.wifi_only_best_effort {
        map.insert("wifi_only_best_effort".into(), serde_json::Value::Bool(wifi_be));
    }
    map.insert(
        "wifi_only_normal".into(),
        serde_json::Value::Bool(p.wifi_only_normal),
    );
    // serde_json::Map uses BTreeMap by default (keys sorted lexicographically),
    // and to_vec emits compact JSON without whitespace.
    serde_json::to_vec(&serde_json::Value::Object(map))
        .map_err(|_| ProtoError::SignatureInvalid)
}

fn decode_hex_64(hex_str: &str) -> Result<[u8; 64], ProtoError> {
    let clean = hex_str.trim();
    if clean.len() != 128 {
        return Err(ProtoError::SignatureInvalid);
    }
    let bytes = clean.as_bytes();
    let mut out = [0u8; 64];
    for i in 0..64 {
        let pair = bytes
            .get(i * 2..i * 2 + 2)
            .ok_or(ProtoError::SignatureInvalid)?;
        let s = std::str::from_utf8(pair).map_err(|_| ProtoError::SignatureInvalid)?;
        let val = u8::from_str_radix(s, 16).map_err(|_| ProtoError::SignatureInvalid)?;
        if let Some(slot) = out.get_mut(i) {
            *slot = val;
        }
    }
    Ok(out)
}

/// Full 6-step verification & clamping pipeline for incoming signed piggyback config.
pub fn verify_and_apply_signed_config(
    pub_key: &[u8; 32],
    expected_app_id: &str,
    now_ms: i64,
    persisted_epoch_version: (u64, u64),
    envelope: &SignedConfigEnvelope,
) -> Result<RuntimeConfig, ProtoError> {
    let p = &envelope.payload;
    if p.app_id != expected_app_id {
        return Err(ProtoError::DomainMismatch("config app_id mismatch"));
    }
    if p.protocol_version != PROTOCOL_VERSION {
        return Err(ProtoError::UnsupportedVersion(u16::from(p.protocol_version)));
    }
    // Step 1: Ed25519 signature over canonical JCS payload
    let canonical = canonical_jcs_config_payload(p)?;
    let sig_bytes = decode_hex_64(&envelope.signature_ed25519_hex)?;
    verify_config_signature(pub_key, &canonical, &sig_bytes)?;

    // Step 2: Absolute expiration check (prevents old signed configs from reviving on offline devices)
    if now_ms >= p.expires_at_ms || p.expires_at_ms <= p.issued_at_ms {
        return Err(ProtoError::SequenceInvariantViolation("signed config expired"));
    }

    // Step 3: Anti-rollback check: strictly monotonic (config_epoch, config_version)
    if (p.config_epoch, p.config_version) <= persisted_epoch_version {
        return Err(ProtoError::SequenceInvariantViolation(
            "signed config version is not strictly newer",
        ));
    }

    // Step 4: Hard safety clamp (prevents remote wipe / DoS)
    let valid_endpoints: Vec<String> = p
        .endpoints
        .iter()
        .map(|s| s.trim())
        .filter(|s| (s.starts_with("https://") || s.starts_with("http://")) && s.len() <= 512)
        .take(8)
        .map(str::to_string)
        .collect();

    Ok(RuntimeConfig {
        config_epoch: p.config_epoch,
        config_version: p.config_version,
        expires_at_ms: Some(p.expires_at_ms),
        normal_interval_ms: p
            .normal_interval_ms
            .clamp(MIN_NORMAL_INTERVAL_MS, MAX_NORMAL_INTERVAL_MS),
        urgent_interval_ms: p
            .urgent_interval_ms
            .clamp(MIN_URGENT_INTERVAL_MS, MAX_URGENT_INTERVAL_MS),
        max_envelope_bytes: p
            .max_envelope_bytes
            .clamp(MIN_ENVELOPE_BYTES, MAX_ENVELOPE_BYTES),
        max_disk_bytes: p.max_disk_bytes.clamp(MIN_DISK_BYTES, MAX_DISK_BYTES),
        max_upload_concurrency: p
            .max_upload_concurrency
            .map(|c| c.clamp(MIN_UPLOAD_CONCURRENCY, MAX_UPLOAD_CONCURRENCY))
            .unwrap_or(DEFAULT_UPLOAD_CONCURRENCY),
        sample_rate_bps: p.sample_rate_bps.min(10_000),
        disabled_tables: p.disabled_tables.iter().cloned().collect(),
        wifi_only_normal: p.wifi_only_normal,
        best_effort_interval_ms: p
            .best_effort_interval_ms
            .map(|v| v.clamp(MIN_BEST_EFFORT_INTERVAL_MS, MAX_BEST_EFFORT_INTERVAL_MS))
            .unwrap_or(60_000),
        wifi_only_best_effort: p.wifi_only_best_effort.unwrap_or(false),
        realtime_kill_switch: p.realtime_kill_switch.unwrap_or(0).min(3),
        endpoints: valid_endpoints,
        ..RuntimeConfig::default()
    })
}

/// Session-consistent install_id bucket sampling (`sha256(install_id)[0..2] % 10000 < rate_bps`).
pub fn should_sample_install(install_id: &[u8; 16], sample_rate_bps: u16) -> bool {
    if sample_rate_bps >= 10_000 {
        return true;
    }
    if sample_rate_bps == 0 {
        return false;
    }
    let digest = Sha256::digest(install_id);
    let b0 = digest.as_slice().first().copied().unwrap_or(0);
    let b1 = digest.as_slice().get(1).copied().unwrap_or(0);
    let bucket = u16::from_be_bytes([b0, b1]) % 10_000;
    bucket < sample_rate_bps
}
