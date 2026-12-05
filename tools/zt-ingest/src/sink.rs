use std::collections::{BTreeMap, BTreeSet, HashMap};

use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use zerotrack_proto::{ClientStatusSnapshot, EventRecord};

#[derive(Debug, Clone)]
pub struct IngestedEvent {
    pub app_id: String,
    pub install_id: [u8; 16],
    pub boot_id: [u8; 16],
    pub event_seq: u64,
    pub table_id: u32,
    pub table_name: String,
    pub priority: u8,
    pub user_id: String,
    pub event_time_ms: i64,
    pub client_ts_ms: i64,
    pub server_recv_ts_ms: i64,
    pub payload: Vec<u8>,
}

#[derive(Debug, Clone)]
pub struct IngestedBatch {
    pub app_id: String,
    pub install_id: [u8; 16],
    pub boot_id: [u8; 16],
    pub batch_digest: [u8; 32],
    pub received_at_ms: i64,
    pub snapshot: ClientStatusSnapshot,
    pub events: Vec<IngestedEvent>,
    pub sync_user_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct UserUploadHealth {
    pub app_id: String,
    pub user_id: String,
    pub install_id_hex: String,
    pub boot_id_hex: String,
    pub latest_snapshot_rev: u64,
    pub unique_batches: u64,
    pub client_max_seq: u64,
    pub server_received_events: u64,
    pub server_max_seq: u64,
    pub pending_critical: u32,
    pub pending_urgent: u32,
    pub pending_normal: u32,
    pub client_pending_total: u64,
    pub client_pending_bytes: u64,
    pub client_explicit_dropped: u64,
    pub unexplained_delta: i64,
    pub health_status: String,
    pub first_upload_at_ms: i64,
    pub last_upload_at_ms: i64,
}

#[derive(Debug, Clone)]
pub struct SinkError(pub String);

impl std::fmt::Display for SinkError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "sink error: {}", self.0)
    }
}

impl std::error::Error for SinkError {}

pub type EventKey = (String, [u8; 16], [u8; 16], u64); // (app_id, install_id, boot_id, event_seq)
pub type BootKey = (String, [u8; 16], [u8; 16]); // (app_id, install_id, boot_id)

#[derive(Debug, Clone)]
struct BootStatusState {
    user_id: String,
    received_seqs: BTreeSet<u64>,
    unique_batches: BTreeSet<[u8; 32]>,
    server_max_seq: u64,
    first_upload_at_ms: i64,
    last_upload_at_ms: i64,
    latest_snapshot_rev: u64,
    latest_snapshot: ClientStatusSnapshot,
}

/// Zero-dependency in-memory reference Sink implementing exact v0.3 deduplication & status semantics.
#[derive(Default)]
pub struct MemorySink {
    events: RwLock<BTreeMap<EventKey, IngestedEvent>>,
    statuses: RwLock<HashMap<BootKey, BootStatusState>>,
}

impl MemorySink {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn commit_batches(&self, batches: &[IngestedBatch]) -> Result<(), SinkError> {
        let mut ev_map = self.events.write();
        let mut st_map = self.statuses.write();

        for batch in batches {
            let boot_key: BootKey = (batch.app_id.clone(), batch.install_id, batch.boot_id);
            let mut batch_user = String::new();
            let mut batch_max_seq = 0u64;

            for ev in &batch.events {
                if !ev.user_id.is_empty() {
                    batch_user = ev.user_id.clone();
                }
                batch_max_seq = batch_max_seq.max(ev.event_seq);
                let ev_key: EventKey =
                    (ev.app_id.clone(), ev.install_id, ev.boot_id, ev.event_seq);
                // Exact event-level deduplication: keep first or latest by server_recv_ts
                ev_map.entry(ev_key).or_insert_with(|| ev.clone());
            }
            if batch_user.is_empty() && !batch.sync_user_id.is_empty() {
                batch_user = batch.sync_user_id.clone();
            }

            let entry = st_map.entry(boot_key).or_insert_with(|| BootStatusState {
                user_id: batch_user.clone(),
                received_seqs: BTreeSet::new(),
                unique_batches: BTreeSet::new(),
                server_max_seq: 0,
                first_upload_at_ms: batch.received_at_ms,
                last_upload_at_ms: batch.received_at_ms,
                latest_snapshot_rev: 0,
                latest_snapshot: batch.snapshot,
            });

            for ev in &batch.events {
                entry.received_seqs.insert(ev.event_seq);
            }
            entry.unique_batches.insert(batch.batch_digest);
            entry.server_max_seq = entry.server_max_seq.max(batch_max_seq);
            entry.last_upload_at_ms = entry.last_upload_at_ms.max(batch.received_at_ms);

            // Strict monotonic snapshot replacement by `snapshot_rev`!
            if batch.snapshot.snapshot_rev > entry.latest_snapshot_rev {
                entry.latest_snapshot_rev = batch.snapshot.snapshot_rev;
                entry.latest_snapshot = batch.snapshot;
                if !batch_user.is_empty() {
                    entry.user_id = batch_user;
                }
            }
        }
        Ok(())
    }

    pub fn total_unique_events(&self) -> usize {
        self.events.read().len()
    }

    pub fn all_events(&self) -> Vec<IngestedEvent> {
        self.events.read().values().cloned().collect()
    }

    pub fn query_user_health(&self, app_id: &str, user_id_filter: Option<&str>) -> Vec<UserUploadHealth> {
        let st_map = self.statuses.read();
        let mut out = Vec::new();
        for ((a_id, inst_id, boot_id), st) in st_map.iter() {
            if a_id != app_id {
                continue;
            }
            if let Some(uf) = user_id_filter {
                if st.user_id != uf {
                    continue;
                }
            }
            let s = st.latest_snapshot;
            let pending_total = u64::from(s.pending_critical)
                + u64::from(s.pending_urgent)
                + u64::from(s.pending_normal);
            let explicit_drop = u64::from(s.dropped_quota)
                + u64::from(s.dropped_oversize)
                + u64::from(s.dropped_corrupted)
                + u64::from(s.dropped_saturated);
            let recv_cnt = st.received_seqs.len() as u64;
            let delta = (s.client_max_seq as i64 - recv_cnt as i64
                - pending_total as i64
                - explicit_drop as i64)
                .max(0);
            let status = if delta > 0 && pending_total == 0 {
                "CONFIRMED_GAP_LOSS"
            } else if delta > 0 {
                "INVESTIGATE_GAP"
            } else if explicit_drop > 0 {
                "EXPLICIT_DROP"
            } else if pending_total > 0 {
                "BACKLOG"
            } else {
                "HEALTHY"
            };
            out.push(UserUploadHealth {
                app_id: a_id.clone(),
                user_id: st.user_id.clone(),
                install_id_hex: hex_bytes(inst_id),
                boot_id_hex: hex_bytes(boot_id),
                latest_snapshot_rev: st.latest_snapshot_rev,
                unique_batches: st.unique_batches.len() as u64,
                client_max_seq: s.client_max_seq,
                server_received_events: recv_cnt,
                server_max_seq: st.server_max_seq,
                pending_critical: s.pending_critical,
                pending_urgent: s.pending_urgent,
                pending_normal: s.pending_normal,
                client_pending_total: pending_total,
                client_pending_bytes: s.pending_bytes,
                client_explicit_dropped: explicit_drop,
                unexplained_delta: delta,
                health_status: status.into(),
                first_upload_at_ms: st.first_upload_at_ms,
                last_upload_at_ms: st.last_upload_at_ms,
            });
        }
        out.sort_by(|a, b| b.last_upload_at_ms.cmp(&a.last_upload_at_ms));
        out
    }
}

/// ClickHouse HTTP single-source-of-truth sink writing to `zerotrack.zt_ingest_batches`
/// with multi-replica failover, Basic Auth, `wait_end_of_query=1&async_insert=0`,
/// full body error checking, and direct `v_user_upload_health` querying.
pub struct ClickHouseHttpSink {
    client: reqwest::Client,
    endpoints: Vec<String>,
    database: String,
    user: Option<String>,
    password: Option<String>,
}

/// Maximum ClickHouse `DateTime64(3, 'UTC')` Unix epoch timestamp: `2299-12-31 23:59:59.999 UTC`.
pub const CH_MAX_DATETIME64_MS: i64 = 10_413_791_999_999;

/// Convert Unix epoch milliseconds into ClickHouse `DateTime64(3, 'UTC')` string `"YYYY-MM-DD HH:MM:SS.mmm"`.
/// Clamped strictly to ClickHouse valid non-negative DateTime64 range `[1970-01-01, 2299-12-31]` so an
/// extreme/corrupt timestamp never causes ClickHouse to reject an entire micro-batch INSERT.
pub fn format_ch_datetime64_ms(ms: i64) -> String {
    let clamped = ms.clamp(0, CH_MAX_DATETIME64_MS);
    let secs = clamped / 1_000;
    let millis = clamped % 1_000;
    let days = secs.div_euclid(86_400);
    let sec_of_day = secs.rem_euclid(86_400);
    let hour = sec_of_day / 3_600;
    let min = (sec_of_day % 3_600) / 60;
    let sec = sec_of_day % 60;

    // Howard Hinnant civil_from_days algorithm
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let y = (yoe as i64) + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = if m <= 2 { y + 1 } else { y };

    format!("{year:04}-{m:02}-{d:02} {hour:02}:{min:02}:{sec:02}.{millis:03}")
}

fn escape_ch_string(s: &str) -> String {
    s.replace('\\', "\\\\").replace('\'', "\\'")
}

impl ClickHouseHttpSink {
    pub fn new(base_dsn: &str) -> Self {
        Self::new_multi(vec![base_dsn.to_string()], "zerotrack".into(), None, None)
    }

    pub fn new_multi(
        base_dsns: Vec<String>,
        database: String,
        user: Option<String>,
        password: Option<String>,
    ) -> Self {
        let endpoints: Vec<String> = base_dsns
            .into_iter()
            .map(|s| s.trim().trim_end_matches('/').to_string())
            .filter(|s| !s.is_empty())
            .collect();
        let client = reqwest::Client::builder()
            .timeout(std::time::Duration::from_secs(10))
            .connect_timeout(std::time::Duration::from_secs(3))
            .build()
            .unwrap_or_else(|_| reqwest::Client::new());
        Self {
            client,
            endpoints,
            database,
            user,
            password,
        }
    }

    fn apply_auth(&self, mut req: reqwest::RequestBuilder) -> reqwest::RequestBuilder {
        if let Some(ref u) = self.user {
            req = req.header("X-ClickHouse-User", u);
        }
        if let Some(ref p) = self.password {
            req = req.header("X-ClickHouse-Key", p);
        }
        req
    }

    pub async fn commit_batches(&self, batches: &[IngestedBatch]) -> Result<(), SinkError> {
        #[derive(Serialize)]
        struct ChBatchRow<'a> {
            app_id: &'a str,
            install_id: String,
            boot_id: String,
            batch_digest: String,
            received_at: String,
            snapshot_rev: u64,
            snapshot_at: String,
            client_max_seq: u64,
            pending_critical: u32,
            pending_urgent: u32,
            pending_normal: u32,
            pending_bytes: u64,
            dropped_quota: u32,
            dropped_oversize: u32,
            dropped_corrupted: u32,
            dropped_saturated: u32,
            ev_seq: Vec<u64>,
            ev_table_id: Vec<u32>,
            ev_table_name: Vec<&'a str>,
            ev_priority: Vec<u8>,
            ev_user_id: Vec<&'a str>,
            ev_event_time: Vec<String>,
            ev_client_ts: Vec<String>,
            ev_payload: Vec<std::borrow::Cow<'a, str>>,
        }

        let mut normal_batches = Vec::with_capacity(batches.len());
        let mut status_sync_batches = Vec::new();
        for b in batches {
            if b.events.is_empty() {
                status_sync_batches.push(b);
            } else {
                normal_batches.push(b);
            }
        }

        if !normal_batches.is_empty() {
            // Stream directly into a single contiguous buffer without building a serde_json::Value AST,
            // and wrap in `bytes::Bytes` so multi-endpoint failover retries are O(1) zero-copy!
            let mut buf = Vec::with_capacity(normal_batches.len().saturating_mul(4096));
            for b in &normal_batches {
                let row = ChBatchRow {
                    app_id: &b.app_id,
                    install_id: uuid_dashed(&b.install_id),
                    boot_id: uuid_dashed(&b.boot_id),
                    batch_digest: hex_bytes(&b.batch_digest),
                    received_at: format_ch_datetime64_ms(b.received_at_ms),
                    snapshot_rev: b.snapshot.snapshot_rev,
                    snapshot_at: format_ch_datetime64_ms(b.snapshot.snapshot_at_ms),
                    client_max_seq: b.snapshot.client_max_seq,
                    pending_critical: b.snapshot.pending_critical,
                    pending_urgent: b.snapshot.pending_urgent,
                    pending_normal: b.snapshot.pending_normal,
                    pending_bytes: b.snapshot.pending_bytes,
                    dropped_quota: b.snapshot.dropped_quota,
                    dropped_oversize: b.snapshot.dropped_oversize,
                    dropped_corrupted: b.snapshot.dropped_corrupted,
                    dropped_saturated: b.snapshot.dropped_saturated,
                    ev_seq: b.events.iter().map(|e| e.event_seq).collect(),
                    ev_table_id: b.events.iter().map(|e| e.table_id).collect(),
                    ev_table_name: b.events.iter().map(|e| e.table_name.as_str()).collect(),
                    ev_priority: b.events.iter().map(|e| e.priority).collect(),
                    ev_user_id: b.events.iter().map(|e| e.user_id.as_str()).collect(),
                    ev_event_time: b
                        .events
                        .iter()
                        .map(|e| format_ch_datetime64_ms(e.event_time_ms))
                        .collect(),
                    ev_client_ts: b
                        .events
                        .iter()
                        .map(|e| format_ch_datetime64_ms(e.client_ts_ms))
                        .collect(),
                    ev_payload: b
                        .events
                        .iter()
                        .map(|e| match std::str::from_utf8(&e.payload) {
                            Ok(s) => std::borrow::Cow::Borrowed(s),
                            Err(_) => std::borrow::Cow::Owned(format!(
                                "zt-bin-hex:{}",
                                hex_bytes(&e.payload)
                            )),
                        })
                        .collect(),
                };
                serde_json::to_writer(&mut buf, &row)
                    .map_err(|e| SinkError(format!("serialize CH row: {e}")))?;
                buf.push(b'\n');
            }
            let body_bytes = axum::body::Bytes::from(buf);

            let mut last_err = String::from("no clickhouse endpoints configured");
            let mut ok = false;
            for base in &self.endpoints {
                let url = format!(
                    "{base}/?query=INSERT%20INTO%20{}.zt_ingest_batches%20FORMAT%20JSONEachRow&wait_end_of_query=1&async_insert=0",
                    self.database
                );
                let req = self.apply_auth(self.client.post(&url)).body(body_bytes.clone());
                match req.send().await {
                    Ok(resp) => {
                        let status = resp.status();
                        match resp.text().await {
                            Ok(body) => {
                                if status.is_success()
                                    && !body.contains("DB::Exception")
                                    && !body.contains("Code:")
                                {
                                    ok = true;
                                    break;
                                }
                                last_err =
                                    format!("clickhouse {base} insert failed ({status}): {body}");
                            }
                            Err(e) => {
                                last_err = format!(
                                    "clickhouse {base} insert body read failed ({status}): {e}"
                                );
                            }
                        }
                    }
                    Err(e) => {
                        last_err = format!("clickhouse {base} request failed: {e}");
                    }
                }
            }
            if !ok {
                return Err(SinkError(last_err));
            }
        }

        // Terminal 0-segment status-sync batches: insert directly into `zt_user_upload_status`
        // with empty seq bitmap and authoritative user_id/pending=0/dropped_quota snapshot!
        for b in status_sync_batches {
            let app_esc = escape_ch_string(&b.app_id);
            let uid_esc = escape_ch_string(&b.sync_user_id);
            let inst_s = uuid_dashed(&b.install_id);
            let boot_s = uuid_dashed(&b.boot_id);
            let dig_s = hex_bytes(&b.batch_digest);
            let recv_s = format_ch_datetime64_ms(b.received_at_ms);
            let snap_s = format_ch_datetime64_ms(b.snapshot.snapshot_at_ms);
            let s = b.snapshot;
            let sql = format!(
                "INSERT INTO {}.zt_user_upload_status \
                 SELECT '{app_esc}' AS app_id, toUUID('{inst_s}') AS install_id, toUUID('{boot_s}') AS boot_id, \
                 groupBitmapArrayState(CAST([], 'Array(UInt64)')) AS received_seq_bitmap, \
                 uniqExactState(toFixedString('{dig_s}', 64)) AS unique_batches, \
                 toUInt64(0) AS server_max_seq, \
                 parseDateTime64BestEffort('{recv_s}', 3, 'UTC') AS first_upload_at, \
                 parseDateTime64BestEffort('{recv_s}', 3, 'UTC') AS last_upload_at, \
                 toUInt64({}) AS latest_snapshot_rev, \
                 argMaxState(tuple('{uid_esc}', parseDateTime64BestEffort('{snap_s}', 3, 'UTC'), \
                 toUInt64({}), toUInt32({}), toUInt32({}), toUInt32({}), toUInt64({}), \
                 toUInt32({}), toUInt32({}), toUInt32({}), toUInt32({})), toUInt64({})) AS latest_snapshot",
                self.database,
                s.snapshot_rev,
                s.client_max_seq,
                s.pending_critical,
                s.pending_urgent,
                s.pending_normal,
                s.pending_bytes,
                s.dropped_quota,
                s.dropped_oversize,
                s.dropped_corrupted,
                s.dropped_saturated,
                s.snapshot_rev
            );
            let mut last_err = String::from("no clickhouse endpoints configured");
            let mut ok = false;
            for base in &self.endpoints {
                let url = format!("{base}/?wait_end_of_query=1&async_insert=0");
                let req = self.apply_auth(self.client.post(&url)).body(sql.clone());
                match req.send().await {
                    Ok(resp) => {
                        let status = resp.status();
                        match resp.text().await {
                            Ok(body) => {
                                if status.is_success()
                                    && !body.contains("DB::Exception")
                                    && !body.contains("Code:")
                                {
                                    ok = true;
                                    break;
                                }
                                last_err = format!(
                                    "clickhouse {base} status-sync insert failed ({status}): {body}"
                                );
                            }
                            Err(e) => {
                                last_err = format!(
                                    "clickhouse {base} status-sync body read failed ({status}): {e}"
                                );
                            }
                        }
                    }
                    Err(e) => {
                        last_err = format!("clickhouse {base} status-sync request failed: {e}");
                    }
                }
            }
            if !ok {
                return Err(SinkError(last_err));
            }
        }
        Ok(())
    }

    pub async fn query_user_health(
        &self,
        app_id: &str,
        user_id_filter: Option<&str>,
    ) -> Result<Vec<UserUploadHealth>, SinkError> {
        let app_esc = escape_ch_string(app_id);
        let where_clause = match user_id_filter {
            Some(u) if !u.is_empty() => {
                format!("WHERE app_id = '{app_esc}' AND user_id = '{}'", escape_ch_string(u))
            }
            _ => format!("WHERE app_id = '{app_esc}'"),
        };
        let sql = format!(
            "SELECT app_id, user_id, install_id_hex, boot_id_hex, latest_snapshot_rev, \
             unique_batches, client_max_seq, server_received_events, server_max_seq, \
             pending_critical, pending_urgent, pending_normal, client_pending_total, \
             client_pending_bytes, client_explicit_dropped, unexplained_delta, \
             health_status, first_upload_at_ms, last_upload_at_ms \
             FROM {}.v_user_upload_health {where_clause} \
             ORDER BY last_upload_at_ms DESC LIMIT 200 FORMAT JSONEachRow",
            self.database
        );

        let mut last_err = String::from("no clickhouse endpoints configured");
        for base in &self.endpoints {
            let url = format!("{base}/?output_format_json_quote_64bit_integers=0");
            let req = self.apply_auth(self.client.post(&url)).body(sql.clone());
            match req.send().await {
                Ok(resp) => {
                    let status = resp.status();
                    let body = resp.text().await.unwrap_or_default();
                    if !status.is_success() || body.contains("DB::Exception") {
                        last_err = format!("clickhouse {base} query failed ({status}): {body}");
                        continue;
                    }
                    let mut rows = Vec::new();
                    for line in body.lines().filter(|l| !l.trim().is_empty()) {
                        let row: UserUploadHealth = serde_json::from_str(line)
                            .map_err(|e| SinkError(format!("decode CH health row: {e}: {line}")))?;
                        rows.push(row);
                    }
                    return Ok(rows);
                }
                Err(e) => {
                    last_err = format!("clickhouse {base} query error: {e}");
                }
            }
        }
        Err(SinkError(last_err))
    }
}

pub fn hex_bytes(bytes: &[u8]) -> String {
    let mut s = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        s.push_str(&format!("{b:02x}"));
    }
    s
}

pub fn uuid_dashed(b: &[u8; 16]) -> String {
    let h = hex_bytes(b);
    format!("{}-{}-{}-{}-{}", &h[0..8], &h[8..12], &h[12..16], &h[16..20], &h[20..32])
}

pub fn convert_event(
    app_id: &str,
    install_id: [u8; 16],
    boot_id: [u8; 16],
    table_name: String,
    _drift_ms: i64,
    server_recv_ts_ms: i64,
    rec: EventRecord,
) -> IngestedEvent {
    // Keep `event_time_ms` deterministic across retries (never mutate discontinuously based on
    // arrival-time `drift_ms`; both `client_ts` and `server_recv_ts` are preserved separately).
    let event_time_ms = rec.timestamp_ms.clamp(0, CH_MAX_DATETIME64_MS);
    IngestedEvent {
        app_id: app_id.to_string(),
        install_id,
        boot_id,
        event_seq: rec.event_seq,
        table_id: rec.table_id,
        table_name,
        priority: rec.priority.as_u8(),
        user_id: rec.user_id,
        event_time_ms,
        client_ts_ms: rec.timestamp_ms,
        server_recv_ts_ms,
        payload: rec.payload,
    }
}
