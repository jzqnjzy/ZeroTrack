use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use axum::body::Bytes;
use axum::extract::{Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use parking_lot::{Mutex, RwLock};
use serde::{Deserialize, Serialize};
use tokio::sync::{broadcast, mpsc, oneshot};
use zerotrack_core::SignedConfigEnvelope;
use zerotrack_proto::{
    decode_and_decrypt_segment, decode_and_verify_envelope, derive_epoch_keys, CipherSuite,
    ProtoError, MAX_BATCH_RAW_LEN,
};

use crate::sink::{convert_event, hex_bytes, ClickHouseHttpSink, IngestedBatch, MemorySink};

const MAX_HTTP_BODY_BYTES: usize = 1024 * 1024; // 1 MiB
const MAX_L1_CACHE_ENTRIES: usize = 65_536;

type DedupKey = (String, [u8; 16], [u8; 32]); // (app_id, install_id, batch_digest)
type SingleflightEntry = (u64, broadcast::Sender<Result<i64, String>>);

#[derive(Debug, Clone)]
pub struct IngestServerConfig {
    pub app_keys: HashMap<(String, u16), Vec<u8>>, // (app_id, key_id) -> device/master key
    pub admin_token: String,
    pub max_batch_rows: usize,
    pub max_batch_raw_bytes: usize,
    pub max_batch_requests: usize,
    pub batch_flush_ms: u64,
    pub clickhouse_dsn: Option<String>,
    pub clickhouse_dsns: Vec<String>,
    pub clickhouse_db: String,
    pub clickhouse_user: Option<String>,
    pub clickhouse_password: Option<String>,
}

impl Default for IngestServerConfig {
    fn default() -> Self {
        Self {
            app_keys: HashMap::new(),
            admin_token: "zt-dev-admin".into(),
            max_batch_rows: 5_000,
            max_batch_raw_bytes: 8 * 1024 * 1024, // 8 MiB raw cap preventing 5000*64KiB OOM
            max_batch_requests: 256,
            batch_flush_ms: 50,
            clickhouse_dsn: None,
            clickhouse_dsns: Vec::new(),
            clickhouse_db: "zerotrack".into(),
            clickhouse_user: None,
            clickhouse_password: None,
        }
    }
}

struct PendingCommit {
    batch: IngestedBatch,
    raw_bytes: usize,
    reply: oneshot::Sender<Result<(), String>>,
}

pub struct IngestState {
    cfg: IngestServerConfig,
    memory_sink: Arc<MemorySink>,
    ch_sink: Option<Arc<ClickHouseHttpSink>>,
    /// Maps committed `(app_id, install_id, batch_digest)` -> `(highest_committed_snapshot_rev, committed_server_ts)`.
    /// An identical retry with `incoming_rev <= committed_rev` hits O(1) L1 ACK returning the original
    /// `committed_server_ts`; a re-leased retry carrying a strictly higher `snapshot_rev` bypasses L1
    /// and commits through the idempotent sink so `zt_user_upload_status` converges!
    l1_done: Arc<Mutex<HashMap<DedupKey, (u64, i64)>>>,
    in_flight: Mutex<HashMap<DedupKey, SingleflightEntry>>,
    signed_configs: RwLock<HashMap<String, SignedConfigEnvelope>>,
    batch_tx: mpsc::Sender<PendingCommit>,
}

impl IngestState {
    pub fn new(cfg: IngestServerConfig) -> Arc<Self> {
        let memory_sink = Arc::new(MemorySink::new());
        let mut dsns = cfg.clickhouse_dsns.clone();
        if dsns.is_empty() {
            if let Some(ref single) = cfg.clickhouse_dsn {
                for s in single.split(',').map(str::trim).filter(|s| !s.is_empty()) {
                    dsns.push(s.to_string());
                }
            }
        }
        let ch_sink = if dsns.is_empty() {
            None
        } else {
            Some(Arc::new(ClickHouseHttpSink::new_multi(
                dsns,
                cfg.clickhouse_db.clone(),
                cfg.clickhouse_user.clone(),
                cfg.clickhouse_password.clone(),
            )))
        };

        let (tx, rx) = mpsc::channel::<PendingCommit>(cfg.max_batch_requests.max(32) * 2);
        let flush_ms = cfg.batch_flush_ms.max(5);
        let max_rows = cfg.max_batch_rows.max(1);
        let max_raw = cfg.max_batch_raw_bytes.max(64 * 1024);
        let max_reqs = cfg.max_batch_requests.max(1);

        let l1_done = Arc::new(Mutex::new(HashMap::new()));
        let mem_for_worker = Arc::clone(&memory_sink);
        let ch_for_worker = ch_sink.clone();
        let l1_for_worker = Arc::clone(&l1_done);
        tokio::spawn(async move {
            micro_batch_worker(
                rx,
                mem_for_worker,
                ch_for_worker,
                l1_for_worker,
                Duration::from_millis(flush_ms),
                max_rows,
                max_raw,
                max_reqs,
            )
            .await;
        });

        Arc::new(Self {
            cfg,
            memory_sink,
            ch_sink,
            l1_done,
            in_flight: Mutex::new(HashMap::new()),
            signed_configs: RwLock::new(HashMap::new()),
            batch_tx: tx,
        })
    }

    pub fn memory_sink(&self) -> Arc<MemorySink> {
        Arc::clone(&self.memory_sink)
    }

    pub fn set_signed_config(&self, app_id: impl Into<String>, config: SignedConfigEnvelope) {
        self.signed_configs.write().insert(app_id.into(), config);
    }
}

async fn micro_batch_worker(
    mut rx: mpsc::Receiver<PendingCommit>,
    memory_sink: Arc<MemorySink>,
    ch_sink: Option<Arc<ClickHouseHttpSink>>,
    l1_done: Arc<Mutex<HashMap<DedupKey, (u64, i64)>>>,
    flush_window: Duration,
    max_rows: usize,
    max_raw_bytes: usize,
    max_requests: usize,
) {
    loop {
        let Some(first) = rx.recv().await else {
            break;
        };
        let mut pending = vec![first];
        let mut total_rows = pending[0].batch.events.len();
        let mut total_raw = pending[0].raw_bytes;
        let deadline = tokio::time::Instant::now() + flush_window;

        while pending.len() < max_requests && total_rows < max_rows && total_raw < max_raw_bytes {
            let now = tokio::time::Instant::now();
            if now >= deadline {
                break;
            }
            match tokio::time::timeout(deadline - now, rx.recv()).await {
                Ok(Some(item)) => {
                    total_rows += item.batch.events.len();
                    total_raw += item.raw_bytes;
                    pending.push(item);
                }
                Ok(None) | Err(_) => break,
            }
        }

        let mut batches = Vec::with_capacity(pending.len());
        let mut replies = Vec::with_capacity(pending.len());
        for item in pending {
            batches.push(item.batch);
            replies.push(item.reply);
        }
        let res = if let Some(ref ch) = ch_sink {
            // In ClickHouse production mode, CH is the single source of truth (no unbounded RAM growth in memory_sink!)
            ch.commit_batches(&batches).await.map_err(|e| e.to_string())
        } else {
            memory_sink.commit_batches(&batches).map_err(|e| e.to_string())
        };

        // ONLY mark L1 DONE after confirmed sink commit (even if leader handler cancelled while
        // awaiting reply_rx, preventing duplicate commits when the client retries the same batch).
        if res.is_ok() {
            let mut l1 = l1_done.lock();
            if l1.len().saturating_add(batches.len()) >= MAX_L1_CACHE_ENTRIES {
                l1.clear();
            }
            for b in &batches {
                let key: DedupKey = (b.app_id.clone(), b.install_id, b.batch_digest);
                let rev = b.snapshot.snapshot_rev;
                let ts = b.received_at_ms;
                let entry = l1.entry(key).or_insert((0, ts));
                if rev >= entry.0 {
                    *entry = (rev, ts);
                }
            }
        }

        for reply in replies {
            let _ = reply.send(res.clone());
        }
    }
}

pub fn build_router(state: Arc<IngestState>) -> Router {
    Router::new()
        .route("/v1/ingest", post(handle_ingest))
        .route("/v1/admin/user-health", get(handle_user_health))
        .route("/healthz", get(|| async { "ok" }))
        .with_state(state)
}

#[derive(Serialize)]
struct ErrorBody {
    code: &'static str,
    message: String,
}

#[derive(Serialize)]
struct AckBody {
    code: i32,
    acked_batch_digest: String,
    server_ts: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    signed_config: Option<SignedConfigEnvelope>,
}

fn json_err(status: StatusCode, code: &'static str, message: impl Into<String>) -> Response {
    (status, Json(ErrorBody { code, message: message.into() })).into_response()
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

async fn handle_ingest(State(state): State<Arc<IngestState>>, body: Bytes) -> Response {
    if body.len() > MAX_HTTP_BODY_BYTES {
        return json_err(
            StatusCode::PAYLOAD_TOO_LARGE,
            "PAYLOAD_TOO_LARGE",
            format!("body {} exceeds 1 MiB cap", body.len()),
        );
    }

    // Decode & verify BatchEnvelope HMAC + batch_digest + single-domain invariants
    let mut key_not_found = false;
    let decoded = match decode_and_verify_envelope(&body, |app_id, inst, boot, key_id| {
        let Some(dev_key) = state.cfg.app_keys.get(&(app_id.to_string(), key_id)) else {
            key_not_found = true;
            return Err(ProtoError::AeadAuthFailed);
        };
        Ok(derive_epoch_keys(
            dev_key,
            app_id,
            inst,
            boot,
            CipherSuite::ChaCha20Poly1305,
            key_id,
        )?
        .auth_key)
    }) {
        Ok(d) => d,
        Err(e) => {
            if key_not_found {
                return json_err(StatusCode::UNAUTHORIZED, "KEY_UNKNOWN", "unknown key_id");
            }
            return match e {
                ProtoError::EnvelopeMacInvalid | ProtoError::AeadAuthFailed => {
                    json_err(StatusCode::BAD_REQUEST, "DECRYPT_FAILED", e.to_string())
                }
                _ => json_err(StatusCode::BAD_REQUEST, "SCHEMA_INVALID", e.to_string()),
            };
        }
    };

    let server_ts = now_ms();
    let ack_digest_hex = hex_bytes(&decoded.batch_digest);
    let signed_cfg = state.signed_configs.read().get(&decoded.app_id).cloned();
    let dedup_key: DedupKey = (decoded.app_id.clone(), decoded.install_id, decoded.batch_digest);
    let incoming_rev = decoded.snapshot.snapshot_rev;

    // L1 short-window dedup + singleflight loop (P0-3 fix):
    // - Only fast-path ACK if the cached committed snapshot_rev >= incoming_rev.
    // - If a re-leased retry carries a strictly higher snapshot_rev (e.g. A/B/A tail convergence),
    //   wait for any active leader with a lower rev to finish, then commit the newer snapshot_rev!
    let guard = loop {
        if let Some(&(committed_rev, committed_ts)) = state.l1_done.lock().get(&dedup_key) {
            if incoming_rev <= committed_rev {
                return (
                    StatusCode::OK,
                    Json(AckBody {
                        code: 0,
                        acked_batch_digest: ack_digest_hex,
                        server_ts: committed_ts,
                        signed_config: signed_cfg,
                    }),
                )
                    .into_response();
            }
        }

        enum SlotAction {
            Leader(SingleflightGuard),
            Follower(u64, broadcast::Receiver<Result<i64, String>>),
        }

        let action = {
            let mut inflight = state.in_flight.lock();
            if let Some((leader_rev, tx)) = inflight.get(&dedup_key) {
                SlotAction::Follower(*leader_rev, tx.subscribe())
            } else {
                let (btx, _) = broadcast::channel(4);
                inflight.insert(dedup_key.clone(), (incoming_rev, btx));
                SlotAction::Leader(SingleflightGuard::new(Arc::clone(&state), dedup_key.clone()))
            }
        };

        match action {
            SlotAction::Leader(guard) => break guard,
            SlotAction::Follower(leader_rev, mut rx) => match rx.recv().await {
                Ok(Ok(committed_ts)) => {
                    if leader_rev >= incoming_rev {
                        return (
                            StatusCode::OK,
                            Json(AckBody {
                                code: 0,
                                acked_batch_digest: ack_digest_hex,
                                server_ts: committed_ts,
                                signed_config: signed_cfg,
                            }),
                        )
                            .into_response();
                    }
                    // Leader committed an older snapshot_rev; re-check L1 / become leader for incoming_rev.
                    continue;
                }
                _ => {
                    return json_err(
                        StatusCode::SERVICE_UNAVAILABLE,
                        "UPSTREAM_RETRY",
                        "commit failed",
                    );
                }
            },
        }
    };

    // Build batch-scoped table_id -> table_name map purely from the verified envelope's table_dict
    // (stateless across replicas so cold/warm replicas never drift on missing table_dict!).
    let mut batch_table_names: HashMap<u32, String> =
        HashMap::with_capacity(decoded.table_dict.len());
    for entry in &decoded.table_dict {
        batch_table_names.insert(entry.table_id, entry.table_name.clone());
    }

    // Decrypt & decompress every segment (enforcing MAX_BATCH_RAW_LEN anti-bomb cap)
    let Some(dev_key) = state.cfg.app_keys.get(&(decoded.app_id.clone(), decoded.key_id)) else {
        guard.finish(Err("KEY_UNKNOWN".into()));
        return json_err(StatusCode::UNAUTHORIZED, "KEY_UNKNOWN", "unknown key_id");
    };

    let drift_ms = server_ts.saturating_sub(decoded.client_ts_ms);
    let mut all_events = Vec::new();
    let mut total_raw_bytes = 0usize;

    for (raw_seg, parsed_seg) in decoded.segments_raw.iter().zip(decoded.segments_parsed.iter()) {
        let keys = match derive_epoch_keys(
            dev_key,
            &decoded.app_id,
            &decoded.install_id,
            &decoded.boot_id,
            parsed_seg.header.cipher,
            parsed_seg.header.key_id,
        ) {
            Ok(k) => k,
            Err(e) => {
                guard.finish(Err(e.to_string()));
                return json_err(StatusCode::BAD_REQUEST, "DECRYPT_FAILED", e.to_string());
            }
        };

        let (_hdr, evs) = match decode_and_decrypt_segment(
            &decoded.app_id,
            &decoded.install_id,
            &keys.enc_key,
            raw_seg,
        ) {
            Ok(v) => v,
            Err(e) => {
                guard.finish(Err(e.to_string()));
                let code = match e {
                    ProtoError::AeadAuthFailed => "DECRYPT_FAILED",
                    _ => "SCHEMA_INVALID",
                };
                return json_err(StatusCode::BAD_REQUEST, code, e.to_string());
            }
        };

        for rec in evs {
            total_raw_bytes = total_raw_bytes.saturating_add(rec.payload.len() + 64);
            if total_raw_bytes > MAX_BATCH_RAW_LEN {
                guard.finish(Err("decompression bomb".into()));
                return json_err(
                    StatusCode::PAYLOAD_TOO_LARGE,
                    "PAYLOAD_TOO_LARGE",
                    "batch raw size exceeds 4 MiB limit",
                );
            }
            let tname = batch_table_names
                .get(&rec.table_id)
                .cloned()
                .unwrap_or_else(|| format!("tbl_{}", rec.table_id));
            all_events.push(convert_event(
                &decoded.app_id,
                decoded.install_id,
                decoded.boot_id,
                tname,
                drift_ms,
                server_ts,
                rec,
            ));
        }
    }

    // Submit into bounded micro-batcher and WAIT for sink commit before replying 200 OK!
    let (reply_tx, reply_rx) = oneshot::channel();
    let pending = PendingCommit {
        batch: IngestedBatch {
            app_id: decoded.app_id.clone(),
            install_id: decoded.install_id,
            boot_id: decoded.boot_id,
            batch_digest: decoded.batch_digest,
            received_at_ms: server_ts,
            snapshot: decoded.snapshot,
            events: all_events,
            sync_user_id: decoded.sync_user_id.clone(),
        },
        raw_bytes: total_raw_bytes,
        reply: reply_tx,
    };

    if state.batch_tx.try_send(pending).is_err() {
        guard.finish(Err("queue full".into()));
        let mut resp = json_err(StatusCode::TOO_MANY_REQUESTS, "RATE_LIMITED", "ingest queue full");
        if let Ok(val) = "5".parse() {
            resp.headers_mut().insert("Retry-After", val);
        }
        return resp;
    }

    match reply_rx.await {
        Ok(Ok(())) => {
            guard.finish(Ok(server_ts));
            (
                StatusCode::OK,
                Json(AckBody {
                    code: 0,
                    acked_batch_digest: ack_digest_hex,
                    server_ts,
                    signed_config: signed_cfg,
                }),
            )
                .into_response()
        }
        Ok(Err(e)) => {
            guard.finish(Err(e.clone()));
            json_err(StatusCode::INTERNAL_SERVER_ERROR, "SINK_COMMIT_FAILED", e)
        }
        Err(_) => {
            guard.finish(Err("worker dropped".into()));
            json_err(StatusCode::INTERNAL_SERVER_ERROR, "SINK_UNAVAILABLE", "worker unavailable")
        }
    }
}

struct SingleflightGuard {
    state: Arc<IngestState>,
    key: DedupKey,
    finished: bool,
}

impl SingleflightGuard {
    fn new(state: Arc<IngestState>, key: DedupKey) -> Self {
        Self { state, key, finished: false }
    }

    fn finish(mut self, res: Result<i64, String>) {
        self.finished = true;
        finish_singleflight(&self.state, &self.key, res);
    }
}

impl Drop for SingleflightGuard {
    fn drop(&mut self) {
        if !self.finished {
            finish_singleflight(&self.state, &self.key, Err("leader cancelled".into()));
        }
    }
}

fn finish_singleflight(state: &IngestState, key: &DedupKey, res: Result<i64, String>) {
    if let Some((_rev, tx)) = state.in_flight.lock().remove(key) {
        let _ = tx.send(res);
    }
}

#[derive(Deserialize)]
struct HealthQuery {
    app_id: String,
    user_id: Option<String>,
}

async fn handle_user_health(
    State(state): State<Arc<IngestState>>,
    headers: HeaderMap,
    Query(q): Query<HealthQuery>,
) -> Response {
    let provided = headers
        .get("X-ZT-Admin-Token")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    if provided != state.cfg.admin_token {
        return json_err(StatusCode::UNAUTHORIZED, "ADMIN_AUTH_FAILED", "invalid admin token");
    }
    if let Some(ref ch) = state.ch_sink {
        return match ch.query_user_health(&q.app_id, q.user_id.as_deref()).await {
            Ok(rows) => (StatusCode::OK, Json(rows)).into_response(),
            Err(e) => json_err(StatusCode::BAD_GATEWAY, "CH_QUERY_FAILED", e.to_string()),
        };
    }
    let rows = state
        .memory_sink
        .query_user_health(&q.app_id, q.user_id.as_deref());
    (StatusCode::OK, Json(rows)).into_response()
}
