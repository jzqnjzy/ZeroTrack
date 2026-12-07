use std::collections::HashMap;
use std::sync::Arc;

use axum::body::{Body, Bytes};
use axum::http::{Request, StatusCode};
use axum::routing::post;
use axum::Router;
use http_body_util::BodyExt;
use parking_lot::Mutex;
use serde_json::Value;
use tokio::net::TcpListener;
use tower::ServiceExt;
use zerotrack_proto::{
    derive_epoch_keys, encode_envelope, fnv1a_32, seal_segment, BatchEnvelopeInput, CipherSuite,
    ClientStatusSnapshot, Compression, EventRecord, NonceDomain, Priority, TableDictEntry,
};
use zt_ingest::server::{build_router, IngestServerConfig, IngestState};
use zt_ingest::sink::{
    convert_event, format_ch_datetime64_ms, ClickHouseHttpSink, IngestedBatch, IngestedEvent,
};

fn build_test_envelope(
    app_id: &str,
    device_key: &[u8],
    install_id: [u8; 16],
    boot_id: [u8; 16],
    table_name: &str,
    include_table_dict: bool,
    client_ts_ms: i64,
    event_seq: u64,
    payload: &[u8],
) -> Vec<u8> {
    let key_id = 1u16;
    let keys = derive_epoch_keys(
        device_key,
        app_id,
        &install_id,
        &boot_id,
        CipherSuite::ChaCha20Poly1305,
        key_id,
    )
    .expect("derive keys");
    let table_id = fnv1a_32(table_name.as_bytes());
    let rec = EventRecord {
        event_seq,
        timestamp_ms: client_ts_ms,
        table_id,
        priority: Priority::Normal,
        user_id: "u1".into(),
        payload: payload.to_vec(),
    };
    let mut counter = 0u64;
    let seg = seal_segment(
        app_id,
        &install_id,
        &boot_id,
        1,
        Priority::Normal,
        Compression::None,
        CipherSuite::ChaCha20Poly1305,
        key_id,
        &keys.enc_key,
        NonceDomain::Normal,
        &mut counter,
        64 * 1024,
        &[rec],
    )
    .expect("seal seg");

    let dict = if include_table_dict {
        vec![TableDictEntry {
            table_id,
            table_name: table_name.to_string(),
        }]
    } else {
        vec![]
    };

    let env = encode_envelope(
        &BatchEnvelopeInput {
            app_id,
            install_id,
            boot_id,
            key_id,
            attempt_id: [1u8; 16],
            client_ts_ms,
            auth_token: b"",
            table_dict: &dict,
            snapshot: ClientStatusSnapshot {
                snapshot_rev: 1,
                snapshot_at_ms: client_ts_ms,
                client_max_seq: event_seq,
                pending_critical: 0,
                pending_urgent: 0,
                pending_normal: 0,
                pending_bytes: 0,
                dropped_quota: 0,
                dropped_oversize: 0,
                dropped_corrupted: 0,
                dropped_saturated: 0,
            },
            segments: &[seg],
        },
        &keys.auth_key,
    )
    .expect("encode env");
    env.wire_bytes
}

/// Issue #14a: `convert_event` mutates `event_time_ms` discontinuously at the 300s drift threshold.
/// When a batch is retried slightly later (e.g., clock drift crosses 299s -> 301s, or retry arrives
/// after 300s), the SAME `EventRecord` produces a DIFFERENT `event_time_ms` (breaking `ReplacingMergeTree`
/// partition/order-key determinism across retries!).
#[test]
fn repro_issue_14a_event_time_mutates_across_300s_drift_threshold_on_retry() {
    let rec = EventRecord {
        event_seq: 1,
        timestamp_ms: 1_750_000_000_000,
        table_id: 1,
        priority: Priority::Normal,
        user_id: "u1".into(),
        payload: b"{}".to_vec(),
    };

    // Attempt 1: server receives batch with drift_ms = 299_000 (just under 300_000 threshold)
    let ev1 = convert_event(
        "app",
        [1; 16],
        [2; 16],
        "rtc_qos".into(),
        299_000,
        1_750_000_299_000,
        rec.clone(),
    );
    // Attempt 2 (retry 2s later): drift_ms = 301_000 (just over 300_000 threshold)
    let ev2 = convert_event(
        "app",
        [1; 16],
        [2; 16],
        "rtc_qos".into(),
        301_000,
        1_750_000_301_000,
        rec,
    );

    assert_eq!(
        ev1.event_time_ms, ev2.event_time_ms,
        "BUG REPRODUCED (Issue #14a): Identical EventRecord mutated `event_time_ms` across retry \
         from {} (drift=299s) to {} (drift=301s, delta={}ms)!",
        ev1.event_time_ms,
        ev2.event_time_ms,
        ev2.event_time_ms - ev1.event_time_ms
    );
}

/// Issue #14b: `format_ch_datetime64_ms` produces out-of-range ClickHouse DateTime64 years
/// (ClickHouse DateTime64(3) valid range is 1900-01-01..=2299-12-31) for extreme timestamps
/// and silently clamps negative timestamps to 1970-01-01.
#[test]
fn repro_issue_14b_extreme_timestamp_formatting_overflows_ch_year() {
    let formatted_max = format_ch_datetime64_ms(i64::MAX);
    let year_str = formatted_max.split('-').next().unwrap_or("");
    let year: i64 = year_str.parse().unwrap_or(0);

    assert!(
        (1900..=2299).contains(&year),
        "BUG REPRODUCED (Issue #14b): format_ch_datetime64_ms(i64::MAX) = {:?} (year={year}) \
         exceeds ClickHouse DateTime64(3) range [1900..=2299], causing ClickHouse INSERT parse error \
         that rejects the ENTIRE micro-batch!",
        formatted_max
    );
}

/// Issue #14c: `IngestState.table_names` is a process-local HashMap. When an envelope omits
/// `table_dict`, replica A (warm cache) writes `"rtc_qos"` while replica B (cold cache / restart)
/// writes `"tbl_<fnv1a>"` for the EXACT SAME `table_id`!
#[tokio::test]
async fn repro_issue_14c_table_names_process_local_cache_drifts_across_replicas() {
    let app_id = "repro-app";
    let key = vec![0x5Au8; 32];
    let mut app_keys = HashMap::new();
    app_keys.insert((app_id.to_string(), 1u16), key.clone());

    let replica_a = IngestState::new(IngestServerConfig {
        app_keys: app_keys.clone(),
        batch_flush_ms: 10,
        ..Default::default()
    });
    let replica_b = IngestState::new(IngestServerConfig {
        app_keys,
        batch_flush_ms: 10,
        ..Default::default()
    });
    let router_a = build_router(Arc::clone(&replica_a));
    let router_b = build_router(Arc::clone(&replica_b));

    let now = 1_750_000_000_000i64;
    // First batch with table_dict warms ONLY replica A
    let env_warm = build_test_envelope(app_id, &key, [1; 16], [1; 16], "rtc_qos", true, now, 1, b"{}");
    let resp = router_a
        .clone()
        .oneshot(Request::post("/v1/ingest").body(Body::from(env_warm)).unwrap())
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    // Second batch omits table_dict (valid per wire format) and is routed to replica A vs replica B
    let env_no_dict_a =
        build_test_envelope(app_id, &key, [1; 16], [1; 16], "rtc_qos", false, now, 2, b"{}");
    let env_no_dict_b =
        build_test_envelope(app_id, &key, [1; 16], [1; 16], "rtc_qos", false, now, 3, b"{}");

    let ra = router_a
        .oneshot(Request::post("/v1/ingest").body(Body::from(env_no_dict_a)).unwrap())
        .await
        .unwrap();
    assert_eq!(ra.status(), StatusCode::OK);

    let rb = router_b
        .oneshot(Request::post("/v1/ingest").body(Body::from(env_no_dict_b)).unwrap())
        .await
        .unwrap();
    assert_eq!(rb.status(), StatusCode::OK);

    let ev_a = replica_a
        .memory_sink()
        .all_events()
        .into_iter()
        .find(|e| e.event_seq == 2)
        .expect("ev a");
    let ev_b = replica_b
        .memory_sink()
        .all_events()
        .into_iter()
        .find(|e| e.event_seq == 3)
        .expect("ev b");

    assert_eq!(
        ev_a.table_name, ev_b.table_name,
        "BUG REPRODUCED (Issue #14c): Same `table_id` without `table_dict` resolved to {:?} on Replica A \
         but {:?} on Replica B (process-local `table_names` cache drift across stateless replicas)!",
        ev_a.table_name, ev_b.table_name
    );
}

/// Issue #14d: L1 dedup cache hit returns the waiter's new `now_ms()` as `server_ts` instead of
/// the committed batch's original `server_ts` (and similarly Singleflight waiters return their
/// own arrival `server_ts`).
#[tokio::test]
async fn repro_issue_14d_l1_dedup_ack_returns_fresh_server_ts_not_committed_ts() {
    let app_id = "repro-app";
    let key = vec![0x5Au8; 32];
    let mut app_keys = HashMap::new();
    app_keys.insert((app_id.to_string(), 1u16), key.clone());

    let state = IngestState::new(IngestServerConfig {
        app_keys,
        batch_flush_ms: 10,
        ..Default::default()
    });
    let router = build_router(Arc::clone(&state));

    let env = build_test_envelope(
        app_id,
        &key,
        [2; 16],
        [2; 16],
        "rtc_qos",
        true,
        1_750_000_000_000,
        1,
        b"{}",
    );

    // First request commits and enters L1 cache
    let r1 = router
        .clone()
        .oneshot(Request::post("/v1/ingest").body(Body::from(env.clone())).unwrap())
        .await
        .unwrap();
    assert_eq!(r1.status(), StatusCode::OK);
    let b1: Value = serde_json::from_slice(&r1.into_body().collect().await.unwrap().to_bytes()).unwrap();
    let ts1 = b1["server_ts"].as_i64().unwrap();

    // Wait 25ms and replay the EXACT same batch_digest (hits L1 cache)
    tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    let r2 = router
        .oneshot(Request::post("/v1/ingest").body(Body::from(env)).unwrap())
        .await
        .unwrap();
    assert_eq!(r2.status(), StatusCode::OK);
    let b2: Value = serde_json::from_slice(&r2.into_body().collect().await.unwrap().to_bytes()).unwrap();
    let ts2 = b2["server_ts"].as_i64().unwrap();

    assert_eq!(
        ts1, ts2,
        "BUG REPRODUCED (Issue #14d): Idempotent L1 dedup ACK returned a different `server_ts` \
         (original={ts1}, dedup_replay={ts2}, delta={}ms) instead of committed batch timestamp!",
        ts2 - ts1
    );
}

/// Issue #14e: `ClickHouseHttpSink::commit_batches` uses `String::from_utf8_lossy(&e.payload)`,
/// silently corrupting any binary / non-UTF-8 payload bytes into U+FFFD replacement characters!
#[tokio::test]
async fn repro_issue_14e_clickhouse_sink_corrupts_non_utf8_payload_with_replacement_char() {
    let captured = Arc::new(Mutex::new(Vec::<String>::new()));
    let cap_clone = Arc::clone(&captured);

    let mock_ch = Router::new().route(
        "/",
        post(move |body: Bytes| {
            let cap = Arc::clone(&cap_clone);
            async move {
                cap.lock().push(String::from_utf8_lossy(&body).into_owned());
                (StatusCode::OK, "")
            }
        }),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, mock_ch).await;
    });

    let sink = ClickHouseHttpSink::new(&format!("http://{addr}"));
    let raw_non_utf8 = vec![0x80u8, 0xFF, 0xFE, b'O', b'K'];
    let batch = IngestedBatch {
        app_id: "app".into(),
        install_id: [1; 16],
        boot_id: [2; 16],
        batch_digest: [3; 32],
        received_at_ms: 1_750_000_000_000,
        snapshot: ClientStatusSnapshot {
            snapshot_rev: 1,
            snapshot_at_ms: 1_750_000_000_000,
            client_max_seq: 1,
            pending_critical: 0,
            pending_urgent: 0,
            pending_normal: 0,
            pending_bytes: 0,
            dropped_quota: 0,
            dropped_oversize: 0,
            dropped_corrupted: 0,
            dropped_saturated: 0,
        },
        events: vec![IngestedEvent {
            app_id: "app".into(),
            install_id: [1; 16],
            boot_id: [2; 16],
            event_seq: 1,
            table_id: 1,
            table_name: "bin_ev".into(),
            priority: 2,
            user_id: "u1".into(),
            event_time_ms: 1_750_000_000_000,
            client_ts_ms: 1_750_000_000_000,
            server_recv_ts_ms: 1_750_000_000_000,
            payload: raw_non_utf8.clone(),
        }],
        sync_user_id: String::new(),
    };

    sink.commit_batches(&[batch]).await.expect("commit");
    let bodies = captured.lock();
    assert_eq!(bodies.len(), 1);
    let row: Value = serde_json::from_str(bodies[0].trim()).expect("parse CH JSONEachRow");
    let sent_payload = row["ev_payload"][0].as_str().expect("ev_payload[0]");

    assert!(
        !sent_payload.contains('\u{FFFD}'),
        "BUG REPRODUCED (Issue #14e): Raw non-UTF-8 payload {:02X?} was silently corrupted into {:?} \
         (contains U+FFFD replacement chars) by `String::from_utf8_lossy`!",
        raw_non_utf8, sent_payload
    );
}

/// Regression test for singleflight leader cancellation (e.g. client disconnect / HTTP 499):
/// dropping an in-flight leader Future must clean up `state.in_flight` and unblock waiters
/// so subsequent retries succeed instead of hanging forever until 499/504.
#[tokio::test]
async fn repro_singleflight_leader_cancellation_does_not_deadlock_retries() {
    let app_id = "repro-cancel-app";
    let key = vec![0x5Au8; 32];
    let mut app_keys = HashMap::new();
    app_keys.insert((app_id.to_string(), 1u16), key.clone());

    let state = IngestState::new(IngestServerConfig {
        app_keys,
        batch_flush_ms: 250,
        ..Default::default()
    });
    let router = build_router(Arc::clone(&state));

    let env = build_test_envelope(
        app_id,
        &key,
        [7; 16],
        [8; 16],
        "rtc_qos",
        true,
        1_750_000_000_000,
        1,
        b"{}",
    );

    let router_leader = router.clone();
    let env_leader = env.clone();
    let leader_handle = tokio::spawn(async move {
        router_leader
            .oneshot(Request::post("/v1/ingest").body(Body::from(env_leader)).unwrap())
            .await
            .unwrap()
    });

    tokio::time::sleep(std::time::Duration::from_millis(20)).await;

    let router_follower = router.clone();
    let env_follower = env.clone();
    let follower_handle = tokio::spawn(async move {
        router_follower
            .oneshot(Request::post("/v1/ingest").body(Body::from(env_follower)).unwrap())
            .await
            .unwrap()
    });

    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    leader_handle.abort();
    assert!(
        leader_handle.await.unwrap_err().is_cancelled(),
        "leader task must be cancelled"
    );

    let follower_resp = tokio::time::timeout(std::time::Duration::from_secs(2), follower_handle)
        .await
        .expect("follower must not deadlock when leader is cancelled")
        .expect("follower task join");
    assert_eq!(follower_resp.status(), StatusCode::SERVICE_UNAVAILABLE);

    let retry_resp = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        router.oneshot(Request::post("/v1/ingest").body(Body::from(env)).unwrap()),
    )
    .await
    .expect("retry after leader cancellation must not deadlock")
    .expect("retry response");
    assert_eq!(retry_resp.status(), StatusCode::OK);
}

/// Cancelled leader after enqueue still triggers `l1_done` population when the micro-batch worker
/// commits, so a subsequent retry hits O(1) L1 ACK without committing a duplicate batch.
#[tokio::test]
async fn repro_cancelled_leader_populates_l1_done_preventing_duplicate_commit() {
    let app_id = "repro-l1-cancel-app";
    let key = vec![0x5Au8; 32];
    let mut app_keys = HashMap::new();
    app_keys.insert((app_id.to_string(), 1u16), key.clone());

    let state = IngestState::new(IngestServerConfig {
        app_keys,
        batch_flush_ms: 120,
        ..Default::default()
    });
    let router = build_router(Arc::clone(&state));

    let env = build_test_envelope(
        app_id,
        &key,
        [9; 16],
        [10; 16],
        "rtc_qos",
        true,
        1_750_000_000_000,
        1,
        b"{\"ok\":1}",
    );

    let router_leader = router.clone();
    let env_leader = env.clone();
    let leader_handle = tokio::spawn(async move {
        router_leader
            .oneshot(Request::post("/v1/ingest").body(Body::from(env_leader)).unwrap())
            .await
            .unwrap()
    });

    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    leader_handle.abort();
    assert!(
        leader_handle.await.unwrap_err().is_cancelled(),
        "leader task must be cancelled"
    );

    // Wait for background micro-batch worker to flush and populate l1_done
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    assert_eq!(state.memory_sink().all_events().len(), 1);

    let retry_resp = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        router.oneshot(Request::post("/v1/ingest").body(Body::from(env)).unwrap()),
    )
    .await
    .expect("retry must complete")
    .expect("retry response");
    assert_eq!(retry_resp.status(), StatusCode::OK);
    assert_eq!(
        state.memory_sink().all_events().len(),
        1,
        "retry after cancelled leader commit must hit l1_done without duplicate sink write"
    );
}
