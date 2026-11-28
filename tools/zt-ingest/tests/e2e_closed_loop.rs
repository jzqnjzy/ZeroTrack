use std::collections::HashMap;
use std::sync::Arc;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use ed25519_dalek::{Signer, SigningKey};
use http_body_util::BodyExt;
use tempfile::tempdir;
use tower::ServiceExt;
use zerotrack_core::*;
use zerotrack_proto::{Priority, CONFIG_SIGN_DOMAIN, PROTOCOL_VERSION};
use zerotrack_store_mmap::StoreConfig;
use zt_ingest::server::{build_router, IngestServerConfig, IngestState};
use zt_ingest::sink::UserUploadHealth;

fn hex_decode_32(s: &str) -> [u8; 32] {
    let mut out = [0u8; 32];
    for i in 0..32 {
        out[i] = u8::from_str_radix(&s[i * 2..i * 2 + 2], 16).unwrap();
    }
    out
}

#[tokio::test]
async fn e2e_closed_loop_dedup_user_health_and_signed_piggyback() {
    let tmp = tempdir().unwrap();
    let app_id = "luluchat-android";
    let device_key = vec![0x42u8; 32];

    // 1. Setup server with Ed25519 signing key for piggyback config
    let sk = SigningKey::from_bytes(&[0x77u8; 32]);
    let pk = sk.verifying_key().to_bytes();

    let mut app_keys = HashMap::new();
    app_keys.insert((app_id.to_string(), 1u16), device_key.clone());
    let server_cfg = IngestServerConfig {
        app_keys,
        admin_token: "secret-admin".into(),
        batch_flush_ms: 10,
        ..Default::default()
    };
    let state = IngestState::new(server_cfg);

    let cfg_payload = SignedConfigPayload {
        app_id: app_id.into(),
        protocol_version: PROTOCOL_VERSION,
        config_epoch: 1,
        config_version: 7,
        issued_at_ms: 1_795_000_000_000,
        expires_at_ms: 1_900_000_000_000,
        normal_interval_ms: 45_000,
        urgent_interval_ms: 4_000,
        max_envelope_bytes: 192 * 1024,
        max_disk_bytes: 16 * 1024 * 1024,
        sample_rate_bps: 10_000,
        disabled_tables: vec![],
        wifi_only_normal: false,
        endpoints: vec![],
        max_upload_concurrency: None,
        best_effort_interval_ms: None,
        wifi_only_best_effort: None,
        realtime_kill_switch: None,
    };
    let jcs = canonical_jcs_config_payload(&cfg_payload).unwrap();
    let mut msg = Vec::new();
    msg.extend_from_slice(CONFIG_SIGN_DOMAIN);
    msg.extend_from_slice(&jcs);
    let sig_bytes = sk.sign(&msg).to_bytes();
    let mut sig_hex = String::new();
    for b in sig_bytes {
        sig_hex.push_str(&format!("{b:02x}"));
    }
    state.set_signed_config(
        app_id,
        SignedConfigEnvelope {
            signing_key_id: 1,
            signature_ed25519_hex: sig_hex,
            payload: cfg_payload,
        },
    );

    let router = build_router(Arc::clone(&state));

    // 2. Setup ZeroTrackCore client with virtual clock
    let clock = Arc::new(MockClock::new(1_795_685_400_000));
    let mut store_cfg = StoreConfig::new(tmp.path().to_path_buf(), app_id, device_key);
    store_cfg.target_chunk_raw_bytes = 4 * 1024;
    let core = ZeroTrackCore::open_with_clock_rng(
        CoreConfig {
            store: store_cfg,
            endpoint_url: "/v1/ingest".into(),
            fallback_endpoints: vec![],
            config_verify_pub_key: Some(pk),
            initial_runtime_config: RuntimeConfig::default(),
        },
        Arc::clone(&clock) as Arc<dyn Clock>,
        Arc::new(SeededRng::new(999)),
    )
    .unwrap();

    core.set_user_id("u_10086");

    // Track 12 mixed-priority events including an 18 KiB large event and table "login"
    core.track("login", b"{\"step\":\"open\"}", Priority::Normal).unwrap();
    core.track("pay", &vec![b'P'; 18 * 1024], Priority::Urgent).unwrap();
    for i in 3..=12 {
        let p = format!("{{\"btn\":{i}}}");
        core.track("click", p.as_bytes(), Priority::Critical).unwrap();
    }

    // Flush everything and pump directives against the real axum router!
    core.flush();
    clock.advance_ms(1_000);

    let mut sent_batches = 0;
    loop {
        match core.next_directive().unwrap() {
            UploadDirective::Idle { .. } => break,
            UploadDirective::Wait { delay_ms, .. } => clock.advance_ms(delay_ms as i64),
            UploadDirective::SendBatch { batch } => {
                // Replay the VERY FIRST batch twice to prove L1 + L2 exact deduplication!
                let repeat = if sent_batches == 0 { 2 } else { 1 };
                let mut last_json = serde_json::Value::Null;
                for _ in 0..repeat {
                    let req = Request::builder()
                        .method("POST")
                        .uri("/v1/ingest")
                        .header("Content-Type", "application/vnd.zerotrack.envelope+octet-stream")
                        .body(Body::from(batch.body.clone()))
                        .unwrap();
                    let resp = router.clone().oneshot(req).await.unwrap();
                    assert_eq!(resp.status(), StatusCode::OK);
                    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
                    last_json = serde_json::from_slice(&bytes).unwrap();
                }

                let ack_hex = last_json["acked_batch_digest"].as_str().unwrap();
                let acked_digest = hex_decode_32(ack_hex);
                let signed_cfg_raw = last_json
                    .get("signed_config")
                    .map(|v| serde_json::to_vec(v).unwrap());

                core.report_outcome(
                    batch.lease_gen,
                    UploadOutcome::Committed {
                        acked_batch_digest: acked_digest,
                        server_time_ms: last_json["server_ts"].as_i64(),
                        signed_config_raw: signed_cfg_raw,
                        latency_ms: 12,
                    },
                )
                .unwrap();
                sent_batches += 1;
            }
            UploadDirective::RefreshAuth => panic!("unexpected RefreshAuth"),
        }
    }
    assert!(sent_batches >= 1);

    // 3. Verify exact deduplication: 12 unique events stored despite duplicate replay!
    assert_eq!(state.memory_sink().total_unique_events(), 12);

    // 4. Verify Ed25519 signed piggyback config took effect on client!
    let rt = core.runtime_config();
    assert_eq!(rt.config_version, 7);
    assert_eq!(rt.normal_interval_ms, 45_000);
    assert_eq!(rt.urgent_interval_ms, 4_000);

    // 5. Query /v1/admin/user-health endpoint and verify HEALTHY + 0 pending + 0 loss!
    let health_req = Request::builder()
        .method("GET")
        .uri("/v1/admin/user-health?app_id=luluchat-android&user_id=u_10086")
        .header("X-ZT-Admin-Token", "secret-admin")
        .body(Body::empty())
        .unwrap();
    let health_resp = router.oneshot(health_req).await.unwrap();
    assert_eq!(health_resp.status(), StatusCode::OK);
    let body = health_resp.into_body().collect().await.unwrap().to_bytes();
    let rows: Vec<UserUploadHealth> = serde_json::from_slice(&body).unwrap();
    assert_eq!(rows.len(), 1);
    let row = &rows[0];
    assert_eq!(row.user_id, "u_10086");
    assert_eq!(row.client_max_seq, 12);
    assert_eq!(row.server_received_events, 12);
    assert_eq!(row.client_pending_total, 0);
    assert_eq!(row.client_explicit_dropped, 0);
    assert_eq!(row.unexplained_delta, 0);
    assert_eq!(row.health_status, "HEALTHY");
}

/// P0-3 regression test: Normal segment A commits on server (rev=1) but ACK is lost ->
/// Critical segment B commits (rev=2, pending=1 counting A) -> A is re-leased as final tail
/// with the EXACT SAME batch_digest but rev=3, pending=0. Server L1 dedup MUST persist rev=3
/// so the boot converges to HEALTHY (pending=0), NOT stuck at BACKLOG!
#[tokio::test]
async fn e2e_l1_dedup_persists_higher_snapshot_rev_for_aba_tail_convergence() {
    let tmp = tempdir().unwrap();
    let app_id = "luluchat-aba";
    let device_key = vec![0x55u8; 32];

    let mut app_keys = HashMap::new();
    app_keys.insert((app_id.to_string(), 1u16), device_key.clone());
    let state = IngestState::new(IngestServerConfig {
        app_keys,
        admin_token: "admin".into(),
        batch_flush_ms: 5,
        ..Default::default()
    });
    let router = build_router(Arc::clone(&state));

    // 1. Track Normal segment A (12 KiB incompressible LCG payload so 16 KiB cap fits 1 seg, NOT 2!)
    let mut payload_a = vec![0u8; 12 * 1024];
    let mut xa = 0x1234_5678_9ABC_DEF0u64;
    for b in &mut payload_a {
        xa = xa.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
        *b = (xa >> 24) as u8;
    }
    let mut payload_b = vec![0u8; 12 * 1024];
    let mut xb = 0xCAFE_BABE_DEAD_BEEFu64;
    for b in &mut payload_b {
        xb = xb.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
        *b = (xb >> 24) as u8;
    }

    // Override max_envelope_bytes via 413-like small budget: 16 KiB fits 1 segment, NOT 2!
    let clock = Arc::new(MockClock::new(1_795_700_000_000));
    let mut store_cfg = StoreConfig::new(tmp.path().to_path_buf(), app_id, device_key);
    store_cfg.target_chunk_raw_bytes = 16 * 1024;
    let core = ZeroTrackCore::open_with_clock_rng(
        CoreConfig {
            store: store_cfg,
            endpoint_url: "/v1/ingest".into(),
            fallback_endpoints: vec![],
            config_verify_pub_key: None,
            initial_runtime_config: RuntimeConfig {
                max_envelope_bytes: 16 * 1024,
                max_upload_concurrency: 1,
                ..Default::default()
            },
        },
        Arc::clone(&clock) as Arc<dyn Clock>,
        Arc::new(SeededRng::new(77)),
    )
    .unwrap();
    core.set_user_id("u_aba");

    core.track("view", &payload_a, Priority::Normal).unwrap();
    core.flush();
    clock.advance_ms(100);
    let batch_a1 = match core.next_directive().unwrap() {
        UploadDirective::SendBatch { batch } => batch,
        other => panic!("expected SendBatch A1, got {other:?}"),
    };
    let resp_a1 = router
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/ingest")
                .body(Body::from(batch_a1.body.clone()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp_a1.status(), StatusCode::OK);

    // Client never receives ACK -> fails with network timeout and releases A back to store!
    core.report_outcome(
        batch_a1.lease_gen,
        UploadOutcome::RetryableError {
            http_status: None,
            error_code: Some("ACK_LOST".into()),
            retry_after_ms: None,
            latency_ms: 100,
        },
    )
    .unwrap();

    // 2. Track Critical segment B -> advances past backoff -> B is dispatched ALONE (rev=2, pending=1)!
    core.track("pay", &payload_b, Priority::Critical).unwrap();
    core.flush();
    clock.advance_ms(5_000);
    let batch_b = match core.next_directive().unwrap() {
        UploadDirective::SendBatch { batch } => batch,
        other => panic!("expected SendBatch B, got {other:?}"),
    };
    assert_ne!(batch_b.batch_digest, batch_a1.batch_digest);
    let resp_b = router
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/ingest")
                .body(Body::from(batch_b.body.clone()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp_b.status(), StatusCode::OK);
    let b_json: serde_json::Value =
        serde_json::from_slice(&resp_b.into_body().collect().await.unwrap().to_bytes()).unwrap();
    core.report_outcome(
        batch_b.lease_gen,
        UploadOutcome::Committed {
            acked_batch_digest: hex_decode_32(b_json["acked_batch_digest"].as_str().unwrap()),
            server_time_ms: b_json["server_ts"].as_i64(),
            signed_config_raw: None,
            latency_ms: 10,
        },
    )
    .unwrap();

    // 3. Drain remaining batch A2 -> MUST have EXACT SAME batch_digest as A1 (with higher snapshot_rev)!
    let mut saw_same_digest_retry = false;
    loop {
        match core.next_directive().unwrap() {
            UploadDirective::Idle { .. } => break,
            UploadDirective::Wait { delay_ms, .. } => clock.advance_ms(delay_ms as i64),
            UploadDirective::SendBatch { batch } => {
                if batch.batch_digest == batch_a1.batch_digest {
                    saw_same_digest_retry = true;
                }
                let resp = router
                    .clone()
                    .oneshot(
                        Request::builder()
                            .method("POST")
                            .uri("/v1/ingest")
                            .body(Body::from(batch.body.clone()))
                            .unwrap(),
                    )
                    .await
                    .unwrap();
                assert_eq!(resp.status(), StatusCode::OK);
                let j: serde_json::Value =
                    serde_json::from_slice(&resp.into_body().collect().await.unwrap().to_bytes())
                        .unwrap();
                core.report_outcome(
                    batch.lease_gen,
                    UploadOutcome::Committed {
                        acked_batch_digest: hex_decode_32(j["acked_batch_digest"].as_str().unwrap()),
                        server_time_ms: j["server_ts"].as_i64(),
                        signed_config_raw: None,
                        latency_ms: 10,
                    },
                )
                .unwrap();
            }
            UploadDirective::RefreshAuth => panic!("unexpected RefreshAuth"),
        }
    }
    assert!(saw_same_digest_retry, "A must retry alone with identical batch_digest");

    // 4. Verify server converged to HEALTHY with pending=0 (NOT stuck at BACKLOG)!
    let rows = state.memory_sink().query_user_health(app_id, Some("u_aba"));
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].server_received_events, 2);
    assert_eq!(rows[0].client_max_seq, 2);
    assert_eq!(rows[0].client_pending_total, 0);
    assert_eq!(rows[0].unexplained_delta, 0);
    assert_eq!(rows[0].health_status, "HEALTHY");
}

#[tokio::test]
async fn e2e_realtime_best_effort_priority3_and_fnv1a_collision_isolation() {
    // Classic 32-bit FNV-1a collision pair: verify they truly collide!
    assert_eq!(
        zerotrack_proto::fnv1a_32(b"costarring"),
        zerotrack_proto::fnv1a_32(b"liquid"),
        "expected classic 32-bit FNV-1a collision pair"
    );

    let tmp_a = tempdir().unwrap();
    let tmp_b = tempdir().unwrap();
    let app_id = "luluchat-rt-e2e";
    let device_key = vec![0x42u8; 32];

    let mut app_keys = HashMap::new();
    app_keys.insert((app_id.to_string(), 1u16), device_key.clone());
    let state = IngestState::new(IngestServerConfig {
        app_keys,
        admin_token: "secret-admin".into(),
        batch_flush_ms: 5,
        ..Default::default()
    });
    let router = build_router(Arc::clone(&state));

    let rt_cfg = RealtimeConfig {
        enabled: true,
        ring_slots: 128,
        max_payload_bytes: 4096,
        drain_active_interval_ms: 2,
        drain_idle_interval_ms: 5,
        drop_summary_interval_ms: 0,
        ..RealtimeConfig::default()
    };

    let clock_a = Arc::new(MockClock::new(1_795_800_000_000));
    let core_a = ZeroTrackCore::open_with_clock_rng_and_realtime(
        CoreConfig {
            store: StoreConfig::new(tmp_a.path().to_path_buf(), app_id, device_key.clone()),
            endpoint_url: "/v1/ingest".into(),
            fallback_endpoints: vec![],
            config_verify_pub_key: None,
            initial_runtime_config: RuntimeConfig {
                best_effort_interval_ms: 500,
                best_effort_count_threshold: 1,
                ..RuntimeConfig::default()
            },
        },
        Arc::clone(&clock_a) as Arc<dyn Clock>,
        Arc::new(SeededRng::new(11)),
        rt_cfg.clone(),
    )
    .unwrap();
    core_a.set_user_id("u_rt_a");

    let clock_b = Arc::new(MockClock::new(1_795_800_000_000));
    let core_b = ZeroTrackCore::open_with_clock_rng_and_realtime(
        CoreConfig {
            store: StoreConfig::new(tmp_b.path().to_path_buf(), app_id, device_key),
            endpoint_url: "/v1/ingest".into(),
            fallback_endpoints: vec![],
            config_verify_pub_key: None,
            initial_runtime_config: RuntimeConfig {
                best_effort_interval_ms: 500,
                best_effort_count_threshold: 1,
                ..RuntimeConfig::default()
            },
        },
        Arc::clone(&clock_b) as Arc<dyn Clock>,
        Arc::new(SeededRng::new(22)),
        rt_cfg,
    )
    .unwrap();
    core_b.set_user_id("u_rt_b");

    // Install A sends realtime events on "costarring" + 1 Core Critical event
    let tid_a = core_a.register_realtime_table("costarring").unwrap();
    core_a.track("pay", b"{\"core\":1}", Priority::Critical).unwrap();
    for i in 0..5u32 {
        assert_eq!(
            core_a.track_realtime_id(tid_a, format!("{{\"a\":{i}}}").as_bytes(), 1_795_800_000_000, 0),
            RealtimePushStatus::Enqueued
        );
    }

    // Install B sends realtime events on colliding table "liquid"
    let tid_b = core_b.register_realtime_table("liquid").unwrap();
    assert_eq!(tid_a, tid_b);
    for i in 0..3u32 {
        assert_eq!(
            core_b.track_realtime_id(tid_b, format!("{{\"b\":{i}}}").as_bytes(), 1_795_800_000_000, 0),
            RealtimePushStatus::Enqueued
        );
    }

    // Wait for background drain threads to commit all realtime items into MmapStore
    for _ in 0..100 {
        if core_a.realtime_stats().drained_committed >= 5
            && core_b.realtime_stats().drained_committed >= 3
        {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert_eq!(core_a.realtime_stats().drained_committed, 5);
    assert_eq!(core_b.realtime_stats().drained_committed, 3);

    // Pump both cores against the real axum ingest server!
    for (core, clock) in [(&core_a, &clock_a), (&core_b, &clock_b)] {
        clock.advance_ms(2_000);
        loop {
            match core.next_directive().unwrap() {
                UploadDirective::Idle { .. } => break,
                UploadDirective::Wait { delay_ms, .. } => clock.advance_ms(delay_ms as i64),
                UploadDirective::SendBatch { batch } => {
                    let resp = router
                        .clone()
                        .oneshot(
                            Request::builder()
                                .method("POST")
                                .uri("/v1/ingest")
                                .body(Body::from(batch.body.clone()))
                                .unwrap(),
                        )
                        .await
                        .unwrap();
                    assert_eq!(resp.status(), StatusCode::OK);
                    let j: serde_json::Value =
                        serde_json::from_slice(&resp.into_body().collect().await.unwrap().to_bytes())
                            .unwrap();
                    core.report_outcome(
                        batch.lease_gen,
                        UploadOutcome::Committed {
                            acked_batch_digest: hex_decode_32(
                                j["acked_batch_digest"].as_str().unwrap(),
                            ),
                            server_time_ms: j["server_ts"].as_i64(),
                            signed_config_raw: None,
                            latency_ms: 10,
                        },
                    )
                    .unwrap();
                }
                UploadDirective::RefreshAuth => panic!("unexpected RefreshAuth"),
            }
        }
    }

    // Verify exact reconciliation for BOTH installs (priority 0 + priority 3)
    assert_eq!(state.memory_sink().total_unique_events(), 9);
    let ha = state.memory_sink().query_user_health(app_id, Some("u_rt_a"));
    assert_eq!(ha.len(), 1);
    assert_eq!(ha[0].server_received_events, 6);
    assert_eq!(ha[0].client_max_seq, 6);
    assert_eq!(ha[0].client_pending_total, 0);
    assert_eq!(ha[0].unexplained_delta, 0);
    assert_eq!(ha[0].health_status, "HEALTHY");

    let hb = state.memory_sink().query_user_health(app_id, Some("u_rt_b"));
    assert_eq!(hb.len(), 1);
    assert_eq!(hb[0].server_received_events, 3);
    assert_eq!(hb[0].client_max_seq, 3);
    assert_eq!(hb[0].client_pending_total, 0);
    assert_eq!(hb[0].unexplained_delta, 0);
    assert_eq!(hb[0].health_status, "HEALTHY");

    // Verify P1-9: colliding 32-bit FNV-1a table_ids kept their EXACT distinct table_names!
    let all_ev = state.memory_sink().all_events();
    let costarring_cnt = all_ev
        .iter()
        .filter(|e| e.user_id == "u_rt_a" && e.table_name == "costarring" && e.priority == 3)
        .count();
    let liquid_cnt = all_ev
        .iter()
        .filter(|e| e.user_id == "u_rt_b" && e.table_name == "liquid" && e.priority == 3)
        .count();
    assert_eq!(costarring_cnt, 5, "install A must preserve table_name='costarring' with priority=3");
    assert_eq!(liquid_cnt, 3, "install B must preserve table_name='liquid' with priority=3");
}

#[tokio::test]
async fn e2e_quota_evicted_boot_sends_status_sync_clearing_zombie_backlog() {
    let tmp = tempdir().unwrap();
    let app_id = "luluchat-sync-e2e";
    let device_key = vec![0x42u8; 32];

    let mut app_keys = HashMap::new();
    app_keys.insert((app_id.to_string(), 1u16), device_key.clone());
    let state = IngestState::new(IngestServerConfig {
        app_keys,
        admin_token: "secret-admin".into(),
        batch_flush_ms: 5,
        ..Default::default()
    });
    let router = build_router(Arc::clone(&state));
    let clock = Arc::new(MockClock::new(1_795_900_000_000));

    // 1. Boot 1 writes 1 Critical segment (s1) + 1 large Normal segment (s2).
    //    Uploads ONLY s1 (with tight 1-segment envelope cap) so server records Boot 1 as BACKLOG!
    let boot1_hex: String;
    {
        let mut sc = StoreConfig::new(tmp.path().to_path_buf(), app_id, device_key.clone());
        sc.target_chunk_raw_bytes = 16 * 1024;
        sc.max_disk_bytes = 2 * 1024 * 1024;
        let core1 = ZeroTrackCore::open_with_clock_rng(
            CoreConfig {
                store: sc,
                endpoint_url: "/v1/ingest".into(),
                fallback_endpoints: vec![],
                config_verify_pub_key: None,
                initial_runtime_config: RuntimeConfig {
                    max_envelope_bytes: 16 * 1024,
                    ..RuntimeConfig::default()
                },
            },
            Arc::clone(&clock) as Arc<dyn Clock>,
            Arc::new(SeededRng::new(71)),
        )
        .unwrap();
        core1.set_user_id("u_zombie_fix");
        boot1_hex = core1.boot_id().iter().map(|b| format!("{b:02x}")).collect();

        core1.track("pay", b"{\"c\":1}", Priority::Critical).unwrap();
        core1.flush();
        // Write 20 KiB incompressible Normal event so s1 + s2 exceed 16 KiB envelope and s1 ships ALONE!
        let mut s2_buf = vec![0u8; 20 * 1024];
        let mut s2_seed: u64 = 0x1357_2468;
        for b in &mut s2_buf {
            s2_seed = s2_seed.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            *b = (s2_seed >> 24) as u8;
        }
        core1.track("feed", &s2_buf, Priority::Normal).unwrap();
        core1.flush();

        // Dispatch ONLY the first batch (Critical s1) -> server sees pending_normal = 1 (BACKLOG)
        // Use tight 8 KiB cap by passing Normal before Critical? Wait: s1 is Critical so s1 ships first;
        // set max_envelope_bytes = 16 KiB on core1 above so 20 KiB s2 cannot fit in b1!
        let b1 = match core1.next_directive().unwrap() {
            UploadDirective::SendBatch { batch } => batch,
            other => panic!("expected b1, got {other:?}"),
        };
        let resp = router
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/v1/ingest")
                    .body(Body::from(b1.body.clone()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let j: serde_json::Value =
            serde_json::from_slice(&resp.into_body().collect().await.unwrap().to_bytes()).unwrap();
        core1
            .report_outcome(
                b1.lease_gen,
                UploadOutcome::Committed {
                    acked_batch_digest: hex_decode_32(j["acked_batch_digest"].as_str().unwrap()),
                    server_time_ms: j["server_ts"].as_i64(),
                    signed_config_raw: None,
                    latency_ms: 10,
                },
            )
            .unwrap();
    }

    // Verify Boot 1 is currently BACKLOG on server!
    let before = state.memory_sink().query_user_health(app_id, Some("u_zombie_fix"));
    assert_eq!(before.len(), 1);
    assert_eq!(before[0].boot_id_hex, boot1_hex);
    assert_eq!(before[0].health_status, "BACKLOG");
    assert_eq!(before[0].client_pending_total, 1);

    // 2. Reopen as Boot 2 with tight 64 KiB max_disk_bytes and write incompressible Critical data
    //    so Boot 1's remaining Normal segment s2 is COMPLETELY EVICTED by quota!
    let mut sc2 = StoreConfig::new(tmp.path().to_path_buf(), app_id, device_key);
    sc2.target_chunk_raw_bytes = 16 * 1024;
    sc2.max_disk_bytes = 64 * 1024;
    let core2 = ZeroTrackCore::open_with_clock_rng(
        CoreConfig {
            store: sc2,
            endpoint_url: "/v1/ingest".into(),
            fallback_endpoints: vec![],
            config_verify_pub_key: None,
            initial_runtime_config: RuntimeConfig {
                max_disk_bytes: 64 * 1024,
                ..RuntimeConfig::default()
            },
        },
        Arc::clone(&clock) as Arc<dyn Clock>,
        Arc::new(SeededRng::new(72)),
    )
    .unwrap();
    core2.set_user_id("u_zombie_fix");

    let mut seed: u64 = 0xCAFE_BABE;
    for _ in 0..8 {
        let mut buf = vec![0u8; 16 * 1024];
        for b in &mut buf {
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            *b = (seed >> 24) as u8;
        }
        core2.track("pay", &buf, Priority::Critical).unwrap();
        core2.flush();
    }

    // Boot 1 now has 0 segments on disk, so pending_status_syncs MUST be >= 1!
    assert!(
        core2.storage_stats().pending_status_syncs >= 1,
        "evicted-to-empty Boot 1 must enqueue a terminal status-sync!"
    );

    // 3. Drain Boot 2 (both data batches AND Boot 1's 0-segment status-sync!)
    let mut saw_status_sync = false;
    clock.advance_ms(2_000);
    loop {
        match core2.next_directive().unwrap() {
            UploadDirective::Idle { .. } => break,
            UploadDirective::Wait { delay_ms, .. } => clock.advance_ms(delay_ms as i64),
            UploadDirective::SendBatch { batch } => {
                if batch.segment_ids.is_empty() {
                    saw_status_sync = true;
                }
                let resp = router
                    .clone()
                    .oneshot(
                        Request::builder()
                            .method("POST")
                            .uri("/v1/ingest")
                            .body(Body::from(batch.body.clone()))
                            .unwrap(),
                    )
                    .await
                    .unwrap();
                assert_eq!(resp.status(), StatusCode::OK);
                let j: serde_json::Value =
                    serde_json::from_slice(&resp.into_body().collect().await.unwrap().to_bytes())
                        .unwrap();
                core2
                    .report_outcome(
                        batch.lease_gen,
                        UploadOutcome::Committed {
                            acked_batch_digest: hex_decode_32(
                                j["acked_batch_digest"].as_str().unwrap(),
                            ),
                            server_time_ms: j["server_ts"].as_i64(),
                            signed_config_raw: None,
                            latency_ms: 10,
                        },
                    )
                    .unwrap();
            }
            UploadDirective::RefreshAuth => panic!("unexpected RefreshAuth"),
        }
    }
    assert!(saw_status_sync, "must dispatch 0-segment terminal status-sync envelope");
    assert_eq!(core2.storage_stats().pending_status_syncs, 0);

    // 4. Boot 1 MUST now be EXPLICIT_DROP with client_pending_total == 0 & unexplained_delta == 0!
    let after = state.memory_sink().query_user_health(app_id, Some("u_zombie_fix"));
    let b1_row = after
        .iter()
        .find(|r| r.boot_id_hex == boot1_hex)
        .expect("Boot 1 row must exist");
    assert_eq!(b1_row.client_pending_total, 0, "zombie BACKLOG must be cleared to 0!");
    assert_eq!(b1_row.client_explicit_dropped, 1, "evicted segment count must be synced!");
    assert_eq!(b1_row.unexplained_delta, 0);
    assert_eq!(b1_row.health_status, "EXPLICIT_DROP");
}
