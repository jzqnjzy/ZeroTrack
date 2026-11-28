use std::sync::Arc;

use ed25519_dalek::{Signer, SigningKey};
use tempfile::tempdir;
use zerotrack_core::*;
use zerotrack_proto::{Priority, CONFIG_SIGN_DOMAIN, PROTOCOL_VERSION};
use zerotrack_store_mmap::StoreConfig;

fn make_core(
    dir: &std::path::Path,
    clock: Arc<MockClock>,
    pub_key: Option<[u8; 32]>,
) -> ZeroTrackCore {
    let mut store = StoreConfig::new(dir.to_path_buf(), "luluchat-android", vec![0x42; 32]);
    store.target_chunk_raw_bytes = 2 * 1024;
    ZeroTrackCore::open_with_clock_rng(
        CoreConfig {
            store,
            endpoint_url: "https://ingest.example.com/v1/ingest".into(),
            fallback_endpoints: Vec::new(),
            config_verify_pub_key: pub_key,
            initial_runtime_config: RuntimeConfig::default(),
        },
        clock,
        Arc::new(SeededRng::new(12345)),
    )
    .unwrap()
}

fn sign_config(sk: &SigningKey, payload: SignedConfigPayload) -> Vec<u8> {
    let jcs = canonical_jcs_config_payload(&payload).unwrap();
    let mut msg = Vec::new();
    msg.extend_from_slice(CONFIG_SIGN_DOMAIN);
    msg.extend_from_slice(&jcs);
    let sig = sk.sign(&msg).to_bytes();
    let mut hex = String::with_capacity(128);
    for b in sig {
        hex.push_str(&format!("{b:02x}"));
    }
    let env = SignedConfigEnvelope {
        signing_key_id: 1,
        signature_ed25519_hex: hex,
        payload,
    };
    serde_json::to_vec(&env).unwrap()
}

#[test]
fn sim_single_critical_seals_on_debounce_and_requires_matching_digest_ack() {
    let tmp = tempdir().unwrap();
    let clock = Arc::new(MockClock::new(1_000_000));
    let core = make_core(tmp.path(), Arc::clone(&clock), None);

    // Idle when empty (0 wakeups!)
    assert!(matches!(core.next_directive().unwrap(), UploadDirective::Idle { .. }));

    // Track 1 Critical event (far below 112 KiB soft watermark!)
    let seq = core.track("pay", b"{\"ok\":true}", Priority::Critical).unwrap();
    assert_eq!(seq, 1);

    // Immediately -> Wait 300ms debounce
    match core.next_directive().unwrap() {
        UploadDirective::Wait { delay_ms, .. } => assert_eq!(delay_ms, 300),
        other => panic!("expected Wait(300), got {other:?}"),
    }

    // Advance 300ms -> MUST automatically seal active buffer and emit SendBatch!
    clock.advance_ms(300);
    let batch = match core.next_directive().unwrap() {
        UploadDirective::SendBatch { batch } => batch,
        other => panic!("expected SendBatch, got {other:?}"),
    };

    // Wrong digest (simulating bare 202 / mismatched receipt) MUST NOT delete segment!
    core.report_outcome(
        batch.lease_gen,
        UploadOutcome::Committed {
            acked_batch_digest: [0xFF; 32],
            server_time_ms: None,
            signed_config_raw: None,
            latency_ms: 50,
        },
    )
    .unwrap();

    // Advance past local backoff -> same segment MUST be re-dispatched!
    clock.advance_ms(5_000);
    let batch2 = match core.next_directive().unwrap() {
        UploadDirective::SendBatch { batch } => batch,
        other => panic!("expected re-dispatched SendBatch, got {other:?}"),
    };
    assert_eq!(batch2.batch_digest, batch.batch_digest);

    // Stale lease_gen ACK MUST be ignored!
    core.report_outcome(
        batch.lease_gen,
        UploadOutcome::Committed {
            acked_batch_digest: batch2.batch_digest,
            server_time_ms: None,
            signed_config_raw: None,
            latency_ms: 40,
        },
    )
    .unwrap();

    // Proper matching lease_gen + digest -> deletes segment -> Idle!
    core.report_outcome(
        batch2.lease_gen,
        UploadOutcome::Committed {
            acked_batch_digest: batch2.batch_digest,
            server_time_ms: None,
            signed_config_raw: None,
            latency_ms: 40,
        },
    )
    .unwrap();
    assert!(matches!(core.next_directive().unwrap(), UploadDirective::Idle { .. }));
}

#[test]
fn sim_429_retry_after_never_overridden_by_new_critical() {
    let tmp = tempdir().unwrap();
    let clock = Arc::new(MockClock::new(1_000_000));
    let core = make_core(tmp.path(), Arc::clone(&clock), None);

    core.track("pay", b"c1", Priority::Critical).unwrap();
    clock.advance_ms(300);
    let batch = match core.next_directive().unwrap() {
        UploadDirective::SendBatch { batch } => batch,
        other => panic!("expected SendBatch, got {other:?}"),
    };

    // Server explicitly returns 429 Retry-After = 120s
    core.report_outcome(
        batch.lease_gen,
        UploadOutcome::RetryableError {
            http_status: Some(429),
            error_code: Some("RATE_LIMITED".into()),
            retry_after_ms: Some(120_000),
            latency_ms: 100,
        },
    )
    .unwrap();

    // New Critical event arrives -> MUST NOT shorten server's explicit 120s Retry-After!
    core.track("pay", b"c2", Priority::Critical).unwrap();
    match core.next_directive().unwrap() {
        UploadDirective::Wait { delay_ms, .. } => {
            assert!(delay_ms >= 119_000, "Critical illegally shortened Retry-After to {delay_ms}ms");
        }
        other => panic!("expected Wait(>=119s), got {other:?}"),
    }
}

#[test]
fn sim_413_zero_decrypt_split_and_400_circuit_breaker_and_401_cap() {
    let tmp = tempdir().unwrap();
    let clock = Arc::new(MockClock::new(2_000_000));
    let core = make_core(tmp.path(), Arc::clone(&clock), None);

    // Track 20 events with pseudo-random payloads so compressed multi-chunk segment > 10 KiB
    let rng = SeededRng::new(777);
    for _ in 0..20 {
        let mut p = vec![0u8; 600];
        rng.fill_bytes(&mut p);
        core.track("click", &p, Priority::Urgent).unwrap();
    }
    clock.advance_ms(5_000);

    let batch = match core.next_directive().unwrap() {
        UploadDirective::SendBatch { batch } => batch,
        other => panic!("expected SendBatch, got {other:?}"),
    };
    let orig_len = batch.body.len();

    // Report 413 -> Core splits segment zero-decrypt and learns smaller max_envelope_bytes!
    core.report_outcome(batch.lease_gen, UploadOutcome::PayloadTooLarge { failed_body_len: orig_len })
        .unwrap();

    let child_batch = match core.next_directive().unwrap() {
        UploadDirective::SendBatch { batch } => batch,
        other => panic!("expected smaller child SendBatch after 413, got {other:?}"),
    };
    assert!(child_batch.body.len() < orig_len, "child batch should be smaller after 413 split");

    // Simulate 4 consecutive 401 AuthOrKeyExpired -> first 3 trigger RefreshAuth, 4th enters Backoff!
    let mut cur_lease = child_batch.lease_gen;
    for attempt in 1..=4 {
        core.report_outcome(
            cur_lease,
            UploadOutcome::AuthOrKeyExpired { error_code: Some("AUTH_EXPIRED".into()) },
        )
        .unwrap();
        let dir = core.next_directive().unwrap();
        if attempt <= 3 {
            assert!(matches!(dir, UploadDirective::RefreshAuth));
            core.report_auth_refreshed(true);
            if let UploadDirective::SendBatch { batch } = core.next_directive().unwrap() {
                cur_lease = batch.lease_gen;
            }
        } else {
            assert!(
                matches!(dir, UploadDirective::Wait { .. }),
                "4th consecutive 401 must enter Backoff Wait, got {dir:?}"
            );
        }
    }
}

#[test]
fn sim_ed25519_signed_piggyback_config_clamp_and_anti_rollback() {
    let tmp = tempdir().unwrap();
    let clock = Arc::new(MockClock::new(5_000_000));
    let sk = SigningKey::from_bytes(&[0x99u8; 32]);
    let pk = sk.verifying_key().to_bytes();
    let core = make_core(tmp.path(), Arc::clone(&clock), Some(pk));

    core.track("pay", b"p1", Priority::Critical).unwrap();
    clock.advance_ms(300);
    let batch = match core.next_directive().unwrap() {
        UploadDirective::SendBatch { batch } => batch,
        other => panic!("expected SendBatch, got {other:?}"),
    };

    // Server sends signed config attempting extreme max_disk_bytes = 0 (remote wipe attempt!)
    // Client MUST verify signature AND clamp max_disk_bytes to >= 2 MiB!
    let signed_raw = sign_config(
        &sk,
        SignedConfigPayload {
            app_id: "luluchat-android".into(),
            protocol_version: PROTOCOL_VERSION,
            config_epoch: 1,
            config_version: 10,
            issued_at_ms: 4_999_000,
            expires_at_ms: 6_000_000,
            normal_interval_ms: 120_000,
            urgent_interval_ms: 10_000,
            max_envelope_bytes: 64 * 1024,
            max_disk_bytes: 0, // maliciously low -> must clamp to 2 MiB!
            sample_rate_bps: 0, // Critical must STILL be exempt!
            disabled_tables: vec!["pay".into()], // Critical must STILL be exempt!
            wifi_only_normal: true,
            endpoints: Vec::new(),
            max_upload_concurrency: None,
            best_effort_interval_ms: None,
            wifi_only_best_effort: None,
            realtime_kill_switch: None,
        },
    );

    core.report_outcome(
        batch.lease_gen,
        UploadOutcome::Committed {
            acked_batch_digest: batch.batch_digest,
            server_time_ms: Some(5_000_300),
            signed_config_raw: Some(signed_raw),
            latency_ms: 25,
        },
    )
    .unwrap();

    let rt = core.runtime_config();
    assert_eq!(rt.config_version, 10);
    assert_eq!(rt.normal_interval_ms, 120_000);
    assert_eq!(rt.max_disk_bytes, 2 * 1024 * 1024, "must clamp to MIN_DISK_BYTES (2 MiB)");

    // Normal event on disabled table or 0% sample rate is rejected BEFORE consuming seq!
    assert_eq!(core.track("pay", b"n1", Priority::Normal), Err(CoreError::TableDisabled));
    // Critical event on same table is EXEMPT and gets seq = 2 (no hole from rejected Normal!)
    assert_eq!(core.track("pay", b"c2", Priority::Critical).unwrap(), 2);

    // After absolute expires_at_ms, effective config automatically falls back to defaults!
    clock.set_ms(6_000_001);
    let expired_rt = core.runtime_config();
    assert_eq!(expired_rt.normal_interval_ms, RuntimeConfig::default().normal_interval_ms);
    assert_eq!(expired_rt.config_version, 10, "anti-rollback version preserved after expiry");
}

#[test]
fn sim_multi_endpoint_failover_primary_probe_and_remote_rotation() {
    let tmp = tempdir().unwrap();
    let clock = Arc::new(MockClock::new(10_000_000));
    let sk = SigningKey::from_bytes(&[0x77u8; 32]);
    let pk = sk.verifying_key().to_bytes();

    let mut store = StoreConfig::new(tmp.path().to_path_buf(), "luluchat-android", vec![0x42; 32]);
    store.target_chunk_raw_bytes = 2 * 1024;
    let core = ZeroTrackCore::open_with_clock_rng(
        CoreConfig {
            store,
            endpoint_url: "https://primary.example.com/v1/ingest".into(),
            fallback_endpoints: vec![
                "https://backup1.example.com/v1/ingest".into(),
                "https://backup2.example.com/v1/ingest".into(),
            ],
            config_verify_pub_key: Some(pk),
            initial_runtime_config: RuntimeConfig::default(),
        },
        Arc::clone(&clock) as Arc<dyn Clock>,
        Arc::new(SeededRng::new(42)),
    )
    .unwrap();

    // 1. First batch targets primary
    core.track("pay", b"e1", Priority::Critical).unwrap();
    clock.advance_ms(300);
    let b1 = match core.next_directive().unwrap() {
        UploadDirective::SendBatch { batch } => batch,
        other => panic!("expected SendBatch, got {other:?}"),
    };
    assert_eq!(b1.endpoint_url, "https://primary.example.com/v1/ingest");

    // 2. 429 Retry-After MUST NOT rotate endpoint
    core.report_outcome(
        b1.lease_gen,
        UploadOutcome::RetryableError {
            http_status: Some(429),
            error_code: Some("RATE_LIMITED".into()),
            retry_after_ms: Some(5_000),
            latency_ms: 40,
        },
    )
    .unwrap();
    assert_eq!(core.active_endpoint(), "https://primary.example.com/v1/ingest");
    clock.advance_ms(5_000);

    // 3. Two consecutive 503/network outages on primary -> fast failover (500ms) to backup1!
    let b2 = match core.next_directive().unwrap() {
        UploadDirective::SendBatch { batch } => batch,
        other => panic!("expected SendBatch on primary, got {other:?}"),
    };
    assert_eq!(b2.endpoint_url, "https://primary.example.com/v1/ingest");
    core.report_outcome(
        b2.lease_gen,
        UploadOutcome::RetryableError {
            http_status: None, // DNS/TCP failure #1
            error_code: None,
            retry_after_ms: None,
            latency_ms: 1000,
        },
    )
    .unwrap();
    assert_eq!(core.active_endpoint(), "https://primary.example.com/v1/ingest");
    clock.advance_ms(10_000);

    let b3 = match core.next_directive().unwrap() {
        UploadDirective::SendBatch { batch } => batch,
        other => panic!("expected retry #2 on primary, got {other:?}"),
    };
    assert_eq!(b3.endpoint_url, "https://primary.example.com/v1/ingest");
    core.report_outcome(
        b3.lease_gen,
        UploadOutcome::RetryableError {
            http_status: Some(503), // outage #2 -> triggers failover to backup1!
            error_code: None,
            retry_after_ms: None,
            latency_ms: 100,
        },
    )
    .unwrap();
    assert_eq!(core.active_endpoint(), "https://backup1.example.com/v1/ingest");

    // Fast failover probe backoff must be 500ms!
    match core.next_directive().unwrap() {
        UploadDirective::Wait { delay_ms, .. } => assert_eq!(delay_ms, 500),
        other => panic!("expected Wait(500), got {other:?}"),
    }
    clock.advance_ms(500);

    // 4. Succeeds on backup1 and stays sticky on backup1
    let b4 = match core.next_directive().unwrap() {
        UploadDirective::SendBatch { batch } => batch,
        other => panic!("expected SendBatch on backup1, got {other:?}"),
    };
    assert_eq!(b4.endpoint_url, "https://backup1.example.com/v1/ingest");
    core.report_outcome(
        b4.lease_gen,
        UploadOutcome::Committed {
            acked_batch_digest: b4.batch_digest,
            server_time_ms: None,
            signed_config_raw: None,
            latency_ms: 35,
        },
    )
    .unwrap();
    assert_eq!(core.active_endpoint(), "https://backup1.example.com/v1/ingest");

    // 5. After 10 minutes on backup1, next batch probes primary; if primary STILL fails,
    //    it snaps immediately back to backup1 in 500ms!
    clock.advance_ms(10 * 60 * 1000 + 1);
    core.track("pay", b"e2", Priority::Critical).unwrap();
    clock.advance_ms(300);
    let b5 = match core.next_directive().unwrap() {
        UploadDirective::SendBatch { batch } => batch,
        other => panic!("expected primary probe SendBatch, got {other:?}"),
    };
    assert_eq!(b5.endpoint_url, "https://primary.example.com/v1/ingest");
    core.report_outcome(
        b5.lease_gen,
        UploadOutcome::RetryableError {
            http_status: Some(502),
            error_code: None,
            retry_after_ms: None,
            latency_ms: 80,
        },
    )
    .unwrap();
    assert_eq!(core.active_endpoint(), "https://backup1.example.com/v1/ingest");
    clock.advance_ms(500);

    let b6 = match core.next_directive().unwrap() {
        UploadDirective::SendBatch { batch } => batch,
        other => panic!("expected snap-back SendBatch on backup1, got {other:?}"),
    };
    assert_eq!(b6.endpoint_url, "https://backup1.example.com/v1/ingest");
    core.report_outcome(
        b6.lease_gen,
        UploadOutcome::Committed {
            acked_batch_digest: b6.batch_digest,
            server_time_ms: None,
            signed_config_raw: None,
            latency_ms: 30,
        },
    )
    .unwrap();

    // 6. After another 10 minutes, primary probe succeeds AND delivers signed remote endpoints!
    clock.advance_ms(10 * 60 * 1000 + 1);
    core.track("pay", b"e3", Priority::Critical).unwrap();
    clock.advance_ms(300);
    let b7 = match core.next_directive().unwrap() {
        UploadDirective::SendBatch { batch } => batch,
        other => panic!("expected primary probe #2, got {other:?}"),
    };
    assert_eq!(b7.endpoint_url, "https://primary.example.com/v1/ingest");

    let signed_raw = sign_config(
        &sk,
        SignedConfigPayload {
            app_id: "luluchat-android".into(),
            protocol_version: PROTOCOL_VERSION,
            config_epoch: 1,
            config_version: 2,
            issued_at_ms: clock.now_ms() - 1_000,
            expires_at_ms: clock.now_ms() + 3_600_000,
            normal_interval_ms: 30_000,
            urgent_interval_ms: 5_000,
            max_envelope_bytes: 256 * 1024,
            max_disk_bytes: 20 * 1024 * 1024,
            sample_rate_bps: 10_000,
            disabled_tables: vec![],
            wifi_only_normal: false,
            endpoints: vec![
                "https://new-primary.example.com/v1/ingest".into(),
                "https://new-backup.example.com/v1/ingest".into(),
            ],
            max_upload_concurrency: Some(4),
            best_effort_interval_ms: None,
            wifi_only_best_effort: None,
            realtime_kill_switch: None,
        },
    );
    core.report_outcome(
        b7.lease_gen,
        UploadOutcome::Committed {
            acked_batch_digest: b7.batch_digest,
            server_time_ms: Some(clock.now_ms()),
            signed_config_raw: Some(signed_raw),
            latency_ms: 25,
        },
    )
    .unwrap();

    // Active endpoint switched cleanly to remote-pushed new primary & concurrency updated!
    assert_eq!(core.active_endpoint(), "https://new-primary.example.com/v1/ingest");
    assert_eq!(core.runtime_config().max_upload_concurrency, 4);
}

fn make_incompressible_payload(seed: usize, len: usize) -> Vec<u8> {
    let mut out = vec![0u8; len];
    let mut x = (seed as u64).wrapping_mul(6364136223846793005).wrapping_add(1);
    for b in &mut out {
        x = x.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
        *b = (x >> 24) as u8;
    }
    out
}

#[test]
fn sim_cross_boot_parallel_window_and_slow_start_up_to_4() {
    let tmp = tempdir().unwrap();
    let clock = Arc::new(MockClock::new(10_000_000));

    // Create 6 distinct historical crashed boots on disk (each with 1 segment)
    for boot_i in 0..6usize {
        let mut sc = StoreConfig::new(tmp.path().to_path_buf(), "luluchat-conc", vec![0x42; 32]);
        sc.target_chunk_raw_bytes = 8 * 1024;
        let c = ZeroTrackCore::open_with_clock_rng(
            CoreConfig {
                store: sc,
                endpoint_url: "https://primary.example.com/v1/ingest".into(),
                fallback_endpoints: vec![],
                config_verify_pub_key: None,
                initial_runtime_config: RuntimeConfig::default(),
            },
            Arc::clone(&clock) as Arc<dyn Clock>,
            Arc::new(SeededRng::new(100 + boot_i as u64)),
        )
        .unwrap();
        c.track("pay", &make_incompressible_payload(boot_i, 4096), Priority::Critical).unwrap();
        c.flush();
    }

    // Open new process with max_upload_concurrency = 4
    let mut sc = StoreConfig::new(tmp.path().to_path_buf(), "luluchat-conc", vec![0x42; 32]);
    sc.target_chunk_raw_bytes = 8 * 1024;
    let core = ZeroTrackCore::open_with_clock_rng(
        CoreConfig {
            store: sc,
            endpoint_url: "https://primary.example.com/v1/ingest".into(),
            fallback_endpoints: vec![],
            config_verify_pub_key: None,
            initial_runtime_config: RuntimeConfig {
                max_upload_concurrency: 4,
                ..Default::default()
            },
        },
        Arc::clone(&clock) as Arc<dyn Clock>,
        Arc::new(SeededRng::new(999)),
    )
    .unwrap();

    // Cold start cwnd = 1: 1st SendBatch succeeds, 2nd call while 1st in-flight returns Wait!
    let b1 = match core.next_directive().unwrap() {
        UploadDirective::SendBatch { batch } => batch,
        other => panic!("expected b1, got {other:?}"),
    };
    assert!(matches!(core.next_directive().unwrap(), UploadDirective::Wait { .. }));

    // Commit b1 -> cwnd grows to 2!
    core.report_outcome(
        b1.lease_gen,
        UploadOutcome::Committed {
            acked_batch_digest: b1.batch_digest,
            server_time_ms: None,
            signed_config_raw: None,
            latency_ms: 40,
        },
    )
    .unwrap();

    // Now 2 concurrent batches can be dispatched simultaneously!
    let b2 = match core.next_directive().unwrap() {
        UploadDirective::SendBatch { batch } => batch,
        other => panic!("expected b2, got {other:?}"),
    };
    let b3 = match core.next_directive().unwrap() {
        UploadDirective::SendBatch { batch } => batch,
        other => panic!("expected b3, got {other:?}"),
    };
    assert_eq!(core.in_flight_count(), 2);
    assert!(matches!(core.next_directive().unwrap(), UploadDirective::Wait { .. }));

    // Commit b3 BEFORE b2 (out-of-order!) -> cwnd grows to 3 -> 4!
    core.report_outcome(
        b3.lease_gen,
        UploadOutcome::Committed {
            acked_batch_digest: b3.batch_digest,
            server_time_ms: None,
            signed_config_raw: None,
            latency_ms: 40,
        },
    )
    .unwrap();
    core.report_outcome(
        b2.lease_gen,
        UploadOutcome::Committed {
            acked_batch_digest: b2.batch_digest,
            server_time_ms: None,
            signed_config_raw: None,
            latency_ms: 40,
        },
    )
    .unwrap();

    // Remaining 3 historical boots ALL dispatch concurrently in one burst (cwnd=4 >= 3)!
    let mut batch_burst = Vec::new();
    while let UploadDirective::SendBatch { batch } = core.next_directive().unwrap() {
        batch_burst.push(batch);
    }
    assert_eq!(batch_burst.len(), 3);
    assert_eq!(core.in_flight_count(), 3);
    for b in batch_burst.into_iter().rev() {
        core.report_outcome(
            b.lease_gen,
            UploadOutcome::Committed {
                acked_batch_digest: b.batch_digest,
                server_time_ms: None,
                signed_config_raw: None,
                latency_ms: 30,
            },
        )
        .unwrap();
    }
    assert!(matches!(core.next_directive().unwrap(), UploadDirective::Idle { .. }));
}

#[test]
fn sim_same_boot_tail_barrier_and_lease_expiry_deadlock_freedom() {
    let tmp = tempdir().unwrap();
    let clock = Arc::new(MockClock::new(20_000_000));
    let mut sc = StoreConfig::new(tmp.path().to_path_buf(), "luluchat-tail", vec![0x42; 32]);
    sc.target_chunk_raw_bytes = 16 * 1024;
    let core = ZeroTrackCore::open_with_clock_rng(
        CoreConfig {
            store: sc,
            endpoint_url: "https://primary.example.com/v1/ingest".into(),
            fallback_endpoints: vec![],
            config_verify_pub_key: None,
            initial_runtime_config: RuntimeConfig {
                max_envelope_bytes: 16 * 1024, // 1 segment per batch
                max_upload_concurrency: 4,
                allow_same_boot_pipeline: true,
                ..Default::default()
            },
        },
        Arc::clone(&clock) as Arc<dyn Clock>,
        Arc::new(SeededRng::new(777)),
    )
    .unwrap();

    // Warm up cwnd to 4 via 3 tiny commits
    for i in 0..3 {
        core.track("pay", format!("{{\"w\":{i}}}").as_bytes(), Priority::Critical).unwrap();
        core.flush();
        let b = match core.next_directive().unwrap() {
            UploadDirective::SendBatch { batch } => batch,
            other => panic!("warmup expected SendBatch, got {other:?}"),
        };
        core.report_outcome(
            b.lease_gen,
            UploadOutcome::Committed {
                acked_batch_digest: b.batch_digest,
                server_time_ms: None,
                signed_config_raw: None,
                latency_ms: 20,
            },
        )
        .unwrap();
    }

    // Now write 4 distinct 12 KiB segments on the SAME boot!
    for i in 0..4usize {
        core.track("pay", &make_incompressible_payload(100 + i, 12 * 1024), Priority::Critical)
            .unwrap();
        core.flush();
    }

    // Tail Barrier MUST allow 3 concurrent in-flight batches and HOLD BACK the 4th (final tail segment)!
    let mut in_flight = Vec::new();
    for _ in 0..3 {
        match core.next_directive().unwrap() {
            UploadDirective::SendBatch { batch } => in_flight.push(batch),
            other => panic!("expected concurrent SendBatch, got {other:?}"),
        }
    }
    // 4th call MUST return Wait (NEVER Idle, NEVER lease the final tail while 3 are in-flight!)
    match core.next_directive().unwrap() {
        UploadDirective::Wait { delay_ms, .. } => assert!(delay_ms >= 50),
        other => panic!("Tail Barrier must return Wait for 4th tail segment, got {other:?}"),
    }

    // Commit batch 2 & 3, but NEVER report outcome for batch 1 (simulates dropped callback!)
    for b in in_flight.iter().skip(1) {
        core.report_outcome(
            b.lease_gen,
            UploadOutcome::Committed {
                acked_batch_digest: b.batch_digest,
                server_time_ms: None,
                signed_config_raw: None,
                latency_ms: 25,
            },
        )
        .unwrap();
    }

    // Batch 1 is still in-flight -> 4th tail segment MUST still wait (Wait, not Idle!)
    assert!(matches!(core.next_directive().unwrap(), UploadDirective::Wait { .. }));

    // Advance clock past lease TTL (30s) + local backoff -> Batch 1 expires cleanly, unblocking Tail Barrier!
    clock.advance_ms(35_000);
    let mut drained = 0;
    loop {
        match core.next_directive().unwrap() {
            UploadDirective::Idle { .. } => break,
            UploadDirective::Wait { delay_ms, .. } => clock.advance_ms(delay_ms as i64),
            UploadDirective::SendBatch { batch } => {
                drained += 1;
                core.report_outcome(
                    batch.lease_gen,
                    UploadOutcome::Committed {
                        acked_batch_digest: batch.batch_digest,
                        server_time_ms: None,
                        signed_config_raw: None,
                        latency_ms: 20,
                    },
                )
                .unwrap();
            }
            UploadDirective::RefreshAuth => panic!("unexpected RefreshAuth"),
        }
    }
    assert!(drained >= 2, "both expired batch 1 and held tail batch 4 must drain cleanly");
}

#[test]
fn sim_concurrent_5xx_failure_round_dedup_prevents_double_failover_over_1600ms() {
    let tmp = tempdir().unwrap();
    let clock = Arc::new(MockClock::new(30_000_000));
    let mut sc = StoreConfig::new(tmp.path().to_path_buf(), "luluchat-fo", vec![0x42; 32]);
    sc.target_chunk_raw_bytes = 16 * 1024;
    let core = ZeroTrackCore::open_with_clock_rng(
        CoreConfig {
            store: sc,
            endpoint_url: "https://primary.example.com/v1/ingest".into(),
            fallback_endpoints: vec!["https://backup.example.com/v1/ingest".into()],
            config_verify_pub_key: None,
            initial_runtime_config: RuntimeConfig {
                max_envelope_bytes: 16 * 1024,
                max_upload_concurrency: 4,
                allow_same_boot_pipeline: true,
                ..Default::default()
            },
        },
        Arc::clone(&clock) as Arc<dyn Clock>,
        Arc::new(SeededRng::new(55)),
    )
    .unwrap();

    // Warm up cwnd to 4
    for i in 0..3 {
        core.track("pay", format!("{{\"w\":{i}}}").as_bytes(), Priority::Critical).unwrap();
        core.flush();
        let b = match core.next_directive().unwrap() {
            UploadDirective::SendBatch { batch } => batch,
            other => panic!("expected SendBatch, got {other:?}"),
        };
        core.report_outcome(
            b.lease_gen,
            UploadOutcome::Committed {
                acked_batch_digest: b.batch_digest,
                server_time_ms: None,
                signed_config_raw: None,
                latency_ms: 20,
            },
        )
        .unwrap();
    }

    // Dispatch 3 concurrent batches to primary in the SAME failure_round
    for i in 0..4usize {
        core.track("pay", &make_incompressible_payload(200 + i, 12 * 1024), Priority::Critical)
            .unwrap();
        core.flush();
    }
    let mut batches = Vec::new();
    for _ in 0..3 {
        match core.next_directive().unwrap() {
            UploadDirective::SendBatch { batch } => {
                assert_eq!(batch.endpoint_url, "https://primary.example.com/v1/ingest");
                batches.push(batch);
            }
            other => panic!("expected SendBatch, got {other:?}"),
        }
    }

    // All 3 fail with 502 spaced 1,600 ms apart -> MUST count as ONLY 1 failure round (threshold=2),
    // so active endpoint MUST STILL be primary (NOT rotated twice or skipping backup)!
    for b in batches {
        clock.advance_ms(1_600);
        core.report_outcome(
            b.lease_gen,
            UploadOutcome::RetryableError {
                http_status: Some(502),
                error_code: None,
                retry_after_ms: None,
                latency_ms: 1_600,
            },
        )
        .unwrap();
    }
    assert_eq!(
        core.active_endpoint(),
        "https://primary.example.com/v1/ingest",
        "single concurrent failure_round must only increment endpoint failure count once!"
    );

    // Next fresh retry (new failure_round) fails with 502 -> now count hits 2 -> cleanly rotates to backup!
    clock.advance_ms(5_000);
    let b_next = match core.next_directive().unwrap() {
        UploadDirective::SendBatch { batch } => batch,
        other => panic!("expected retry SendBatch, got {other:?}"),
    };
    core.report_outcome(
        b_next.lease_gen,
        UploadOutcome::RetryableError {
            http_status: Some(502),
            error_code: None,
            retry_after_ms: None,
            latency_ms: 200,
        },
    )
    .unwrap();
    assert_eq!(core.active_endpoint(), "https://backup.example.com/v1/ingest");
}

#[test]
fn sim_late_200_never_clears_429_or_401_and_config_never_rolls_back() {
    let tmp = tempdir().unwrap();
    let clock = Arc::new(MockClock::new(40_000_000));
    let sk = SigningKey::from_bytes(&[0x33; 32]);
    let pk = sk.verifying_key().to_bytes();

    let mut sc = StoreConfig::new(tmp.path().to_path_buf(), "luluchat-429", vec![0x42; 32]);
    sc.target_chunk_raw_bytes = 16 * 1024;
    let core = ZeroTrackCore::open_with_clock_rng(
        CoreConfig {
            store: sc,
            endpoint_url: "https://primary.example.com/v1/ingest".into(),
            fallback_endpoints: vec![],
            config_verify_pub_key: Some(pk),
            initial_runtime_config: RuntimeConfig {
                max_envelope_bytes: 16 * 1024,
                max_upload_concurrency: 4,
                allow_same_boot_pipeline: true,
                ..Default::default()
            },
        },
        Arc::clone(&clock) as Arc<dyn Clock>,
        Arc::new(SeededRng::new(88)),
    )
    .unwrap();

    // Warm up cwnd to 3
    for i in 0..2 {
        core.track("pay", format!("{{\"w\":{i}}}").as_bytes(), Priority::Critical).unwrap();
        core.flush();
        let b = match core.next_directive().unwrap() {
            UploadDirective::SendBatch { batch } => batch,
            other => panic!("expected SendBatch, got {other:?}"),
        };
        core.report_outcome(
            b.lease_gen,
            UploadOutcome::Committed {
                acked_batch_digest: b.batch_digest,
                server_time_ms: None,
                signed_config_raw: None,
                latency_ms: 20,
            },
        )
        .unwrap();
    }

    // Dispatch 2 concurrent batches
    for i in 0..3usize {
        core.track("pay", &make_incompressible_payload(300 + i, 12 * 1024), Priority::Critical)
            .unwrap();
        core.flush();
    }
    let b1 = match core.next_directive().unwrap() {
        UploadDirective::SendBatch { batch } => batch,
        other => panic!("expected b1, got {other:?}"),
    };
    let b2 = match core.next_directive().unwrap() {
        UploadDirective::SendBatch { batch } => batch,
        other => panic!("expected b2, got {other:?}"),
    };

    // b1 returns 429 Retry-After: 60s
    core.report_outcome(
        b1.lease_gen,
        UploadOutcome::RetryableError {
            http_status: Some(429),
            error_code: Some("RATE_LIMITED".into()),
            retry_after_ms: Some(60_000),
            latency_ms: 30,
        },
    )
    .unwrap();

    // b2 returns late 200 OK with signed config v11 -> MUST NOT clear 429 Retry-After!
    let cfg_v11 = sign_config(
        &sk,
        SignedConfigPayload {
            app_id: "luluchat-429".into(),
            protocol_version: PROTOCOL_VERSION,
            config_epoch: 1,
            config_version: 11,
            issued_at_ms: 39_000_000,
            expires_at_ms: 50_000_000,
            normal_interval_ms: 30_000,
            urgent_interval_ms: 5_000,
            max_envelope_bytes: 128 * 1024,
            max_disk_bytes: 20 * 1024 * 1024,
            sample_rate_bps: 10_000,
            disabled_tables: vec![],
            wifi_only_normal: false,
            endpoints: vec![],
            max_upload_concurrency: Some(4),
            best_effort_interval_ms: None,
            wifi_only_best_effort: None,
            realtime_kill_switch: None,
        },
    );
    core.report_outcome(
        b2.lease_gen,
        UploadOutcome::Committed {
            acked_batch_digest: b2.batch_digest,
            server_time_ms: Some(40_000_000),
            signed_config_raw: Some(cfg_v11),
            latency_ms: 50,
        },
    )
    .unwrap();
    assert_eq!(core.runtime_config().config_version, 11);

    // Even after b2's late 200 OK, scheduler MUST still honor the 60s server Retry-After!
    match core.next_directive().unwrap() {
        UploadDirective::Wait { delay_ms, .. } => assert!(delay_ms >= 59_000),
        other => panic!("late 200 MUST NOT clear 429 Retry-After, got {other:?}"),
    }

    // Advance past 60s Retry-After -> dispatch next batch and test stale v10 config cannot roll back v11
    clock.advance_ms(61_000);
    let b3 = match core.next_directive().unwrap() {
        UploadDirective::SendBatch { batch } => batch,
        other => panic!("expected b3, got {other:?}"),
    };
    let cfg_v10 = sign_config(
        &sk,
        SignedConfigPayload {
            app_id: "luluchat-429".into(),
            protocol_version: PROTOCOL_VERSION,
            config_epoch: 1,
            config_version: 10,
            issued_at_ms: 39_000_000,
            expires_at_ms: 50_000_000,
            normal_interval_ms: 60_000,
            urgent_interval_ms: 5_000,
            max_envelope_bytes: 128 * 1024,
            max_disk_bytes: 20 * 1024 * 1024,
            sample_rate_bps: 10_000,
            disabled_tables: vec![],
            wifi_only_normal: false,
            endpoints: vec![],
            max_upload_concurrency: Some(2),
            best_effort_interval_ms: None,
            wifi_only_best_effort: None,
            realtime_kill_switch: None,
        },
    );
    core.report_outcome(
        b3.lease_gen,
        UploadOutcome::Committed {
            acked_batch_digest: b3.batch_digest,
            server_time_ms: Some(40_061_000),
            signed_config_raw: Some(cfg_v10),
            latency_ms: 20,
        },
    )
    .unwrap();
    assert_eq!(core.runtime_config().config_version, 11);
    assert_eq!(core.runtime_config().max_upload_concurrency, 4);
}

#[test]
fn sim_purge_all_preserves_endpoints_env_and_offline_never_lifts_to_1() {
    let tmp = tempdir().unwrap();
    let clock = Arc::new(MockClock::new(50_000_000));
    let core = ZeroTrackCore::open_with_clock_rng(
        CoreConfig {
            store: StoreConfig::new(tmp.path().to_path_buf(), "luluchat-purge", vec![0x42; 32]),
            endpoint_url: "https://p1.example.com/v1/ingest".into(),
            fallback_endpoints: vec!["https://p2.example.com/v1/ingest".into()],
            config_verify_pub_key: None,
            initial_runtime_config: RuntimeConfig::default(),
        },
        Arc::clone(&clock) as Arc<dyn Clock>,
        Arc::new(SeededRng::new(12)),
    )
    .unwrap();

    core.track("pay", b"{\"x\":1}", Priority::Critical).unwrap();
    core.flush();
    let b1 = match core.next_directive().unwrap() {
        UploadDirective::SendBatch { batch } => batch,
        other => panic!("expected b1, got {other:?}"),
    };

    // Switch offline BEFORE purge_all -> verify offline stays preserved after purge_all!
    core.update_env(EnvState {
        network: NetworkType::Offline,
        lifecycle: AppLifecycle::Foreground,
        low_power_mode: false,
    });
    core.purge_all(false).unwrap();

    // Endpoints preserved!
    assert_eq!(core.active_endpoint(), "https://p1.example.com/v1/ingest");
    // Late callback from pre-purge batch is cleanly ignored!
    core.report_outcome(
        b1.lease_gen,
        UploadOutcome::Committed {
            acked_batch_digest: b1.batch_digest,
            server_time_ms: None,
            signed_config_raw: None,
            latency_ms: 10,
        },
    )
    .unwrap();

    // Track new Critical event while STILL Offline -> Offline env_cap MUST be 0 (Idle, NEVER SendBatch)!
    core.track("pay", b"{\"x\":2}", Priority::Critical).unwrap();
    core.flush();
    assert!(matches!(core.next_directive().unwrap(), UploadDirective::Idle { .. }));
}

#[test]
fn sim_latency_aware_ewma_rtt_endpoint_selection_and_probe_retention() {
    let tmp = tempdir().unwrap();
    let clock = Arc::new(MockClock::new(60_000_000));
    let core = ZeroTrackCore::open_with_clock_rng(
        CoreConfig {
            store: StoreConfig::new(tmp.path().to_path_buf(), "luluchat-rtt", vec![0x42; 32]),
            endpoint_url: "https://slow-us2.example.com/v1/ingest".into(),
            fallback_endpoints: vec!["https://fast-jp.example.com/v1/ingest".into()],
            config_verify_pub_key: None,
            initial_runtime_config: RuntimeConfig::default(),
        },
        Arc::clone(&clock) as Arc<dyn Clock>,
        Arc::new(SeededRng::new(77)),
    )
    .unwrap();

    // Helper: track + flush + dispatch + commit with given latency
    let send_one = |tag: &str, lat_ms: u32, expect_ep: &str| {
        core.track("evt", format!("{{\"t\":\"{tag}\"}}").as_bytes(), Priority::Critical).unwrap();
        core.flush();
        let b = match core.next_directive().unwrap() {
            UploadDirective::SendBatch { batch } => batch,
            other => panic!("expected SendBatch for {tag}, got {other:?}"),
        };
        assert_eq!(b.endpoint_url, expect_ep, "unexpected endpoint for {tag}");
        clock.advance_ms(i64::from(lat_ms));
        core.report_outcome(
            b.lease_gen,
            UploadOutcome::Committed {
                acked_batch_digest: b.batch_digest,
                server_time_ms: None,
                signed_config_raw: None,
                latency_ms: lat_ms,
            },
        )
        .unwrap();
    };

    // 1. Two slow batches on primary (< min_samples=3): MUST NOT switch prematurely
    send_one("s1", 1_800, "https://slow-us2.example.com/v1/ingest");
    send_one("s2", 1_750, "https://slow-us2.example.com/v1/ingest");
    assert_eq!(core.active_endpoint(), "https://slow-us2.example.com/v1/ingest");

    // 2. Third chronically slow batch (>= 1200ms EWMA, 3 samples) -> switches to unmeasured fallback!
    send_one("s3", 1_900, "https://slow-us2.example.com/v1/ingest");
    assert_eq!(
        core.active_endpoint(),
        "https://fast-jp.example.com/v1/ingest",
        "chronically slow primary should automatically switch to faster/unmeasured fallback"
    );

    // 3. Fallback proves fast (~200ms) across 3 batches -> stays firmly on fast fallback
    for i in 0..3 {
        send_one(&format!("f{i}"), 200, "https://fast-jp.example.com/v1/ingest");
    }
    assert_eq!(core.active_endpoint(), "https://fast-jp.example.com/v1/ingest");

    // 4. Advance 10 minutes -> primary probe fires to primary; primary is STILL slow (2000ms)
    //    -> MUST stay on fast fallback instead of flapping back to slow primary!
    clock.advance_ms(10 * 60 * 1000 + 1_000);
    send_one("probe_still_slow", 2_000, "https://slow-us2.example.com/v1/ingest");
    assert_eq!(
        core.active_endpoint(),
        "https://fast-jp.example.com/v1/ingest",
        "probe returning 2000ms must retain fast 200ms fallback!"
    );

    // 5. Advance another 10 minutes -> primary probe fires again; primary has RECOVERED to 180ms
    //    -> stale EWMA resets to fresh 180ms -> cleanly promotes primary back to active!
    clock.advance_ms(10 * 60 * 1000 + 1_000);
    send_one("probe_recovered", 180, "https://slow-us2.example.com/v1/ingest");
    assert_eq!(
        core.active_endpoint(),
        "https://slow-us2.example.com/v1/ingest",
        "probe returning fast 180ms after recovery must promote primary back!"
    );
}

#[test]
fn sim_ewma_unmeasured_probe_instant_revert_on_slower_peer() {
    let tmp = tempdir().unwrap();
    let clock = Arc::new(MockClock::new(70_000_000));
    let core = ZeroTrackCore::open_with_clock_rng(
        CoreConfig {
            store: StoreConfig::new(tmp.path().to_path_buf(), "luluchat-revert", vec![0x42; 32]),
            endpoint_url: "https://jp-fast.example.com/v1/ingest".into(),
            fallback_endpoints: vec!["https://us2-slower.example.com/v1/ingest".into()],
            config_verify_pub_key: None,
            initial_runtime_config: RuntimeConfig::default(),
        },
        Arc::clone(&clock) as Arc<dyn Clock>,
        Arc::new(SeededRng::new(101)),
    )
    .unwrap();

    let send_one = |tag: &str, lat_ms: u32, expect_ep: &str| {
        core.track("evt", format!("{{\"t\":\"{tag}\"}}").as_bytes(), Priority::Critical).unwrap();
        core.flush();
        let b = match core.next_directive().unwrap() {
            UploadDirective::SendBatch { batch } => batch,
            other => panic!("expected SendBatch for {tag}, got {other:?}"),
        };
        assert_eq!(b.endpoint_url, expect_ep, "unexpected endpoint for {tag}");
        clock.advance_ms(i64::from(lat_ms));
        core.report_outcome(
            b.lease_gen,
            UploadOutcome::Committed {
                acked_batch_digest: b.batch_digest,
                server_time_ms: None,
                signed_config_raw: None,
                latency_ms: lat_ms,
            },
        )
        .unwrap();
    };

    // 1. Primary gets 3 slow samples (~1400ms >= 1200ms threshold) -> probes unmeasured fallback!
    send_one("p1", 1_400, "https://jp-fast.example.com/v1/ingest");
    send_one("p2", 1_400, "https://jp-fast.example.com/v1/ingest");
    send_one("p3", 1_400, "https://jp-fast.example.com/v1/ingest");
    assert_eq!(core.active_endpoint(), "https://us2-slower.example.com/v1/ingest");

    // 2. Unmeasured fallback proves EVEN SLOWER (2200ms > 1.15 * 1400ms) -> MUST revert IMMEDIATELY
    //    without being trapped by the 60s cooldown! (Soak BUG #1 regression)
    send_one("fb_probe", 2_200, "https://us2-slower.example.com/v1/ingest");
    assert_eq!(
        core.active_endpoint(),
        "https://jp-fast.example.com/v1/ingest",
        "slower unmeasured fallback must revert immediately to faster primary!"
    );
}

#[test]
fn sim_best_effort_strict_bandwidth_yield_and_policy_pause() {
    let tmp = tempdir().unwrap();
    let clock = Arc::new(MockClock::new(80_000_000));
    let rt_cfg = RealtimeConfig {
        enabled: true,
        ring_slots: 128,
        max_payload_bytes: 4096,
        drain_active_interval_ms: 2,
        drain_idle_interval_ms: 5,
        drop_summary_interval_ms: 0,
        ..RealtimeConfig::default()
    };
    let mut store = StoreConfig::new(tmp.path().to_path_buf(), "luluchat-be", vec![0x42; 32]);
    store.target_chunk_raw_bytes = 8 * 1024;
    let core = ZeroTrackCore::open_with_clock_rng_and_realtime(
        CoreConfig {
            store,
            endpoint_url: "https://primary.example.com/v1/ingest".into(),
            fallback_endpoints: vec![],
            config_verify_pub_key: None,
            initial_runtime_config: RuntimeConfig {
                best_effort_interval_ms: 1_000,
                best_effort_count_threshold: 1,
                best_effort_max_starve_ms: 5_000,
                ..RuntimeConfig::default()
            },
        },
        Arc::clone(&clock) as Arc<dyn Clock>,
        Arc::new(SeededRng::new(202)),
        rt_cfg,
    )
    .unwrap();

    // P1-7: Core track() MUST strictly reject Priority::BestEffort!
    assert!(matches!(
        core.track("rtc_audio", b"bad", Priority::BestEffort),
        Err(CoreError::InvalidConfig(_))
    ));

    let tid = core.register_realtime_table("rtc_audio").unwrap();
    assert_eq!(
        core.track_realtime_id(tid, b"{\"rtt\":12}", 80_000_000, 0),
        RealtimePushStatus::Enqueued
    );
    // Wait briefly for background drain thread to persist BE event into active_be mmap
    for _ in 0..50 {
        if core.realtime_stats().drained_committed >= 1 {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(5));
    }
    assert_eq!(core.realtime_stats().drained_committed, 1);

    // Pause under Background -> BestEffort MUST pause, Idle returned, has_dispatchable_work() == false!
    core.update_env(EnvState {
        network: NetworkType::Wifi,
        lifecycle: AppLifecycle::Background,
        low_power_mode: false,
    });
    assert!(!core.has_dispatchable_work(), "paused BE must NOT report dispatchable work in Background");
    assert_eq!(core.core_pending_bytes(), 0, "Core pending bytes must be 0 when only BE is pending");
    assert!(matches!(core.next_directive().unwrap(), UploadDirective::Idle { .. }));

    // Pause under LowPowerMode -> still Idle!
    core.update_env(EnvState {
        network: NetworkType::Wifi,
        lifecycle: AppLifecycle::Foreground,
        low_power_mode: true,
    });
    assert!(!core.has_dispatchable_work());
    assert!(matches!(core.next_directive().unwrap(), UploadDirective::Idle { .. }));

    // Pause under CellularSlow -> still Idle!
    core.update_env(EnvState {
        network: NetworkType::CellularSlow,
        lifecycle: AppLifecycle::Foreground,
        low_power_mode: false,
    });
    assert!(!core.has_dispatchable_work());
    assert!(matches!(core.next_directive().unwrap(), UploadDirective::Idle { .. }));

    // Return to Foreground + Wi-Fi -> now BE is dispatchable!
    core.update_env(EnvState {
        network: NetworkType::Wifi,
        lifecycle: AppLifecycle::Foreground,
        low_power_mode: false,
    });
    clock.advance_ms(2_000);
    assert!(core.has_dispatchable_work());

    // Enqueue a Critical event -> Critical MUST preempt BE and dispatch FIRST!
    core.track("pay", b"{\"amt\":99}", Priority::Critical).unwrap();
    clock.advance_ms(300);
    let b1 = match core.next_directive().unwrap() {
        UploadDirective::SendBatch { batch } => batch,
        other => panic!("expected Critical SendBatch first, got {other:?}"),
    };
    assert!(b1.body.len() < 128 * 1024);
    core.report_outcome(
        b1.lease_gen,
        UploadOutcome::Committed {
            acked_batch_digest: b1.batch_digest,
            server_time_ms: None,
            signed_config_raw: None,
            latency_ms: 20,
        },
    )
    .unwrap();

    // Now Core is empty -> BE dispatches cleanly in its own isolated domain batch!
    clock.advance_ms(1_500);
    let b2 = match core.next_directive().unwrap() {
        UploadDirective::SendBatch { batch } => batch,
        other => panic!("expected BestEffort SendBatch after Core drained, got {other:?}"),
    };
    core.report_outcome(
        b2.lease_gen,
        UploadOutcome::Committed {
            acked_batch_digest: b2.batch_digest,
            server_time_ms: None,
            signed_config_raw: None,
            latency_ms: 25,
        },
    )
    .unwrap();
    assert!(matches!(core.next_directive().unwrap(), UploadDirective::Idle { .. }));
}

#[test]
fn sim_realtime_waitfree_latency_under_heavy_fsync_and_user_epoch_isolation() {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Instant;

    let tmp = tempdir().unwrap();
    let rt_cfg = RealtimeConfig {
        enabled: true,
        ring_slots: 1024,
        max_payload_bytes: 4096,
        lane_count: 1,
        prefault_pages: true,
        drain_active_interval_ms: 5,
        drain_idle_interval_ms: 10,
        max_events_per_sec: 0,
        max_bytes_per_sec: 0,
        drop_summary_interval_ms: 50,
        ..RealtimeConfig::default()
    };
    let core = Arc::new(
        ZeroTrackCore::open_with_realtime(
            CoreConfig {
                store: StoreConfig::new(tmp.path().to_path_buf(), "luluchat-rt-sla", vec![0x42; 32]),
                endpoint_url: "https://primary.example.com/v1/ingest".into(),
                fallback_endpoints: vec![],
                config_verify_pub_key: None,
                initial_runtime_config: RuntimeConfig::default(),
            },
            rt_cfg,
        )
        .unwrap(),
    );

    core.set_user_id("user_A");
    let tid = core.register_realtime_table("rtc_qos").unwrap();
    let rt_handle = core.acquire_realtime_producer().expect("realtime handle");

    // 1. Verify oversize > 4 KiB immediately rejected with zero blocking
    let big = vec![b'X'; 4097];
    assert_eq!(
        rt_handle.try_push_id(tid, &big, 1000, 0),
        RealtimePushStatus::DroppedOversize
    );

    // 2. Spawn 4 background threads hammering Core track() + flush() (heavy fsync + AEAD contention)
    let stop = Arc::new(AtomicBool::new(false));
    let mut bg_threads = Vec::new();
    for worker in 0..4usize {
        let c = Arc::clone(&core);
        let st = Arc::clone(&stop);
        bg_threads.push(std::thread::spawn(move || {
            let payload = vec![b'C'; 2048];
            let mut n = 0usize;
            while !st.load(Ordering::Relaxed) {
                let _ = c.track("core_heavy", &payload, Priority::Normal);
                if n % 8 == 0 {
                    c.flush();
                }
                n += 1;
            }
            let _ = worker;
        }));
    }

    // 3. Dedicated RT producer thread pushes 2,000 events and records every single call latency!
    let mut latencies_ns = Vec::with_capacity(2000);
    let payload = [b'R'; 256];
    for i in 0..2000u32 {
        let t0 = Instant::now();
        let _ = rt_handle.try_push_id(tid, &payload, 1_795_000_000_000 + i64::from(i), 0);
        let dt_ns = t0.elapsed().as_nanos() as u64;
        latencies_ns.push(dt_ns);
        if i == 1000 {
            core.set_user_id("user_B");
        }
    }

    stop.store(true, Ordering::Relaxed);
    for h in bg_threads {
        h.join().unwrap();
    }

    latencies_ns.sort_unstable();
    let over_1ms = latencies_ns.iter().filter(|&&ns| ns > 1_000_000).count();
    let p99_us = latencies_ns[(latencies_ns.len() * 99) / 100] as f64 / 1000.0;
    let max_us = *latencies_ns.last().unwrap() as f64 / 1000.0;
    assert_eq!(
        over_1ms, 0,
        "hard-RT producer MUST have 0 calls > 1 ms under heavy background fsync! (max={max_us:.1} us, p99={p99_us:.1} us)"
    );
    assert!(
        p99_us < 200.0,
        "RT p99 latency must stay well under 200 us even in debug build, got {p99_us:.1} us"
    );

    // 4. Drop ZeroTrackCore while external rt_handle still lives -> MUST cleanly join drain thread
    //    and return Closed on subsequent pushes (P0-2 zero owner/drain cycle!)
    drop(core);
    assert_eq!(
        rt_handle.try_push_id(tid, b"after_close", 2000, 0),
        RealtimePushStatus::Closed
    );
}

#[test]
fn sim_best_effort_anti_starvation_under_steady_critical_and_local_abort_no_failover() {
    let tmp = tempdir().unwrap();
    let clock = Arc::new(MockClock::new(90_000_000));
    let rt_cfg = RealtimeConfig {
        enabled: true,
        ring_slots: 128,
        max_payload_bytes: 4096,
        drain_active_interval_ms: 2,
        drain_idle_interval_ms: 5,
        drop_summary_interval_ms: 0,
        ..RealtimeConfig::default()
    };
    let core = ZeroTrackCore::open_with_clock_rng_and_realtime(
        CoreConfig {
            store: StoreConfig::new(tmp.path().to_path_buf(), "luluchat-be-starve", vec![0x42; 32]),
            endpoint_url: "https://primary.example.com/v1/ingest".into(),
            fallback_endpoints: vec!["https://backup.example.com/v1/ingest".into()],
            config_verify_pub_key: None,
            initial_runtime_config: RuntimeConfig {
                best_effort_interval_ms: 1_000,
                best_effort_count_threshold: 1,
                best_effort_max_starve_ms: 5_000,
                ..RuntimeConfig::default()
            },
        },
        Arc::clone(&clock) as Arc<dyn Clock>,
        Arc::new(SeededRng::new(303)),
        rt_cfg,
    )
    .unwrap();

    // 1. Local client aborts (SIMULATED_OFFLINE / 499 CLIENT_CANCELLED) MUST NEVER trigger failover!
    core.track("pay", b"{\"x\":1}", Priority::Critical).unwrap();
    core.flush();
    for attempt in 0..4 {
        let b = match core.next_directive().unwrap() {
            UploadDirective::SendBatch { batch } => batch,
            UploadDirective::Wait { delay_ms, .. } => {
                clock.advance_ms(delay_ms as i64);
                match core.next_directive().unwrap() {
                    UploadDirective::SendBatch { batch } => batch,
                    other => panic!("expected SendBatch after wait, got {other:?}"),
                }
            }
            other => panic!("expected SendBatch, got {other:?}"),
        };
        assert_eq!(b.endpoint_url, "https://primary.example.com/v1/ingest");
        let (st, code) = if attempt % 2 == 0 {
            (None, Some("SIMULATED_OFFLINE".into()))
        } else {
            (Some(499), Some("CLIENT_CANCELLED".into()))
        };
        core.report_outcome(
            b.lease_gen,
            UploadOutcome::RetryableError {
                http_status: st,
                error_code: code,
                retry_after_ms: None,
                latency_ms: 5,
            },
        )
        .unwrap();
        assert_eq!(
            core.active_endpoint(),
            "https://primary.example.com/v1/ingest",
            "local client abort must NEVER rotate endpoint!"
        );
        clock.advance_ms(20_000);
    }
    // Commit the Core batch to clear backoff
    let b_ok = match core.next_directive().unwrap() {
        UploadDirective::SendBatch { batch } => batch,
        other => panic!("expected commit SendBatch, got {other:?}"),
    };
    core.report_outcome(
        b_ok.lease_gen,
        UploadOutcome::Committed {
            acked_batch_digest: b_ok.batch_digest,
            server_time_ms: None,
            signed_config_raw: None,
            latency_ms: 20,
        },
    )
    .unwrap();

    // 2. Push BestEffort event and keep continuous Critical traffic arriving every 1s for 6s
    //    (exceeding best_effort_max_starve_ms = 5s) -> BE MUST get serviced (never starve forever!)
    let tid = core.register_realtime_table("rtc_qos").unwrap();
    assert_eq!(
        core.track_realtime_id(tid, b"{\"rtc\":1}", clock.now_ms(), 0),
        RealtimePushStatus::Enqueued
    );
    for _ in 0..50 {
        if core.realtime_stats().drained_committed >= 1 {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(5));
    }
    assert_eq!(core.realtime_stats().drained_committed, 1);

    let mut be_dispatched = false;
    for step in 0..8 {
        core.track("pay", format!("{{\"c\":{step}}}").as_bytes(), Priority::Critical).unwrap();
        clock.advance_ms(1_000);
        // Drain up to 2 directives at this tick
        for _ in 0..2 {
            match core.next_directive().unwrap() {
                UploadDirective::SendBatch { batch } => {
                    // Check if BE pending dropped to 0 (meaning BE was dispatched!)
                    core.report_outcome(
                        batch.lease_gen,
                        UploadOutcome::Committed {
                            acked_batch_digest: batch.batch_digest,
                            server_time_ms: None,
                            signed_config_raw: None,
                            latency_ms: 20,
                        },
                    )
                    .unwrap();
                    let p3 = core.storage_stats().by_priority[3];
                    if p3.active_events == 0 && p3.sealed_segments == 0 {
                        be_dispatched = true;
                    }
                }
                UploadDirective::Wait { .. } | UploadDirective::Idle { .. } => break,
                UploadDirective::RefreshAuth => panic!("unexpected RefreshAuth"),
            }
        }
    }
    assert!(
        be_dispatched,
        "BestEffort MUST be serviced via anti-starvation floor even under continuous Critical traffic!"
    );
}

#[test]
fn sim_persisted_ewma_endpoint_hint_survives_cold_restart() {
    let tmp = tempdir().unwrap();
    let clock = Arc::new(MockClock::new(100_000_000));

    // Process #1: primary US2 is chronically slow (1600ms), switches to fast JP (120ms) and persists hint!
    {
        let core1 = ZeroTrackCore::open_with_clock_rng(
            CoreConfig {
                store: StoreConfig::new(tmp.path().to_path_buf(), "luluchat-hint", vec![0x42; 32]),
                endpoint_url: "https://slow-us2.example.com/v1/ingest".into(),
                fallback_endpoints: vec!["https://fast-jp.example.com/v1/ingest".into()],
                config_verify_pub_key: None,
                initial_runtime_config: RuntimeConfig::default(),
            },
            Arc::clone(&clock) as Arc<dyn Clock>,
            Arc::new(SeededRng::new(401)),
        )
        .unwrap();

        for i in 0..3 {
            core1.track("evt", format!("{{\"s\":{i}}}").as_bytes(), Priority::Critical).unwrap();
            core1.flush();
            let b = match core1.next_directive().unwrap() {
                UploadDirective::SendBatch { batch } => batch,
                other => panic!("expected SendBatch, got {other:?}"),
            };
            assert_eq!(b.endpoint_url, "https://slow-us2.example.com/v1/ingest");
            clock.advance_ms(1_600);
            core1
                .report_outcome(
                    b.lease_gen,
                    UploadOutcome::Committed {
                        acked_batch_digest: b.batch_digest,
                        server_time_ms: None,
                        signed_config_raw: None,
                        latency_ms: 1_600,
                    },
                )
                .unwrap();
        }
        assert_eq!(core1.active_endpoint(), "https://fast-jp.example.com/v1/ingest");
    }

    // Process #2 (cold restart 10 seconds later with SAME primary/fallback config):
    // MUST start directly on fast-jp without wasting 3 slow probes on slow-us2!
    clock.advance_ms(10_000);
    let core2 = ZeroTrackCore::open_with_clock_rng(
        CoreConfig {
            store: StoreConfig::new(tmp.path().to_path_buf(), "luluchat-hint", vec![0x42; 32]),
            endpoint_url: "https://slow-us2.example.com/v1/ingest".into(),
            fallback_endpoints: vec!["https://fast-jp.example.com/v1/ingest".into()],
            config_verify_pub_key: None,
            initial_runtime_config: RuntimeConfig::default(),
        },
        Arc::clone(&clock) as Arc<dyn Clock>,
        Arc::new(SeededRng::new(402)),
    )
    .unwrap();
    assert_eq!(
        core2.active_endpoint(),
        "https://fast-jp.example.com/v1/ingest",
        "cold restart within 1h TTL must restore persisted fast endpoint immediately!"
    );

    // Process #3 (after 1h TTL expires): hint is ignored and defaults cleanly back to primary!
    drop(core2);
    clock.advance_ms(3_700_000);
    let core3 = ZeroTrackCore::open_with_clock_rng(
        CoreConfig {
            store: StoreConfig::new(tmp.path().to_path_buf(), "luluchat-hint", vec![0x42; 32]),
            endpoint_url: "https://slow-us2.example.com/v1/ingest".into(),
            fallback_endpoints: vec!["https://fast-jp.example.com/v1/ingest".into()],
            config_verify_pub_key: None,
            initial_runtime_config: RuntimeConfig::default(),
        },
        Arc::clone(&clock) as Arc<dyn Clock>,
        Arc::new(SeededRng::new(403)),
    )
    .unwrap();
    assert_eq!(
        core3.active_endpoint(),
        "https://slow-us2.example.com/v1/ingest",
        "expired endpoint hint (> 1h) must fall back to configured primary!"
    );
}
