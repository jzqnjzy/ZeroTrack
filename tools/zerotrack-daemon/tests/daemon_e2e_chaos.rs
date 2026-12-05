use std::collections::{BTreeSet, HashMap, HashSet};
use std::fs;
use std::io::{Read, Write};
use std::os::unix::net::UnixStream;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use parking_lot::Mutex;
use tempfile::TempDir;
use tokio::net::TcpListener;
use zerotrack_daemon::{
    generate_instance_id, ControlPlane, DaemonConfig, DaemonEngine, DaemonMetricsSnapshot,
    NonceAuditRecord, DAEMON_SEMVER,
};
use zerotrack_spool::{
    encode_frame_into, probe_daemon_ready, zerotrack_fmt, FrameInput, Priority, RealtimeConfig,
    SpoolConfig, ZeroTrackSpool,
};
use zt_ingest::server::{build_router, IngestServerConfig, IngestState};

async fn start_test_ingest(app_id: &str, device_key: Vec<u8>) -> (String, Arc<IngestState>) {
    let mut app_keys = HashMap::new();
    app_keys.insert((app_id.to_string(), 1u16), device_key);
    let state = IngestState::new(IngestServerConfig {
        app_keys,
        admin_token: "test-admin".into(),
        batch_flush_ms: 10,
        ..Default::default()
    });
    let app = build_router(Arc::clone(&state));
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (format!("http://{addr}/v1/ingest"), state)
}

#[tokio::test]
async fn e2e_multi_boot_restarts_nonce_uniqueness_and_exact_set_reconciliation() {
    let tmp = TempDir::new().expect("tmp");
    let app_id = "zerotrack-rtc-e2e";
    let key = vec![0x5Au8; 32];
    let (endpoint, ingest_state) = start_test_ingest(app_id, key.clone()).await;

    // Boot 1: Core + Wait-Free Realtime + Panic Hook
    let sp1 = ZeroTrackSpool::init(SpoolConfig {
        root_dir: tmp.path().to_path_buf(),
        service: "zero-rtc-server".into(),
        app_id: app_id.into(),
        process_tag: "sfu1".into(),
        default_endpoints: vec![endpoint.clone()],
        segment_max_bytes: 8 * 1024,
        seal_interval_ms: 30,
        realtime: RealtimeConfig {
            enabled: true,
            lane_count: 2,
            ring_slots_per_lane: 256,
            max_payload_bytes: 512,
            drain_interval_ms: 5,
            drop_summary_interval_ms: 0,
            ..Default::default()
        },
        ..Default::default()
    })
    .expect("init sp1");

    // Boot 2: Second concurrent service process on same host
    let sp2 = ZeroTrackSpool::init(SpoolConfig {
        root_dir: tmp.path().to_path_buf(),
        service: "order-svc".into(),
        app_id: app_id.into(),
        process_tag: "ord1".into(),
        default_endpoints: vec![endpoint.clone()],
        segment_max_bytes: 8 * 1024,
        seal_interval_ms: 30,
        ..Default::default()
    })
    .expect("init sp2");

    let boot1_id = sp1.boot_id();
    let boot2_id = sp2.boot_id();
    let rt_tid = sp1.register_table("rtc_qos").expect("reg");
    let rt = sp1.realtime_handle().expect("rt");

    // Phase 1 writes on both boots
    for i in 0..80u32 {
        zerotrack_fmt!(sp1, "room_join", "u_rtc", Priority::Normal, r#"{{"p":1,"i":{i}}}"#)
            .expect("sp1 track");
        let qos = format!(r#"{{"rtt":{}}}"#, 20 + i);
        let _ = rt.track_id(rt_tid, "u_rtc", qos.as_bytes(), 1_764_380_000_000, i as usize);
        zerotrack_fmt!(sp2, "order_ev", "u_ord", Priority::Urgent, r#"{{"ord":{i}}}"#)
            .expect("sp2 track");
    }
    sp1.flush().expect("flush1");
    sp2.flush().expect("flush2");

    let make_daemon = || {
        let mut app_keys = HashMap::new();
        app_keys.insert((app_id.to_string(), 1u16), key.clone());
        let cfg = DaemonConfig {
            root_dir: tmp.path().to_path_buf(),
            primary_endpoint: Some(endpoint.clone()),
            app_keys,
            default_device_key: key.clone(),
            enable_nonce_audit: true,
            ..Default::default()
        };
        let metrics = Arc::new(Mutex::new(DaemonMetricsSnapshot::default()));
        DaemonEngine::new(cfg, metrics).expect("daemon")
    };

    // Daemon Instance #1: ingests and uploads first wave, then CRASHES (dropped abruptly!)
    let mut all_nonces: Vec<NonceAuditRecord> = Vec::new();
    {
        let mut d1 = make_daemon();
        for _ in 0..6 {
            d1.tick_once().await.expect("d1 tick");
        }
        all_nonces.extend_from_slice(&d1.nonce_audit);
        assert!(!all_nonces.is_empty(), "d1 must have encrypted at least one chunk");
    } // Simulated Daemon #1 SIGKILL!

    // Phase 2 writes on the SAME STILL-LIVE boots after Daemon #1 crashed!
    for i in 80..150u32 {
        zerotrack_fmt!(sp1, "room_join", "u_rtc", Priority::Normal, r#"{{"p":2,"i":{i}}}"#)
            .expect("sp1 p2");
        zerotrack_fmt!(sp2, "order_ev", "u_ord", Priority::Critical, r#"{{"ord":{i}}}"#)
            .expect("sp2 p2");
    }
    // Simulate a Panic emergency write on Boot 1 before exit
    fs::write(
        sp1.boot_dir().join(".panic.emergency"),
        "{\"ts\":1764380001000,\"pid\":999,\"panic\":\"rtc_panic_trace\"}\n",
    )
    .expect("write panic");

    let rep1 = sp1.flush_and_close(Duration::from_secs(2));
    let rep2 = sp2.flush_and_close(Duration::from_secs(2));
    let sp1_dir = sp1.boot_dir().to_path_buf();
    let sp2_dir = sp2.boot_dir().to_path_buf();
    drop(sp1); // Releases writer.lock EX -> Boot 1 becomes orphan
    drop(sp2); // Releases writer.lock EX -> Boot 2 becomes orphan

    // Daemon Instance #2: recovers manifest from disk, burns old unused nonce block, encrypts wave 2!
    let mut total_reaped = 0u64;
    {
        let mut d2 = make_daemon();
        d2.tick_once().await.expect("d2 tick 1");
        total_reaped += d2.metrics_snapshot().orphan_boots_reaped;
        all_nonces.extend_from_slice(&d2.nonce_audit);
    } // Simulated Daemon #2 SIGKILL mid-drain!

    // Daemon Instance #3: finishes draining & reaping any remaining orphan boot directories!
    let mut d3 = make_daemon();
    for _ in 0..40 {
        let worked = d3.tick_once().await.expect("d3 tick");
        if !worked && d3.metrics_snapshot().active_boots == 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    total_reaped += d3.metrics_snapshot().orphan_boots_reaped;
    all_nonces.extend_from_slice(&d3.nonce_audit);

    // 1. P0-5 Cryptographic Proof: ZERO (boot_id, key_id, domain, counter) nonce reuse across 3 daemon lifetimes!
    let unique_nonces: HashSet<NonceAuditRecord> = all_nonces.iter().copied().collect();
    assert_eq!(
        all_nonces.len(),
        unique_nonces.len(),
        "CRITICAL: ChaCha20-Poly1305 nonce reused across daemon restarts!"
    );
    // Confirm counter jumped past first reserved block (>= 1024) on restart
    assert!(
        all_nonces.iter().any(|r| r.counter >= 1024),
        "expected restarted daemon to resume from persisted nonce_reserved_hi >= 1024"
    );

    // 2. P0-1 Orphan Reaping Proof: Both boot directories cleanly removed after 100% drain!
    assert!(!sp1_dir.exists(), "boot1 orphan dir should be reaped");
    assert!(!sp2_dir.exists(), "boot2 orphan dir should be reaped");
    assert_eq!(total_reaped, 2);

    // 3. Exact Set-Theoretic Reconciliation Proof: P=0, R∩D=∅, R∪D={1..=H} for BOTH boots!
    let mem = ingest_state.memory_sink();
    let all_events = mem.all_events();

    let b1_events: Vec<_> = all_events.iter().filter(|e| e.boot_id == boot1_id).collect();
    let b2_events: Vec<_> = all_events.iter().filter(|e| e.boot_id == boot2_id).collect();

    // Boot 1 had `rep1.last_event_seq` events + 1 imported `.panic.emergency` event!
    let expected_b1_h = rep1.last_event_seq + 1;
    let b1_seqs: BTreeSet<u64> = b1_events.iter().map(|e| e.event_seq).collect();
    assert_eq!(b1_seqs.len() as u64, expected_b1_h);
    assert_eq!(*b1_seqs.first().unwrap(), 1);
    assert_eq!(*b1_seqs.last().unwrap(), expected_b1_h);
    assert!(
        b1_events
            .iter()
            .any(|e| e.table_name == "_zt_panic_emergency"
                && String::from_utf8_lossy(&e.payload).contains("rtc_panic_trace")),
        "imported panic frame must arrive intact"
    );

    // Boot 2 had exact `rep2.last_event_seq` events (150)
    assert_eq!(rep2.last_event_seq, 150);
    let b2_seqs: BTreeSet<u64> = b2_events.iter().map(|e| e.event_seq).collect();
    assert_eq!(b2_seqs.len() as u64, 150);
    assert_eq!(*b2_seqs.first().unwrap(), 1);
    assert_eq!(*b2_seqs.last().unwrap(), 150);

    // Verify `v_user_upload_health` reports HEALTHY & unexplained_delta == 0 for both boots!
    let health = mem.query_user_health(app_id, None);
    assert_eq!(health.len(), 2);
    for row in health {
        assert_eq!(row.health_status, "HEALTHY", "row={row:?}");
        assert_eq!(row.unexplained_delta, 0, "row={row:?}");
        assert_eq!(row.client_pending_total, 0, "row={row:?}");
    }
}

#[tokio::test]
async fn e2e_orphan_truncated_active_tail_and_sealed_corruption_quarantine() {
    let tmp = TempDir::new().expect("tmp");
    let app_id = "zerotrack-corrupt-e2e";
    let key = vec![0x77u8; 32];
    let (endpoint, ingest_state) = start_test_ingest(app_id, key.clone()).await;

    let sp = ZeroTrackSpool::init(SpoolConfig {
        root_dir: tmp.path().to_path_buf(),
        service: "corrupt-svc".into(),
        app_id: app_id.into(),
        default_endpoints: vec![endpoint.clone()],
        ..Default::default()
    })
    .expect("init");
    let boot_dir = sp.boot_dir().to_path_buf();
    let boot_id = sp.boot_id();

    // Write 2 valid events normally (seq 1..=2)
    sp.track("ev", "u1", br#"{"n":1}"#, Priority::Normal).expect("t1");
    sp.track("ev", "u1", br#"{"n":2}"#, Priority::Normal).expect("t2");
    sp.flush_and_close(Duration::from_secs(2));
    drop(sp);

    // Inject an active unsealed `.zsp` with 1 valid frame (seq 3) + 10-byte truncated tail (simulating SIGKILL)
    let mut active_bytes = Vec::new();
    encode_frame_into(
        &mut active_bytes,
        &FrameInput {
            priority: Priority::Normal,
            flags: 0,
            event_seq: 3,
            event_time_ms: 1_764_380_002_000,
            table: "ev",
            user_id: "u1",
            payload: br#"{"n":3}"#,
        },
    )
    .expect("enc");
    active_bytes.extend_from_slice(&[0x50, 0x00, 0x00, 0x00, b'Z', b'S', b'P', b'1', 2, 0]);
    fs::write(boot_dir.join("p2_0000000099.zsp"), &active_bytes).expect("write active");

    // Inject a corrupted `.zsp.sealed` file -> daemon MUST quarantine it (P1-1), NOT silently drop!
    fs::write(
        boot_dir.join("p2_0000000098.zsp.sealed"),
        b"corrupted_sealed_segment_bytes",
    )
    .expect("write corrupt sealed");

    let mut app_keys = HashMap::new();
    app_keys.insert((app_id.to_string(), 1u16), key.clone());
    let mut daemon = DaemonEngine::new(
        DaemonConfig {
            root_dir: tmp.path().to_path_buf(),
            primary_endpoint: Some(endpoint),
            app_keys,
            default_device_key: key,
            ..Default::default()
        },
        Arc::new(Mutex::new(DaemonMetricsSnapshot::default())),
    )
    .expect("daemon");

    for _ in 0..20 {
        let worked = daemon.tick_once().await.expect("tick");
        if !worked && daemon.metrics_snapshot().active_boots == 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    // Corrupted sealed segment moved to quarantine!
    assert_eq!(daemon.metrics_snapshot().quarantined_segments, 1);
    let q_count = fs::read_dir(tmp.path().join("control/quarantine"))
        .expect("q")
        .count();
    assert_eq!(q_count, 1);

    // Valid events 1, 2, 3 all delivered intact!
    let evs: BTreeSet<u64> = ingest_state
        .memory_sink()
        .all_events()
        .into_iter()
        .filter(|e| e.boot_id == boot_id)
        .map(|e| e.event_seq)
        .collect();
    assert_eq!(evs, BTreeSet::from([1u64, 2, 3]));
}

#[tokio::test]
async fn e2e_single_authority_quota_eviction_preserves_critical_and_converges_status_sync() {
    let tmp = TempDir::new().expect("tmp");
    let app_id = "zerotrack-evict-e2e";
    let key = vec![0x33u8; 32];

    let sp = ZeroTrackSpool::init(SpoolConfig {
        root_dir: tmp.path().to_path_buf(),
        service: "evict-svc".into(),
        app_id: app_id.into(),
        segment_max_bytes: 4096,
        ..Default::default()
    })
    .expect("init");
    let boot_id = sp.boot_id();

    // Write 1 Critical event + many incompressible Normal events spanning multiple sealed segments
    sp.track("crit_ev", "u_ev", br#"{"critical":true}"#, Priority::Critical)
        .expect("crit");
    let mut rng: u64 = 0x9E37_79B9_7F4A_7C15;
    for i in 0..24u32 {
        let mut s = format!("{{\"i\":{i},\"d\":\"");
        for _ in 0..450 {
            rng = rng.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            let ch = b"0123456789abcdef"[((rng >> 60) & 0xf) as usize] as char;
            s.push(ch);
        }
        s.push_str("\"}");
        sp.track("norm_ev", "u_ev", s.as_bytes(), Priority::Normal)
            .expect("norm");
    }
    let rep = sp.flush_and_close(Duration::from_secs(2));
    drop(sp);

    // Start daemon with unreachable endpoint & tight 1500B disk cap -> forces p2 eviction while protecting p0!
    let mut app_keys = HashMap::new();
    app_keys.insert((app_id.to_string(), 1u16), key.clone());
    {
        let mut d_offline = DaemonEngine::new(
            DaemonConfig {
                root_dir: tmp.path().to_path_buf(),
                primary_endpoint: Some("http://127.0.0.1:1/v1/ingest".into()),
                app_keys: app_keys.clone(),
                default_device_key: key.clone(),
                max_service_disk_bytes: 1500,
                host_max_disk_bytes: 1500,
                ..Default::default()
            },
            Arc::new(Mutex::new(DaemonMetricsSnapshot::default())),
        )
        .expect("d_offline");
        d_offline.tick_once().await.expect("offline tick");
        assert!(
            d_offline.metrics_snapshot().events_evicted_quota > 0,
            "normal segments must be evicted under tight quota"
        );
    }

    // Bring live ingest online and restart daemon with generous cap -> delivers preserved p0 + converges health!
    let (endpoint, ingest_state) = start_test_ingest(app_id, key.clone()).await;
    let mut d_online = DaemonEngine::new(
        DaemonConfig {
            root_dir: tmp.path().to_path_buf(),
            primary_endpoint: Some(endpoint),
            app_keys,
            default_device_key: key,
            max_service_disk_bytes: 64 * 1024 * 1024,
            host_max_disk_bytes: 64 * 1024 * 1024,
            ..Default::default()
        },
        Arc::new(Mutex::new(DaemonMetricsSnapshot::default())),
    )
    .expect("d_online");

    for _ in 0..30 {
        let worked = d_online.tick_once().await.expect("online tick");
        if !worked && d_online.metrics_snapshot().active_boots == 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    let mem = ingest_state.memory_sink();
    let recv_seqs: BTreeSet<u64> = mem
        .all_events()
        .into_iter()
        .filter(|e| e.boot_id == boot_id)
        .map(|e| e.event_seq)
        .collect();
    // Critical event seq=1 MUST survive quota eviction!
    assert!(recv_seqs.contains(&1), "Critical event seq=1 must survive eviction");

    let health = mem.query_user_health(app_id, None);
    assert_eq!(health.len(), 1);
    let row = &health[0];
    assert_eq!(row.client_max_seq, rep.last_event_seq);
    assert_eq!(row.client_pending_total, 0);
    assert!(row.client_explicit_dropped > 0);
    assert_eq!(
        row.server_received_events + row.client_explicit_dropped,
        row.client_max_seq,
        "exact conservation R + D == H after eviction: {row:?}"
    );
    assert_eq!(row.unexplained_delta, 0);
}

#[test]
fn control_plane_single_instance_ready_handshake_and_upgrade_auth() {
    let tmp = TempDir::new().expect("tmp");
    let ctrl_dir = tmp.path().join("control");
    let metrics = Arc::new(Mutex::new(DaemonMetricsSnapshot {
        version: DAEMON_SEMVER.into(),
        instance_id: generate_instance_id(),
        ..Default::default()
    }));
    let shutdown = Arc::new(AtomicBool::new(false));
    let wake = Arc::new(AtomicBool::new(false));

    let cp1 = ControlPlane::start(
        &ctrl_dir,
        "inst-1".into(),
        Arc::clone(&metrics),
        Arc::clone(&shutdown),
        Arc::clone(&wake),
    )
    .expect("cp1 start");

    // Second daemon on same control_dir MUST fail with WouldBlock (strict single instance)
    let cp2 = ControlPlane::start(
        &ctrl_dir,
        "inst-2".into(),
        Arc::clone(&metrics),
        Arc::new(AtomicBool::new(false)),
        Arc::new(AtomicBool::new(false)),
    );
    assert!(cp2.is_err());

    let sock_path = ctrl_dir.join(".daemon.sock");
    let pong = probe_daemon_ready(&sock_path, Duration::from_millis(500)).expect("PONG");
    assert!(pong.contains(DAEMON_SEMVER));

    // Helper to send control commands
    let send_cmd = |cmd: &str| -> String {
        let mut s = UnixStream::connect(&sock_path).expect("connect");
        s.write_all(cmd.as_bytes()).expect("write");
        let mut buf = [0u8; 256];
        let n = s.read(&mut buf).expect("read");
        String::from_utf8_lossy(&buf[..n]).trim().to_string()
    };

    // Lower or equal semver MUST be rejected (prevents version ping-pong!)
    assert_eq!(send_cmd("SHUTDOWN_UPGRADE 0.2.9\n"), "ERR REJECTED");
    assert_eq!(
        send_cmd(&format!("SHUTDOWN_UPGRADE {DAEMON_SEMVER}\n")),
        "ERR REJECTED"
    );
    assert!(!shutdown.load(Ordering::Acquire));

    // Strictly higher semver from same UID triggers clean self-shutdown!
    assert_eq!(send_cmd("SHUTDOWN_UPGRADE 9.9.9\n"), "OK SHUTTING_DOWN");
    assert!(shutdown.load(Ordering::Acquire));
    drop(cp1);
}

#[tokio::test]
async fn e2e_real_auto_spawn_via_posix_spawn_launcher_and_daemon() {
    let daemon_bin = std::path::PathBuf::from(env!("CARGO_BIN_EXE_zerotrack-daemon"));
    let launcher_bin = daemon_bin
        .parent()
        .expect("target dir")
        .join("zerotrack-launcher");
    if !launcher_bin.exists() {
        // When run via `cargo test -p zerotrack-daemon` without building workspace launcher first
        return;
    }

    let tmp = TempDir::new().expect("tmp");
    let app_id = "zerotrack-autospawn-e2e";
    let key = vec![0x42u8; 32];
    // Daemon fails closed without an explicit key (Issue #12 fix); pass explicit test key via env.
    std::env::set_var("ZEROTRACK_DEVICE_KEY_HEX", "42".repeat(32));
    let (endpoint, ingest_state) = start_test_ingest(app_id, key).await;

    // Business service starts with auto_spawn_daemon = true (NO manual daemon startup!)
    let sp = ZeroTrackSpool::init(SpoolConfig {
        root_dir: tmp.path().to_path_buf(),
        service: "autospawn-svc".into(),
        app_id: app_id.into(),
        default_endpoints: vec![endpoint],
        seal_interval_ms: 40,
        auto_spawn_daemon: true,
        launcher_bin_path: launcher_bin,
        daemon_bin_path: daemon_bin,
        auto_exit_idle_secs: 30,
        ..Default::default()
    })
    .expect("init with auto_spawn");

    let boot_id = sp.boot_id();
    let ctrl_sock = sp.control_dir().join(".daemon.sock");
    let pong = probe_daemon_ready(&ctrl_sock, Duration::from_secs(2))
        .expect("auto-spawned daemon must answer PONG on .daemon.sock");
    assert!(pong.starts_with("PONG "));

    for i in 1..=25u32 {
        zerotrack_fmt!(sp, "auto_ev", "u_auto", Priority::Normal, r#"{{"i":{i}}}"#).expect("t");
    }
    let boot_dir = sp.boot_dir().to_path_buf();
    let rep = sp.flush_and_close(Duration::from_secs(2));
    assert_eq!(rep.last_event_seq, 25);
    drop(sp);

    // Wait up to 4s for the real detached daemon process to upload all 25 events & reap orphan dir!
    let mut arrived = false;
    for _ in 0..80 {
        let cnt = ingest_state
            .memory_sink()
            .all_events()
            .into_iter()
            .filter(|e| e.boot_id == boot_id)
            .count();
        if cnt == 25 && !boot_dir.exists() {
            arrived = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    // Cleanly terminate the detached test daemon via authenticated control socket (zero kill!)
    if let Ok(mut s) = UnixStream::connect(&ctrl_sock) {
        let _ = s.write_all(b"SHUTDOWN_UPGRADE 9.9.9\n");
    }

    assert!(
        arrived,
        "detached auto-spawned zerotrack-daemon must deliver all 25 events and reap orphan dir"
    );
}
