use std::collections::{HashMap, HashSet};
use std::fs;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use axum::body::Bytes;
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::routing::post;
use axum::Router;
use parking_lot::Mutex;
use serde_json::Value;
use tempfile::TempDir;
use tokio::net::TcpListener;
use zerotrack_daemon::{DaemonConfig, DaemonEngine, DaemonMetricsSnapshot};
use zerotrack_spool::{Priority, SpoolConfig, ZeroTrackSpool};
use zt_ingest::server::{build_router, IngestServerConfig, IngestState};

fn incompressible_ascii(mut seed: u64, len: usize) -> Vec<u8> {
    let mut out = Vec::with_capacity(len);
    for _ in 0..len {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        out.push(b'!' + (seed % 94) as u8);
    }
    out
}

async fn forward_to_ingest(client: &reqwest::Client, url: &str, body: Bytes) -> axum::response::Response {
    match client.post(url).body(body).send().await {
        Ok(resp) => {
            let status = StatusCode::from_u16(resp.status().as_u16())
                .unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
            let bytes = resp.bytes().await.unwrap_or_default();
            (status, [("content-type", "application/json")], bytes).into_response()
        }
        Err(e) => (StatusCode::BAD_GATEWAY, format!("forward err: {e}")).into_response(),
    }
}

async fn start_ingest(app_id: &str, key: Vec<u8>) -> (String, Arc<IngestState>) {
    let mut app_keys = HashMap::new();
    app_keys.insert((app_id.to_string(), 1u16), key);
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

fn read_single_manifest_json(root: &std::path::Path) -> Value {
    let state_dir = root.join("control").join("state");
    let entry = fs::read_dir(&state_dir)
        .expect("read state dir")
        .flatten()
        .find(|e| e.file_name().to_string_lossy().ends_with(".manifest.json"))
        .expect("manifest.json must exist");
    let text = fs::read_to_string(entry.path()).expect("read manifest");
    serde_json::from_str(&text).expect("parse manifest json")
}

/// Issue #6: `DaemonEngine.nonce_audit` grows unbounded in default production config.
#[tokio::test]
async fn repro_issue_06_nonce_audit_grows_unbounded_in_default_config() {
    let tmp = TempDir::new().expect("tmp");
    let app_id = "repro-app";
    let key = vec![0x5Au8; 32];
    let (ep, _state) = start_ingest(app_id, key.clone()).await;

    let spool = ZeroTrackSpool::init(SpoolConfig {
        root_dir: tmp.path().to_path_buf(),
        service: "svc".into(),
        app_id: app_id.into(),
        process_tag: "p1".into(),
        default_endpoints: vec![ep.clone()],
        auto_spawn_daemon: false,
        ..Default::default()
    })
    .expect("init");

    for i in 0..10 {
        spool
            .track("ev", "u1", format!(r#"{{"i":{i}}}"#).as_bytes(), Priority::Normal)
            .expect("track");
        spool.flush().expect("flush");
    }

    let mut app_keys = HashMap::new();
    app_keys.insert((app_id.to_string(), 1u16), key.clone());
    let mut daemon = DaemonEngine::new(
        DaemonConfig {
            root_dir: tmp.path().to_path_buf(),
            primary_endpoint: Some(ep),
            app_keys,
            default_device_key: key,
            ..Default::default()
        },
        Arc::new(Mutex::new(DaemonMetricsSnapshot::default())),
    )
    .expect("daemon");

    for _ in 0..15 {
        daemon.tick_once().await.expect("tick");
    }

    assert!(
        daemon.nonce_audit.is_empty(),
        "BUG REPRODUCED (Issue #6): default production DaemonEngine accumulated {} NonceAuditRecord entries \
         with no cap or disable switch (linear memory leak in 7x24 daemon)!",
        daemon.nonce_audit.len()
    );
}

/// Issue #7a: `manifest.processed_zsp` is NEVER pruned even after all `.zsp.sealed` files
/// are deleted from disk and all `.zts` segments are ACKed.
#[tokio::test]
async fn repro_issue_07a_processed_zsp_never_pruned_after_unlink() {
    let tmp = TempDir::new().expect("tmp");
    let app_id = "repro-app";
    let key = vec![0x5Au8; 32];
    let (ep, _state) = start_ingest(app_id, key.clone()).await;

    let spool = ZeroTrackSpool::init(SpoolConfig {
        root_dir: tmp.path().to_path_buf(),
        service: "svc".into(),
        app_id: app_id.into(),
        process_tag: "p1".into(),
        default_endpoints: vec![ep.clone()],
        auto_spawn_daemon: false,
        ..Default::default()
    })
    .expect("init");

    for i in 0..12 {
        spool
            .track("ev", "u1", format!(r#"{{"i":{i}}}"#).as_bytes(), Priority::Normal)
            .expect("track");
        spool.flush().expect("flush");
    }

    let mut app_keys = HashMap::new();
    app_keys.insert((app_id.to_string(), 1u16), key.clone());
    let mut daemon = DaemonEngine::new(
        DaemonConfig {
            root_dir: tmp.path().to_path_buf(),
            primary_endpoint: Some(ep),
            app_keys,
            default_device_key: key,
            ..Default::default()
        },
        Arc::new(Mutex::new(DaemonMetricsSnapshot::default())),
    )
    .expect("daemon");

    for _ in 0..15 {
        daemon.tick_once().await.expect("tick");
    }

    // Confirm 0 .zsp* files remain on disk
    let remaining_zsp: usize = fs::read_dir(spool.boot_dir())
        .expect("read boot dir")
        .flatten()
        .filter(|e| e.file_name().to_string_lossy().contains(".zsp"))
        .count();
    assert_eq!(remaining_zsp, 0, "all .zsp files should be unlinked");

    let manifest = read_single_manifest_json(tmp.path());
    let processed_len = manifest["processed_zsp"].as_array().expect("arr").len();
    assert_eq!(
        processed_len, 0,
        "BUG REPRODUCED (Issue #7a): 0 `.zsp` files remain on disk and 0 pending `.zts`, \
         yet `manifest.processed_zsp` retains {processed_len} entries forever (unbounded manifest bloat)!"
    );
}

/// Issue #7b: `manifest.contiguous_acked_seq` advances via `.max(max_seq)` when a higher-priority
/// segment (Critical seq=2) is ACKed BEFORE a lower-priority segment (Normal seq=1), skipping seq=1!
#[tokio::test]
async fn repro_issue_07b_contiguous_acked_seq_skips_unacked_lower_seq_hole() {
    let tmp = TempDir::new().expect("tmp");
    let app_id = "repro-app";
    let key = vec![0x5Au8; 32];

    // Mock server: accept ONLY the 1st request (Critical seq=2), reject 2nd request (Normal seq=1) with 503.
    let (real_ep, _real_state) = start_ingest(app_id, key.clone()).await;
    let client = reqwest::Client::new();
    let call_count = Arc::new(AtomicUsize::new(0));
    let cc = Arc::clone(&call_count);

    let proxy = Router::new().route(
        "/v1/ingest",
        post(move |body: Bytes| {
            let cc = Arc::clone(&cc);
            let client = client.clone();
            let real_ep = real_ep.clone();
            async move {
                let n = cc.fetch_add(1, Ordering::SeqCst);
                if n == 0 {
                    forward_to_ingest(&client, &real_ep, body).await
                } else {
                    (StatusCode::SERVICE_UNAVAILABLE, "reject normal").into_response()
                }
            }
        }),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let proxy_ep = format!("http://{}/v1/ingest", listener.local_addr().unwrap());
    tokio::spawn(async move {
        let _ = axum::serve(listener, proxy).await;
    });

    let spool = ZeroTrackSpool::init(SpoolConfig {
        root_dir: tmp.path().to_path_buf(),
        service: "svc".into(),
        app_id: app_id.into(),
        process_tag: "p1".into(),
        default_endpoints: vec![proxy_ep.clone()],
        seal_interval_ms: 60_000, // Normal stays unsealed in active mmap; Critical auto-seals in <=10ms!
        auto_spawn_daemon: false,
        ..Default::default()
    })
    .expect("init");

    let s1 = spool.track("ev", "u1", b"{\"a\":1}", Priority::Normal).expect("s1");
    let s2 = spool.track("ev", "u1", b"{\"a\":2}", Priority::Critical).expect("s2");
    assert_eq!((s1, s2), (1, 2));
    // Wait for Critical (p0) to auto-seal (<=10ms) while Normal (p2, seq=1) remains unsealed!
    std::thread::sleep(std::time::Duration::from_millis(50));

    let mut app_keys = HashMap::new();
    app_keys.insert((app_id.to_string(), 1u16), key.clone());
    let mut daemon = DaemonEngine::new(
        DaemonConfig {
            root_dir: tmp.path().to_path_buf(),
            primary_endpoint: Some(proxy_ep),
            app_keys,
            default_device_key: key,
            ..Default::default()
        },
        Arc::new(Mutex::new(DaemonMetricsSnapshot::default())),
    )
    .expect("daemon");

    // Tick 1: daemon ingests & ACKs Critical (seq=2) while seq=1 hasn't even been sealed yet!
    daemon.tick_once().await.expect("tick1");
    // Now flush Normal (seq=1) -> daemon seals it, tries upload, gets 503 -> seq=1 is STILL pending!
    spool.flush().expect("flush normal");
    daemon.tick_once().await.expect("tick2");

    let manifest = read_single_manifest_json(tmp.path());
    let contiguous = manifest["contiguous_acked_seq"].as_u64().expect("u64");
    let pending = manifest["pending_zts"].as_array().expect("arr");
    assert!(
        !pending.is_empty() && pending[0]["min_seq"].as_u64() == Some(1),
        "seq=1 must still be pending in pending_zts"
    );
    assert_eq!(
        contiguous, 0,
        "BUG REPRODUCED (Issue #7b): seq=1 is STILL pending/un-acked in pending_zts, \
         yet `manifest.contiguous_acked_seq` jumped to {contiguous} (skipped the un-acked seq=1 hole)!"
    );
}

/// Issue #7c: Coarse `evicted_seq_ranges` stores `(min_seq, max_seq)` of evicted Normal segment,
/// falsely swallowing interleaved Critical `seq=2` when Normal segment holds `{1, 3}`!
#[tokio::test]
async fn repro_issue_07c_coarse_evicted_seq_range_swallows_interleaved_critical_seq() {
    let tmp = TempDir::new().expect("tmp");
    let app_id = "repro-app";
    let key = vec![0x5Au8; 32];

    // Offline endpoint so nothing gets ACKed and quota eviction triggers.
    let offline_ep = "http://127.0.0.1:1/v1/ingest".to_string();
    let spool = ZeroTrackSpool::init(SpoolConfig {
        root_dir: tmp.path().to_path_buf(),
        service: "svc".into(),
        app_id: app_id.into(),
        process_tag: "p1".into(),
        default_endpoints: vec![offline_ep.clone()],
        seal_interval_ms: 60_000,
        auto_spawn_daemon: false,
        ..Default::default()
    })
    .expect("init");

    // seq=1 Normal (incompressible ~2KB), seq=2 Critical (tiny), seq=3 Normal (incompressible ~2KB)
    let p1 = incompressible_ascii(0x1111_2222_3333_4444, 2000);
    let p3 = incompressible_ascii(0x5555_6666_7777_8888, 2000);
    assert_eq!(spool.track("ev", "u1", &p1, Priority::Normal).unwrap(), 1);
    assert_eq!(spool.track("ev", "u1", b"{\"crit\":2}", Priority::Critical).unwrap(), 2);
    assert_eq!(spool.track("ev", "u1", &p3, Priority::Normal).unwrap(), 3);
    spool.flush().expect("flush");

    let mut app_keys = HashMap::new();
    app_keys.insert((app_id.to_string(), 1u16), key.clone());
    let mut daemon = DaemonEngine::new(
        DaemonConfig {
            root_dir: tmp.path().to_path_buf(),
            primary_endpoint: Some(offline_ep),
            app_keys,
            default_device_key: key,
            max_service_disk_bytes: 1000, // forces Normal (~4KB) to be evicted while Critical (~200B) survives!
            host_max_disk_bytes: 1000,
            ..Default::default()
        },
        Arc::new(Mutex::new(DaemonMetricsSnapshot::default())),
    )
    .expect("daemon");

    daemon.tick_once().await.expect("tick");

    let manifest = read_single_manifest_json(tmp.path());
    let evicted = manifest["evicted_seq_ranges"].as_array().expect("evicted");
    let pending = manifest["pending_zts"].as_array().expect("pending");
    assert_eq!(pending.len(), 1, "Critical segment (seq=2) should survive eviction");
    assert_eq!(pending[0]["min_seq"].as_u64(), Some(2));

    let swallows_seq2 = evicted.iter().any(|r| {
        let lo = r[0].as_u64().unwrap();
        let hi = r[1].as_u64().unwrap();
        lo <= 2 && 2 <= hi
    });
    assert!(
        !swallows_seq2,
        "BUG REPRODUCED (Issue #7c): evicted_seq_ranges={evicted:?} falsely covers surviving Critical seq=2!"
    );
}

/// Issue #8: Nonce reservation estimates `(raw_acc / 65536) + 2`, which UNDERESTIMATES actual
/// `zerotrack_proto::seal_segment` chunks when variable-length events (~34 KiB each) cannot share
/// a 64 KiB chunk -> `nonce_cursor` EXCEEDS persisted `nonce_reserved_hi`, causing ACTUAL AEAD
/// NONCE REUSE upon daemon crash & restart!
#[tokio::test]
async fn repro_issue_08_nonce_underestimation_causes_actual_aead_nonce_reuse_on_restart() {
    let tmp = TempDir::new().expect("tmp");
    let app_id = "repro-app";
    let key = vec![0x5Au8; 32];
    let offline_ep = "http://127.0.0.1:1/v1/ingest".to_string();

    let spool = ZeroTrackSpool::init(SpoolConfig {
        root_dir: tmp.path().to_path_buf(),
        service: "svc".into(),
        app_id: app_id.into(),
        process_tag: "p1".into(),
        default_endpoints: vec![offline_ep.clone()],
        segment_max_bytes: 900 * 1024,
        seal_interval_ms: 60_000,
        auto_spawn_daemon: false,
        ..Default::default()
    })
    .expect("init");

    let make_daemon = || {
        let mut app_keys = HashMap::new();
        app_keys.insert((app_id.to_string(), 1u16), key.clone());
        DaemonEngine::new(
            DaemonConfig {
                root_dir: tmp.path().to_path_buf(),
                primary_endpoint: Some(offline_ep.clone()),
                app_keys,
                default_device_key: key.clone(),
                enable_nonce_audit: true,
                ..Default::default()
            },
            Arc::new(Mutex::new(DaemonMetricsSnapshot::default())),
        )
        .expect("daemon")
    };

    // Step 1: Consume 1010 nonces so `nonce_cursor == 1010` while `manifest.nonce_reserved_hi == 1024`
    // (NONCE_RESERVE_BLOCK = 1024):
    //   - 50 segments of 20 x 34,000B events = 1000 chunks (cursor: 0 -> 1000)
    //   - 10 small 1-event segments          =   10 chunks (cursor: 1000 -> 1010)
    let big_payload = vec![b'X'; 34_000];
    let mut d1 = make_daemon();
    for _ in 0..50 {
        for _ in 0..20 {
            spool
                .track("ev", "u1", &big_payload, Priority::Normal)
                .expect("chunk track");
        }
        spool.flush().expect("flush 20-chunk seg");
    }
    for i in 0..10 {
        spool
            .track("ev", "u1", format!(r#"{{"i":{i}}}"#).as_bytes(), Priority::Normal)
            .expect("small track");
        spool.flush().expect("flush small seg");
    }
    d1.tick_once().await.expect("tick 60 segs");
    let m_before = read_single_manifest_json(tmp.path());
    let reserved_hi_before = m_before["nonce_reserved_hi"].as_u64().unwrap();
    assert_eq!(reserved_hi_before, 1024, "initial reservation block is 1024");
    assert_eq!(d1.nonce_audit.len(), 1010, "1010 nonces used so far (0..1010)");

    // Step 2: Now write ONE segment containing 21 events of 34,000 bytes each (~714 KiB total < 800 KiB).
    // `est_chunks = (714_000 / 65536) + 2 = 12`.
    // `nonce_cursor(1010) + est_chunks(12) = 1022 <= nonce_reserved_hi(1024)` -> daemon SKIPS reservation!
    // Actual `seal_segment` puts EACH 34,000B event in its own 64KiB chunk -> consumes 21 nonces (1010..1031)!
    for _ in 0..21 {
        spool
            .track("ev", "u1", &big_payload, Priority::Normal)
            .expect("big track");
    }
    spool.flush().expect("flush big seg");
    d1.tick_once().await.expect("tick big seg");

    let used_in_d1: HashSet<u64> = d1.nonce_audit.iter().map(|r| r.counter).collect();
    let max_used_d1 = *used_in_d1.iter().max().unwrap();
    let m_after = read_single_manifest_json(tmp.path());
    let reserved_hi_after = m_after["nonce_reserved_hi"].as_u64().unwrap();

    // Simulate daemon crash & restart -> d2 starts nonce_cursor at `manifest.nonce_reserved_hi`!
    drop(d1);
    let mut d2 = make_daemon();
    spool.track("ev", "u1", b"{\"after_restart\":1}", Priority::Normal).expect("post-restart");
    spool.flush().expect("flush post-restart");
    d2.tick_once().await.expect("tick d2");

    let reused: Vec<u64> = d2
        .nonce_audit
        .iter()
        .map(|r| r.counter)
        .filter(|c| used_in_d1.contains(c))
        .collect();

    assert!(
        reused.is_empty() && max_used_d1 < reserved_hi_after,
        "BUG REPRODUCED (Issue #8): CATASTROPHIC AEAD NONCE REUSE! \
         d1 estimated 12 chunks (1010+12<=1024) so reserved_hi stayed {reserved_hi_after}, \
         but seal_segment actually consumed up to counter={max_used_d1}! \
         After restart d2 REUSED counter(s) {reused:?} under the exact same (boot_id, epoch_key)!"
    );
}

/// Issue #9: `.panic.emergency` recovery:
/// (a) overwrites original panic timestamp with reap time `now_utc_ms()`,
/// (b) fails `fs::read_to_string` on a single bad UTF-8 byte and deletes the ENTIRE file losing valid lines!
#[tokio::test]
async fn repro_issue_09_panic_recovery_loses_valid_lines_on_bad_utf8_and_clobbers_timestamp() {
    let tmp = TempDir::new().expect("tmp");
    let app_id = "repro-app";
    let key = vec![0x5Au8; 32];
    let (ep, ingest_state) = start_ingest(app_id, key.clone()).await;

    // Create an orphan boot directory (drop spool immediately so writer.lock is released)
    let boot_dir = {
        let sp = ZeroTrackSpool::init(SpoolConfig {
            root_dir: tmp.path().to_path_buf(),
            service: "svc".into(),
            app_id: app_id.into(),
            process_tag: "p1".into(),
            default_endpoints: vec![ep.clone()],
            auto_spawn_daemon: false,
            ..Default::default()
        })
        .expect("init");
        sp.track("ev", "u1", b"{\"ok\":1}", Priority::Normal).unwrap();
        let bd = sp.boot_dir().to_path_buf();
        sp.flush_and_close(std::time::Duration::from_secs(1));
        bd
    };

    // Case A: Write 1 valid panic line with historical ts=1_700_000_000_000 + 1 truncated invalid UTF-8 line.
    let mut panic_bytes = Vec::new();
    panic_bytes.extend_from_slice(b"{\"ts\":1700000000000,\"pid\":42,\"panic\":\"valid panic 1\"}\n");
    panic_bytes.extend_from_slice(b"{\"ts\":1700000001000,\"pid\":42,\"panic\":\"broken ");
    panic_bytes.extend_from_slice(&[0xE9, 0x9F]); // truncated 3-byte UTF-8 char (exact Issue #2 output!)
    panic_bytes.push(b'\n');
    fs::write(boot_dir.join(".panic.emergency"), &panic_bytes).expect("write panic");

    let mut app_keys = HashMap::new();
    app_keys.insert((app_id.to_string(), 1u16), key.clone());
    let mut daemon = DaemonEngine::new(
        DaemonConfig {
            root_dir: tmp.path().to_path_buf(),
            primary_endpoint: Some(ep),
            app_keys,
            default_device_key: key,
            ..Default::default()
        },
        Arc::new(Mutex::new(DaemonMetricsSnapshot::default())),
    )
    .expect("daemon");

    for _ in 0..8 {
        daemon.tick_once().await.expect("tick");
    }

    let panic_events: Vec<_> = ingest_state
        .memory_sink()
        .all_events()
        .into_iter()
        .filter(|e| e.table_name == "_zt_panic_emergency")
        .collect();

    assert!(
        !panic_events.is_empty(),
        "BUG REPRODUCED (Issue #9a): .panic.emergency had 1 completely valid JSON line + 1 truncated UTF-8 line, \
         yet daemon failed `read_to_string`, unlinked the file (exists={}), and recovered 0 panic events!",
        boot_dir.join(".panic.emergency").exists()
    );
}

/// Issue #9b: Even when `.panic.emergency` is 100% valid UTF-8, recovery overwrites the original
/// panic `ts` with daemon reap time `now_utc_ms()`.
#[tokio::test]
async fn repro_issue_09b_panic_recovery_clobbers_original_timestamp() {
    let tmp = TempDir::new().expect("tmp");
    let app_id = "repro-app";
    let key = vec![0x5Au8; 32];
    let (ep, ingest_state) = start_ingest(app_id, key.clone()).await;

    let boot_dir = {
        let sp = ZeroTrackSpool::init(SpoolConfig {
            root_dir: tmp.path().to_path_buf(),
            service: "svc".into(),
            app_id: app_id.into(),
            process_tag: "p1".into(),
            default_endpoints: vec![ep.clone()],
            auto_spawn_daemon: false,
            ..Default::default()
        })
        .expect("init");
        sp.track("ev", "u1", b"{\"ok\":1}", Priority::Normal).unwrap();
        let bd = sp.boot_dir().to_path_buf();
        sp.flush_and_close(std::time::Duration::from_secs(1));
        bd
    };

    let original_ts: i64 = 1_700_000_000_000;
    let line = format!("{{\"ts\":{original_ts},\"pid\":42,\"panic\":\"valid panic\"}}\n");
    fs::write(boot_dir.join(".panic.emergency"), line.as_bytes()).expect("write panic");

    let mut app_keys = HashMap::new();
    app_keys.insert((app_id.to_string(), 1u16), key.clone());
    let mut daemon = DaemonEngine::new(
        DaemonConfig {
            root_dir: tmp.path().to_path_buf(),
            primary_endpoint: Some(ep),
            app_keys,
            default_device_key: key,
            ..Default::default()
        },
        Arc::new(Mutex::new(DaemonMetricsSnapshot::default())),
    )
    .expect("daemon");

    for _ in 0..8 {
        daemon.tick_once().await.expect("tick");
    }

    let panic_ev = ingest_state
        .memory_sink()
        .all_events()
        .into_iter()
        .find(|e| e.table_name == "_zt_panic_emergency")
        .expect("panic event should be ingested");

    assert_eq!(
        panic_ev.client_ts_ms, original_ts,
        "BUG REPRODUCED (Issue #9b): Original panic ts={original_ts} was OVERWRITTEN with reap time client_ts_ms={}!",
        panic_ev.client_ts_ms
    );
}

/// Issue #10: HTTP 413 on a multi-segment envelope (2 small valid Critical segments whose COMBINED
/// size exceeds proxy cap) quarantines & DROPS valid single-chunk `seg_ids[0]` instead of shrinking
/// the envelope segment count first!
#[tokio::test]
async fn repro_issue_10_413_on_multi_segment_envelope_quarantines_valid_critical_segment() {
    let tmp = TempDir::new().expect("tmp");
    let app_id = "repro-app";
    let key = vec![0x5Au8; 32];

    let (real_ep, real_state) = start_ingest(app_id, key.clone()).await;
    let client = reqwest::Client::new();

    let saw_413 = Arc::new(AtomicUsize::new(0));
    let saw_413_c = Arc::clone(&saw_413);

    // Proxy enforces body limit of 1,500 bytes: each single segment (~1,050B) succeeds, combined (~2,100B) gets 413!
    let proxy = Router::new().route(
        "/v1/ingest",
        post(move |body: Bytes| {
            let client = client.clone();
            let real_ep = real_ep.clone();
            let saw_413 = Arc::clone(&saw_413_c);
            async move {
                if body.len() > 1500 {
                    saw_413.fetch_add(1, Ordering::SeqCst);
                    return (StatusCode::PAYLOAD_TOO_LARGE, "too large").into_response();
                }
                forward_to_ingest(&client, &real_ep, body).await
            }
        }),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let proxy_ep = format!("http://{}/v1/ingest", listener.local_addr().unwrap());
    tokio::spawn(async move {
        let _ = axum::serve(listener, proxy).await;
    });

    let spool = ZeroTrackSpool::init(SpoolConfig {
        root_dir: tmp.path().to_path_buf(),
        service: "svc".into(),
        app_id: app_id.into(),
        process_tag: "p1".into(),
        default_endpoints: vec![proxy_ep.clone()],
        seal_interval_ms: 60_000,
        auto_spawn_daemon: false,
        ..Default::default()
    })
    .expect("init");

    // Produce 2 small truly incompressible single-chunk Critical segments (~900B payload each).
    let payload_a = incompressible_ascii(0xAAAA_BBBB_CCCC_DDDD, 900);
    let payload_b = incompressible_ascii(0x1234_5678_9ABC_DEF0, 900);
    spool.track("crit", "u1", &payload_a, Priority::Critical).unwrap();
    spool.flush().unwrap();
    spool.track("crit", "u1", &payload_b, Priority::Critical).unwrap();
    spool.flush().unwrap();

    let mut app_keys = HashMap::new();
    app_keys.insert((app_id.to_string(), 1u16), key.clone());
    let mut daemon = DaemonEngine::new(
        DaemonConfig {
            root_dir: tmp.path().to_path_buf(),
            primary_endpoint: Some(proxy_ep),
            app_keys,
            default_device_key: key,
            ..Default::default()
        },
        Arc::new(Mutex::new(DaemonMetricsSnapshot::default())),
    )
    .expect("daemon");

    for _ in 0..8 {
        daemon.tick_once().await.expect("tick");
    }

    assert!(saw_413.load(Ordering::SeqCst) > 0, "proxy must have returned HTTP 413");

    let manifest = read_single_manifest_json(tmp.path());
    let dropped_oversize = manifest["dropped_oversize"].as_u64().unwrap();
    let received = real_state.memory_sink().total_unique_events();

    assert!(
        dropped_oversize == 0 && received == 2,
        "BUG REPRODUCED (Issue #10): Both Critical segments (~900B each) fit under the 1500B proxy cap individually, \
         yet 413 on their combined envelope QUARANTINED & DROPPED valid Critical segment 1 \
         (dropped_oversize={dropped_oversize}, server_received={received}/2)!"
    );
}

/// Issue #11a: `enforce_quota_for_boot` checks each boot independently against `host_max_disk_bytes`,
/// allowing 3 boots on the same host to exceed `host_max_disk_bytes` by >2x!
#[tokio::test]
async fn repro_issue_11a_multi_boot_exceeds_host_max_disk_bytes() {
    let tmp = TempDir::new().expect("tmp");
    let app_id = "repro-app";
    let key = vec![0x5Au8; 32];
    let offline_ep = "http://127.0.0.1:1/v1/ingest".to_string();

    // Create 3 separate boots on the same host, each producing ~8 KiB of truly incompressible Normal data.
    let mut spools = Vec::new();
    for b in 0..3u64 {
        let big = incompressible_ascii(0x9999_0000_0000_0001 + b * 7919, 8_000);
        let sp = ZeroTrackSpool::init(SpoolConfig {
            root_dir: tmp.path().to_path_buf(),
            service: format!("svc-{b}"),
            app_id: app_id.into(),
            process_tag: format!("p{b}"),
            default_endpoints: vec![offline_ep.clone()],
            seal_interval_ms: 60_000,
            auto_spawn_daemon: false,
            ..Default::default()
        })
        .expect("init");
        sp.track("ev", "u1", &big, Priority::Normal).unwrap();
        sp.flush().unwrap();
        spools.push(sp);
    }

    let host_cap = 12_000u64; // 12 KiB host cap; each boot (~8 KiB) < 12 KiB, 3 boots (~24 KiB) >> 12 KiB!
    let mut app_keys = HashMap::new();
    app_keys.insert((app_id.to_string(), 1u16), key.clone());
    let mut daemon = DaemonEngine::new(
        DaemonConfig {
            root_dir: tmp.path().to_path_buf(),
            primary_endpoint: Some(offline_ep),
            app_keys,
            default_device_key: key,
            max_service_disk_bytes: host_cap,
            host_max_disk_bytes: host_cap,
            ..Default::default()
        },
        Arc::new(Mutex::new(DaemonMetricsSnapshot::default())),
    )
    .expect("daemon");

    daemon.tick_once().await.expect("tick");

    let zts_dir = tmp.path().join("control").join("sealed_zts");
    let total_zts_bytes: u64 = fs::read_dir(&zts_dir)
        .expect("read zts dir")
        .flatten()
        .filter_map(|e| e.metadata().ok().map(|m| m.len()))
        .sum();

    assert!(
        total_zts_bytes <= host_cap,
        "BUG REPRODUCED (Issue #11a): Total host `.zts` bytes = {total_zts_bytes} EXCEEDS \
         `host_max_disk_bytes` = {host_cap} because quota is enforced per-boot instead of host-wide!"
    );
}

/// Issue #11b: After primary endpoint has a single transient 503 failure and rotates to backup,
/// daemon NEVER fails back to primary even after primary recovers!
#[tokio::test]
async fn repro_issue_11b_no_primary_failback_after_transient_failure() {
    let tmp = TempDir::new().expect("tmp");
    let app_id = "repro-app";
    let key = vec![0x5Au8; 32];

    let (p_ep, p_state) = start_ingest(app_id, key.clone()).await;
    let client = reqwest::Client::new();
    let primary_calls = Arc::new(AtomicUsize::new(0));
    let pc = Arc::clone(&primary_calls);
    let primary_proxy = Router::new().route(
        "/v1/ingest",
        post(move |body: Bytes| {
            let pc = Arc::clone(&pc);
            let client = client.clone();
            let p_ep = p_ep.clone();
            async move {
                let n = pc.fetch_add(1, Ordering::SeqCst);
                if n == 0 {
                    // Fail ONLY the very first request; healthy forever after!
                    return (StatusCode::SERVICE_UNAVAILABLE, "transient").into_response();
                }
                forward_to_ingest(&client, &p_ep, body).await
            }
        }),
    );
    let pl = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let primary_ep = format!("http://{}/v1/ingest", pl.local_addr().unwrap());
    tokio::spawn(async move {
        let _ = axum::serve(pl, primary_proxy).await;
    });

    let (backup_ep, backup_state) = start_ingest(app_id, key.clone()).await;

    let spool = ZeroTrackSpool::init(SpoolConfig {
        root_dir: tmp.path().to_path_buf(),
        service: "svc".into(),
        app_id: app_id.into(),
        process_tag: "p1".into(),
        default_endpoints: vec![primary_ep.clone(), backup_ep.clone()],
        seal_interval_ms: 60_000,
        auto_spawn_daemon: false,
        ..Default::default()
    })
    .expect("init");

    let mut app_keys = HashMap::new();
    app_keys.insert((app_id.to_string(), 1u16), key.clone());
    let mut daemon = DaemonEngine::new(
        DaemonConfig {
            root_dir: tmp.path().to_path_buf(),
            primary_endpoint: Some(primary_ep),
            fallback_endpoints: vec![backup_ep],
            app_keys,
            default_device_key: key,
            ..Default::default()
        },
        Arc::new(Mutex::new(DaemonMetricsSnapshot::default())),
    )
    .expect("daemon");

    // Batch 1 triggers transient 503 on primary -> fails over to backup
    spool.track("ev", "u1", b"{\"i\":0}", Priority::Normal).unwrap();
    spool.flush().unwrap();
    daemon.tick_once().await.unwrap(); // hits primary (503), rotates to backup
    tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    daemon.tick_once().await.unwrap(); // succeeds on backup

    // Batches 2..6 while primary is 100% healthy
    for i in 1..6 {
        spool
            .track("ev", "u1", format!(r#"{{"i":{i}}}"#).as_bytes(), Priority::Normal)
            .unwrap();
        spool.flush().unwrap();
        daemon.tick_once().await.unwrap();
    }

    assert!(
        p_state.memory_sink().total_unique_events() > 0,
        "BUG REPRODUCED (Issue #11b): After 1 transient 503, ALL {} subsequent events went permanently to backup \
         (primary_received={}, backup_received={}); daemon has NO primary failback mechanism!",
        backup_state.memory_sink().total_unique_events(),
        p_state.memory_sink().total_unique_events(),
        backup_state.memory_sink().total_unique_events()
    );
}

/// Issue #12: Unknown `(app_id, key_id)` silently falls back to built-in test key `[0x42; 32]`
/// instead of failing closed!
#[tokio::test]
async fn repro_issue_12_unknown_key_id_silently_uses_default_test_key() {
    let tmp = TempDir::new().expect("tmp");
    let app_id = "prod-app";
    let real_key = vec![0x99u8; 32];
    let offline_ep = "http://127.0.0.1:1/v1/ingest".to_string();

    // Producer uses unregistered key_id=99
    let spool = ZeroTrackSpool::init(SpoolConfig {
        root_dir: tmp.path().to_path_buf(),
        service: "svc".into(),
        app_id: app_id.into(),
        process_tag: "p1".into(),
        key_id: 99,
        default_endpoints: vec![offline_ep.clone()],
        seal_interval_ms: 60_000,
        auto_spawn_daemon: false,
        ..Default::default()
    })
    .expect("init");

    spool.track("ev", "u1", b"{\"secret\":1}", Priority::Normal).unwrap();
    spool.flush().unwrap();

    // Daemon only registers key_id=1 (NOT 99!)
    let mut app_keys = HashMap::new();
    app_keys.insert((app_id.to_string(), 1u16), real_key);
    let mut daemon = DaemonEngine::new(
        DaemonConfig {
            root_dir: tmp.path().to_path_buf(),
            primary_endpoint: Some(offline_ep),
            app_keys,
            ..Default::default() // default_device_key = [0x42; 32]!
        },
        Arc::new(Mutex::new(DaemonMetricsSnapshot::default())),
    )
    .expect("daemon");

    let _ = daemon.tick_once().await;

    let zts_count = fs::read_dir(tmp.path().join("control").join("sealed_zts"))
        .expect("read zts")
        .flatten()
        .count();

    assert_eq!(
        zts_count, 0,
        "BUG REPRODUCED (Issue #12): Unregistered key_id=99 was SILENTLY encrypted into {zts_count} `.zts` file(s) \
         using hardcoded default test key `[0x42; 32]` instead of failing closed!"
    );
}

/// Optimization #1: A misconfigured boot (unknown key_id=99) MUST be isolated in `tick_once()`
/// so it never starves healthy boots running on the same host!
#[tokio::test]
async fn repro_opt_01_bad_boot_key_does_not_starve_healthy_boot() {
    let tmp = TempDir::new().expect("tmp");
    let app_id = "prod-app";
    let real_key = vec![0x77u8; 32];
    let (ep, ingest_state) = start_ingest(app_id, real_key.clone()).await;

    // Bad boot with unregistered key_id=99
    let sp_bad = ZeroTrackSpool::init(SpoolConfig {
        root_dir: tmp.path().to_path_buf(),
        service: "bad-svc".into(),
        app_id: app_id.into(),
        process_tag: "bad0".into(),
        key_id: 99,
        default_endpoints: vec![ep.clone()],
        seal_interval_ms: 60_000,
        auto_spawn_daemon: false,
        ..Default::default()
    })
    .expect("bad init");
    sp_bad.track("ev", "u_bad", b"{\"x\":1}", Priority::Normal).unwrap();
    sp_bad.flush().unwrap();

    // Healthy boot with registered key_id=1
    let sp_ok = ZeroTrackSpool::init(SpoolConfig {
        root_dir: tmp.path().to_path_buf(),
        service: "ok-svc".into(),
        app_id: app_id.into(),
        process_tag: "ok0".into(),
        key_id: 1,
        default_endpoints: vec![ep.clone()],
        seal_interval_ms: 60_000,
        auto_spawn_daemon: false,
        ..Default::default()
    })
    .expect("ok init");
    let ok_boot_id = sp_ok.boot_id();
    for i in 1..=5 {
        sp_ok
            .track("ev", "u_ok", format!(r#"{{"i":{i}}}"#).as_bytes(), Priority::Normal)
            .unwrap();
    }
    sp_ok.flush().unwrap();

    let mut app_keys = HashMap::new();
    app_keys.insert((app_id.to_string(), 1u16), real_key);
    let mut daemon = DaemonEngine::new(
        DaemonConfig {
            root_dir: tmp.path().to_path_buf(),
            primary_endpoint: Some(ep),
            app_keys,
            ..Default::default()
        },
        Arc::new(Mutex::new(DaemonMetricsSnapshot::default())),
    )
    .expect("daemon");

    for _ in 0..5 {
        daemon.tick_once().await.expect("tick must isolate single-boot error");
    }

    let ok_received = ingest_state
        .memory_sink()
        .all_events()
        .into_iter()
        .filter(|e| e.boot_id == ok_boot_id)
        .count();
    assert_eq!(ok_received, 5, "healthy boot must deliver all 5 events despite sibling bad boot");
    assert!(
        daemon.metrics_snapshot().boot_errors >= 1,
        "isolated bad boot error must be counted in boot_errors metric"
    );
}

/// Optimization #2: `zerotrack-daemon` CLI fails closed immediately on startup when no key is configured,
/// and validates `ZEROTRACK_APP_KEYS_FILE`.
#[test]
fn repro_opt_02_daemon_cli_fails_closed_without_keys() {
    let daemon_bin = std::path::PathBuf::from(env!("CARGO_BIN_EXE_zerotrack-daemon"));
    let tmp = TempDir::new().expect("tmp");

    let out = std::process::Command::new(&daemon_bin)
        .arg("--root")
        .arg(tmp.path())
        .env_remove("ZEROTRACK_APP_KEYS_FILE")
        .env_remove("ZEROTRACK_APP_KEYS")
        .env_remove("ZEROTRACK_DEVICE_KEY_FILE")
        .env_remove("ZEROTRACK_DEVICE_KEY_HEX")
        .output()
        .expect("spawn daemon");
    assert_eq!(
        out.status.code(),
        Some(2),
        "daemon without keys must exit(2), stderr={}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(
        String::from_utf8_lossy(&out.stderr).contains("no encryption key configured"),
        "expected clear FATAL key message, got: {}",
        String::from_utf8_lossy(&out.stderr)
    );
}
